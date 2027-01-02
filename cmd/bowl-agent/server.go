package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"golang.org/x/sys/unix"
)

type childReaper struct {
	mu      sync.Mutex
	waiters map[int]chan unix.WaitStatus
}

type agent struct {
	mu               sync.Mutex
	defaultEnv       map[string]string
	defaultWorkdir   string
	defaultUser      string
	prevCPUTotal     uint64
	prevCPUIdle      uint64
	procStatPath     string
	procMeminfoPath  string
	cgroupWorkload   string
	resolvConfPath   string
	buildRoot        string
	writeResolvConf  func(string) error
	onShutdown       func() error
	workloadCgroupFD int
	reaper           *childReaper
	setClock         func(int64) error
	configureNet     func(*agentproto.GuestNetConfig) error
	shutdownOnce     sync.Once
	shutdownCh       chan struct{}
	procMu           sync.Mutex
	procs            map[int]*managedProc
	ptys             map[int]*ptySession
}

func newAgent() *agent {
	return &agent{
		procStatPath:     "/proc/stat",
		procMeminfoPath:  "/proc/meminfo",
		cgroupWorkload:   "/sys/fs/cgroup/workload",
		resolvConfPath:   "/etc/resolv.conf",
		workloadCgroupFD: -1,
		setClock:         platformSetClock,
		configureNet:     platformConfigureNet,
		shutdownCh:       make(chan struct{}),
		procs:            make(map[int]*managedProc),
		ptys:             make(map[int]*ptySession),
	}
}

func (a *agent) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /init", a.handleInit)
	mux.HandleFunc("POST /exec", a.handleExec)
	mux.HandleFunc("POST /commands", a.handleCommands)
	mux.HandleFunc("GET /commands", a.handleListCommands)
	mux.HandleFunc("POST /commands/{pid}/attach", a.handleAttachCommand)
	mux.HandleFunc("POST /commands/{pid}/stdin", a.handleCommandStdin)
	mux.HandleFunc("POST /commands/{pid}/kill", a.handleKillCommand)
	mux.HandleFunc("POST /pty", a.handleCreatePTY)
	mux.HandleFunc("GET /pty/{pid}/stream", a.handlePTYStream)
	mux.HandleFunc("POST /pty/{pid}/resize", a.handleResizePTY)
	mux.HandleFunc("GET /metrics", a.handleMetrics)
	mux.HandleFunc("POST /shutdown", a.handleShutdown)
	return mux
}

func (a *agent) handleInit(w http.ResponseWriter, r *http.Request) {
	var req agentproto.InitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.UnixTimeNano > 0 {
		if err := a.setClock(req.UnixTimeNano); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if req.Network != nil {
		if err := a.configureNet(req.Network); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var buf strings.Builder
		for _, ns := range req.Network.DNSServers {
			buf.WriteString("nameserver ")
			buf.WriteString(ns)
			buf.WriteByte('\n')
		}
		if a.writeResolvConf != nil {
			if err := a.writeResolvConf(buf.String()); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		} else {
			tmp := a.resolvConfPath + ".tmp"
			if err := os.WriteFile(tmp, []byte(buf.String()), 0o644); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if err := os.Rename(tmp, a.resolvConfPath); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
	}
	a.mu.Lock()
	a.defaultEnv = req.Env
	a.defaultWorkdir = req.Workdir
	a.defaultUser = req.User
	a.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (a *agent) buildCmd(cmdStr string, args []string, env map[string]string, cwd, userSpec string, pty bool) (*exec.Cmd, string, int, error) {
	if cmdStr == "" && len(args) == 0 {
		if !pty {
			return nil, "", http.StatusBadRequest, errors.New("cmd or args required")
		}
		args = []string{"/bin/sh"}
	}

	a.mu.Lock()
	defEnv := a.defaultEnv
	defWorkdir := a.defaultWorkdir
	defUser := a.defaultUser
	a.mu.Unlock()

	var (
		cmd        *exec.Cmd
		displayCmd string
	)
	if cmdStr != "" {
		cmd = exec.Command("/bin/sh", "-c", cmdStr)
		displayCmd = cmdStr
	} else {
		cmd = exec.Command(args[0], args[1:]...)
		displayCmd = strings.Join(args, " ")
	}

	merged := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			merged[k] = v
		}
	}
	maps.Copy(merged, defEnv)
	if pty && merged["TERM"] == "" {
		merged["TERM"] = "xterm-256color"
	}
	maps.Copy(merged, env)
	cmd.Env = make([]string, 0, len(merged))
	for k, v := range merged {
		cmd.Env = append(cmd.Env, k+"="+v)
	}

	cmd.Dir = cwd
	if cmd.Dir == "" {
		cmd.Dir = defWorkdir
	}
	if cmd.Dir == "" && a.buildRoot != "" {
		cmd.Dir = "/"
	}

	attr := &syscall.SysProcAttr{Chroot: a.buildRoot}
	if pty {
		attr.Setsid = true
		attr.Setctty = true
		attr.Ctty = 0
	} else {
		attr.Setpgid = true
	}
	applyCgroupFD(attr, a.workloadCgroupFD)

	if userSpec == "" {
		userSpec = defUser
	}
	if userSpec != "" {
		userPart, groupPart, _ := strings.Cut(userSpec, ":")
		var uid, gid uint32
		if u, err := strconv.ParseUint(userPart, 10, 32); err == nil {
			uid = uint32(u)
			gid = uid
		} else {
			raw, err := os.ReadFile(filepath.Join(a.buildRoot, "/etc/passwd"))
			if err != nil {
				return nil, "", http.StatusInternalServerError, err
			}
			found := false
			for line := range strings.SplitSeq(string(raw), "\n") {
				parts := strings.Split(line, ":")
				if len(parts) < 4 || parts[0] != userPart {
					continue
				}
				u, err := strconv.ParseUint(parts[2], 10, 32)
				if err != nil {
					return nil, "", http.StatusInternalServerError, err
				}
				g, err := strconv.ParseUint(parts[3], 10, 32)
				if err != nil {
					return nil, "", http.StatusInternalServerError, err
				}
				uid, gid = uint32(u), uint32(g)
				found = true
				break
			}
			if !found {
				return nil, "", http.StatusBadRequest, errors.New("unknown user: " + userPart)
			}
		}
		if groupPart != "" {
			g, err := strconv.ParseUint(groupPart, 10, 32)
			if err != nil {
				return nil, "", http.StatusBadRequest, errors.New("invalid gid: " + groupPart)
			}
			gid = uint32(g)
		}
		attr.Credential = &syscall.Credential{Uid: uid, Gid: gid}
	}
	cmd.SysProcAttr = attr
	return cmd, displayCmd, http.StatusOK, nil
}

func (a *agent) handleExec(w http.ResponseWriter, r *http.Request) {
	var req agentproto.ExecRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd, _, status, err := a.buildCmd(req.Cmd, req.Args, req.Env, req.Cwd, req.User, false)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}

	outR, outW, err := os.Pipe()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = outR.Close()
		_ = outW.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	cmd.Stdout = outW
	cmd.Stderr = errW

	start := time.Now()
	waitCh, err := a.startProcess(cmd)
	_ = outW.Close()
	_ = errW.Close()
	if err != nil {
		_ = outR.Close()
		_ = errR.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var stdout, stderr bytes.Buffer
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer outR.Close()
		_, _ = io.Copy(&stdout, outR)
	}()
	go func() {
		defer wg.Done()
		defer errR.Close()
		_, _ = io.Copy(&stderr, errR)
	}()

	if req.TimeoutSec > 0 {
		pid := cmd.Process.Pid
		timer := time.AfterFunc(time.Duration(req.TimeoutSec)*time.Second, func() {
			_ = unix.Kill(-pid, unix.SIGKILL)
		})
		defer timer.Stop()
	}

	exitCode, waitErr := waitProcess(cmd, waitCh)
	wg.Wait()
	if waitErr != nil {
		http.Error(w, waitErr.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(agentproto.ExecResponse{
		ExitCode:   exitCode,
		Stdout:     stdout.String(),
		Stderr:     stderr.String(),
		DurationMs: time.Since(start).Milliseconds(),
	})
}

func (a *agent) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	statRaw, err := os.ReadFile(a.procStatPath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	firstLine, _, _ := strings.Cut(string(statRaw), "\n")
	fields := strings.Fields(firstLine)
	var total, idle uint64
	for i := 1; i < len(fields) && i <= 8; i++ {
		v, err := strconv.ParseUint(fields[i], 10, 64)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		total += v
		if i == 4 || i == 5 {
			idle += v
		}
	}

	a.mu.Lock()
	var cpuPct float32
	if a.prevCPUTotal > 0 && total > a.prevCPUTotal {
		dTotal := total - a.prevCPUTotal
		dIdle := idle - a.prevCPUIdle
		if dTotal > dIdle {
			cpuPct = float32(dTotal-dIdle) * 100 / float32(dTotal)
		}
	}
	a.prevCPUTotal = total
	a.prevCPUIdle = idle
	a.mu.Unlock()

	memRaw, err := os.ReadFile(a.procMeminfoPath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	var memTotal, memAvail, memCached, memBuffers int64
	for line := range strings.SplitSeq(string(memRaw), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		v, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			continue
		}
		switch f[0] {
		case "MemTotal:":
			memTotal = v * 1024
		case "MemAvailable:":
			memAvail = v * 1024
		case "Cached:":
			memCached = v * 1024
		case "Buffers:":
			memBuffers = v * 1024
		}
	}

	var st unix.Statfs_t
	if err := unix.Statfs("/", &st); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	diskTotal := int64(st.Blocks) * int64(st.Bsize)
	diskUsed := int64(st.Blocks-st.Bavail) * int64(st.Bsize)

	var oomKills uint64
	if evRaw, err := os.ReadFile(filepath.Join(a.cgroupWorkload, "memory.events")); err == nil {
		for line := range strings.SplitSeq(string(evRaw), "\n") {
			f := strings.Fields(line)
			if len(f) >= 2 && f[0] == "oom_kill" {
				oomKills, _ = strconv.ParseUint(f[1], 10, 64)
				break
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(agentproto.GuestMetrics{
		CPUCount:      int32(runtime.NumCPU()),
		CPUUsedPct:    cpuPct,
		MemUsed:       memTotal - memAvail,
		MemTotal:      memTotal,
		MemCache:      memCached + memBuffers,
		DiskUsed:      diskUsed,
		DiskTotal:     diskTotal,
		GuestOOMKills: oomKills,
	})
}

func (a *agent) handleShutdown(w http.ResponseWriter, _ *http.Request) {
	if raw, err := os.ReadFile(filepath.Join(a.cgroupWorkload, "cgroup.procs")); err == nil {
		for line := range strings.FieldsSeq(string(raw)) {
			if pid, err := strconv.Atoi(line); err == nil && pid > 1 {
				_ = unix.Kill(pid, unix.SIGTERM)
			}
		}
	}
	if a.onShutdown != nil {
		if err := a.onShutdown(); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	unix.Sync()
	w.WriteHeader(http.StatusOK)
	a.shutdownOnce.Do(func() { close(a.shutdownCh) })
}
