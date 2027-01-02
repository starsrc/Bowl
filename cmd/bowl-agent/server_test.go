package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

func TestAgentHTTPHandlers(t *testing.T) {
	dir := t.TempDir()
	workDir := filepath.Join(dir, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	statPath := filepath.Join(dir, "stat")
	memPath := filepath.Join(dir, "meminfo")
	cgDir := filepath.Join(dir, "workload")
	if err := os.MkdirAll(cgDir, 0o755); err != nil {
		t.Fatalf("mkdir cgroup: %v", err)
	}
	if err := os.WriteFile(statPath, []byte("cpu  100 0 100 800 0 0 0 0 0 0\n"), 0o644); err != nil {
		t.Fatalf("write stat: %v", err)
	}
	memData := "MemTotal:       1000 kB\nMemAvailable:    400 kB\nBuffers:          50 kB\nCached:          150 kB\n"
	if err := os.WriteFile(memPath, []byte(memData), 0o644); err != nil {
		t.Fatalf("write meminfo: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cgDir, "memory.events"), []byte("low 0\noom_kill 3\n"), 0o644); err != nil {
		t.Fatalf("write memory.events: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cgDir, "cgroup.procs"), []byte(""), 0o644); err != nil {
		t.Fatalf("write cgroup.procs: %v", err)
	}

	var setClockArg int64
	var gotHostname string
	var gotNet *agentproto.GuestNetConfig
	resolvPath := filepath.Join(dir, "resolv.conf")
	hostsPath := filepath.Join(dir, "hosts")
	ag := newAgent()
	ag.procStatPath = statPath
	ag.procMeminfoPath = memPath
	ag.cgroupWorkload = cgDir
	ag.resolvConfPath = resolvPath
	ag.hostsPath = hostsPath
	ag.setClock = func(ns int64) error {
		setClockArg = ns
		return nil
	}
	ag.setHostname = func(h string) error {
		gotHostname = h
		return nil
	}
	ag.configureNet = func(cfg *agentproto.GuestNetConfig) error {
		gotNet = cfg
		return nil
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: ag.handler()}
	srvDone := make(chan error, 1)
	go func() {
		<-ag.shutdownCh
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()
	go func() { srvDone <- srv.Serve(ln) }()
	baseURL := "http://" + ln.Addr().String()

	initBody, _ := json.Marshal(agentproto.InitRequest{
		SandboxID:    "sb-test",
		UnixTimeNano: 1700000000000000000,
		Env:          map[string]string{"BASE": "from-init", "OVR": "old"},
		Workdir:      workDir,
		Network: &agentproto.GuestNetConfig{
			IP:         "169.254.0.21/30",
			Gateway:    "169.254.0.22",
			DNSServers: []string{"169.254.0.22"},
		},
	})
	resp, err := http.Post(baseURL+"/init", "application/json", bytes.NewReader(initBody))
	if err != nil {
		t.Fatalf("POST /init: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || setClockArg != 1700000000000000000 || gotHostname != "sb-test" ||
		gotNet == nil || gotNet.IP != "169.254.0.21/30" || gotNet.Gateway != "169.254.0.22" {
		t.Fatalf("init failed: status=%d clock=%d host=%q net=%+v", resp.StatusCode, setClockArg, gotHostname, gotNet)
	}
	resolvRaw, err := os.ReadFile(resolvPath)
	if err != nil || string(resolvRaw) != "nameserver 169.254.0.22\n" {
		t.Fatalf("unexpected resolv.conf: raw=%q err=%v", string(resolvRaw), err)
	}
	hostsRaw, err := os.ReadFile(hostsPath)
	if err != nil || string(hostsRaw) != "127.0.0.1 localhost sb-test\n" {
		t.Fatalf("unexpected hosts: raw=%q err=%v", string(hostsRaw), err)
	}

	execBody, _ := json.Marshal(agentproto.ExecRequest{
		Cmd: "printf '%s|%s|%s|%s' \"$BOWL_SANDBOX_ID\" \"$BASE\" \"$OVR\" \"$(pwd -P)\"; echo err >&2",
		Env: map[string]string{"OVR": "new"},
	})
	resp, err = http.Post(baseURL+"/exec", "application/json", bytes.NewReader(execBody))
	if err != nil {
		t.Fatalf("POST /exec cmd: %v", err)
	}
	var execResp agentproto.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&execResp); err != nil {
		t.Fatalf("decode exec: %v", err)
	}
	resp.Body.Close()
	realWorkDir, _ := filepath.EvalSymlinks(workDir)
	if execResp.ExitCode != 0 || execResp.Stdout != "sb-test|from-init|new|"+realWorkDir || strings.TrimSpace(execResp.Stderr) != "err" {
		t.Fatalf("unexpected cmd exec: %+v", execResp)
	}

	reinitBody, _ := json.Marshal(agentproto.InitRequest{
		SandboxID:    "sb-fork-2",
		UnixTimeNano: 1800000000000000000,
		Env:          map[string]string{"FORK": "2"},
		Workdir:      workDir,
		Network: &agentproto.GuestNetConfig{
			IP:         "169.254.0.21/30",
			Gateway:    "169.254.0.22",
			DNSServers: []string{"169.254.0.22"},
		},
	})
	resp, err = http.Post(baseURL+"/init", "application/json", bytes.NewReader(reinitBody))
	if err != nil {
		t.Fatalf("POST /init reinit: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || setClockArg != 1800000000000000000 || gotHostname != "sb-fork-2" {
		t.Fatalf("reinit failed: status=%d clock=%d host=%q", resp.StatusCode, setClockArg, gotHostname)
	}
	hostsRaw, err = os.ReadFile(hostsPath)
	if err != nil || string(hostsRaw) != "127.0.0.1 localhost sb-fork-2\n" {
		t.Fatalf("unexpected hosts after reinit: raw=%q err=%v", string(hostsRaw), err)
	}
	reinitExecBody, _ := json.Marshal(agentproto.ExecRequest{
		Cmd: "printf '%s|%s|%s' \"$BOWL_SANDBOX_ID\" \"$BASE\" \"$FORK\"",
	})
	resp, err = http.Post(baseURL+"/exec", "application/json", bytes.NewReader(reinitExecBody))
	if err != nil {
		t.Fatalf("POST /exec after reinit: %v", err)
	}
	var reinitExecResp agentproto.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&reinitExecResp); err != nil {
		t.Fatalf("decode reinit exec: %v", err)
	}
	resp.Body.Close()
	if reinitExecResp.ExitCode != 0 || reinitExecResp.Stdout != "sb-fork-2||2" {
		t.Fatalf("unexpected reinit exec: %+v", reinitExecResp)
	}

	clockBody, _ := json.Marshal(agentproto.InitRequest{UnixTimeNano: 1900000000000000000})
	resp, err = http.Post(baseURL+"/init", "application/json", bytes.NewReader(clockBody))
	if err != nil {
		t.Fatalf("POST /init clock-only: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || setClockArg != 1900000000000000000 {
		t.Fatalf("clock-only init failed: status=%d clock=%d", resp.StatusCode, setClockArg)
	}
	resp, err = http.Post(baseURL+"/exec", "application/json", bytes.NewReader(reinitExecBody))
	if err != nil {
		t.Fatalf("POST /exec after clock-only init: %v", err)
	}
	var clockExecResp agentproto.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&clockExecResp); err != nil {
		t.Fatalf("decode clock exec: %v", err)
	}
	resp.Body.Close()
	if clockExecResp.ExitCode != 0 || clockExecResp.Stdout != "sb-fork-2||2" {
		t.Fatalf("clock-only init clobbered defaults: %+v", clockExecResp)
	}

	timeoutBody, _ := json.Marshal(agentproto.ExecRequest{
		Args:       []string{"/bin/sh", "-c", "sleep 10"},
		TimeoutSec: 1,
	})
	resp, err = http.Post(baseURL+"/exec", "application/json", bytes.NewReader(timeoutBody))
	if err != nil {
		t.Fatalf("POST /exec timeout: %v", err)
	}
	var timeoutResp agentproto.ExecResponse
	if err := json.NewDecoder(resp.Body).Decode(&timeoutResp); err != nil {
		t.Fatalf("decode timeout exec: %v", err)
	}
	resp.Body.Close()
	if timeoutResp.ExitCode != 137 {
		t.Fatalf("expected SIGKILL exit code 137, got %+v", timeoutResp)
	}

	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics #1: %v", err)
	}
	resp.Body.Close()

	if err := os.WriteFile(statPath, []byte("cpu  150 0 100 850 0 0 0 0 0 0\n"), 0o644); err != nil {
		t.Fatalf("update stat: %v", err)
	}
	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics #2: %v", err)
	}
	var m agentproto.GuestMetrics
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatalf("decode metrics: %v", err)
	}
	resp.Body.Close()
	if m.CPUCount <= 0 || m.CPUUsedPct != 50 || m.MemTotal != 1000*1024 || m.MemUsed != 600*1024 || m.MemCache != 200*1024 || m.DiskTotal <= 0 || m.GuestOOMKills != 3 {
		t.Fatalf("unexpected metrics: %+v", m)
	}

	resp, err = http.Post(baseURL+"/shutdown", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /shutdown: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("shutdown status=%d", resp.StatusCode)
	}
	select {
	case err := <-srvDone:
		if err != http.ErrServerClosed {
			t.Fatalf("expected ErrServerClosed, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not shut down")
	}
}

func TestAgentBuildModeHooks(t *testing.T) {
	dir := t.TempDir()
	var gotResolv string
	shutdownCalled := false

	ag := newAgent()
	ag.cgroupWorkload = dir
	ag.resolvConfPath = filepath.Join(dir, "unused-resolv.conf")
	ag.configureNet = func(*agentproto.GuestNetConfig) error { return nil }
	ag.writeResolvConf = func(content string) error {
		gotResolv = content
		return nil
	}
	ag.onShutdown = func() error {
		shutdownCalled = true
		return nil
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: ag.handler()}
	go func() {
		<-ag.shutdownCh
		_ = srv.Shutdown(context.Background())
	}()
	go srv.Serve(ln)
	baseURL := "http://" + ln.Addr().String()

	initBody, _ := json.Marshal(agentproto.InitRequest{
		Network: &agentproto.GuestNetConfig{
			IP:         "169.254.0.21/30",
			Gateway:    "169.254.0.22",
			DNSServers: []string{"169.254.0.22"},
		},
	})
	resp, err := http.Post(baseURL+"/init", "application/json", bytes.NewReader(initBody))
	if err != nil {
		t.Fatalf("POST /init: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || gotResolv != "nameserver 169.254.0.22\n" {
		t.Fatalf("init build resolv hook: status=%d got=%q", resp.StatusCode, gotResolv)
	}
	if _, err := os.Stat(ag.resolvConfPath); !os.IsNotExist(err) {
		t.Fatalf("expected default resolvConfPath untouched, err=%v", err)
	}

	resp, err = http.Post(baseURL+"/shutdown", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /shutdown: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !shutdownCalled {
		t.Fatalf("shutdown hook: status=%d called=%v", resp.StatusCode, shutdownCalled)
	}
}

func TestAgentCommandsAndPTY(t *testing.T) {
	ag := newAgent()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{Handler: ag.handler()}
	go srv.Serve(ln)
	t.Cleanup(func() { _ = srv.Close() })
	baseURL := "http://" + ln.Addr().String()

	streamReqBody, _ := json.Marshal(agentproto.CommandRequest{
		Cmd: "read line; echo out:$line; echo err:$line >&2",
	})
	resp, err := http.Post(baseURL+"/commands", "application/json", bytes.NewReader(streamReqBody))
	if err != nil {
		t.Fatalf("POST /commands stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d", resp.StatusCode)
	}
	dec := json.NewDecoder(resp.Body)
	var firstEv agentproto.CommandEvent
	if err := dec.Decode(&firstEv); err != nil || firstEv.Type != agentproto.EventStart || firstEv.PID <= 0 {
		t.Fatalf("start event = %+v err=%v", firstEv, err)
	}

	stdinBody, _ := json.Marshal(agentproto.StdinRequest{Data: "hello\n", EOF: true})
	stdinResp, err := http.Post(baseURL+"/commands/"+strconv.Itoa(firstEv.PID)+"/stdin", "application/json", bytes.NewReader(stdinBody))
	if err != nil {
		t.Fatalf("POST stdin: %v", err)
	}
	stdinResp.Body.Close()
	if stdinResp.StatusCode != http.StatusNoContent {
		t.Fatalf("stdin status = %d", stdinResp.StatusCode)
	}

	var gotOut, gotErr strings.Builder
	var exitCode *int
	for {
		var ev agentproto.CommandEvent
		err := dec.Decode(&ev)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode event: %v", err)
		}
		switch ev.Type {
		case agentproto.EventStdout:
			gotOut.WriteString(ev.Data)
		case agentproto.EventStderr:
			gotErr.WriteString(ev.Data)
		case agentproto.EventExit:
			exitCode = ev.ExitCode
		}
	}
	if strings.TrimSpace(gotOut.String()) != "out:hello" || strings.TrimSpace(gotErr.String()) != "err:hello" || exitCode == nil || *exitCode != 0 {
		t.Fatalf("stream output out=%q err=%q exit=%v", gotOut.String(), gotErr.String(), exitCode)
	}

	bgBody, _ := json.Marshal(agentproto.CommandRequest{
		Cmd:        "echo bg-ready; sleep 30",
		Background: true,
	})
	bgResp, err := http.Post(baseURL+"/commands", "application/json", bytes.NewReader(bgBody))
	if err != nil {
		t.Fatalf("POST /commands bg: %v", err)
	}
	var bgProc agentproto.ProcessInfo
	if err := json.NewDecoder(bgResp.Body).Decode(&bgProc); err != nil {
		t.Fatalf("decode bg proc: %v", err)
	}
	bgResp.Body.Close()
	if bgResp.StatusCode != http.StatusCreated || bgProc.PID <= 0 || !bgProc.Running {
		t.Fatalf("bgProc = %+v status=%d", bgProc, bgResp.StatusCode)
	}

	listResp, err := http.Get(baseURL + "/commands")
	if err != nil {
		t.Fatalf("GET /commands: %v", err)
	}
	var procs []agentproto.ProcessInfo
	if err := json.NewDecoder(listResp.Body).Decode(&procs); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	listResp.Body.Close()
	foundBG := false
	for _, p := range procs {
		if p.PID == bgProc.PID && p.Running {
			foundBG = true
		}
	}
	if !foundBG {
		t.Fatalf("bg pid %d not listed in %+v", bgProc.PID, procs)
	}

	attachResp, err := http.Post(baseURL+"/commands/"+strconv.Itoa(bgProc.PID)+"/attach", "application/json", nil)
	if err != nil {
		t.Fatalf("POST attach: %v", err)
	}
	defer attachResp.Body.Close()
	attachDec := json.NewDecoder(attachResp.Body)
	seenReady := false
	for !seenReady {
		var ev agentproto.CommandEvent
		if err := attachDec.Decode(&ev); err != nil {
			t.Fatalf("attach decode before kill: %v", err)
		}
		if ev.Type == agentproto.EventStdout && strings.Contains(ev.Data, "bg-ready") {
			seenReady = true
		}
	}

	killBody, _ := json.Marshal(agentproto.KillRequest{Signal: "SIGKILL"})
	killResp, err := http.Post(baseURL+"/commands/"+strconv.Itoa(bgProc.PID)+"/kill", "application/json", bytes.NewReader(killBody))
	if err != nil {
		t.Fatalf("POST kill: %v", err)
	}
	killResp.Body.Close()
	if killResp.StatusCode != http.StatusNoContent {
		t.Fatalf("kill status = %d", killResp.StatusCode)
	}

	var bgExit *int
	for {
		var ev agentproto.CommandEvent
		err := attachDec.Decode(&ev)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("attach decode after kill: %v", err)
		}
		if ev.Type == agentproto.EventExit {
			bgExit = ev.ExitCode
		}
	}
	if bgExit == nil || *bgExit != 137 {
		t.Fatalf("expected bg exit 137, got %v", bgExit)
	}

	ptyBody, _ := json.Marshal(agentproto.PTYRequest{
		Args: []string{"/bin/sh"},
		Cols: 80,
		Rows: 24,
	})
	ptyResp, err := http.Post(baseURL+"/pty", "application/json", bytes.NewReader(ptyBody))
	if err != nil {
		t.Fatalf("POST /pty: %v", err)
	}
	var ptyProc agentproto.ProcessInfo
	if err := json.NewDecoder(ptyResp.Body).Decode(&ptyProc); err != nil {
		t.Fatalf("decode pty: %v", err)
	}
	ptyResp.Body.Close()
	if ptyResp.StatusCode != http.StatusCreated || ptyProc.PID <= 0 || !ptyProc.Running {
		t.Fatalf("ptyProc = %+v status=%d", ptyProc, ptyResp.StatusCode)
	}

	resizeBody, _ := json.Marshal(agentproto.PTYResizeRequest{Cols: 120, Rows: 40})
	resizeResp, err := http.Post(baseURL+"/pty/"+strconv.Itoa(ptyProc.PID)+"/resize", "application/json", bytes.NewReader(resizeBody))
	if err != nil {
		t.Fatalf("POST resize: %v", err)
	}
	resizeResp.Body.Close()
	if resizeResp.StatusCode != http.StatusNoContent {
		t.Fatalf("resize status = %d", resizeResp.StatusCode)
	}

	rawConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial pty stream: %v", err)
	}
	defer rawConn.Close()
	_ = rawConn.SetDeadline(time.Now().Add(5 * time.Second))
	streamPath := "/pty/" + strconv.Itoa(ptyProc.PID) + "/stream"
	req, _ := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+streamPath, nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "bowl-pty")
	if err := req.Write(rawConn); err != nil {
		t.Fatalf("write upgrade req: %v", err)
	}
	br := bufio.NewReader(rawConn)
	upResp, err := http.ReadResponse(br, req)
	if err != nil || upResp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade resp = %+v err=%v", upResp, err)
	}
	if _, err := io.WriteString(rawConn, "stty size; exit\n"); err != nil {
		t.Fatalf("write pty input: %v", err)
	}
	ptyOut, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("read pty output: %v", err)
	}
	if !strings.Contains(string(ptyOut), "40 120") {
		t.Fatalf("expected resized tty '40 120' in output, got %q", string(ptyOut))
	}
}
