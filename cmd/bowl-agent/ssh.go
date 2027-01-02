package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pkg/sftp"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"golang.org/x/sys/unix"
)

type userIdentity struct {
	set   bool
	uid   uint32
	gid   uint32
	name  string
	home  string
	shell string
}

func (a *agent) resolveUser(userSpec string) (userIdentity, int, error) {
	if userSpec == "" {
		return userIdentity{}, 0, nil
	}
	userPart, groupPart, _ := strings.Cut(userSpec, ":")
	ident := userIdentity{set: true}
	if u, err := strconv.ParseUint(userPart, 10, 32); err == nil {
		ident.uid = uint32(u)
		ident.gid = ident.uid
	} else {
		raw, err := os.ReadFile(filepath.Join(a.buildRoot, "/etc/passwd"))
		if err != nil {
			return userIdentity{}, http.StatusInternalServerError, err
		}
		found := false
		for line := range strings.SplitSeq(string(raw), "\n") {
			parts := strings.Split(line, ":")
			if len(parts) < 4 || parts[0] != userPart {
				continue
			}
			u, err := strconv.ParseUint(parts[2], 10, 32)
			if err != nil {
				return userIdentity{}, http.StatusInternalServerError, err
			}
			g, err := strconv.ParseUint(parts[3], 10, 32)
			if err != nil {
				return userIdentity{}, http.StatusInternalServerError, err
			}
			ident.uid = uint32(u)
			ident.gid = uint32(g)
			ident.name = parts[0]
			if len(parts) >= 6 {
				ident.home = parts[5]
			}
			if len(parts) >= 7 {
				ident.shell = strings.TrimSpace(parts[6])
			}
			found = true
			break
		}
		if !found {
			return userIdentity{}, http.StatusBadRequest, errors.New("unknown user: " + userPart)
		}
	}
	if groupPart != "" {
		g, err := strconv.ParseUint(groupPart, 10, 32)
		if err != nil {
			return userIdentity{}, http.StatusBadRequest, errors.New("invalid gid: " + groupPart)
		}
		ident.gid = uint32(g)
	}
	return ident, 0, nil
}

type hijackedConn struct {
	net.Conn
	br *bufio.Reader
}

func (c *hijackedConn) Read(p []byte) (int, error) {
	return c.br.Read(p)
}

func (c *hijackedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func hijackStream(w http.ResponseWriter) (net.Conn, error) {
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, err
	}
	if _, err := rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + agentproto.StreamUpgradeProtocol + "\r\n\r\n"); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if rw.Reader.Buffered() > 0 {
		return &hijackedConn{Conn: conn, br: rw.Reader}, nil
	}
	return conn, nil
}

func (a *agent) handleSSHSession(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), agentproto.StreamUpgradeProtocol) {
		http.Error(w, "missing stream upgrade header", http.StatusBadRequest)
		return
	}
	var req agentproto.SessionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	defEnv := a.defaultEnv
	defWorkdir := a.defaultWorkdir
	defUser := a.defaultUser
	a.mu.Unlock()

	userSpec := req.User
	if userSpec == "" {
		userSpec = defUser
	}
	ident, status, err := a.resolveUser(userSpec)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}

	var cmd *exec.Cmd
	if req.Cmd != "" {
		cmd = exec.Command("/bin/sh", "-c", req.Cmd)
	} else {
		shell := ident.shell
		if shell == "" {
			shell = "/bin/sh"
		}
		cmd = exec.Command(shell)
	}

	merged := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			merged[k] = v
		}
	}
	maps.Copy(merged, defEnv)
	if ident.home != "" {
		merged["HOME"] = ident.home
	}
	if ident.name != "" {
		merged["USER"] = ident.name
	}
	if ident.shell != "" {
		merged["SHELL"] = ident.shell
	}
	maps.Copy(merged, req.Env)
	if req.PTY != nil && req.PTY.Term != "" {
		merged["TERM"] = req.PTY.Term
	}
	cmd.Env = make([]string, 0, len(merged))
	for k, v := range merged {
		cmd.Env = append(cmd.Env, k+"="+v)
	}

	cmd.Dir = defWorkdir
	if cmd.Dir == "" {
		cmd.Dir = ident.home
	}

	var (
		ptmx *os.File
		pts  *os.File
		inR  *os.File
		inW  *os.File
		outR *os.File
		outW *os.File
		errR *os.File
		errW *os.File
		attr = &syscall.SysProcAttr{}
	)
	closeFiles := func(files ...*os.File) {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}
	if req.PTY != nil {
		cols, rows := uint16(req.PTY.Cols), uint16(req.PTY.Rows)
		if cols == 0 {
			cols = 80
		}
		if rows == 0 {
			rows = 24
		}
		ptmx, pts, err = openPTY(cols, rows)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		attr.Setsid = true
		attr.Setctty = true
		attr.Ctty = 0
		cmd.Stdin = pts
		cmd.Stdout = pts
		cmd.Stderr = pts
	} else {
		inR, inW, err = os.Pipe()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		outR, outW, err = os.Pipe()
		if err != nil {
			closeFiles(inR, inW)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		errR, errW, err = os.Pipe()
		if err != nil {
			closeFiles(inR, inW, outR, outW)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		attr.Setpgid = true
		cmd.Stdin = inR
		cmd.Stdout = outW
		cmd.Stderr = errW
	}
	if ident.set {
		attr.Credential = &syscall.Credential{Uid: ident.uid, Gid: ident.gid}
	}
	applyCgroupFD(attr, a.workloadCgroupFD)
	cmd.SysProcAttr = attr

	waitCh, err := a.startProcess(cmd)
	closeFiles(pts, inR, outW, errW)
	if err != nil {
		closeFiles(ptmx, inW, outR, errR)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	pid := cmd.Process.Pid
	stream, err := hijackStream(w)
	if err != nil {
		_ = unix.Kill(-pid, unix.SIGKILL)
		_, _ = waitProcess(cmd, waitCh)
		closeFiles(ptmx, inW, outR, errR)
		return
	}

	var writeMu sync.Mutex
	writeFrame := func(frameType byte, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return agentproto.WriteFrame(stream, frameType, payload)
	}

	var outWG sync.WaitGroup
	pump := func(r io.Reader, frameType byte, closeAfter *os.File) {
		outWG.Go(func() {
			if closeAfter != nil {
				defer closeAfter.Close()
			}
			buf := make([]byte, 32*1024)
			for {
				n, rerr := r.Read(buf)
				if n > 0 {
					if writeFrame(frameType, buf[:n]) != nil {
						return
					}
				}
				if rerr != nil {
					return
				}
			}
		})
	}
	if ptmx != nil {
		pump(ptmx, agentproto.FrameStdout, nil)
	} else {
		pump(outR, agentproto.FrameStdout, outR)
		pump(errR, agentproto.FrameStderr, errR)
	}

	var exited atomic.Bool
	inDone := make(chan struct{})
	go func() {
		defer close(inDone)
		for {
			frameType, payload, rerr := agentproto.ReadFrame(stream)
			if rerr != nil {
				if !exited.Load() {
					if ptmx != nil {
						_ = unix.Kill(-pid, unix.SIGHUP)
					} else {
						_ = inW.Close()
						_ = unix.Kill(-pid, unix.SIGTERM)
					}
				}
				return
			}
			switch frameType {
			case agentproto.FrameStdin:
				if ptmx != nil {
					_, _ = ptmx.Write(payload)
				} else {
					_, _ = inW.Write(payload)
				}
			case agentproto.FrameStdinEOF:
				if inW != nil {
					_ = inW.Close()
				}
			case agentproto.FrameResize:
				if ptmx != nil {
					if cols, rows, derr := agentproto.DecodeResize(payload); derr == nil {
						_ = unix.IoctlSetWinsize(int(ptmx.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Col: uint16(cols), Row: uint16(rows)})
					}
				}
			}
		}
	}()

	exitCode, waitErr := waitProcess(cmd, waitCh)
	exited.Store(true)
	if waitErr != nil {
		exitCode = 1
	}
	outWG.Wait()
	closeFiles(ptmx, inW)
	_ = writeFrame(agentproto.FrameExit, agentproto.EncodeExit(uint32(exitCode)))
	_ = stream.Close()
	<-inDone
}

func (a *agent) handleSSHSFTP(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), agentproto.StreamUpgradeProtocol) {
		http.Error(w, "missing stream upgrade header", http.StatusBadRequest)
		return
	}
	var req agentproto.SFTPRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	defWorkdir := a.defaultWorkdir
	defUser := a.defaultUser
	a.mu.Unlock()

	userSpec := req.User
	if userSpec == "" {
		userSpec = defUser
	}
	ident, status, err := a.resolveUser(userSpec)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}

	workdir := defWorkdir
	if workdir == "" {
		workdir = ident.home
	}

	if ident.set {
		exe, err := os.Executable()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		cmd := exec.Command(exe, "--sftp-server")
		cmd.Dir = workdir
		attr := &syscall.SysProcAttr{
			Setpgid:    true,
			Credential: &syscall.Credential{Uid: ident.uid, Gid: ident.gid},
		}
		applyCgroupFD(attr, a.workloadCgroupFD)
		cmd.SysProcAttr = attr

		inR, inW, err := os.Pipe()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		outR, outW, err := os.Pipe()
		if err != nil {
			_ = inR.Close()
			_ = inW.Close()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		cmd.Stdin = inR
		cmd.Stdout = outW
		waitCh, err := a.startProcess(cmd)
		_ = inR.Close()
		_ = outW.Close()
		if err != nil {
			_ = inW.Close()
			_ = outR.Close()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		stream, err := hijackStream(w)
		if err != nil {
			_ = unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
			_, _ = waitProcess(cmd, waitCh)
			_ = inW.Close()
			_ = outR.Close()
			return
		}
		var inWG, outWG sync.WaitGroup
		inWG.Go(func() {
			defer inW.Close()
			_, _ = io.Copy(inW, stream)
		})
		outWG.Go(func() {
			defer outR.Close()
			_, _ = io.Copy(stream, outR)
			if cw, ok := stream.(interface{ CloseWrite() error }); ok {
				_ = cw.CloseWrite()
			}
		})
		_, _ = waitProcess(cmd, waitCh)
		outWG.Wait()
		_ = stream.Close()
		inWG.Wait()
		return
	}

	stream, err := hijackStream(w)
	if err != nil {
		return
	}
	defer stream.Close()

	var opts []sftp.ServerOption
	if workdir != "" {
		opts = append(opts, sftp.WithServerWorkingDirectory(workdir))
	}
	srv, err := sftp.NewServer(stream, opts...)
	if err != nil {
		return
	}
	defer srv.Close()
	_ = srv.Serve()
}

func (a *agent) handleSSHDial(w http.ResponseWriter, r *http.Request) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), agentproto.StreamUpgradeProtocol) {
		http.Error(w, "missing stream upgrade header", http.StatusBadRequest)
		return
	}
	var req agentproto.DialRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Port == 0 {
		http.Error(w, "port must be positive", http.StatusBadRequest)
		return
	}

	target, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", req.Port), 5*time.Second)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	stream, err := hijackStream(w)
	if err != nil {
		_ = target.Close()
		return
	}
	defer stream.Close()
	defer target.Close()

	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = io.Copy(target, stream)
		if cw, ok := target.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	})
	wg.Go(func() {
		_, _ = io.Copy(stream, target)
		if cw, ok := stream.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	})
	wg.Wait()
}
