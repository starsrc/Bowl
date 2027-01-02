package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"golang.org/x/sys/unix"
)

const (
	maxProcBufferBytes = 1 << 20
	maxPTYBufferBytes  = 256 << 10
	defaultPTYCols     = 80
	defaultPTYRows     = 24
	ioChunkBytes       = 32 << 10
)

type managedProc struct {
	pid      int
	cmd      string
	stdinW   *os.File
	stdinMu  sync.Mutex
	mu       sync.Mutex
	buf      []agentproto.CommandEvent
	baseSeq  int
	bufBytes int
	notify   chan struct{}
	done     bool
	exitCode int
}

func (p *managedProc) info() agentproto.ProcessInfo {
	p.mu.Lock()
	defer p.mu.Unlock()
	info := agentproto.ProcessInfo{
		PID:     p.pid,
		Cmd:     p.cmd,
		Running: !p.done,
	}
	if p.done {
		code := p.exitCode
		info.ExitCode = &code
	}
	return info
}

func (p *managedProc) appendEvent(ev agentproto.CommandEvent) {
	p.mu.Lock()
	p.buf = append(p.buf, ev)
	p.bufBytes += len(ev.Data)
	dropped := 0
	for p.bufBytes > maxProcBufferBytes && len(p.buf)-dropped > 1 {
		p.bufBytes -= len(p.buf[dropped].Data)
		dropped++
	}
	if dropped > 0 {
		n := copy(p.buf, p.buf[dropped:])
		clear(p.buf[n:])
		p.buf = p.buf[:n]
		p.baseSeq += dropped
	}
	close(p.notify)
	p.notify = make(chan struct{})
	p.mu.Unlock()
}

func (p *managedProc) finish(exitCode int) {
	p.stdinMu.Lock()
	if p.stdinW != nil {
		_ = p.stdinW.Close()
		p.stdinW = nil
	}
	p.stdinMu.Unlock()

	p.mu.Lock()
	p.done = true
	p.exitCode = exitCode
	close(p.notify)
	p.mu.Unlock()
}

func (p *managedProc) writeStdin(data string, eof bool) error {
	p.stdinMu.Lock()
	defer p.stdinMu.Unlock()
	if p.stdinW == nil {
		return errors.New("stdin closed")
	}
	if data != "" {
		if _, err := io.WriteString(p.stdinW, data); err != nil {
			return err
		}
	}
	if eof {
		err := p.stdinW.Close()
		p.stdinW = nil
		return err
	}
	return nil
}

func (p *managedProc) streamNDJSON(ctx context.Context, w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	enc := json.NewEncoder(w)
	writeEvent := func(ev agentproto.CommandEvent) bool {
		if err := enc.Encode(ev); err != nil {
			return false
		}
		_ = rc.Flush()
		return true
	}

	if !writeEvent(agentproto.CommandEvent{Type: agentproto.EventStart, PID: p.pid}) {
		return
	}

	next := 0
	for {
		p.mu.Lock()
		if next < p.baseSeq {
			next = p.baseSeq
		}
		startIdx := next - p.baseSeq
		batch := make([]agentproto.CommandEvent, len(p.buf)-startIdx)
		copy(batch, p.buf[startIdx:])
		next += len(batch)
		done, code, ch := p.done, p.exitCode, p.notify
		p.mu.Unlock()

		for _, ev := range batch {
			if !writeEvent(ev) {
				return
			}
		}
		if done {
			writeEvent(agentproto.CommandEvent{
				Type:     agentproto.EventExit,
				PID:      p.pid,
				ExitCode: &code,
			})
			return
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

type ptySession struct {
	pid      int
	cmd      string
	ptmx     *os.File
	mu       sync.Mutex
	buf      []byte
	baseOff  int64
	notify   chan struct{}
	done     bool
	exitCode int
}

func (s *ptySession) info() agentproto.ProcessInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	info := agentproto.ProcessInfo{
		PID:     s.pid,
		Cmd:     s.cmd,
		Running: !s.done,
	}
	if s.done {
		code := s.exitCode
		info.ExitCode = &code
	}
	return info
}

func (s *ptySession) appendBytes(chunk []byte) {
	s.mu.Lock()
	s.buf = append(s.buf, chunk...)
	if excess := len(s.buf) - maxPTYBufferBytes; excess > 0 {
		n := copy(s.buf, s.buf[excess:])
		s.buf = s.buf[:n]
		s.baseOff += int64(excess)
	}
	close(s.notify)
	s.notify = make(chan struct{})
	s.mu.Unlock()
}

func (s *ptySession) finish(exitCode int) {
	s.mu.Lock()
	s.done = true
	s.exitCode = exitCode
	ptmx := s.ptmx
	s.ptmx = nil
	close(s.notify)
	s.mu.Unlock()
	if ptmx != nil {
		_ = ptmx.Close()
	}
}

func (s *ptySession) writeInput(p []byte) (int, error) {
	s.mu.Lock()
	ptmx := s.ptmx
	s.mu.Unlock()
	if ptmx == nil {
		return 0, io.ErrClosedPipe
	}
	return ptmx.Write(p)
}

func (s *ptySession) resize(cols, rows uint16) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ptmx == nil {
		return errors.New("pty closed")
	}
	return unix.IoctlSetWinsize(int(s.ptmx.Fd()), unix.TIOCSWINSZ, &unix.Winsize{
		Row: rows,
		Col: cols,
	})
}

func parsePID(r *http.Request) (int, bool) {
	pid, err := strconv.Atoi(r.PathValue("pid"))
	return pid, err == nil && pid > 0
}

func (a *agent) startProcess(cmd *exec.Cmd) (chan unix.WaitStatus, error) {
	if a.reaper == nil {
		return nil, cmd.Start()
	}
	a.reaper.mu.Lock()
	defer a.reaper.mu.Unlock()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	waitCh := make(chan unix.WaitStatus, 1)
	a.reaper.waiters[cmd.Process.Pid] = waitCh
	return waitCh, nil
}

func waitProcess(cmd *exec.Cmd, waitCh chan unix.WaitStatus) (int, error) {
	if waitCh != nil {
		ws := <-waitCh
		_ = cmd.Process.Release()
		if ws.Signaled() {
			return 128 + int(ws.Signal()), nil
		}
		return ws.ExitStatus(), nil
	}
	waitErr := cmd.Wait()
	if waitErr == nil {
		return 0, nil
	}
	exitErr, ok := errors.AsType[*exec.ExitError](waitErr)
	if !ok {
		return -1, waitErr
	}
	ws := exitErr.Sys().(syscall.WaitStatus)
	if ws.Signaled() {
		return 128 + int(ws.Signal()), nil
	}
	return ws.ExitStatus(), nil
}

func (a *agent) handleCommands(w http.ResponseWriter, r *http.Request) {
	var req agentproto.CommandRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd, displayCmd, status, err := a.buildCmd(req.Cmd, req.Args, req.Env, req.Cwd, req.User, false)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}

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
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = inR.Close()
		_ = inW.Close()
		_ = outR.Close()
		_ = outW.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = errW

	waitCh, err := a.startProcess(cmd)
	_ = inR.Close()
	_ = outW.Close()
	_ = errW.Close()
	if err != nil {
		_ = inW.Close()
		_ = outR.Close()
		_ = errR.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	pid := cmd.Process.Pid
	proc := &managedProc{
		pid:    pid,
		cmd:    displayCmd,
		stdinW: inW,
		notify: make(chan struct{}),
	}

	a.procMu.Lock()
	a.procs[pid] = proc
	a.procMu.Unlock()

	var timer *time.Timer
	if req.TimeoutSec > 0 {
		timer = time.AfterFunc(time.Duration(req.TimeoutSec)*time.Second, func() {
			_ = unix.Kill(-pid, unix.SIGKILL)
		})
	}

	var ioWG sync.WaitGroup
	pump := func(src *os.File, evType string) {
		defer ioWG.Done()
		defer src.Close()
		buf := make([]byte, ioChunkBytes)
		for {
			n, rerr := src.Read(buf)
			if n > 0 {
				proc.appendEvent(agentproto.CommandEvent{
					Type: evType,
					Data: string(buf[:n]),
				})
			}
			if rerr != nil {
				return
			}
		}
	}
	ioWG.Add(2)
	go pump(outR, agentproto.EventStdout)
	go pump(errR, agentproto.EventStderr)

	go func() {
		exitCode, _ := waitProcess(cmd, waitCh)
		if timer != nil {
			timer.Stop()
		}
		ioWG.Wait()
		proc.finish(exitCode)
	}()

	if req.Background {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(proc.info())
		return
	}
	proc.streamNDJSON(r.Context(), w)
}

func (a *agent) handleListCommands(w http.ResponseWriter, _ *http.Request) {
	a.procMu.Lock()
	out := make([]agentproto.ProcessInfo, 0, len(a.procs)+len(a.ptys))
	for _, p := range a.procs {
		out = append(out, p.info())
	}
	for _, s := range a.ptys {
		out = append(out, s.info())
	}
	a.procMu.Unlock()

	slices.SortFunc(out, func(x, y agentproto.ProcessInfo) int {
		return cmp.Compare(x.PID, y.PID)
	})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (a *agent) handleAttachCommand(w http.ResponseWriter, r *http.Request) {
	pid, ok := parsePID(r)
	if !ok {
		http.Error(w, "invalid pid", http.StatusBadRequest)
		return
	}
	a.procMu.Lock()
	proc := a.procs[pid]
	a.procMu.Unlock()
	if proc == nil {
		http.Error(w, "process not found", http.StatusNotFound)
		return
	}
	proc.streamNDJSON(r.Context(), w)
}

func (a *agent) handleCommandStdin(w http.ResponseWriter, r *http.Request) {
	pid, ok := parsePID(r)
	if !ok {
		http.Error(w, "invalid pid", http.StatusBadRequest)
		return
	}
	var req agentproto.StdinRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	a.procMu.Lock()
	proc := a.procs[pid]
	a.procMu.Unlock()
	if proc == nil {
		http.Error(w, "process not found", http.StatusNotFound)
		return
	}
	if err := proc.writeStdin(req.Data, req.EOF); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *agent) handleKillCommand(w http.ResponseWriter, r *http.Request) {
	pid, ok := parsePID(r)
	if !ok {
		http.Error(w, "invalid pid", http.StatusBadRequest)
		return
	}
	var req agentproto.KillRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var sig syscall.Signal
	switch s := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(req.Signal)), "SIG"); s {
	case "", "KILL":
		sig = unix.SIGKILL
	case "TERM":
		sig = unix.SIGTERM
	case "INT":
		sig = unix.SIGINT
	case "HUP":
		sig = unix.SIGHUP
	case "USR1":
		sig = unix.SIGUSR1
	case "USR2":
		sig = unix.SIGUSR2
	default:
		n, err := strconv.Atoi(s)
		if err != nil || n <= 0 || n > 64 {
			http.Error(w, "invalid signal: "+req.Signal, http.StatusBadRequest)
			return
		}
		sig = syscall.Signal(n)
	}

	a.procMu.Lock()
	proc := a.procs[pid]
	sess := a.ptys[pid]
	a.procMu.Unlock()
	if proc == nil && sess == nil {
		http.Error(w, "process not found", http.StatusNotFound)
		return
	}
	running := (proc != nil && proc.info().Running) || (sess != nil && sess.info().Running)
	if !running {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := unix.Kill(-pid, sig); err != nil && !errors.Is(err, unix.ESRCH) {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *agent) handleCreatePTY(w http.ResponseWriter, r *http.Request) {
	var req agentproto.PTYRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cols, rows := req.Cols, req.Rows
	if cols == 0 {
		cols = defaultPTYCols
	}
	if rows == 0 {
		rows = defaultPTYRows
	}
	cmd, displayCmd, status, err := a.buildCmd(req.Cmd, req.Args, req.Env, req.Cwd, req.User, true)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	ptmx, tty, err := openPTY(cols, rows)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	cmd.Stdin = tty
	cmd.Stdout = tty
	cmd.Stderr = tty

	waitCh, err := a.startProcess(cmd)
	_ = tty.Close()
	if err != nil {
		_ = ptmx.Close()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	pid := cmd.Process.Pid
	sess := &ptySession{
		pid:    pid,
		cmd:    displayCmd,
		ptmx:   ptmx,
		notify: make(chan struct{}),
	}
	a.procMu.Lock()
	a.ptys[pid] = sess
	a.procMu.Unlock()

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, ioChunkBytes)
		for {
			n, rerr := ptmx.Read(buf)
			if n > 0 {
				sess.appendBytes(buf[:n])
			}
			if rerr != nil {
				return
			}
		}
	}()

	go func() {
		exitCode, _ := waitProcess(cmd, waitCh)
		<-readDone
		sess.finish(exitCode)
	}()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(sess.info())
}

func (a *agent) handlePTYStream(w http.ResponseWriter, r *http.Request) {
	pid, ok := parsePID(r)
	if !ok {
		http.Error(w, "invalid pid", http.StatusBadRequest)
		return
	}
	a.procMu.Lock()
	sess := a.ptys[pid]
	a.procMu.Unlock()
	if sess == nil {
		http.Error(w, "pty not found", http.StatusNotFound)
		return
	}

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer conn.Close()

	if _, err := io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: bowl-pty\r\n\r\n"); err != nil {
		return
	}

	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		buf := make([]byte, ioChunkBytes)
		for {
			n, rerr := rw.Reader.Read(buf)
			if n > 0 {
				if _, werr := sess.writeInput(buf[:n]); werr != nil {
					return
				}
			}
			if rerr != nil {
				return
			}
		}
	}()

	var off int64
	for {
		sess.mu.Lock()
		if off < sess.baseOff {
			off = sess.baseOff
		}
		startIdx := int(off - sess.baseOff)
		var chunk []byte
		if startIdx < len(sess.buf) {
			chunk = make([]byte, len(sess.buf)-startIdx)
			copy(chunk, sess.buf[startIdx:])
			off += int64(len(chunk))
		}
		done, ch := sess.done, sess.notify
		sess.mu.Unlock()

		if len(chunk) > 0 {
			if _, err := conn.Write(chunk); err != nil {
				return
			}
		}
		if done {
			return
		}
		select {
		case <-ch:
		case <-clientDone:
			return
		}
	}
}

func (a *agent) handleResizePTY(w http.ResponseWriter, r *http.Request) {
	pid, ok := parsePID(r)
	if !ok {
		http.Error(w, "invalid pid", http.StatusBadRequest)
		return
	}
	var req agentproto.PTYResizeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Cols == 0 || req.Rows == 0 {
		http.Error(w, "cols and rows must be positive", http.StatusBadRequest)
		return
	}
	a.procMu.Lock()
	sess := a.ptys[pid]
	a.procMu.Unlock()
	if sess == nil {
		http.Error(w, "pty not found", http.StatusNotFound)
		return
	}
	if err := sess.resize(req.Cols, req.Rows); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
