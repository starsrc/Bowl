package envd

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/user"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type ProcessConfig struct {
	Cmd  string            `json:"cmd"`
	Args []string          `json:"args,omitempty"`
	Envs map[string]string `json:"envs,omitempty"`
	Cwd  *string           `json:"cwd,omitempty"`
}

type PTY struct {
	Size *PTYSize `json:"size,omitempty"`
}

type PTYSize struct {
	Cols uint32 `json:"cols"`
	Rows uint32 `json:"rows"`
}

type ProcessSelector struct {
	PID uint32 `json:"pid,omitempty"`
	Tag string `json:"tag,omitempty"`
}

type ProcessInfo struct {
	Config ProcessConfig `json:"config"`
	PID    uint32        `json:"pid"`
	Tag    *string       `json:"tag,omitempty"`
}

type ProcessEvent struct {
	Start     *ProcessStartEvent `json:"start,omitempty"`
	Data      *ProcessDataEvent  `json:"data,omitempty"`
	End       *ProcessEndEvent   `json:"end,omitempty"`
	Keepalive *keepAliveEvent    `json:"keepalive,omitempty"`
}

type ProcessStartEvent struct {
	PID uint32 `json:"pid"`
}

type ProcessDataEvent struct {
	Stdout []byte `json:"stdout,omitempty"`
	Stderr []byte `json:"stderr,omitempty"`
	PTY    []byte `json:"pty,omitempty"`
}

type ProcessEndEvent struct {
	ExitCode int32   `json:"exitCode"`
	Exited   bool    `json:"exited"`
	Status   string  `json:"status"`
	Error    *string `json:"error,omitempty"`
}

type processEventEnvelope struct {
	Event ProcessEvent `json:"event"`
}

type listProcessesResponse struct {
	Processes []ProcessInfo `json:"processes"`
}

type startProcessRequest struct {
	Process ProcessConfig `json:"process"`
	PTY     *PTY          `json:"pty,omitempty"`
	Tag     *string       `json:"tag,omitempty"`
	Stdin   *bool         `json:"stdin,omitempty"`
}

type connectProcessRequest struct {
	Process ProcessSelector `json:"process"`
}

type updateProcessRequest struct {
	Process ProcessSelector `json:"process"`
	PTY     *PTY            `json:"pty,omitempty"`
}

type ProcessInput struct {
	Stdin []byte `json:"stdin,omitempty"`
	PTY   []byte `json:"pty,omitempty"`
}

type sendInputRequest struct {
	Process ProcessSelector `json:"process"`
	Input   ProcessInput    `json:"input"`
}

type streamInputRequest struct {
	Start     *streamInputStart `json:"start,omitempty"`
	Data      *streamInputData  `json:"data,omitempty"`
	Keepalive *keepAliveEvent   `json:"keepalive,omitempty"`
}

type streamInputStart struct {
	Process ProcessSelector `json:"process"`
}

type streamInputData struct {
	Input ProcessInput `json:"input"`
}

type sendSignalRequest struct {
	Process ProcessSelector `json:"process"`
	Signal  json.RawMessage `json:"signal"`
}

type closeStdinRequest struct {
	Process ProcessSelector `json:"process"`
}

type procSubscriber struct {
	mu     sync.Mutex
	queue  []ProcessEvent
	closed bool
	notify chan struct{}
}

func newProcSubscriber() *procSubscriber {
	return &procSubscriber{
		notify: make(chan struct{}, 1),
	}
}

func (s *procSubscriber) push(ev ProcessEvent) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.queue = append(s.queue, ev)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *procSubscriber) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *procSubscriber) drain() ([]ProcessEvent, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.queue
	s.queue = nil
	return items, s.closed
}

type managedProcess struct {
	pid    uint32
	tag    *string
	config ProcessConfig
	cmd    *exec.Cmd
	isPTY  bool

	inputMu     sync.Mutex
	stdinPipe   io.WriteCloser
	stdinClosed bool
	ptyMaster   *os.File

	subMu  sync.Mutex
	subs   map[*procSubscriber]struct{}
	ended  bool
	endEv  *ProcessEndEvent
}

func (p *managedProcess) subscribe() (*procSubscriber, *ProcessEndEvent) {
	sub := newProcSubscriber()
	p.subMu.Lock()
	defer p.subMu.Unlock()
	if p.ended {
		return nil, p.endEv
	}
	p.subs[sub] = struct{}{}
	return sub, nil
}

func (p *managedProcess) unsubscribe(sub *procSubscriber) {
	if sub == nil {
		return
	}
	p.subMu.Lock()
	delete(p.subs, sub)
	p.subMu.Unlock()
	sub.close()
}

func (p *managedProcess) broadcast(ev ProcessEvent) {
	p.subMu.Lock()
	for sub := range p.subs {
		sub.push(ev)
	}
	p.subMu.Unlock()
}

func (p *managedProcess) finish(endEv ProcessEndEvent) {
	p.subMu.Lock()
	p.ended = true
	evCopy := endEv
	p.endEv = &evCopy
	for sub := range p.subs {
		sub.push(ProcessEvent{End: &evCopy})
		sub.close()
	}
	p.subs = make(map[*procSubscriber]struct{})
	p.subMu.Unlock()
}

func (p *managedProcess) writeInput(input ProcessInput) error {
	p.inputMu.Lock()
	defer p.inputMu.Unlock()

	if p.isPTY {
		if p.ptyMaster == nil {
			return newConnectError(CodeFailedPrecondition, "pty is closed")
		}
		data := input.PTY
		if len(data) == 0 && len(input.Stdin) > 0 {
			data = input.Stdin
		}
		if len(data) == 0 {
			return nil
		}
		_, err := p.ptyMaster.Write(data)
		if err != nil {
			return newConnectError(CodeInternal, err.Error())
		}
		return nil
	}

	if p.stdinPipe == nil || p.stdinClosed {
		return newConnectError(CodeFailedPrecondition, "stdin is not enabled or already closed")
	}
	if len(input.Stdin) == 0 {
		return nil
	}
	if _, err := p.stdinPipe.Write(input.Stdin); err != nil {
		return newConnectError(CodeInternal, err.Error())
	}
	return nil
}

func (p *managedProcess) closeStdin() error {
	p.inputMu.Lock()
	defer p.inputMu.Unlock()

	if p.isPTY {
		return newConnectError(CodeInvalidArgument, "cannot close stdin on a pty process")
	}
	if p.stdinPipe == nil {
		return newConnectError(CodeFailedPrecondition, "stdin is not enabled")
	}
	if p.stdinClosed {
		return nil
	}
	p.stdinClosed = true
	if err := p.stdinPipe.Close(); err != nil {
		return newConnectError(CodeInternal, err.Error())
	}
	return nil
}

func (p *managedProcess) resize(cols, rows uint32) error {
	p.inputMu.Lock()
	defer p.inputMu.Unlock()
	if !p.isPTY || p.ptyMaster == nil {
		return newConnectError(CodeInvalidArgument, "process does not have a pty")
	}
	return resizePTY(p.ptyMaster, cols, rows)
}

func (p *managedProcess) signal(sig syscall.Signal) error {
	if p.cmd == nil || p.cmd.Process == nil {
		return newConnectError(CodeNotFound, "process not running")
	}
	if err := syscall.Kill(-int(p.pid), sig); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			if fallbackErr := p.cmd.Process.Signal(sig); fallbackErr != nil {
				if errors.Is(fallbackErr, os.ErrProcessDone) || errors.Is(fallbackErr, syscall.ESRCH) {
					return newConnectError(CodeNotFound, "process already exited")
				}
				return newConnectError(CodeInternal, fallbackErr.Error())
			}
			return nil
		}
		return newConnectError(CodeInternal, err.Error())
	}
	return nil
}

func (p *managedProcess) closeResources() {
	p.inputMu.Lock()
	if p.stdinPipe != nil && !p.stdinClosed {
		p.stdinClosed = true
		_ = p.stdinPipe.Close()
	}
	if p.ptyMaster != nil {
		_ = p.ptyMaster.Close()
		p.ptyMaster = nil
	}
	p.inputMu.Unlock()
}

type processManager struct {
	mu    sync.RWMutex
	byPID map[uint32]*managedProcess
	byTag map[string]*managedProcess
}

func newProcessManager() *processManager {
	return &processManager{
		byPID: make(map[uint32]*managedProcess),
		byTag: make(map[string]*managedProcess),
	}
}

func (m *processManager) register(p *managedProcess) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.tag != nil && *p.tag != "" {
		if _, exists := m.byTag[*p.tag]; exists {
			return newConnectError(CodeAlreadyExists, "process tag already in use: "+*p.tag)
		}
		m.byTag[*p.tag] = p
	}
	m.byPID[p.pid] = p
	return nil
}

func (m *processManager) unregister(p *managedProcess) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.byPID[p.pid]; ok && cur == p {
		delete(m.byPID, p.pid)
	}
	if p.tag != nil && *p.tag != "" {
		if cur, ok := m.byTag[*p.tag]; ok && cur == p {
			delete(m.byTag, *p.tag)
		}
	}
}

func (m *processManager) find(sel ProcessSelector) (*managedProcess, error) {
	if sel.PID == 0 && sel.Tag == "" {
		return nil, newConnectError(CodeInvalidArgument, "process pid or tag is required")
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if sel.PID != 0 {
		if p, ok := m.byPID[sel.PID]; ok {
			return p, nil
		}
		return nil, newConnectError(CodeNotFound, "process not found for pid "+strconv.FormatUint(uint64(sel.PID), 10))
	}
	if p, ok := m.byTag[sel.Tag]; ok {
		return p, nil
	}
	return nil, newConnectError(CodeNotFound, "process not found for tag "+sel.Tag)
}

func (m *processManager) list() []ProcessInfo {
	m.mu.RLock()
	out := make([]ProcessInfo, 0, len(m.byPID))
	for _, p := range m.byPID {
		out = append(out, ProcessInfo{
			Config: p.config,
			PID:    p.pid,
			Tag:    p.tag,
		})
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].PID < out[j].PID
	})
	return out
}

func (m *processManager) killAll() {
	m.mu.RLock()
	procs := make([]*managedProcess, 0, len(m.byPID))
	for _, p := range m.byPID {
		procs = append(procs, p)
	}
	m.mu.RUnlock()
	for _, p := range procs {
		_ = p.signal(syscall.SIGKILL)
	}
}

func (s *Server) Close() error {
	s.procs.killAll()
	return nil
}

func (s *Server) handleProcessList(w http.ResponseWriter, r *http.Request) {
	var req struct{}
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, listProcessesResponse{
		Processes: s.procs.list(),
	})
}

func (s *Server) handleProcessStart(w http.ResponseWriter, r *http.Request) {
	sw := newConnectStreamWriter(w)
	var req startProcessRequest
	if err := decodeConnectStreamRequest(r, &req); err != nil {
		_ = sw.End(err)
		return
	}
	if req.Process.Cmd == "" {
		_ = sw.End(newConnectError(CodeInvalidArgument, "process.cmd is required"))
		return
	}
	if req.Tag != nil && *req.Tag != "" {
		s.procs.mu.RLock()
		_, exists := s.procs.byTag[*req.Tag]
		s.procs.mu.RUnlock()
		if exists {
			_ = sw.End(newConnectError(CodeAlreadyExists, "process tag already in use: "+*req.Tag))
			return
		}
	}

	username := s.requestUser(r)
	cmd := exec.Command(req.Process.Cmd, req.Process.Args...)

	overrides := make(map[string]string, len(req.Process.Envs)+2)
	if username != "" {
		if u, err := user.Lookup(username); err == nil {
			overrides["USER"] = u.Username
			if u.HomeDir != "" {
				overrides["HOME"] = u.HomeDir
			}
		}
	}
	for k, v := range req.Process.Envs {
		overrides[k] = v
	}
	cmd.Env = s.mergedEnvSlice(overrides)

	if req.Process.Cwd != nil && *req.Process.Cwd != "" {
		cmd.Dir = s.resolvePath(*req.Process.Cwd, username)
	} else if s.defaultWorkDir != "" {
		cmd.Dir = s.defaultWorkDir
	}

	var (
		stdinPipe  io.WriteCloser
		stdoutPipe io.ReadCloser
		stderrPipe io.ReadCloser
		ptyMaster  *os.File
		ptySlave   *os.File
		err        error
	)

	isPTY := req.PTY != nil
	if isPTY {
		var cols, rows uint32
		if req.PTY.Size != nil {
			cols = req.PTY.Size.Cols
			rows = req.PTY.Size.Rows
		}
		ptyMaster, ptySlave, err = openPTY(cols, rows)
		if err != nil {
			_ = sw.End(err)
			return
		}
		cmd.Stdin = ptySlave
		cmd.Stdout = ptySlave
		cmd.Stderr = ptySlave
	} else {
		if req.Stdin != nil && *req.Stdin {
			stdinPipe, err = cmd.StdinPipe()
			if err != nil {
				_ = sw.End(newConnectError(CodeInternal, err.Error()))
				return
			}
		}
		stdoutPipe, err = cmd.StdoutPipe()
		if err != nil {
			if stdinPipe != nil {
				_ = stdinPipe.Close()
			}
			_ = sw.End(newConnectError(CodeInternal, err.Error()))
			return
		}
		stderrPipe, err = cmd.StderrPipe()
		if err != nil {
			if stdinPipe != nil {
				_ = stdinPipe.Close()
			}
			_ = stdoutPipe.Close()
			_ = sw.End(newConnectError(CodeInternal, err.Error()))
			return
		}
	}

	configureProcessAttrs(cmd, isPTY)
	if err := applyUserCredential(cmd, username); err != nil {
		if ptySlave != nil {
			_ = ptySlave.Close()
		}
		if ptyMaster != nil {
			_ = ptyMaster.Close()
		}
		_ = sw.End(err)
		return
	}

	if err := cmd.Start(); err != nil {
		if ptySlave != nil {
			_ = ptySlave.Close()
		}
		if ptyMaster != nil {
			_ = ptyMaster.Close()
		}
		if errors.Is(err, exec.ErrNotFound) || os.IsNotExist(err) {
			_ = sw.End(newConnectError(CodeNotFound, err.Error()))
			return
		}
		_ = sw.End(err)
		return
	}
	if ptySlave != nil {
		_ = ptySlave.Close()
	}

	proc := &managedProcess{
		pid:       uint32(cmd.Process.Pid),
		tag:       req.Tag,
		config:    req.Process,
		cmd:       cmd,
		isPTY:     isPTY,
		stdinPipe: stdinPipe,
		ptyMaster: ptyMaster,
		subs:      make(map[*procSubscriber]struct{}),
	}

	if err := s.procs.register(proc); err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = cmd.Wait()
		proc.closeResources()
		_ = sw.End(err)
		return
	}

	sub, _ := proc.subscribe()

	var readersWG sync.WaitGroup
	if isPTY {
		readersWG.Add(1)
		go func(f *os.File) {
			defer readersWG.Done()
			buf := make([]byte, 32*1024)
			for {
				n, readErr := f.Read(buf)
				if n > 0 {
					chunk := make([]byte, n)
					copy(chunk, buf[:n])
					proc.broadcast(ProcessEvent{
						Data: &ProcessDataEvent{PTY: chunk},
					})
				}
				if readErr != nil {
					return
				}
			}
		}(ptyMaster)
	} else {
		readersWG.Add(2)
		go func(rc io.ReadCloser) {
			defer readersWG.Done()
			readPipeLoop(rc, func(chunk []byte) {
				proc.broadcast(ProcessEvent{
					Data: &ProcessDataEvent{Stdout: chunk},
				})
			})
		}(stdoutPipe)
		go func(rc io.ReadCloser) {
			defer readersWG.Done()
			readPipeLoop(rc, func(chunk []byte) {
				proc.broadcast(ProcessEvent{
					Data: &ProcessDataEvent{Stderr: chunk},
				})
			})
		}(stderrPipe)
	}

	go func() {
		if !isPTY {
			readersWG.Wait()
		}
		waitErr := cmd.Wait()
		if isPTY {
			readersWG.Wait()
		}
		endEv := buildEndEvent(cmd, waitErr)
		proc.finish(endEv)
		s.procs.unregister(proc)
		proc.closeResources()
	}()

	s.streamProcessEvents(r, sw, proc, sub, nil)
}

func (s *Server) handleProcessConnect(w http.ResponseWriter, r *http.Request) {
	sw := newConnectStreamWriter(w)
	var req connectProcessRequest
	if err := decodeConnectStreamRequest(r, &req); err != nil {
		_ = sw.End(err)
		return
	}
	proc, err := s.procs.find(req.Process)
	if err != nil {
		_ = sw.End(err)
		return
	}
	sub, endedEv := proc.subscribe()
	s.streamProcessEvents(r, sw, proc, sub, endedEv)
}

func (s *Server) streamProcessEvents(r *http.Request, sw *connectStreamWriter, proc *managedProcess, sub *procSubscriber, endedEv *ProcessEndEvent) {
	if sub != nil {
		defer proc.unsubscribe(sub)
	}
	if err := sw.Send(processEventEnvelope{
		Event: ProcessEvent{
			Start: &ProcessStartEvent{PID: proc.pid},
		},
	}); err != nil {
		return
	}

	if sub == nil {
		if endedEv != nil {
			_ = sw.Send(processEventEnvelope{
				Event: ProcessEvent{End: endedEv},
			})
		}
		_ = sw.End(nil)
		return
	}

	ticker := time.NewTicker(s.parseKeepaliveInterval(r))
	defer ticker.Stop()

	ctx := r.Context()
	for {
		items, closed := sub.drain()
		for _, ev := range items {
			if err := sw.Send(processEventEnvelope{Event: ev}); err != nil {
				return
			}
		}
		if closed {
			_ = sw.End(nil)
			return
		}
		select {
		case <-sub.notify:
		case <-ticker.C:
			if err := sw.Send(processEventEnvelope{
				Event: ProcessEvent{Keepalive: &keepAliveEvent{}},
			}); err != nil {
				return
			}
		case <-ctx.Done():
			_ = sw.End(nil)
			return
		}
	}
}

func (s *Server) handleProcessUpdate(w http.ResponseWriter, r *http.Request) {
	var req updateProcessRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	proc, err := s.procs.find(req.Process)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if req.PTY != nil && req.PTY.Size != nil {
		if err := proc.resize(req.PTY.Size.Cols, req.PTY.Size.Rows); err != nil {
			writeConnectUnaryError(w, err)
			return
		}
	}
	writeConnectUnaryResponse(w, struct{}{})
}

func (s *Server) handleProcessSendInput(w http.ResponseWriter, r *http.Request) {
	var req sendInputRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	proc, err := s.procs.find(req.Process)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if err := proc.writeInput(req.Input); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, struct{}{})
}

func (s *Server) handleProcessStreamInput(w http.ResponseWriter, r *http.Request) {
	sw := newConnectStreamWriter(w)
	var proc *managedProcess
	encoding := r.Header.Get("Connect-Content-Encoding")

	for {
		flags, payload, err := readConnectFrame(r.Body, encoding)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = sw.End(err)
			return
		}
		if flags&connectFlagEndStream != 0 {
			break
		}
		if len(payload) == 0 {
			continue
		}
		var req streamInputRequest
		if err := json.Unmarshal(payload, &req); err != nil {
			_ = sw.End(newConnectError(CodeInvalidArgument, "invalid stream input json: "+err.Error()))
			return
		}
		switch {
		case req.Start != nil:
			found, findErr := s.procs.find(req.Start.Process)
			if findErr != nil {
				_ = sw.End(findErr)
				return
			}
			proc = found
		case req.Data != nil:
			if proc == nil {
				_ = sw.End(newConnectError(CodeInvalidArgument, "stream input requires start event before data"))
				return
			}
			if err := proc.writeInput(req.Data.Input); err != nil {
				_ = sw.End(err)
				return
			}
		case req.Keepalive != nil:
		}
	}

	if err := sw.Send(struct{}{}); err != nil {
		return
	}
	_ = sw.End(nil)
}

func (s *Server) handleProcessSendSignal(w http.ResponseWriter, r *http.Request) {
	var req sendSignalRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	sig, err := parseProcessSignal(req.Signal)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	proc, err := s.procs.find(req.Process)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if err := proc.signal(sig); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, struct{}{})
}

func (s *Server) handleProcessCloseStdin(w http.ResponseWriter, r *http.Request) {
	var req closeStdinRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	proc, err := s.procs.find(req.Process)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if err := proc.closeStdin(); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, struct{}{})
}

func parseProcessSignal(raw json.RawMessage) (syscall.Signal, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, newConnectError(CodeInvalidArgument, "signal is required")
	}
	var asStr string
	if err := json.Unmarshal(raw, &asStr); err == nil {
		switch strings.ToUpper(strings.TrimSpace(asStr)) {
		case "SIGNAL_SIGTERM", "SIGTERM", "15":
			return syscall.SIGTERM, nil
		case "SIGNAL_SIGKILL", "SIGKILL", "9":
			return syscall.SIGKILL, nil
		case "SIGNAL_SIGINT", "SIGINT", "2":
			return syscall.SIGINT, nil
		case "SIGNAL_SIGHUP", "SIGHUP", "1":
			return syscall.SIGHUP, nil
		default:
			return 0, newConnectError(CodeInvalidArgument, "unsupported signal: "+asStr)
		}
	}
	var asInt int
	if err := json.Unmarshal(raw, &asInt); err == nil {
		switch asInt {
		case 15:
			return syscall.SIGTERM, nil
		case 9:
			return syscall.SIGKILL, nil
		case 2:
			return syscall.SIGINT, nil
		case 1:
			return syscall.SIGHUP, nil
		default:
			return 0, newConnectError(CodeInvalidArgument, "unsupported signal number: "+strconv.Itoa(asInt))
		}
	}
	return 0, newConnectError(CodeInvalidArgument, "invalid signal value")
}

func readPipeLoop(rc io.ReadCloser, emit func([]byte)) {
	defer rc.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := rc.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			emit(chunk)
		}
		if err != nil {
			return
		}
	}
}

func buildEndEvent(cmd *exec.Cmd, waitErr error) ProcessEndEvent {
	if cmd.ProcessState != nil {
		ev := ProcessEndEvent{
			ExitCode: int32(cmd.ProcessState.ExitCode()),
			Exited:   cmd.ProcessState.Exited(),
			Status:   cmd.ProcessState.String(),
		}
		if waitErr != nil && !ev.Exited {
			msg := waitErr.Error()
			ev.Error = &msg
		}
		return ev
	}
	ev := ProcessEndEvent{
		ExitCode: -1,
		Exited:   false,
		Status:   "unknown",
	}
	if waitErr != nil {
		msg := waitErr.Error()
		ev.Status = msg
		ev.Error = &msg
	}
	return ev
}
