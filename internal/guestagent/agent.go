package guestagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/starsrc/bowl/internal/guestproto"
)

const (
	defaultShutdownTimeout   = 3 * time.Second
	maxAttachQueue           = 128
	dataLaneWaitTimeout      = 500 * time.Millisecond
	DefaultMaxPreviewStreams = 32
)

type ProcessStarter func(binPath string, argv []string, attr *os.ProcAttr, cgroupFD int) (int, error)

type AgentConfig struct {
	Bootstrap              BootstrapConfig
	SysOps                 SysOps
	Reaper                 *Reaper
	PTYBackend             PTYBackend
	WatcherBackend         WatcherBackend
	WorkspaceRunner        WorkspaceRunner
	ProcessStarter         ProcessStarter
	DefaultFreezeWatchdog  time.Duration
	OnFatalThaw            func(error)
	Stderr                 io.Writer
	DefaultScrollbackBytes int
	DefaultWatchQueue      int
	PreviewDialer          func(ctx context.Context, network, addr string) (net.Conn, error)
	MaxPreviewStreams      int
	DataMuxOptions         guestproto.DataMuxOptions
	ControlServerOptions   guestproto.ControlServerOptions
}

type streamSub struct {
	id     string
	stream *guestproto.Stream
	mu     sync.Mutex
	closed bool
	ch     chan []byte
	cancel context.CancelFunc
	done   chan struct{}
}

func newStreamSub(id string, stream *guestproto.Stream, initial []byte) *streamSub {
	ctx, cancel := context.WithCancel(context.Background())
	sub := &streamSub{
		id:     id,
		stream: stream,
		ch:     make(chan []byte, maxAttachQueue),
		cancel: cancel,
		done:   make(chan struct{}),
	}
	go func() {
		defer close(sub.done)
		defer func() { _ = stream.CloseWrite() }()
		if len(initial) > 0 {
			if _, err := stream.WriteContext(ctx, initial); err != nil {
				return
			}
		}
		for {
			select {
			case <-ctx.Done():
				return
			case chunk, ok := <-sub.ch:
				if !ok {
					return
				}
				if _, err := stream.WriteContext(ctx, chunk); err != nil {
					return
				}
			}
		}
	}()
	return sub
}

func (s *streamSub) send(chunk []byte) {
	if s == nil || len(chunk) == 0 {
		return
	}
	cp := make([]byte, len(chunk))
	copy(cp, chunk)
	s.mu.Lock()
	if !s.closed {
		select {
		case s.ch <- cp:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *streamSub) closeChannel() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	s.mu.Unlock()
}

func (s *streamSub) close() {
	if s == nil {
		return
	}
	s.cancel()
	s.closeChannel()
	<-s.done
}

func (s *streamSub) finishAsync() {
	if s == nil {
		return
	}
	s.closeChannel()
}

type managedProcess struct {
	id         string
	pid        int
	command    []string
	background bool
	isPTY      bool
	handle     *WaitHandle

	mu            sync.Mutex
	stdinW        *os.File
	stdoutRing    *RingBuffer
	stderrRing    *RingBuffer
	stdoutSub     *streamSub
	stderrSub     *streamSub
	stdoutClosed  bool
	stderrClosed  bool
	ptyPair       PTYPair
	ptyScrollback *RingBuffer
	ptyAttach     *ptyAttachSession
	ioDone        chan struct{}
}

type ptyAttachSession struct {
	id       string
	outSub   *streamSub
	inStream *guestproto.Stream
	cancel   context.CancelFunc
	inDone   chan struct{}
	once     sync.Once
}

func (s *ptyAttachSession) detach() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		s.cancel()
		if s.inStream != nil {
			_ = s.inStream.Close()
		}
		if s.outSub != nil {
			s.outSub.close()
		}
	})
	<-s.inDone
}

type managedWatch struct {
	id     string
	cancel context.CancelFunc
	done   chan struct{}
}

type Agent struct {
	cfg        AgentConfig
	startedAt  time.Time
	sysOps     SysOps
	reaper     *Reaper
	ownsReaper bool
	ptyBackend PTYBackend
	watcher    WatcherBackend
	workspace  *WorkspaceManager

	bootMu    sync.Mutex
	bootState *BootstrapState

	mu              sync.Mutex
	dataMux         *guestproto.DataMux
	dataReady       chan struct{}
	listeningData   bool
	procs           map[string]*managedProcess
	watches         map[string]*managedWatch
	previewTunnels  map[uint64]*managedPreviewTunnel
	previewInFlight int
	shuttingDn      bool
	shutdownTimeout time.Duration
	listenerStop    context.CancelFunc
	connStop        context.CancelFunc

	defaultFreezeWatchdog time.Duration
	freezeWorker          *freezeWorker
	freezeMu              sync.Mutex
	quiesced              bool
	cgroupFrozen          bool
	workspaceQuiesced     bool
	fsFrozen              bool
	pinnedOpenInos        []uint64
	freezeGen             uint64
	freezeTimer           *time.Timer

	nextProcSeq   atomic.Uint64
	nextStreamSeq atomic.Uint64
	nextWatchSeq  atomic.Uint64
	nextAttachSeq atomic.Uint64

	shutdownOnce sync.Once
	shutdownDone chan struct{}
	shutdownErr  error
}

func NewAgent(cfg AgentConfig) (*Agent, error) {
	if cfg.SysOps == nil {
		cfg.SysOps = DefaultSysOps()
	}
	ownsReaper := false
	reaper := cfg.Reaper
	if reaper == nil {
		reaper = NewReaper(ReaperOptions{})
		ownsReaper = true
	}
	ptyBackend := cfg.PTYBackend
	if ptyBackend == nil {
		ptyBackend = DefaultPTYBackend()
	}
	watcher := cfg.WatcherBackend
	if watcher == nil {
		watcher = DefaultWatcherBackend()
	}
	if cfg.Stderr == nil {
		cfg.Stderr = io.Discard
	}
	if cfg.DefaultScrollbackBytes <= 0 {
		cfg.DefaultScrollbackBytes = DefaultScrollbackBytes
	}
	if cfg.DefaultWatchQueue <= 0 {
		cfg.DefaultWatchQueue = DefaultWatchQueue
	}
	if cfg.MaxPreviewStreams <= 0 {
		cfg.MaxPreviewStreams = DefaultMaxPreviewStreams
	}
	freezeWatchdog := cfg.DefaultFreezeWatchdog
	if freezeWatchdog <= 0 {
		freezeWatchdog = defaultFreezeWatchdog
	}

	return &Agent{
		cfg:                   cfg,
		startedAt:             time.Now(),
		sysOps:                cfg.SysOps,
		reaper:                reaper,
		ownsReaper:            ownsReaper,
		ptyBackend:            ptyBackend,
		watcher:               watcher,
		workspace:             NewWorkspaceManager(cfg.WorkspaceRunner, cfg.Stderr),
		dataReady:             make(chan struct{}),
		procs:                 make(map[string]*managedProcess),
		watches:               make(map[string]*managedWatch),
		previewTunnels:        make(map[uint64]*managedPreviewTunnel),
		defaultFreezeWatchdog: freezeWatchdog,
		freezeWorker:          newFreezeWorker(cfg.SysOps),
		shutdownDone:          make(chan struct{}),
	}, nil
}

func (a *Agent) Bootstrap() error {
	a.bootMu.Lock()
	defer a.bootMu.Unlock()
	if a.bootState != nil {
		return nil
	}
	st, err := Bootstrap(a.cfg.Bootstrap, a.sysOps)
	if err != nil {
		return err
	}
	a.bootState = st
	return nil
}

func (a *Agent) LowerExt4FD() (int, bool) {
	a.bootMu.Lock()
	st := a.bootState
	a.bootMu.Unlock()
	return st.LowerExt4FD()
}

func (a *Agent) WorkloadCgroupFD() (int, bool) {
	a.bootMu.Lock()
	st := a.bootState
	a.bootMu.Unlock()
	return st.WorkloadCgroupFD()
}

func (a *Agent) WorkloadCgroupDir() string {
	a.bootMu.Lock()
	st := a.bootState
	a.bootMu.Unlock()
	return st.WorkloadCgroupDir()
}

func (a *Agent) ShutdownDone() <-chan struct{} {
	return a.shutdownDone
}

func (a *Agent) allocStreamID() uint64 {
	return a.nextStreamSeq.Add(1)
}

func isDataMuxAlive(mux *guestproto.DataMux) bool {
	if mux == nil {
		return false
	}
	select {
	case <-mux.Done():
		return false
	default:
		return true
	}
}

func (a *Agent) installDataMux(mux *guestproto.DataMux) *guestproto.DataMux {
	a.mu.Lock()
	old := a.dataMux
	a.dataMux = mux
	close(a.dataReady)
	a.dataReady = make(chan struct{})
	a.mu.Unlock()
	return old
}

func (a *Agent) currentDataMux(ctx context.Context) (*guestproto.DataMux, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var deadline <-chan time.Time
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		a.mu.Lock()
		mux := a.dataMux
		listening := a.listeningData
		waitCh := a.dataReady
		a.mu.Unlock()

		if isDataMuxAlive(mux) {
			return mux, nil
		}
		if !listening {
			return nil, ErrNoDataLane
		}
		if timer == nil {
			timer = time.NewTimer(dataLaneWaitTimeout)
			deadline = timer.C
		}
		select {
		case <-waitCh:
		case <-deadline:
			return nil, ErrNoDataLane
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (a *Agent) serveControlConn(ctx context.Context, controlConn net.Conn) error {
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	a.mu.Lock()
	a.connStop = cancel
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.connStop = nil
		a.mu.Unlock()
	}()

	ctrlOpts := a.cfg.ControlServerOptions
	prevAfter := ctrlOpts.OnAfterResponse
	ctrlOpts.OnAfterResponse = func(method string) {
		if prevAfter != nil {
			prevAfter(method)
		}
		if method == guestproto.MethodShutdown {
			a.triggerAsyncShutdown()
		}
	}
	ctrlSrv := guestproto.NewControlServer(a.HandleRPC, ctrlOpts)
	err := ctrlSrv.ServeConn(serveCtx, controlConn)
	if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

func (a *Agent) ServeConns(ctx context.Context, controlConn, dataConn net.Conn) error {
	if ctx == nil {
		ctx = context.Background()
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	a.reaper.Start(serveCtx)

	var mux *guestproto.DataMux
	if dataConn != nil {
		mux = guestproto.NewDataMux(dataConn, a.cfg.DataMuxOptions)
		if old := a.installDataMux(mux); old != nil {
			_ = old.Close()
		}
		defer func() {
			a.mu.Lock()
			if a.dataMux == mux {
				a.dataMux = nil
			}
			a.mu.Unlock()
			_ = mux.Close()
		}()
	}

	return a.serveControlConn(serveCtx, controlConn)
}

func (a *Agent) ServeListeners(ctx context.Context, controlLn, dataLn net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if controlLn == nil || dataLn == nil {
		return fmt.Errorf("%w: control and data listeners are required", ErrInvalidArgument)
	}
	serveCtx, cancel := context.WithCancel(ctx)
	a.reaper.Start(serveCtx)
	a.mu.Lock()
	a.listenerStop = cancel
	a.listeningData = true
	a.mu.Unlock()

	stopClose := context.AfterFunc(serveCtx, func() {
		_ = controlLn.Close()
		_ = dataLn.Close()
	})

	var dataWG sync.WaitGroup
	defer func() {
		cancel()
		stopClose()
		_ = controlLn.Close()
		_ = dataLn.Close()
		dataWG.Wait()
		a.mu.Lock()
		a.listenerStop = nil
		a.listeningData = false
		activeMux := a.dataMux
		a.dataMux = nil
		a.mu.Unlock()
		if activeMux != nil {
			_ = activeMux.Close()
		}
	}()

	dataWG.Go(func() {
		for {
			conn, err := dataLn.Accept()
			if err != nil {
				return
			}
			if serveCtx.Err() != nil {
				_ = conn.Close()
				return
			}
			newMux := guestproto.NewDataMux(conn, a.cfg.DataMuxOptions)
			if old := a.installDataMux(newMux); old != nil {
				_ = old.Close()
			}
		}
	})

	for {
		ctrlConn, err := controlLn.Accept()
		if err != nil {
			if serveCtx.Err() != nil {
				return nil
			}
			return err
		}
		_ = a.serveControlConn(serveCtx, ctrlConn)
		_ = ctrlConn.Close()
		if serveCtx.Err() != nil {
			return nil
		}
	}
}

func (a *Agent) HandleRPC(ctx context.Context, method string, params json.RawMessage) (any, error) {
	switch method {
	case guestproto.MethodPing:
		return a.handlePing(), nil
	case guestproto.MethodMountWorkspace:
		var req guestproto.MountWorkspaceRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.workspace.Mount(ctx, req)
	case guestproto.MethodExecStart:
		var req guestproto.ExecStartRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleExecStart(ctx, req)
	case guestproto.MethodPTYSpawn:
		var req guestproto.PTYSpawnRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handlePTYSpawn(req)
	case guestproto.MethodPTYAttach:
		var req guestproto.PTYAttachRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handlePTYAttach(ctx, req)
	case guestproto.MethodPTYDetach:
		var req guestproto.PTYDetachRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handlePTYDetach(req)
	case guestproto.MethodPTYResize:
		var req guestproto.PTYResizeRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handlePTYResize(req)
	case guestproto.MethodProcList:
		return a.handleProcList(), nil
	case guestproto.MethodProcKill:
		var req guestproto.ProcKillRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleProcKill(req)
	case guestproto.MethodProcStdin:
		var req guestproto.ProcStdinRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleProcStdin(req)
	case guestproto.MethodProcConnect:
		var req guestproto.ProcConnectRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleProcConnect(ctx, req)
	case guestproto.MethodProcWait:
		var req guestproto.ProcWaitRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleProcWait(ctx, req)
	case guestproto.MethodWatchSubscribe:
		var req guestproto.WatchSubscribeRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleWatchSubscribe(ctx, req)
	case guestproto.MethodWatchUnsubscribe:
		var req guestproto.WatchUnsubscribeRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleWatchUnsubscribe(req)
	case guestproto.MethodQuiesce:
		var req guestproto.QuiesceRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleQuiesce(ctx, req)
	case guestproto.MethodThaw:
		var req guestproto.ThawRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleThaw(ctx, req)
	case guestproto.MethodPostRestore:
		var req guestproto.PostRestoreRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handlePostRestore(ctx, req)
	case guestproto.MethodPreviewDial:
		var req guestproto.PreviewDialRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handlePreviewDial(ctx, req)
	case guestproto.MethodShutdown:
		var req guestproto.ShutdownRequest
		if err := unmarshalParams(params, &req); err != nil {
			return nil, err
		}
		return a.handleShutdownRPC(req), nil
	default:
		return nil, guestproto.ErrMethodNotFound
	}
}

func unmarshalParams(raw json.RawMessage, out any) error {
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	return nil
}

func (a *Agent) handlePing() guestproto.PingResponse {
	return guestproto.PingResponse{
		PID:              os.Getpid(),
		UptimeMillis:     time.Since(a.startedAt).Milliseconds(),
		WorkspaceMounted: a.workspace.IsMounted(),
		Ready:            true,
	}
}

func resolveBinaryAndEnv(command, extraEnv []string) (resolvedPath string, mergedEnv []string, resolveErr error) {
	if len(command) == 0 || command[0] == "" {
		return "", nil, fmt.Errorf("%w: command must not be empty", ErrInvalidArgument)
	}
	binPath, err := exec.LookPath(command[0])
	if err != nil {
		return "", nil, err
	}
	env := append(os.Environ(), extraEnv...)
	return binPath, env, nil
}

func (a *Agent) startWorkloadProcess(binPath string, argv []string, attr *os.ProcAttr, cgroupFD int) (int, error) {
	if a.cfg.ProcessStarter != nil {
		return a.cfg.ProcessStarter(binPath, argv, attr, cgroupFD)
	}
	proc, err := os.StartProcess(binPath, argv, attr)
	if err != nil {
		return 0, err
	}
	pid := proc.Pid
	_ = proc.Release()
	return pid, nil
}

func (a *Agent) handleExecStart(ctx context.Context, req guestproto.ExecStartRequest) (guestproto.ExecStartResponse, error) {
	a.mu.Lock()
	if a.shuttingDn {
		a.mu.Unlock()
		return guestproto.ExecStartResponse{}, ErrAgentShuttingDown
	}
	a.mu.Unlock()
	if a.isQuiesced() {
		return guestproto.ExecStartResponse{}, ErrAgentQuiesced
	}

	binPath, env, err := resolveBinaryAndEnv(req.Command, req.Env)
	if err != nil {
		return guestproto.ExecStartResponse{}, err
	}

	var mux *guestproto.DataMux
	if !req.Background {
		mux, err = a.currentDataMux(ctx)
		if err != nil {
			return guestproto.ExecStartResponse{}, err
		}
	}

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return guestproto.ExecStartResponse{}, err
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return guestproto.ExecStartResponse{}, err
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return guestproto.ExecStartResponse{}, err
	}

	cgFD, _ := a.WorkloadCgroupFD()
	attr := &os.ProcAttr{
		Dir:   req.WorkDir,
		Env:   env,
		Files: []*os.File{stdinR, stdoutW, stderrW},
		Sys:   workloadSysProcAttr(false, cgFD),
	}

	handle, spawnErr := a.reaper.Spawn(func() (int, error) {
		return a.startWorkloadProcess(binPath, req.Command, attr, cgFD)
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()
	if spawnErr != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		return guestproto.ExecStartResponse{}, spawnErr
	}

	procID := "proc-" + strconv.FormatUint(a.nextProcSeq.Add(1), 10)
	mp := &managedProcess{
		id:         procID,
		pid:        handle.PID(),
		command:    append([]string(nil), req.Command...),
		background: req.Background,
		handle:     handle,
		stdinW:     stdinW,
		ioDone:     make(chan struct{}),
	}

	if len(req.Stdin) > 0 {
		stdinData := append([]byte(nil), req.Stdin...)
		go func() {
			_, _ = stdinW.Write(stdinData)
			if !req.Background {
				mp.closeStdin()
			}
		}()
	} else if !req.Background {
		mp.closeStdin()
	}

	var stdoutStreamID, stderrStreamID uint64
	if !req.Background {
		stdoutStreamID = a.allocStreamID()
		stderrStreamID = a.allocStreamID()
		stdoutStream := mux.OpenStream(stdoutStreamID)
		stderrStream := mux.OpenStream(stderrStreamID)

		var ioWG sync.WaitGroup
		ioWG.Go(func() {
			defer func() { _ = stdoutR.Close() }()
			defer func() { _ = stdoutStream.CloseWrite() }()
			_, _ = io.Copy(stdoutStream, stdoutR)
		})
		ioWG.Go(func() {
			defer func() { _ = stderrR.Close() }()
			defer func() { _ = stderrStream.CloseWrite() }()
			_, _ = io.Copy(stderrStream, stderrR)
		})
		go func() {
			ioWG.Wait()
			close(mp.ioDone)
		}()
	} else {
		mp.stdoutRing = NewRingBuffer(a.cfg.DefaultScrollbackBytes)
		mp.stderrRing = NewRingBuffer(a.cfg.DefaultScrollbackBytes)
		var ioWG sync.WaitGroup
		ioWG.Go(func() {
			defer func() { _ = stdoutR.Close() }()
			pumpToRingAndSub(stdoutR, mp.stdoutRing, func() *streamSub {
				mp.mu.Lock()
				defer mp.mu.Unlock()
				return mp.stdoutSub
			})
			mp.mu.Lock()
			mp.stdoutClosed = true
			sub := mp.stdoutSub
			mp.stdoutSub = nil
			mp.mu.Unlock()
			if sub != nil {
				sub.finishAsync()
			}
		})
		ioWG.Go(func() {
			defer func() { _ = stderrR.Close() }()
			pumpToRingAndSub(stderrR, mp.stderrRing, func() *streamSub {
				mp.mu.Lock()
				defer mp.mu.Unlock()
				return mp.stderrSub
			})
			mp.mu.Lock()
			mp.stderrClosed = true
			sub := mp.stderrSub
			mp.stderrSub = nil
			mp.mu.Unlock()
			if sub != nil {
				sub.finishAsync()
			}
		})
		go func() {
			ioWG.Wait()
			close(mp.ioDone)
		}()
	}

	a.mu.Lock()
	a.procs[procID] = mp
	a.mu.Unlock()

	return guestproto.ExecStartResponse{
		ProcID:         procID,
		PID:            handle.PID(),
		StdoutStreamID: stdoutStreamID,
		StderrStreamID: stderrStreamID,
	}, nil
}

func pumpToRingAndSub(r io.Reader, ring *RingBuffer, getSub func() *streamSub) {
	buf := make([]byte, 8192)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			_, _ = ring.Write(chunk)
			if sub := getSub(); sub != nil {
				sub.send(chunk)
			}
		}
		if err != nil {
			return
		}
	}
}

func (p *managedProcess) closeStdin() {
	p.mu.Lock()
	w := p.stdinW
	p.stdinW = nil
	p.mu.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

func (a *Agent) handlePTYSpawn(req guestproto.PTYSpawnRequest) (guestproto.PTYSpawnResponse, error) {
	a.mu.Lock()
	if a.shuttingDn {
		a.mu.Unlock()
		return guestproto.PTYSpawnResponse{}, ErrAgentShuttingDown
	}
	a.mu.Unlock()
	if a.isQuiesced() {
		return guestproto.PTYSpawnResponse{}, ErrAgentQuiesced
	}

	binPath, env, err := resolveBinaryAndEnv(req.Command, req.Env)
	if err != nil {
		return guestproto.PTYSpawnResponse{}, err
	}
	cols := req.Cols
	if cols == 0 {
		cols = 80
	}
	rows := req.Rows
	if rows == 0 {
		rows = 24
	}
	pair, err := a.ptyBackend.Open(cols, rows)
	if err != nil {
		return guestproto.PTYSpawnResponse{}, err
	}

	slaveIn := pair.SlaveFile()
	slaveOut := slaveIn
	isSplit := false
	if split, ok := pair.(splitSlavePTYPair); ok {
		slaveOut = split.SlaveStdout()
		isSplit = true
	}

	cgFD, _ := a.WorkloadCgroupFD()
	attr := &os.ProcAttr{
		Dir:   req.WorkDir,
		Env:   env,
		Files: []*os.File{slaveIn, slaveOut, slaveOut},
		Sys:   workloadSysProcAttr(!isSplit, cgFD),
	}

	handle, spawnErr := a.reaper.Spawn(func() (int, error) {
		return a.startWorkloadProcess(binPath, req.Command, attr, cgFD)
	})
	_ = pair.CloseSlave()
	if spawnErr != nil {
		_ = pair.Master().Close()
		return guestproto.PTYSpawnResponse{}, spawnErr
	}

	scrollCap := req.ScrollbackBytes
	if scrollCap <= 0 {
		scrollCap = a.cfg.DefaultScrollbackBytes
	}
	ptyID := "pty-" + strconv.FormatUint(a.nextProcSeq.Add(1), 10)
	mp := &managedProcess{
		id:            ptyID,
		pid:           handle.PID(),
		command:       append([]string(nil), req.Command...),
		background:    true,
		isPTY:         true,
		handle:        handle,
		ptyPair:       pair,
		ptyScrollback: NewRingBuffer(scrollCap),
		ioDone:        make(chan struct{}),
	}

	go func() {
		defer close(mp.ioDone)
		defer func() { _ = pair.Master().Close() }()
		buf := make([]byte, 4096)
		for {
			n, rErr := pair.Master().Read(buf)
			if n > 0 {
				chunk := buf[:n]
				mp.mu.Lock()
				_, _ = mp.ptyScrollback.Write(chunk)
				att := mp.ptyAttach
				mp.mu.Unlock()
				if att != nil && att.outSub != nil {
					att.outSub.send(chunk)
				}
			}
			if rErr != nil {
				break
			}
		}
		mp.mu.Lock()
		att := mp.ptyAttach
		mp.ptyAttach = nil
		mp.mu.Unlock()
		if att != nil {
			att.detach()
		}
	}()

	go func() {
		<-handle.Done()
		_ = pair.Master().Close()
	}()

	a.mu.Lock()
	a.procs[ptyID] = mp
	a.mu.Unlock()

	return guestproto.PTYSpawnResponse{
		PTYID: ptyID,
		PID:   handle.PID(),
	}, nil
}

func (a *Agent) handlePTYAttach(ctx context.Context, req guestproto.PTYAttachRequest) (guestproto.PTYAttachResponse, error) {
	mux, err := a.currentDataMux(ctx)
	if err != nil {
		return guestproto.PTYAttachResponse{}, err
	}
	mp, err := a.lookupProc(req.PTYID)
	if err != nil || !mp.isPTY {
		return guestproto.PTYAttachResponse{}, ErrPTYNotFound
	}

	outID := a.allocStreamID()
	inID := a.allocStreamID()
	outStream := mux.OpenStream(outID)
	inStream := mux.OpenStream(inID)
	sessionID := "att-" + strconv.FormatUint(a.nextAttachSeq.Add(1), 10)

	inCtx, inCancel := context.WithCancel(context.Background())
	inDone := make(chan struct{})

	mp.mu.Lock()
	oldAttach := mp.ptyAttach
	var initial []byte
	if req.ReplayScrollback {
		initial = mp.ptyScrollback.Bytes()
	}
	outSub := newStreamSub(sessionID, outStream, initial)
	sess := &ptyAttachSession{
		id:       sessionID,
		outSub:   outSub,
		inStream: inStream,
		cancel:   inCancel,
		inDone:   inDone,
	}
	mp.ptyAttach = sess
	master := mp.ptyPair.Master()
	mp.mu.Unlock()

	if oldAttach != nil {
		oldAttach.detach()
	}

	go func() {
		defer close(inDone)
		buf := make([]byte, 4096)
		for {
			n, rErr := inStream.ReadContext(inCtx, buf)
			if n > 0 {
				if _, wErr := master.Write(buf[:n]); wErr != nil {
					return
				}
			}
			if rErr != nil {
				return
			}
		}
	}()

	return guestproto.PTYAttachResponse{
		SessionID:      sessionID,
		OutputStreamID: outID,
		InputStreamID:  inID,
	}, nil
}

func (a *Agent) handlePTYDetach(req guestproto.PTYDetachRequest) (guestproto.PTYDetachResponse, error) {
	mp, err := a.lookupProc(req.PTYID)
	if err != nil || !mp.isPTY {
		return guestproto.PTYDetachResponse{}, ErrPTYNotFound
	}
	mp.mu.Lock()
	att := mp.ptyAttach
	if att != nil && (req.SessionID == "" || att.id == req.SessionID) {
		mp.ptyAttach = nil
	} else {
		att = nil
	}
	mp.mu.Unlock()
	if att != nil {
		att.detach()
	}
	return guestproto.PTYDetachResponse{Detached: att != nil}, nil
}

func (a *Agent) handlePTYResize(req guestproto.PTYResizeRequest) (guestproto.PTYResizeResponse, error) {
	mp, err := a.lookupProc(req.PTYID)
	if err != nil || !mp.isPTY {
		return guestproto.PTYResizeResponse{}, ErrPTYNotFound
	}
	if err := mp.ptyPair.Resize(req.Cols, req.Rows); err != nil {
		return guestproto.PTYResizeResponse{}, err
	}
	return guestproto.PTYResizeResponse{Resized: true}, nil
}

func (a *Agent) lookupProc(procID string) (*managedProcess, error) {
	a.mu.Lock()
	mp, ok := a.procs[procID]
	a.mu.Unlock()
	if !ok {
		return nil, ErrProcessNotFound
	}
	return mp, nil
}

func (a *Agent) handleProcList() guestproto.ProcListResponse {
	a.mu.Lock()
	list := make([]*managedProcess, 0, len(a.procs))
	for _, p := range a.procs {
		list = append(list, p)
	}
	a.mu.Unlock()

	out := make([]guestproto.ProcessInfo, 0, len(list))
	for _, p := range list {
		state := "running"
		var exitCode, sig int
		if st, done := p.handle.Status(); done {
			state = "exited"
			exitCode = st.ExitCode
			sig = st.Signal
		}
		out = append(out, guestproto.ProcessInfo{
			ProcID:     p.id,
			PID:        p.pid,
			Command:    append([]string(nil), p.command...),
			State:      state,
			ExitCode:   exitCode,
			Signal:     sig,
			IsPTY:      p.isPTY,
			Background: p.background,
		})
	}
	return guestproto.ProcListResponse{Processes: out}
}

func (a *Agent) handleProcKill(req guestproto.ProcKillRequest) (guestproto.ProcKillResponse, error) {
	mp, err := a.lookupProc(req.ProcID)
	if err != nil {
		return guestproto.ProcKillResponse{}, err
	}
	sig := req.Signal
	if sig == 0 {
		sig = int(syscall.SIGTERM)
	}
	if err := killProcess(mp.pid, sig); err != nil {
		return guestproto.ProcKillResponse{}, err
	}
	return guestproto.ProcKillResponse{Signaled: true}, nil
}

func (a *Agent) handleProcStdin(req guestproto.ProcStdinRequest) (guestproto.ProcStdinResponse, error) {
	mp, err := a.lookupProc(req.ProcID)
	if err != nil {
		return guestproto.ProcStdinResponse{}, err
	}
	if mp.isPTY {
		n, wErr := mp.ptyPair.Master().Write(req.Data)
		return guestproto.ProcStdinResponse{Written: n}, wErr
	}
	mp.mu.Lock()
	w := mp.stdinW
	mp.mu.Unlock()
	if w == nil {
		return guestproto.ProcStdinResponse{}, io.ErrClosedPipe
	}
	written := 0
	if len(req.Data) > 0 {
		n, wErr := w.Write(req.Data)
		written = n
		if wErr != nil {
			return guestproto.ProcStdinResponse{Written: written}, wErr
		}
	}
	if req.CloseEOF {
		mp.closeStdin()
	}
	return guestproto.ProcStdinResponse{Written: written}, nil
}

func (a *Agent) handleProcConnect(ctx context.Context, req guestproto.ProcConnectRequest) (guestproto.ProcConnectResponse, error) {
	mux, err := a.currentDataMux(ctx)
	if err != nil {
		return guestproto.ProcConnectResponse{}, err
	}
	mp, err := a.lookupProc(req.ProcID)
	if err != nil {
		return guestproto.ProcConnectResponse{}, err
	}
	if !mp.background || mp.isPTY {
		return guestproto.ProcConnectResponse{}, fmt.Errorf("%w: process %q is not a background exec process", ErrInvalidArgument, req.ProcID)
	}

	stdoutID := a.allocStreamID()
	stderrID := a.allocStreamID()
	stdoutStream := mux.OpenStream(stdoutID)
	stderrStream := mux.OpenStream(stderrID)

	mp.mu.Lock()
	oldOut := mp.stdoutSub
	oldErr := mp.stderrSub
	initOut := mp.stdoutRing.Bytes()
	initErr := mp.stderrRing.Bytes()
	outDone := mp.stdoutClosed
	errDone := mp.stderrClosed
	outSub := newStreamSub("out-"+mp.id, stdoutStream, initOut)
	errSub := newStreamSub("err-"+mp.id, stderrStream, initErr)
	if outDone {
		mp.stdoutSub = nil
	} else {
		mp.stdoutSub = outSub
	}
	if errDone {
		mp.stderrSub = nil
	} else {
		mp.stderrSub = errSub
	}
	mp.mu.Unlock()

	if oldOut != nil {
		oldOut.close()
	}
	if oldErr != nil {
		oldErr.close()
	}
	if outDone {
		outSub.finishAsync()
	}
	if errDone {
		errSub.finishAsync()
	}

	return guestproto.ProcConnectResponse{
		ProcID:         mp.id,
		StdoutStreamID: stdoutID,
		StderrStreamID: stderrID,
	}, nil
}

func (a *Agent) handleProcWait(ctx context.Context, req guestproto.ProcWaitRequest) (guestproto.ProcWaitResponse, error) {
	mp, err := a.lookupProc(req.ProcID)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	st, err := mp.handle.Wait(ctx)
	if err != nil {
		return guestproto.ProcWaitResponse{}, err
	}
	if !mp.background {
		select {
		case <-mp.ioDone:
		case <-ctx.Done():
			return guestproto.ProcWaitResponse{}, ctx.Err()
		}
	}
	return guestproto.ProcWaitResponse{
		ProcID:   mp.id,
		PID:      mp.pid,
		ExitCode: st.ExitCode,
		Signal:   st.Signal,
		Exited:   st.Exited,
	}, nil
}

func (a *Agent) handleWatchSubscribe(ctx context.Context, req guestproto.WatchSubscribeRequest) (guestproto.WatchSubscribeResponse, error) {
	mux, err := a.currentDataMux(ctx)
	if err != nil {
		return guestproto.WatchSubscribeResponse{}, err
	}
	maxQ := req.MaxQueue
	if maxQ <= 0 {
		maxQ = a.cfg.DefaultWatchQueue
	}
	watchCtx, cancel := context.WithCancel(context.Background())
	events, err := a.watcher.Watch(watchCtx, req.Path, maxQ)
	if err != nil {
		cancel()
		return guestproto.WatchSubscribeResponse{}, err
	}
	streamID := a.allocStreamID()
	stream := mux.OpenStream(streamID)
	watchID := "watch-" + strconv.FormatUint(a.nextWatchSeq.Add(1), 10)
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer func() { _ = stream.CloseWrite() }()
		for {
			select {
			case <-watchCtx.Done():
				return
			case ev, ok := <-events:
				if !ok {
					return
				}
				line, mErr := json.Marshal(ev)
				if mErr != nil {
					continue
				}
				line = append(line, '\n')
				if _, wErr := stream.WriteContext(watchCtx, line); wErr != nil {
					return
				}
			}
		}
	}()

	a.mu.Lock()
	a.watches[watchID] = &managedWatch{
		id:     watchID,
		cancel: cancel,
		done:   done,
	}
	a.mu.Unlock()

	return guestproto.WatchSubscribeResponse{
		WatchID:  watchID,
		StreamID: streamID,
	}, nil
}

func (a *Agent) handleWatchUnsubscribe(req guestproto.WatchUnsubscribeRequest) (guestproto.WatchUnsubscribeResponse, error) {
	a.mu.Lock()
	w, ok := a.watches[req.WatchID]
	if ok {
		delete(a.watches, req.WatchID)
	}
	a.mu.Unlock()
	if !ok {
		return guestproto.WatchUnsubscribeResponse{}, ErrWatchNotFound
	}
	w.cancel()
	<-w.done
	return guestproto.WatchUnsubscribeResponse{Stopped: true}, nil
}

func (a *Agent) handleShutdownRPC(req guestproto.ShutdownRequest) guestproto.ShutdownResponse {
	timeout := defaultShutdownTimeout
	if req.TimeoutMillis > 0 {
		timeout = time.Duration(req.TimeoutMillis) * time.Millisecond
	}
	a.mu.Lock()
	a.shuttingDn = true
	a.shutdownTimeout = timeout
	a.mu.Unlock()
	return guestproto.ShutdownResponse{Accepted: true}
}

func (a *Agent) triggerAsyncShutdown() {
	a.mu.Lock()
	timeout := a.shutdownTimeout
	a.mu.Unlock()
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}
	go func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_ = a.Shutdown(shutCtx)
	}()
}

func (a *Agent) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	a.shutdownOnce.Do(func() {
		defer close(a.shutdownDone)
		var errs error

		a.freezeMu.Lock()
		a.stopWatchdogLocked()
		a.freezeMu.Unlock()

		a.mu.Lock()
		a.shuttingDn = true
		watches := make([]*managedWatch, 0, len(a.watches))
		for _, w := range a.watches {
			watches = append(watches, w)
		}
		clear(a.watches)
		tunnels := make([]*managedPreviewTunnel, 0, len(a.previewTunnels))
		for _, t := range a.previewTunnels {
			tunnels = append(tunnels, t)
		}
		clear(a.previewTunnels)
		procs := make([]*managedProcess, 0, len(a.procs))
		for _, p := range a.procs {
			procs = append(procs, p)
		}
		listenerStop := a.listenerStop
		connStop := a.connStop
		a.mu.Unlock()

		for _, w := range watches {
			w.cancel()
			<-w.done
		}

		for _, t := range tunnels {
			t.close()
		}

		for _, p := range procs {
			p.closeStdin()
			if p.isPTY {
				p.mu.Lock()
				att := p.ptyAttach
				p.ptyAttach = nil
				p.mu.Unlock()
				if att != nil {
					att.detach()
				}
			}
			if _, exited := p.handle.Status(); !exited {
				_ = killProcess(p.pid, int(syscall.SIGTERM))
			}
		}

		graceCtx, graceCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		for _, p := range procs {
			if _, exited := p.handle.Status(); exited {
				continue
			}
			if _, wErr := p.handle.Wait(graceCtx); wErr != nil {
				_ = killProcess(p.pid, int(syscall.SIGKILL))
				_, _ = p.handle.Wait(ctx)
			}
		}
		graceCancel()

		if uErr := a.workspace.Unmount(ctx); uErr != nil {
			errs = errors.Join(errs, uErr)
		}

		a.freezeWorker.close()

		a.bootMu.Lock()
		st := a.bootState
		a.bootMu.Unlock()
		if st != nil {
			if cErr := st.Close(); cErr != nil {
				errs = errors.Join(errs, cErr)
			}
		}

		if a.ownsReaper {
			if rErr := a.reaper.Close(); rErr != nil {
				errs = errors.Join(errs, rErr)
			}
		}
		if listenerStop != nil {
			listenerStop()
		}
		if connStop != nil {
			connStop()
		}
		a.shutdownErr = errs
	})
	<-a.shutdownDone
	return a.shutdownErr
}
