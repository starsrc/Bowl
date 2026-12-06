package compute_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computeapi "github.com/starsrc/bowl/internal/api/compute"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/cli"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/rpc"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/uffd"
)

type c7FakeClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newC7FakeClock() *c7FakeClock {
	return &c7FakeClock{
		cur: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC),
	}
}

func (c *c7FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *c7FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

type c7FakeUFFDListener struct {
	closed chan struct{}
	once   sync.Once
}

func newC7FakeUFFDListener() *c7FakeUFFDListener {
	return &c7FakeUFFDListener{
		closed: make(chan struct{}),
	}
}

func (l *c7FakeUFFDListener) Accept(ctx context.Context, _ uffd.PeerPolicy) (uffd.HandshakeResult, error) {
	select {
	case <-ctx.Done():
		return uffd.HandshakeResult{}, ctx.Err()
	case <-l.closed:
		return uffd.HandshakeResult{}, uffd.ErrPagerClosed
	}
}

func (l *c7FakeUFFDListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

type c7FakeGuestState struct {
	mu               sync.Mutex
	quiesceCalls     int
	thawCalls        int
	postRestoreCalls int
	lastPostRestore  guestproto.PostRestoreRequest
	pinnedOpenInos   []uint64
	procs            []guestproto.ProcessInfo
	wsDiskID         uuid.UUID
	wsBranch         string
	nextProcSeq      int
	nextStreamID     uint64
	execProcs        map[string]*c7FakeExecProc
	gateCh           chan struct{}
}

type c7FakeExecProc struct {
	info     guestproto.ProcessInfo
	exitCode int
	signal   int
	doneCh   chan struct{}
}

func newC7FakeGuestState() *c7FakeGuestState {
	return &c7FakeGuestState{
		nextStreamID: 10,
		execProcs:    make(map[string]*c7FakeExecProc),
	}
}

func (s *c7FakeGuestState) setPinnedOpenInos(inos []uint64) {
	s.mu.Lock()
	s.pinnedOpenInos = append([]uint64(nil), inos...)
	s.mu.Unlock()
}

func (s *c7FakeGuestState) setProcs(procs []guestproto.ProcessInfo) {
	s.mu.Lock()
	s.procs = append([]guestproto.ProcessInfo(nil), procs...)
	s.mu.Unlock()
}

func (s *c7FakeGuestState) setExecGate(ch chan struct{}) {
	s.mu.Lock()
	s.gateCh = ch
	s.mu.Unlock()
}

func (s *c7FakeGuestState) snapshotPostRestore() (calls int, last guestproto.PostRestoreRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.postRestoreCalls, s.lastPostRestore
}

type c7FakeVMProc struct {
	pid      int
	exitCh   chan struct{}
	exitOnce sync.Once
	onKill   func()
}

func (p *c7FakeVMProc) PID() int { return p.pid }

func (p *c7FakeVMProc) Wait() error {
	<-p.exitCh
	return nil
}

func (p *c7FakeVMProc) Kill() error {
	p.exitOnce.Do(func() {
		if p.onKill != nil {
			p.onKill()
		}
		close(p.exitCh)
	})
	return nil
}

type c7E2EStack struct {
	t           *testing.T
	dir         string
	chrootBase  string
	cgroupRoot  string
	snapDir     string
	computeDir  string
	endpoint    string
	bearerToken string

	clock        *c7FakeClock
	node         *disk.NodeStore
	blkDrv       *e2eBlkDriver
	blkMgr       *blk.Manager
	computeStore *computestore.Store
	mgr          *sandbox.Manager
	httpSrv      *http.Server
	serveDone    chan struct{}

	mu               sync.Mutex
	guestStates      map[string]*c7FakeGuestState
	onRestorePrepare func(ctx context.Context, spec firecracker.RestoreSpec) error
	restoreCount     atomic.Int32
	startCount       atomic.Int32
	nextPID          atomic.Int32
	stopped          sync.Once
}

func newC7E2EStack(t *testing.T, idleTimeout time.Duration) *c7E2EStack {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "c7e-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := newC7FakeClock()

	st := &c7E2EStack{
		t:           t,
		dir:         dir,
		chrootBase:  filepath.Join(dir, "j"),
		cgroupRoot:  filepath.Join(dir, "cg"),
		snapDir:     filepath.Join(dir, "snaps"),
		computeDir:  filepath.Join(dir, "c"),
		bearerToken: "c7-e2e-bearer-token",
		clock:       clock,
		guestStates: make(map[string]*c7FakeGuestState),
	}
	st.nextPID.Store(41000)

	st.node, err = disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(dir, "n"),
		Logger:  logger,
	})
	require.NoError(t, err)

	st.blkDrv = newE2EBlkDriver()
	st.blkMgr = blk.NewManagerWithDeps(
		st.node,
		func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) blk.BlockBackend {
			return blk.NewNodeBackend(st.node, diskID, branch, virtualSizeBytes, readOnly, epoch)
		},
		st.blkDrv,
		logger,
	)

	st.computeStore, err = computestore.Open(computestore.Options{
		Dir:          st.computeDir,
		UIDPoolStart: 120000,
		UIDPoolEnd:   120100,
		Now:          clock.Now,
	})
	require.NoError(t, err)

	probe := firecracker.HostProbe{
		FirecrackerVersion: func(_ context.Context, _ string) (string, error) {
			return "Firecracker v1.17.0\nSupported API version: 1.17.0\n", nil
		},
		KernelRelease:    func() (string, error) { return "6.6.44-generic", nil },
		CheckCgroupV2:    func() error { return nil },
		DisableKSM:       func() error { return nil },
		CheckSchedCore:   func() error { return nil },
		IsolateCoreSched: func(_ int) error { return nil },
		DetectHostCPU: func() (firecracker.HostCPUInfo, error) {
			return firecracker.HostCPUInfo{Arch: firecracker.CPUArchAMD64, Vendor: firecracker.CPUVendorIntel}, nil
		},
	}

	driver := firecracker.NewDriver(firecracker.DriverOptions{
		Probe:      probe,
		CgroupRoot: st.cgroupRoot,
		ChrootPreparer: firecracker.ChrootPreparerFunc(func(_ context.Context, _ firecracker.VMSpec, l firecracker.ChrootLayout) error {
			st.startCount.Add(1)
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(rCtx context.Context, spec firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
			st.restoreCount.Add(1)
			st.mu.Lock()
			hook := st.onRestorePrepare
			st.mu.Unlock()
			if hook != nil {
				if hErr := hook(rCtx, spec); hErr != nil {
					return hErr
				}
			}
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			return st.startFakeVMProcess(args)
		}),
		APISocketTimeout: 3 * time.Second,
	})

	st.mgr, err = sandbox.NewManager(sandbox.ManagerOptions{
		Node:               st.node,
		BlkManager:         st.blkMgr,
		ComputeStore:       st.computeStore,
		Driver:             driver,
		FirecrackerBin:     "/usr/bin/firecracker",
		JailerBin:          "/usr/bin/jailer",
		KernelPath:         "/var/lib/bowl/vmlinux",
		BaseEROFSPath:      "/var/lib/bowl/base.erofs",
		BaseMountMode:      firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy:  firecracker.CPUTemplateAuto,
		ChrootBaseDir:      st.chrootBase,
		ParentCgroup:       "bowl",
		CgroupRoot:         st.cgroupRoot,
		DefaultVCPUs:       2,
		DefaultMemMiB:      512,
		SnapshotDir:        st.snapDir,
		GlobalBudget:       uffd.NewGlobalBudget(64 << 20),
		RestoreBackend:     firecracker.MemBackendUffd,
		MaxForkFanout:      8,
		IdleTimeout:        idleTimeout,
		IdleReaperInterval: 15 * time.Millisecond,
		MaxDiffChainDepth:  4,
		SocketChown: func(_ string, _, _ int) error {
			return nil
		},
		UFFDListenerFactory: func(socketPath string) (uffd.Listener, error) {
			if mkErr := os.MkdirAll(filepath.Dir(socketPath), 0o750); mkErr != nil {
				return nil, mkErr
			}
			if wErr := os.WriteFile(socketPath, nil, 0o600); wErr != nil {
				return nil, wErr
			}
			return newC7FakeUFFDListener(), nil
		},
		Logger: logger,
		Now:    clock.Now,
	})
	require.NoError(t, err)

	authCfg := config.AuthConfig{TokenVal: st.bearerToken}
	computeSrv, err := computeapi.New(computeapi.Params{
		Backend:      st.mgr,
		Auth:         authCfg,
		ReadMaxBytes: 128 << 10,
		Logger:       logger,
	})
	require.NoError(t, err)
	computePattern, computeHandler := computeSrv.HTTPHandler()

	resolver := storage.SandboxWorkspaceResolverFunc(func(ctx context.Context, sandboxID string) (storage.SandboxWorkspace, error) {
		info, gErr := st.mgr.GetSandbox(ctx, sandboxID)
		if gErr != nil {
			if errors.Is(gErr, sandbox.ErrNotFound) {
				return storage.SandboxWorkspace{}, storage.ErrSandboxNotFound
			}
			return storage.SandboxWorkspace{}, gErr
		}
		return storage.SandboxWorkspace{
			DiskID: info.WorkspaceDiskID,
			Branch: info.WorkspaceBranch,
		}, nil
	})

	storageSrv, err := storage.New(storage.Params{
		Config:          config.ServerConfig{ServerHost: "127.0.0.1", ServerPort: 0},
		Auth:            authCfg,
		Node:            st.node,
		Logger:          logger,
		SandboxResolver: resolver,
		ExtraRoutes: []storage.ExtraRoute{
			{
				Pattern:        computePattern,
				Handler:        computeHandler,
				ExemptMaxBytes: true,
			},
		},
	})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	st.endpoint = "http://" + ln.Addr().String()
	st.httpSrv = storageSrv.HTTPServer()
	st.serveDone = make(chan struct{})
	go func() {
		defer close(st.serveDone)
		_ = st.httpSrv.Serve(ln)
	}()

	t.Cleanup(st.shutdown)
	return st
}

func (st *c7E2EStack) shutdown() {
	st.stopped.Do(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		st.mgr.StopIdleReaper()
		_ = st.httpSrv.Shutdown(stopCtx)
		<-st.serveDone
		_ = st.mgr.StopAll(stopCtx)
		_ = st.blkMgr.DetachAll(stopCtx)
		_ = st.computeStore.Close()
		_ = st.node.Close(stopCtx)
	})
}

func (st *c7E2EStack) runCLI(args ...string) (code int, stdout, stderr string) {
	fullArgs := append([]string{"--endpoint", st.endpoint, "--token", st.bearerToken}, args...)
	var outBuf, errBuf bytes.Buffer
	exitCode := cli.Execute(fullArgs, &outBuf, &errBuf)
	return exitCode, outBuf.String(), errBuf.String()
}

func (st *c7E2EStack) runCLIJSON(dst any, args ...string) (code int, stdout, stderr string) {
	fullArgs := append([]string{"--json"}, args...)
	exitCode, outStr, errStr := st.runCLI(fullArgs...)
	if exitCode == 0 && dst != nil {
		require.NoError(st.t, json.Unmarshal([]byte(outStr), dst), "stdout=%s stderr=%s", outStr, errStr)
	}
	return exitCode, outStr, errStr
}

func (st *c7E2EStack) guestState(sandboxID string) *c7FakeGuestState {
	st.mu.Lock()
	defer st.mu.Unlock()
	gs, ok := st.guestStates[sandboxID]
	if !ok {
		gs = newC7FakeGuestState()
		st.guestStates[sandboxID] = gs
	}
	return gs
}

func (st *c7E2EStack) setRestoreHook(fn func(ctx context.Context, spec firecracker.RestoreSpec) error) {
	st.mu.Lock()
	st.onRestorePrepare = fn
	st.mu.Unlock()
}

func (st *c7E2EStack) startFakeVMProcess(args []string) (firecracker.ProcessHandle, error) {
	var vmID string
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--id" {
			vmID = args[i+1]
			break
		}
	}
	if vmID == "" {
		return nil, errors.New("missing --id in jailer args")
	}

	rootDir := filepath.Join(st.chrootBase, "firecracker", vmID, "root")
	runDir := filepath.Join(rootDir, "run")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, err
	}

	apiSock := filepath.Join(runDir, "firecracker.socket")
	_ = os.Remove(apiSock)
	apiLn, err := net.Listen("unix", apiSock)
	if err != nil {
		return nil, err
	}

	memPayload := make([]byte, 3*uffd.DefaultPageSize)
	copy(memPayload, "C7-E2E-PAGE-0")

	apiSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()

		var body map[string]any
		if len(raw) > 0 {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			_ = dec.Decode(&body)
		}

		if r.Method == http.MethodGet && r.URL.Path == "/version" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": "1.17.0"})
			return
		}
		if r.Method == http.MethodPut && r.URL.Path == "/snapshot/create" {
			snapRel, _ := body["snapshot_path"].(string)
			memRel, _ := body["mem_file_path"].(string)
			snapType, _ := body["snapshot_type"].(string)
			_ = os.WriteFile(filepath.Join(rootDir, snapRel), []byte("vmstate-"+snapType+"-"+vmID), 0o600)
			_ = os.WriteFile(filepath.Join(rootDir, memRel), memPayload, 0o600)
		}
		w.WriteHeader(http.StatusNoContent)
	})}
	go func() {
		_ = apiSrv.Serve(apiLn)
	}()

	vsockPath := filepath.Join(rootDir, "v.sock")
	_ = os.Remove(vsockPath)
	vsockLn, err := net.Listen("unix", vsockPath)
	if err != nil {
		_ = apiSrv.Close()
		_ = apiLn.Close()
		return nil, err
	}

	vmCtx, vmCancel := context.WithCancel(context.Background())
	gs := st.guestState(vmID)

	var (
		muxMu    sync.Mutex
		dataMux  *guestproto.DataMux
		muxReady = make(chan struct{})
		muxOnce  sync.Once
	)
	getDataMux := func(ctx context.Context) (*guestproto.DataMux, error) {
		select {
		case <-muxReady:
			muxMu.Lock()
			m := dataMux
			muxMu.Unlock()
			return m, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-vmCtx.Done():
			return nil, errors.New("vm stopped")
		}
	}

	ctrlSrv := guestproto.NewControlServer(func(hctx context.Context, method string, params json.RawMessage) (any, error) {
		return st.handleGuestRPC(hctx, vmID, gs, getDataMux, method, params)
	}, guestproto.ControlServerOptions{})

	go func() {
		for {
			conn, aErr := vsockLn.Accept()
			if aErr != nil {
				return
			}
			go func(c net.Conn) {
				port, hErr := guestproto.AcceptHybridVsock(c)
				if hErr != nil {
					_ = c.Close()
					return
				}
				switch port {
				case guestproto.DefaultControlPort:
					_ = ctrlSrv.ServeConn(vmCtx, c)
				case guestproto.DefaultDataPort:
					m := guestproto.NewDataMux(c, guestproto.DataMuxOptions{
						MaxFrameBytes:   16 << 10,
						InitialWindow:   64 << 10,
						MaxStreamBuffer: 256 << 10,
					})
					muxMu.Lock()
					dataMux = m
					muxMu.Unlock()
					muxOnce.Do(func() { close(muxReady) })
					<-vmCtx.Done()
					_ = m.Close()
				default:
					_ = c.Close()
				}
			}(conn)
		}
	}()

	proc := &c7FakeVMProc{
		pid:    int(st.nextPID.Add(1)),
		exitCh: make(chan struct{}),
		onKill: func() {
			vmCancel()
			_ = vsockLn.Close()
			_ = apiSrv.Close()
			_ = apiLn.Close()
		},
	}
	return proc, nil
}

func (st *c7E2EStack) handleGuestRPC(
	hctx context.Context,
	sandboxID string,
	gs *c7FakeGuestState,
	getDataMux func(context.Context) (*guestproto.DataMux, error),
	method string,
	params json.RawMessage,
) (any, error) {
	switch method {
	case guestproto.MethodPing:
		return guestproto.PingResponse{PID: 1, Ready: true}, nil

	case guestproto.MethodShutdown:
		return guestproto.ShutdownResponse{Accepted: true}, nil

	case guestproto.MethodMountWorkspace:
		var req guestproto.MountWorkspaceRequest
		if len(params) > 0 {
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
		}
		if id, err := uuid.Parse(req.DiskID); err == nil {
			gs.mu.Lock()
			gs.wsDiskID = id
			gs.wsBranch = req.Branch
			gs.mu.Unlock()
		}
		return guestproto.MountWorkspaceResponse{Mounted: true}, nil

	case guestproto.MethodQuiesce:
		gs.mu.Lock()
		gs.quiesceCalls++
		inos := append([]uint64(nil), gs.pinnedOpenInos...)
		gs.mu.Unlock()
		return guestproto.QuiesceResponse{
			Quiesced:          true,
			CgroupFrozen:      true,
			WorkspaceQuiesced: true,
			FSFrozen:          true,
			PinnedOpenInos:    inos,
		}, nil

	case guestproto.MethodThaw:
		gs.mu.Lock()
		gs.thawCalls++
		gs.mu.Unlock()
		return guestproto.ThawResponse{
			Thawed:           true,
			FSThawed:         true,
			WorkspaceResumed: true,
			CgroupThawed:     true,
		}, nil

	case guestproto.MethodPostRestore:
		var req guestproto.PostRestoreRequest
		if len(params) > 0 {
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
		}
		gs.mu.Lock()
		gs.postRestoreCalls++
		gs.lastPostRestore = req
		var branch string
		var epoch uint64
		if req.Workspace != nil {
			branch = req.Workspace.Branch
			epoch = req.Workspace.WriterEpoch
			if id, err := uuid.Parse(req.Workspace.DiskID); err == nil {
				gs.wsDiskID = id
			}
			gs.wsBranch = branch
		}
		gs.mu.Unlock()
		return guestproto.PostRestoreResponse{
			Restored:         true,
			WorkspaceRebound: req.Workspace != nil,
			Branch:           branch,
			WriterEpoch:      epoch,
			EntropyReseeded:  len(req.EntropySeed) > 0 || req.VMGenID != "",
			ClockSynced:      req.WallClockUnixNano > 0,
			CachesDropped:    req.DropCaches,
			CacheInvalidated: true,
			FSThawed:         true,
			CgroupThawed:     true,
		}, nil

	case guestproto.MethodProcList:
		gs.mu.Lock()
		procs := append([]guestproto.ProcessInfo(nil), gs.procs...)
		gs.mu.Unlock()
		return guestproto.ProcListResponse{Processes: procs}, nil

	case guestproto.MethodExecStart:
		var req guestproto.ExecStartRequest
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, err
		}
		gs.mu.Lock()
		gs.nextProcSeq++
		procID := fmt.Sprintf("proc-%s-%d", sandboxID, gs.nextProcSeq)
		pid := 2000 + gs.nextProcSeq
		outID := gs.nextStreamID
		gs.nextStreamID++
		errID := gs.nextStreamID
		gs.nextStreamID++
		wsDiskID := gs.wsDiskID
		wsBranch := gs.wsBranch
		gateCh := gs.gateCh
		gs.mu.Unlock()

		isGated := len(req.Command) > 0 && req.Command[0] == "wait-gate" && gateCh != nil
		doneCh := make(chan struct{})

		var stdout, stderr []byte
		var exitCode int
		if !isGated {
			stdout, stderr, exitCode = st.evalC7GuestCommand(hctx, wsDiskID, wsBranch, req.Command)
			close(doneCh)
		}

		gs.mu.Lock()
		gs.execProcs[procID] = &c7FakeExecProc{
			info: guestproto.ProcessInfo{
				ProcID:     procID,
				PID:        pid,
				Command:    append([]string(nil), req.Command...),
				State:      "exited",
				ExitCode:   exitCode,
				Background: req.Background,
			},
			exitCode: exitCode,
			doneCh:   doneCh,
		}
		gs.mu.Unlock()

		if !req.Background {
			dm, dmErr := getDataMux(hctx)
			if dmErr != nil {
				return nil, dmErr
			}
			outStream := dm.OpenStream(outID)
			errStream := dm.OpenStream(errID)
			go func() {
				if isGated {
					<-gateCh
					_, _ = outStream.WriteContext(context.Background(), []byte("gate-released\n"))
					close(doneCh)
				} else {
					if len(stdout) > 0 {
						_, _ = outStream.WriteContext(hctx, stdout)
					}
					if len(stderr) > 0 {
						_, _ = errStream.WriteContext(hctx, stderr)
					}
				}
				_ = outStream.CloseWrite()
				_ = errStream.CloseWrite()
			}()
		}

		return guestproto.ExecStartResponse{
			ProcID:         procID,
			PID:            pid,
			StdoutStreamID: outID,
			StderrStreamID: errID,
		}, nil

	case guestproto.MethodProcWait:
		var req guestproto.ProcWaitRequest
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, err
		}
		gs.mu.Lock()
		fp, ok := gs.execProcs[req.ProcID]
		gs.mu.Unlock()
		if !ok {
			return nil, errors.New("process not found")
		}
		select {
		case <-fp.doneCh:
		case <-hctx.Done():
			return nil, hctx.Err()
		}
		return guestproto.ProcWaitResponse{
			ProcID:   fp.info.ProcID,
			PID:      fp.info.PID,
			ExitCode: fp.exitCode,
			Signal:   fp.signal,
			Exited:   true,
		}, nil

	default:
		return nil, guestproto.ErrMethodNotFound
	}
}

func (st *c7E2EStack) evalC7GuestCommand(
	ctx context.Context,
	wsDiskID uuid.UUID,
	wsBranch string,
	cmd []string,
) (stdout, stderr []byte, exitCode int) {
	if len(cmd) >= 3 && (cmd[0] == "write" || cmd[0] == "write-suid") && wsDiskID != uuid.Nil && wsBranch != "" {
		mode := uint32(0o644)
		if cmd[0] == "write-suid" {
			mode = 0o4755
		}
		if _, err := st.writeWorkspaceFileWithMode(ctx, wsDiskID, wsBranch, cmd[1], mode, []byte(cmd[2])); err != nil {
			return nil, []byte(err.Error() + "\n"), 1
		}
		return []byte("wrote:" + cmd[1] + "\n"), nil, 0
	}
	if len(cmd) >= 2 && cmd[0] == "read" && wsDiskID != uuid.Nil && wsBranch != "" {
		data, err := st.readWorkspaceFile(ctx, wsDiskID, wsBranch, cmd[1])
		if err != nil {
			return nil, []byte(err.Error() + "\n"), 1
		}
		return data, nil, 0
	}
	return []byte("exec-ok:" + strings.Join(cmd, " ") + "\n"), nil, 0
}

func (st *c7E2EStack) writeWorkspaceFileWithMode(
	ctx context.Context,
	diskID uuid.UUID,
	branch, name string,
	mode uint32,
	data []byte,
) (uint64, error) {
	branches, err := st.node.ListBranches(ctx, diskID)
	if err != nil {
		return 0, err
	}
	var epoch uint64
	for _, b := range branches {
		if b.Name == branch {
			epoch = b.WriterEpoch
			break
		}
	}
	wctx := disk.WithWriterEpoch(ctx, epoch)
	backend := disk.NewBranchBackend(st.node, diskID, branch)
	ino, err := backend.Create(wctx, disk.RootIno, name, disk.ModeRegular|mode, 0, 0)
	if errors.Is(err, disk.ErrExist) {
		_, ino, err = backend.Lookup(wctx, disk.RootIno, name)
	}
	if err != nil {
		return 0, err
	}
	zero := uint64(0)
	if _, err = backend.SetAttr(wctx, ino.Ino, disk.SetAttrReq{Size: &zero}); err != nil {
		return 0, err
	}
	if _, _, err = backend.WriteWithOptions(wctx, ino.Ino, 0, data, disk.WriteOptions{}); err != nil {
		return 0, err
	}
	fullMode := disk.ModeRegular | mode
	if _, err = backend.SetAttr(wctx, ino.Ino, disk.SetAttrReq{Mode: &fullMode}); err != nil {
		return 0, err
	}
	return ino.Ino, nil
}

func (st *c7E2EStack) readWorkspaceFile(ctx context.Context, diskID uuid.UUID, branch, name string) ([]byte, error) {
	backend := disk.NewBranchBackend(st.node, diskID, branch)
	_, ino, err := backend.Lookup(ctx, disk.RootIno, name)
	if err != nil {
		return nil, err
	}
	return backend.ReadInto(ctx, ino.Ino, 0, 64<<10, nil)
}

func (st *c7E2EStack) lookupWorkspaceInode(ctx context.Context, diskID uuid.UUID, branch, name string) (disk.Inode, error) {
	backend := disk.NewBranchBackend(st.node, diskID, branch)
	_, ino, err := backend.Lookup(ctx, disk.RootIno, name)
	return ino, err
}

type c7CLISandboxJSON struct {
	SandboxID           string `json:"sandbox_id"`
	State               string `json:"state"`
	RootFSDiskID        string `json:"rootfs_disk_id"`
	RootFSBranch        string `json:"rootfs_branch"`
	OwnsRootFSDisk      bool   `json:"owns_rootfs_disk"`
	WorkspaceDiskID     string `json:"workspace_disk_id"`
	WorkspaceBranch     string `json:"workspace_branch"`
	OwnsWorkspaceDisk   bool   `json:"owns_workspace_disk"`
	HibernateSnapshotID string `json:"hibernate_snapshot_id"`
	SourceSnapshotID    string `json:"source_snapshot_id"`
	ParentSandboxID     string `json:"parent_sandbox_id"`
}

type c7CLISnapshotJSON struct {
	SnapshotID        string `json:"snapshot_id"`
	ParentSnapshotID  string `json:"parent_snapshot_id"`
	SandboxID         string `json:"sandbox_id"`
	Kind              string `json:"kind"`
	MemMode           string `json:"mem_mode"`
	State             string `json:"state"`
	RootFSCommitID    string `json:"rootfs_commit_id"`
	WorkspaceCommitID string `json:"workspace_commit_id"`
}

type c7CLIExecJSON struct {
	ProcID     string `json:"proc_id"`
	PID        int32  `json:"pid"`
	SnapshotID string `json:"snapshot_id"`
	ExitCode   int32  `json:"exit_code"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
}

type c7CLIForkJSON struct {
	SnapshotID string             `json:"snapshot_id"`
	Sandboxes  []c7CLISandboxJSON `json:"sandboxes"`
}

type c7CLIMergeJSON struct {
	SourceSandboxID string `json:"source_sandbox_id"`
	TargetSandboxID string `json:"target_sandbox_id"`
	DryRun          bool   `json:"dry_run"`
	StripPrivBits   bool   `json:"strip_priv_bits"`
	StrippedCount   uint64 `json:"stripped_count"`
	TargetRebound   bool   `json:"target_rebound"`
}

type c7CLIRewindJSON struct {
	ModeUsed    string            `json:"mode_used"`
	VMRestarted bool              `json:"vm_restarted"`
	Sandbox     *c7CLISandboxJSON `json:"sandbox"`
}

type c7CLIHibernateJSON struct {
	Sandbox  *c7CLISandboxJSON  `json:"sandbox"`
	Snapshot *c7CLISnapshotJSON `json:"snapshot"`
}

func TestC7Step55_Lifecycle_CreateExecAutoCheckpointExplicitCheckpointAndSnapshots(t *testing.T) {
	st := newC7E2EStack(t, 0)

	var created c7CLISandboxJSON
	code, _, stderr := st.runCLIJSON(&created, "sandbox", "create", "sb-ckpt")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "running", created.State)

	var execWS c7CLIExecJSON
	code, _, stderr = st.runCLIJSON(&execWS, "sandbox", "exec", "sb-ckpt", "--auto-checkpoint", "--", "write", "app.txt", "v1\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.NotEmpty(t, execWS.SnapshotID, "exec --auto-checkpoint must emit snapshot_id")
	require.Equal(t, "wrote:app.txt\n", execWS.Stdout)

	code, humanOut, humanErr := st.runCLI("sandbox", "exec", "sb-ckpt", "--auto-checkpoint", "--auto-checkpoint-mode", "full_vm", "--", "echo", "hello")
	require.Equal(t, 0, code, "stderr=%s", humanErr)
	require.Equal(t, "exec-ok:echo hello\n", humanOut, "stdout must remain clean when auto-checkpoint runs in human mode")
	require.Contains(t, humanErr, "Auto-checkpoint snapshot:")

	var explicitSnap c7CLISnapshotJSON
	code, _, stderr = st.runCLIJSON(&explicitSnap, "sandbox", "checkpoint", "sb-ckpt", "--label", "release-1")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "ready", explicitSnap.State)
	require.Equal(t, "checkpoint", explicitSnap.Kind)
	require.NotEmpty(t, explicitSnap.SnapshotID)
	require.NotEmpty(t, explicitSnap.RootFSCommitID)
	require.NotEmpty(t, explicitSnap.WorkspaceCommitID)

	var snapList struct {
		Snapshots []c7CLISnapshotJSON `json:"snapshots"`
	}
	code, _, stderr = st.runCLIJSON(&snapList, "sandbox", "snapshots", "--sandbox", "sb-ckpt", "--state", "ready")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.GreaterOrEqual(t, len(snapList.Snapshots), 2)

	foundExplicit := false
	for _, s := range snapList.Snapshots {
		require.Equal(t, "ready", s.State)
		if s.SnapshotID == explicitSnap.SnapshotID {
			foundExplicit = true
		}
	}
	require.True(t, foundExplicit, "explicit checkpoint must appear in ready snapshots list")
}

func TestC7Step55_ForkMany_IndependentChildrenAndAtomicMidFanoutRollback(t *testing.T) {
	ctx := context.Background()
	st := newC7E2EStack(t, 0)

	var parent c7CLISandboxJSON
	code, _, stderr := st.runCLIJSON(&parent, "sandbox", "create", "sb-fm-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-fm-parent", "--", "write", "base.txt", "parent-base\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var forkRes c7CLIForkJSON
	code, _, stderr = st.runCLIJSON(&forkRes, "sandbox", "fork-many", "sb-fm-parent", "--count", "2", "--prefix", "worker")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.NotEmpty(t, forkRes.SnapshotID)
	require.Len(t, forkRes.Sandboxes, 2)

	c1 := forkRes.Sandboxes[0]
	c2 := forkRes.Sandboxes[1]
	require.Equal(t, "worker-1", c1.SandboxID)
	require.Equal(t, "worker-2", c2.SandboxID)
	require.False(t, c1.OwnsRootFSDisk)
	require.False(t, c1.OwnsWorkspaceDisk)
	require.False(t, c2.OwnsRootFSDisk)
	require.False(t, c2.OwnsWorkspaceDisk)
	require.Equal(t, parent.WorkspaceDiskID, c1.WorkspaceDiskID)
	require.Equal(t, parent.WorkspaceDiskID, c2.WorkspaceDiskID)
	require.Equal(t, "sb-fm-parent", c1.ParentSandboxID)
	require.Equal(t, forkRes.SnapshotID, c1.SourceSnapshotID)
	require.NotEqual(t, c1.WorkspaceBranch, c2.WorkspaceBranch)

	code, _, stderr = st.runCLI("sandbox", "exec", "worker-1", "--", "write", "only-1.txt", "alpha\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "exec", "worker-2", "--", "write", "only-2.txt", "beta\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	authVC, err := rpc.NewVolumeContentClient(rpc.ClientConfig{
		Endpoint: st.endpoint,
		Token:    st.bearerToken,
	})
	require.NoError(t, err)
	defer authVC.CloseIdleConnections()

	f1, err := authVC.ReadSandboxFile(ctx, "worker-1", "only-1.txt", rpc.VolumeContentReadOptions{})
	require.NoError(t, err)
	b1, err := io.ReadAll(f1.Body)
	require.NoError(t, err)
	require.NoError(t, f1.Body.Close())
	require.Equal(t, "alpha\n", string(b1))

	_, err = authVC.ReadSandboxFile(ctx, "worker-1", "only-2.txt", rpc.VolumeContentReadOptions{})
	require.Error(t, err, "worker-1 must NOT see worker-2 writes")

	f2, err := authVC.ReadSandboxFile(ctx, "worker-2", "only-2.txt", rpc.VolumeContentReadOptions{})
	require.NoError(t, err)
	b2, err := io.ReadAll(f2.Body)
	require.NoError(t, err)
	require.NoError(t, f2.Body.Close())
	require.Equal(t, "beta\n", string(b2))

	var snapsBefore struct {
		Snapshots []c7CLISnapshotJSON `json:"snapshots"`
	}
	code, _, stderr = st.runCLIJSON(&snapsBefore, "sandbox", "snapshots", "--sandbox", "sb-fm-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	wsUUID := uuid.MustParse(parent.WorkspaceDiskID)
	rootfsUUID := uuid.MustParse(parent.RootFSDiskID)
	wsBranchesBefore, err := st.node.ListBranches(ctx, wsUUID)
	require.NoError(t, err)
	rootfsBranchesBefore, err := st.node.ListBranches(ctx, rootfsUUID)
	require.NoError(t, err)

	var restoreAttempt atomic.Int32
	st.setRestoreHook(func(_ context.Context, _ firecracker.RestoreSpec) error {
		if restoreAttempt.Add(1) == 2 {
			return errors.New("injected mid-fanout restore failure")
		}
		return nil
	})
	defer st.setRestoreHook(nil)

	code, _, stderr = st.runCLI("sandbox", "fork-many", "sb-fm-parent", "--targets", "rb-1,rb-2,rb-3")
	require.NotEqual(t, 0, code)
	require.Contains(t, stderr, "injected mid-fanout restore failure")

	code, _, _ = st.runCLI("sandbox", "get", "rb-1")
	require.NotEqual(t, 0, code, "first partial child must be rolled back completely")

	var snapsAfter struct {
		Snapshots []c7CLISnapshotJSON `json:"snapshots"`
	}
	code, _, stderr = st.runCLIJSON(&snapsAfter, "sandbox", "snapshots", "--sandbox", "sb-fm-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Len(t, snapsAfter.Snapshots, len(snapsBefore.Snapshots), "implicit fork_base snapshot must be rolled back on mid-fanout failure")

	wsBranchesAfter, err := st.node.ListBranches(ctx, wsUUID)
	require.NoError(t, err)
	require.Len(t, wsBranchesAfter, len(wsBranchesBefore), "forked workspace branches must be deleted on atomic rollback")

	rootfsBranchesAfter, err := st.node.ListBranches(ctx, rootfsUUID)
	require.NoError(t, err)
	require.Len(t, rootfsBranchesAfter, len(rootfsBranchesBefore), "forked rootfs branches must be deleted on atomic rollback")
}

func TestC7Step55_ZeroVMDiffPatch_ComparesStoppedSandboxesWithoutBootingVM(t *testing.T) {
	st := newC7E2EStack(t, 0)

	code, _, stderr := st.runCLI("sandbox", "create", "sb-diff-a")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-diff-a", "--", "write", "readme.txt", "line-shared\nline-from-a\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "fork", "sb-diff-a", "--as", "sb-diff-b")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-diff-b", "--", "write", "readme.txt", "line-shared\nline-from-b\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "exec", "sb-diff-b", "--", "write", "added.txt", "new-file\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "checkpoint", "sb-diff-a", "--label", "seal-a")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "checkpoint", "sb-diff-b", "--label", "seal-b")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "stop", "sb-diff-a")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "stop", "sb-diff-b")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, 0, st.blkDrv.activeCount())

	startsBefore := st.startCount.Load()
	restoresBefore := st.restoreCount.Load()

	code, diffOut, stderr := st.runCLI("sandbox", "diff", "sb-diff-a..sb-diff-b", "--patch")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Contains(t, diffOut, "Target Sandbox: sb-diff-a")
	require.Contains(t, diffOut, "Source Sandbox: sb-diff-b")
	require.Contains(t, diffOut, "-line-from-a")
	require.Contains(t, diffOut, "+line-from-b")
	require.Contains(t, diffOut, "+new-file")

	require.Equal(t, startsBefore, st.startCount.Load(), "zero-VM diff must not boot any VM")
	require.Equal(t, restoresBefore, st.restoreCount.Load(), "zero-VM diff must not restore any VM")
}

func TestC7Step55_LiveTargetMerge_DefaultStripPrivBitsAndRebindsRunningParent(t *testing.T) {
	ctx := context.Background()
	st := newC7E2EStack(t, 0)

	var parent c7CLISandboxJSON
	code, _, stderr := st.runCLIJSON(&parent, "sandbox", "create", "sb-mg-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-mg-parent", "--", "write", "shared.txt", "base\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "fork", "sb-mg-parent", "--as", "sb-mg-child")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-mg-parent", "--", "write", "shared.txt", "parent-edit\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "exec", "sb-mg-child", "--", "write", "shared.txt", "child-win\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "exec", "sb-mg-child", "--", "write-suid", "priv.bin", "suid-payload\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var dryRes c7CLIMergeJSON
	code, _, stderr = st.runCLIJSON(
		&dryRes,
		"sandbox", "merge", "sb-mg-child",
		"--into", "sb-mg-parent",
		"--auto-seal",
		"--strategy", "fail",
		"--resolve", "shared.txt=theirs",
		"--dry-run",
	)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.True(t, dryRes.DryRun)
	require.True(t, dryRes.StripPrivBits, "merge must default --strip-priv-bits=true")
	require.Equal(t, uint64(1), dryRes.StrippedCount)
	require.False(t, dryRes.TargetRebound)

	wsUUID := uuid.MustParse(parent.WorkspaceDiskID)
	beforeData, err := st.readWorkspaceFile(ctx, wsUUID, parent.WorkspaceBranch, "shared.txt")
	require.NoError(t, err)
	require.Equal(t, "parent-edit\n", string(beforeData))

	rebindsBefore, _ := st.guestState("sb-mg-parent").snapshotPostRestore()

	var mergeRes c7CLIMergeJSON
	code, _, stderr = st.runCLIJSON(
		&mergeRes,
		"sandbox", "merge", "sb-mg-child",
		"--into", "sb-mg-parent",
		"--auto-seal",
		"--strategy", "fail",
		"--resolve", "shared.txt=theirs",
	)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.False(t, mergeRes.DryRun)
	require.True(t, mergeRes.StripPrivBits)
	require.Equal(t, uint64(1), mergeRes.StrippedCount)
	require.True(t, mergeRes.TargetRebound, "live-target merge must rebind running parent FUSE session")

	rebindsAfter, lastPost := st.guestState("sb-mg-parent").snapshotPostRestore()
	require.Greater(t, rebindsAfter, rebindsBefore)
	require.True(t, lastPost.DropCaches, "live-target merge must drop guest caches on rebind")
	require.NotNil(t, lastPost.Workspace)
	require.Equal(t, parent.WorkspaceBranch, lastPost.Workspace.Branch)

	afterData, err := st.readWorkspaceFile(ctx, wsUUID, parent.WorkspaceBranch, "shared.txt")
	require.NoError(t, err)
	require.Equal(t, "child-win\n", string(afterData))

	privIno, err := st.lookupWorkspaceInode(ctx, wsUUID, parent.WorkspaceBranch, "priv.bin")
	require.NoError(t, err)
	require.Zero(t, privIno.Mode&(disk.ModeSetUID|disk.ModeSetGID), "SUID/SGID bits must be stripped by default")
}

func TestC7Step55_SafeRewind_FastOnlinePathConflictRefusalAndExplicitVMRestart(t *testing.T) {
	ctx := context.Background()
	st := newC7E2EStack(t, 0)

	var sb c7CLISandboxJSON
	code, _, stderr := st.runCLIJSON(&sb, "sandbox", "create", "sb-rw")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-rw", "--", "write", "file.txt", "v1\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var baseSnap c7CLISnapshotJSON
	code, _, stderr = st.runCLIJSON(&baseSnap, "sandbox", "checkpoint", "sb-rw", "--label", "rw-base")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-rw", "--", "write", "file.txt", "v2\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	code, _, stderr = st.runCLI("sandbox", "exec", "sb-rw", "--", "write", "temp.txt", "scratch\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	restoresBefore := st.restoreCount.Load()
	var fastRes c7CLIRewindJSON
	code, _, stderr = st.runCLIJSON(&fastRes, "sandbox", "rewind", "sb-rw", "--snapshot", baseSnap.SnapshotID)
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "fs", fastRes.ModeUsed)
	require.False(t, fastRes.VMRestarted)
	require.Equal(t, restoresBefore, st.restoreCount.Load(), "fast online workspace rewind must not restart VM")

	wsUUID := uuid.MustParse(sb.WorkspaceDiskID)
	gotV1, err := st.readWorkspaceFile(ctx, wsUUID, sb.WorkspaceBranch, "file.txt")
	require.NoError(t, err)
	require.Equal(t, "v1\n", string(gotV1))
	_, err = st.readWorkspaceFile(ctx, wsUUID, sb.WorkspaceBranch, "temp.txt")
	require.ErrorIs(t, err, disk.ErrNotFound)

	fileIno, err := st.lookupWorkspaceInode(ctx, wsUUID, sb.WorkspaceBranch, "file.txt")
	require.NoError(t, err)
	code, _, stderr = st.runCLI("sandbox", "exec", "sb-rw", "--", "write", "file.txt", "v3-pinned\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	gs := st.guestState("sb-rw")
	gs.setPinnedOpenInos([]uint64{fileIno.Ino})

	code, _, stderr = st.runCLI("sandbox", "rewind", "sb-rw", "--snapshot", baseSnap.SnapshotID)
	require.NotEqual(t, 0, code, "rewind must refuse silent VM restart on PinnedOpenInos conflict")
	require.Contains(t, stderr, strconv.FormatUint(fileIno.Ino, 10))
	require.Contains(t, stderr, "--allow-vm-restart")
	require.Equal(t, restoresBefore, st.restoreCount.Load())

	gs.setPinnedOpenInos(nil)

	rootfsUUID := uuid.MustParse(sb.RootFSDiskID)
	rootfsBranches, err := st.node.ListBranches(ctx, rootfsUUID)
	require.NoError(t, err)
	var rootEpoch uint64
	for _, b := range rootfsBranches {
		if b.Name == sb.RootFSBranch {
			rootEpoch = b.WriterEpoch
			break
		}
	}
	_, err = st.node.WriteBlock(disk.WithWriterEpoch(ctx, rootEpoch), rootfsUUID, sb.RootFSBranch, 0, make([]byte, 4096))
	require.NoError(t, err)

	code, _, stderr = st.runCLI("sandbox", "rewind", "sb-rw", "--snapshot", baseSnap.SnapshotID, "--mode", "fs")
	require.NotEqual(t, 0, code, "KindRootFS must NEVER use online ResetBranchOnline")
	require.Contains(t, stderr, "--allow-vm-restart")
	require.Equal(t, restoresBefore, st.restoreCount.Load())

	code, _, stderr = st.runCLI("sandbox", "rewind", "sb-rw", "--snapshot", baseSnap.SnapshotID)
	require.NotEqual(t, 0, code, "auto rewind must refuse silent VM restart when RootFS changed without --allow-vm-restart")
	require.Contains(t, stderr, "--allow-vm-restart")
	require.Equal(t, restoresBefore, st.restoreCount.Load())

	var vmRes c7CLIRewindJSON
	code, _, stderr = st.runCLIJSON(&vmRes, "sandbox", "rewind", "sb-rw", "--snapshot", baseSnap.SnapshotID, "--allow-vm-restart")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "vm", vmRes.ModeUsed)
	require.True(t, vmRes.VMRestarted)
	require.NotNil(t, vmRes.Sandbox)
	require.Equal(t, "running", vmRes.Sandbox.State)
	require.Equal(t, restoresBefore+1, st.restoreCount.Load())

	gotAfterVM, err := st.readWorkspaceFile(ctx, wsUUID, sb.WorkspaceBranch, "file.txt")
	require.NoError(t, err)
	require.Equal(t, "v1\n", string(gotAfterVM))
}

func TestC7Step55_HibernateWakeAutoWakeAndIdleReaper(t *testing.T) {
	ctx := context.Background()
	st := newC7E2EStack(t, 5*time.Minute)

	var sb c7CLISandboxJSON
	code, _, stderr := st.runCLIJSON(&sb, "sandbox", "create", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "exec", "sb-hib", "--", "write", "state.txt", "before-hib\n")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var hibRes c7CLIHibernateJSON
	code, _, stderr = st.runCLIJSON(&hibRes, "sandbox", "hibernate", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.NotNil(t, hibRes.Sandbox)
	require.Equal(t, "hibernated", hibRes.Sandbox.State)
	require.NotEmpty(t, hibRes.Sandbox.HibernateSnapshotID)
	require.Equal(t, 0, st.blkDrv.activeCount(), "hibernate must detach ublk devices")

	_, err := st.node.GetDisk(ctx, uuid.MustParse(sb.RootFSDiskID))
	require.NoError(t, err)
	_, err = st.node.GetDisk(ctx, uuid.MustParse(sb.WorkspaceDiskID))
	require.NoError(t, err)

	restoresBefore := st.restoreCount.Load()

	var gotHib c7CLISandboxJSON
	code, _, stderr = st.runCLIJSON(&gotHib, "sandbox", "get", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "hibernated", gotHib.State)

	var lsRes struct {
		Sandboxes []c7CLISandboxJSON `json:"sandboxes"`
	}
	code, _, stderr = st.runCLIJSON(&lsRes, "sandbox", "ls")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Len(t, lsRes.Sandboxes, 1)
	require.Equal(t, "hibernated", lsRes.Sandboxes[0].State)

	code, _, stderr = st.runCLI("sandbox", "ps", "sb-hib")
	require.NotEqual(t, 0, code, "read-only ps must fail closed on hibernated sandbox")
	require.Contains(t, stderr, "hibernated")
	require.Contains(t, stderr, "bowl sandbox wake")
	require.Equal(t, restoresBefore, st.restoreCount.Load(), "read-only get/ls/ps must NOT auto-wake")

	code, readOut, stderr := st.runCLI("sandbox", "exec", "sb-hib", "--", "read", "state.txt")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "before-hib\n", readOut)
	require.Equal(t, restoresBefore+1, st.restoreCount.Load(), "mutating exec must transparently single-flight auto-wake")

	var gotAwake c7CLISandboxJSON
	code, _, stderr = st.runCLIJSON(&gotAwake, "sandbox", "get", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "running", gotAwake.State)

	code, _, stderr = st.runCLI("sandbox", "hibernate", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var wakeRes c7CLISandboxJSON
	code, _, stderr = st.runCLIJSON(&wakeRes, "sandbox", "wake", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "running", wakeRes.State)

	gs := st.guestState("sb-hib")
	gateCh := make(chan struct{})
	gs.setExecGate(gateCh)
	gs.setProcs([]guestproto.ProcessInfo{
		{ProcID: "bg-1", PID: 77, State: "running", Background: true},
	})

	sess, err := st.mgr.ExecStream(ctx, "sb-hib", sandbox.ExecRequest{Command: []string{"wait-gate"}})
	require.NoError(t, err)

	st.mgr.StartIdleReaper(ctx)
	defer st.mgr.StopIdleReaper()

	st.clock.Advance(10 * time.Minute)
	time.Sleep(60 * time.Millisecond)

	var stillRunning c7CLISandboxJSON
	code, _, stderr = st.runCLIJSON(&stillRunning, "sandbox", "get", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "running", stillRunning.State, "idle reaper must NOT hibernate while activeOps > 0")

	close(gateCh)
	_, _ = io.ReadAll(sess.Stdout)
	require.NoError(t, sess.Close())

	st.clock.Advance(10 * time.Minute)
	time.Sleep(60 * time.Millisecond)

	code, _, stderr = st.runCLIJSON(&stillRunning, "sandbox", "get", "sb-hib")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "running", stillRunning.State, "idle reaper must NOT hibernate while guest ProcList reports running process")

	gs.setProcs([]guestproto.ProcessInfo{
		{ProcID: "bg-1", PID: 77, State: "exited", Background: true},
	})

	require.Eventually(t, func() bool {
		var cur c7CLISandboxJSON
		c, _, _ := st.runCLIJSON(&cur, "sandbox", "get", "sb-hib")
		return c == 0 && cur.State == "hibernated"
	}, 2*time.Second, 20*time.Millisecond, "idle reaper must hibernate sandbox once idle >= IdleTimeout, activeOps == 0, and zero running guest procs")
}

func TestC7Step55_SharedDiskSnapshotLeaseProtectionAndRestartReconciliation(t *testing.T) {
	ctx := context.Background()
	st := newC7E2EStack(t, 0)

	var parent c7CLISandboxJSON
	code, _, stderr := st.runCLIJSON(&parent, "sandbox", "create", "sb-gd-parent")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	var forkRes c7CLIForkJSON
	code, _, stderr = st.runCLIJSON(&forkRes, "sandbox", "fork", "sb-gd-parent", "--as", "sb-gd-child")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Len(t, forkRes.Sandboxes, 1)

	var hibChild c7CLIHibernateJSON
	code, _, stderr = st.runCLIJSON(&hibChild, "sandbox", "hibernate", "sb-gd-child")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	require.Equal(t, "hibernated", hibChild.Sandbox.State)
	hibSnapID := hibChild.Sandbox.HibernateSnapshotID
	require.NotEmpty(t, hibSnapID)

	code, _, stderr = st.runCLI("sandbox", "rm", "sb-gd-parent", "--delete-disks", "--yes")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	_, err := st.node.GetDisk(ctx, uuid.MustParse(parent.RootFSDiskID))
	require.NoError(t, err, "parent rm --delete-disks must NOT wipe shared rootfs disk while hibernated child references it")
	_, err = st.node.GetDisk(ctx, uuid.MustParse(parent.WorkspaceDiskID))
	require.NoError(t, err, "parent rm --delete-disks must NOT wipe shared workspace disk while hibernated child references it")

	code, _, stderr = st.runCLI("sandbox", "snapshot-rm", hibSnapID)
	require.NotEqual(t, 0, code, "snapshot-rm must fail when pinned by hibernated sandbox")
	require.Contains(t, stderr, "sb-gd-child")

	code, _, stderr = st.runCLI("sandbox", "wake", "sb-gd-child")
	require.Equal(t, 0, code, "stderr=%s", stderr)

	code, _, stderr = st.runCLI("sandbox", "snapshot-rm", hibSnapID)
	require.NotEqual(t, 0, code, "snapshot-rm must fail when pinned by live UFFD pager lease")
	require.Contains(t, stderr, "sb-gd-child")

	var hibChild2 c7CLIHibernateJSON
	code, _, stderr = st.runCLIJSON(&hibChild2, "sandbox", "hibernate", "sb-gd-child")
	require.Equal(t, 0, code, "stderr=%s", stderr)
	keepSnapID := hibChild2.Sandbox.HibernateSnapshotID
	keepSnapRec, err := st.computeStore.GetSnapshot(ctx, keepSnapID)
	require.NoError(t, err)
	require.FileExists(t, keepSnapRec.VMStatePath)
	require.FileExists(t, keepSnapRec.MemFilePath)

	orphanSnapDir := filepath.Join(st.snapDir, "snap-orphan-creating")
	require.NoError(t, os.MkdirAll(orphanSnapDir, 0o700))
	orphanVMState := filepath.Join(orphanSnapDir, "vmstate")
	orphanMem := filepath.Join(orphanSnapDir, "mem")
	require.NoError(t, os.WriteFile(orphanVMState, []byte("orphan-vmstate"), 0o600))
	require.NoError(t, os.WriteFile(orphanMem, []byte("orphan-mem"), 0o600))

	_, err = st.computeStore.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:         "snap-orphan-creating",
		SandboxID:          "sb-gd-child",
		SandboxInstanceUID: uuid.New(),
		Kind:               computestore.SnapshotKindCheckpoint,
		MemMode:            computestore.SnapshotMemModeFull,
		RootFSDiskID:       uuid.MustParse(parent.RootFSDiskID),
		RootFSBranch:       forkRes.Sandboxes[0].RootFSBranch,
		RootFSCommitID:     uuid.New(),
		WorkspaceDiskID:    uuid.MustParse(parent.WorkspaceDiskID),
		WorkspaceBranch:    forkRes.Sandboxes[0].WorkspaceBranch,
		WorkspaceCommitID:  uuid.New(),
		VMStatePath:        orphanVMState,
		MemFilePath:        orphanMem,
		MemSizeMiB:         512,
		VCPUs:              2,
	})
	require.NoError(t, err)

	st.shutdown()

	reopened, err := computestore.Open(computestore.Options{
		Dir:          st.computeDir,
		UIDPoolStart: 120000,
		UIDPoolEnd:   120100,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })

	osCleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		AllowedChrootBaseDir:   st.chrootBase,
		AllowedSnapshotBaseDir: st.snapDir,
		UblkCleaner:            func(_ context.Context, _ int32) error { return nil },
	})
	report, err := reopened.ReconcileOrphans(ctx, computestore.CompositeOrphanCleaner{
		Sandbox:  osCleaner,
		Snapshot: osCleaner,
	})
	require.NoError(t, err)
	require.Equal(t, 1, report.SnapshotsFound)
	require.Equal(t, 1, report.SnapshotsCleaned)

	_, err = reopened.GetSnapshot(ctx, "snap-orphan-creating")
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound, "orphan creating snapshot record must be cleaned")
	require.NoFileExists(t, orphanVMState)
	require.NoFileExists(t, orphanMem)

	preservedChild, err := reopened.GetBySandboxID(ctx, "sb-gd-child")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, preservedChild.State, "valid hibernated sandbox must survive restart reconciliation")
	require.Equal(t, keepSnapID, preservedChild.HibernateSnapshotID)

	preservedSnap, err := reopened.GetSnapshot(ctx, keepSnapID)
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, preservedSnap.State)
	require.FileExists(t, preservedSnap.VMStatePath)
	require.FileExists(t, preservedSnap.MemFilePath)
}
