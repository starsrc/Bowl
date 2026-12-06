//go:build e2e

package compute_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	computeapi "github.com/starsrc/bowl/internal/api/compute"
	e2bapi "github.com/starsrc/bowl/internal/api/e2b"
	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/api/storage"
	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/mcp"
	"github.com/starsrc/bowl/internal/rpc"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/uffd"
)

type c10WorkflowStack struct {
	t           *testing.T
	dir         string
	chrootBase  string
	cgroupRoot  string
	snapDir     string
	computeDir  string
	endpoint    string
	mcpAddr     string
	bearerToken string

	clock         *c7FakeClock
	node          *disk.NodeStore
	blkDrv        *e2eBlkDriver
	blkMgr        *blk.Manager
	computeStore  *computestore.Store
	mgr           *sandbox.Manager
	computeClient computev1connect.ComputeServiceClient
	storageClient storagev1connect.StorageServiceClient
	mcpServer     *mcp.Server
	httpSrv       *http.Server
	serveDone     chan struct{}
	mcpSrv        *http.Server
	mcpDone       chan struct{}

	mu          sync.Mutex
	guestStates map[string]*c7FakeGuestState
	nextPID     atomic.Int32
	stopped     sync.Once
}

func newC10WorkflowStack(t *testing.T, withHTTPServers bool) *c10WorkflowStack {
	t.Helper()

	dir, err := os.MkdirTemp("/tmp", "c10wf-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clock := newC7FakeClock()

	st := &c10WorkflowStack{
		t:           t,
		dir:         dir,
		chrootBase:  filepath.Join(dir, "j"),
		cgroupRoot:  filepath.Join(dir, "cg"),
		snapDir:     filepath.Join(dir, "snaps"),
		computeDir:  filepath.Join(dir, "c"),
		bearerToken: "c10-workflow-bearer-token",
		clock:       clock,
		guestStates: make(map[string]*c7FakeGuestState),
	}
	st.nextPID.Store(81000)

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
		UIDPoolStart: 140000,
		UIDPoolEnd:   142000,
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
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		RestoreChrootPreparer: firecracker.RestoreChrootPreparerFunc(func(_ context.Context, _ firecracker.RestoreSpec, l firecracker.RestoreChrootLayout) error {
			return os.MkdirAll(filepath.Join(l.RootDir, "run"), 0o755)
		}),
		ProcessStarter: firecracker.ProcessStarterFunc(func(_ context.Context, _ string, args []string) (firecracker.ProcessHandle, error) {
			return st.startFakeVMProcess(args)
		}),
		APISocketTimeout: 3 * time.Second,
	})

	st.mgr, err = sandbox.NewManager(sandbox.ManagerOptions{
		Node:                     st.node,
		BlkManager:               st.blkMgr,
		ComputeStore:             st.computeStore,
		Driver:                   driver,
		FirecrackerBin:           "/usr/bin/firecracker",
		JailerBin:                "/usr/bin/jailer",
		KernelPath:               "/var/lib/bowl/vmlinux",
		BaseEROFSPath:            "/var/lib/bowl/base.erofs",
		BaseMountMode:            firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy:        firecracker.CPUTemplateAuto,
		ChrootBaseDir:            st.chrootBase,
		ParentCgroup:             "bowl",
		CgroupRoot:               st.cgroupRoot,
		DefaultVCPUs:             2,
		DefaultMemMiB:            512,
		SnapshotDir:              st.snapDir,
		GlobalBudget:             uffd.NewGlobalBudget(128 << 20),
		RestoreBackend:           firecracker.MemBackendUffd,
		MaxForkFanout:            16,
		PreviewDomain:            "preview.example.com",
		PreviewDefaultVisibility: sandbox.PreviewVisibilityPrivate,
		SocketChown:              func(_ string, _, _ int) error { return nil },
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

	if withHTTPServers {
		authCfg := config.AuthConfig{TokenVal: st.bearerToken}
		computeSrv, cErr := computeapi.New(computeapi.Params{
			Backend:      st.mgr,
			Auth:         authCfg,
			ReadMaxBytes: 128 << 10,
			Logger:       logger,
		})
		require.NoError(t, cErr)
		computePattern, computeHandler := computeSrv.HTTPHandler()

		e2bAuth := httpauth.NewAuthenticator(authCfg)
		e2bHandler, eErr := e2bapi.NewHandler(e2bapi.HandlerOptions{
			Backend:       st.mgr,
			Workspace:     st.node,
			Authenticator: &e2bAuth,
			Now:           clock.Now,
			Logger:        logger,
		})
		require.NoError(t, eErr)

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

		storageSrv, sErr := storage.New(storage.Params{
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
				{
					Pattern:        "/e2b/v1/",
					Handler:        http.StripPrefix("/e2b/v1", e2bHandler),
					ExemptMaxBytes: true,
				},
			},
		})
		require.NoError(t, sErr)

		ln, lErr := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, lErr)
		st.endpoint = "http://" + ln.Addr().String()
		st.httpSrv = storageSrv.HTTPServer()
		st.serveDone = make(chan struct{})
		go func() {
			defer close(st.serveDone)
			_ = st.httpSrv.Serve(ln)
		}()

		st.computeClient, err = rpc.NewComputeClientFromConfig(rpc.ClientConfig{
			Endpoint: st.endpoint,
			Token:    st.bearerToken,
		})
		require.NoError(t, err)
		st.storageClient, err = rpc.NewClientFromConfig(rpc.ClientConfig{
			Endpoint: st.endpoint,
			Token:    st.bearerToken,
		})
		require.NoError(t, err)

		st.mcpServer = mcp.NewServer(mcp.Config{
			Compute:       st.computeClient,
			Storage:       st.storageClient,
			HTTPAuthToken: st.bearerToken,
		})
		mcpLn, mErr := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, mErr)
		st.mcpAddr = mcpLn.Addr().String()
		st.mcpSrv = &http.Server{Handler: st.mcpServer.HTTPHandler()}
		st.mcpDone = make(chan struct{})
		go func() {
			defer close(st.mcpDone)
			_ = st.mcpSrv.Serve(mcpLn)
		}()
	}

	t.Cleanup(st.shutdown)
	return st
}

func (st *c10WorkflowStack) shutdown() {
	st.stopped.Do(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if st.mcpSrv != nil {
			_ = st.mcpSrv.Shutdown(stopCtx)
			<-st.mcpDone
		}
		if st.httpSrv != nil {
			_ = st.httpSrv.Shutdown(stopCtx)
			<-st.serveDone
		}
		_ = st.mgr.StopAll(stopCtx)
		_ = st.blkMgr.DetachAll(stopCtx)
		_ = st.computeStore.Close()
		_ = st.node.Close(stopCtx)
	})
}

func (st *c10WorkflowStack) guestState(sandboxID string) *c7FakeGuestState {
	st.mu.Lock()
	defer st.mu.Unlock()
	gs, ok := st.guestStates[sandboxID]
	if !ok {
		gs = newC7FakeGuestState()
		st.guestStates[sandboxID] = gs
	}
	return gs
}

func (st *c10WorkflowStack) startFakeVMProcess(args []string) (firecracker.ProcessHandle, error) {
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
	copy(memPayload, "C10-WF-PAGE-0")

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

	var proc *c7FakeVMProc
	ctrlSrv := guestproto.NewControlServer(func(hctx context.Context, method string, params json.RawMessage) (any, error) {
		if method == guestproto.MethodShutdown {
			go func() {
				if proc != nil {
					_ = proc.Kill()
				}
			}()
			return guestproto.ShutdownResponse{Accepted: true}, nil
		}
		return st.handleGuestRPC(hctx, vmID, gs, getDataMux, method, params)
	}, guestproto.ControlServerOptions{})

	proc = &c7FakeVMProc{
		pid:    int(st.nextPID.Add(1)),
		exitCh: make(chan struct{}),
		onKill: func() {
			vmCancel()
			_ = vsockLn.Close()
			_ = apiSrv.Close()
			_ = apiLn.Close()
		},
	}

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

	return proc, nil
}

func (st *c10WorkflowStack) handleGuestRPC(
	hctx context.Context,
	sandboxID string,
	gs *c7FakeGuestState,
	getDataMux func(context.Context) (*guestproto.DataMux, error),
	method string,
	params json.RawMessage,
) (any, error) {
	switch method {
	case guestproto.MethodPing:
		return guestproto.PingResponse{PID: 1, Ready: true, WorkspaceMounted: true}, nil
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
		return guestproto.QuiesceResponse{
			Quiesced:          true,
			CgroupFrozen:      true,
			WorkspaceQuiesced: true,
			FSFrozen:          true,
		}, nil
	case guestproto.MethodThaw:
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
			EntropyReseeded:  true,
			ClockSynced:      true,
			CachesDropped:    req.DropCaches,
			CacheInvalidated: true,
			FSThawed:         true,
			CgroupThawed:     true,
		}, nil
	case guestproto.MethodExecStart:
		var req guestproto.ExecStartRequest
		if err := json.Unmarshal(params, &req); err != nil {
			return nil, err
		}
		gs.mu.Lock()
		gs.nextProcSeq++
		procID := fmt.Sprintf("proc-%s-%d", sandboxID, gs.nextProcSeq)
		pid := 3000 + gs.nextProcSeq
		outID := gs.nextStreamID
		gs.nextStreamID++
		errID := gs.nextStreamID
		gs.nextStreamID++
		wsDiskID := gs.wsDiskID
		wsBranch := gs.wsBranch
		gs.mu.Unlock()

		if wsDiskID == uuid.Nil || wsBranch == "" {
			if rec, gErr := st.computeStore.GetBySandboxID(hctx, sandboxID); gErr == nil {
				wsDiskID = rec.WorkspaceDiskID
				wsBranch = rec.WorkspaceBranch
			}
		}

		stdout, stderr, exitCode := st.evalGuestCommand(hctx, wsDiskID, wsBranch, req.Command, req.Stdin)
		doneCh := make(chan struct{})
		close(doneCh)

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
				if len(stdout) > 0 {
					_, _ = outStream.WriteContext(hctx, stdout)
				}
				if len(stderr) > 0 {
					_, _ = errStream.WriteContext(hctx, stderr)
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

func (st *c10WorkflowStack) evalGuestCommand(
	ctx context.Context,
	wsDiskID uuid.UUID,
	wsBranch string,
	cmd []string,
	stdin []byte,
) (stdout, stderr []byte, exitCode int) {
	if len(cmd) == 3 && cmd[0] == "cat" && cmd[1] == "--" && wsDiskID != uuid.Nil && wsBranch != "" {
		data, err := st.readWorkspacePath(ctx, wsDiskID, wsBranch, cmd[2])
		if err != nil {
			return nil, []byte(err.Error() + "\n"), 1
		}
		return data, nil, 0
	}
	if len(cmd) == 5 && cmd[0] == "sh" && cmd[1] == "-c" && cmd[3] == "--" && wsDiskID != uuid.Nil && wsBranch != "" {
		if err := st.writeWorkspacePath(ctx, wsDiskID, wsBranch, cmd[4], stdin); err != nil {
			return nil, []byte(err.Error() + "\n"), 1
		}
		return nil, nil, 0
	}
	return []byte("exec-ok:" + strings.Join(cmd, " ") + "\n"), nil, 0
}

func splitWorkspaceRelPath(raw string) ([]string, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return nil, errors.New("empty workspace path")
	}
	parts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" || p == "." || p == ".." {
			return nil, fmt.Errorf("invalid path segment %q", p)
		}
		out = append(out, p)
	}
	return out, nil
}

func (st *c10WorkflowStack) writeWorkspacePath(ctx context.Context, diskID uuid.UUID, branch, rawPath string, data []byte) error {
	segments, err := splitWorkspaceRelPath(rawPath)
	if err != nil {
		return err
	}
	branches, err := st.node.ListBranches(ctx, diskID)
	if err != nil {
		return err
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
	curIno := disk.RootIno
	for _, dirName := range segments[:len(segments)-1] {
		_, nextIno, lErr := backend.Lookup(wctx, curIno, dirName)
		if errors.Is(lErr, disk.ErrNotFound) {
			nextIno, lErr = backend.Mkdir(wctx, curIno, dirName, disk.ModeDir|0o755, 0, 0)
		}
		if lErr != nil {
			return lErr
		}
		curIno = nextIno.Ino
	}
	fileName := segments[len(segments)-1]
	ino, cErr := backend.Create(wctx, curIno, fileName, disk.ModeRegular|0o644, 0, 0)
	if errors.Is(cErr, disk.ErrExist) {
		_, ino, cErr = backend.Lookup(wctx, curIno, fileName)
	}
	if cErr != nil {
		return cErr
	}
	zero := uint64(0)
	if _, sErr := backend.SetAttr(wctx, ino.Ino, disk.SetAttrReq{Size: &zero}); sErr != nil {
		return sErr
	}
	if len(data) > 0 {
		if _, _, wErr := backend.WriteWithOptions(wctx, ino.Ino, 0, data, disk.WriteOptions{}); wErr != nil {
			return wErr
		}
	}
	return nil
}

func (st *c10WorkflowStack) readWorkspacePath(ctx context.Context, diskID uuid.UUID, branch, rawPath string) ([]byte, error) {
	segments, err := splitWorkspaceRelPath(rawPath)
	if err != nil {
		return nil, err
	}
	backend := disk.NewBranchBackend(st.node, diskID, branch)
	curIno := disk.RootIno
	for _, seg := range segments {
		_, nextIno, lErr := backend.Lookup(ctx, curIno, seg)
		if lErr != nil {
			return nil, lErr
		}
		curIno = nextIno.Ino
	}
	return backend.ReadInto(ctx, curIno, 0, 1<<20, nil)
}

type c10MCPRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

type c10MCPCallToolResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	IsError bool `json:"isError"`
}

type c10MCPStdioClient struct {
	t       *testing.T
	inW     *io.PipeWriter
	scanner *bufio.Scanner
	nextID  int
}

func (c *c10MCPStdioClient) sendNotification(method string) {
	c.t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	})
	require.NoError(c.t, err)
	_, err = c.inW.Write(append(payload, '\n'))
	require.NoError(c.t, err)
}

func (c *c10MCPStdioClient) call(method string, params any) c10MCPRPCResponse {
	c.t.Helper()
	c.nextID++
	reqObj := map[string]any{
		"jsonrpc": "2.0",
		"id":      c.nextID,
		"method":  method,
	}
	if params != nil {
		reqObj["params"] = params
	}
	payload, err := json.Marshal(reqObj)
	require.NoError(c.t, err)
	_, err = c.inW.Write(append(payload, '\n'))
	require.NoError(c.t, err)
	require.True(c.t, c.scanner.Scan(), "stdio scanner stopped: %v", c.scanner.Err())
	var resp c10MCPRPCResponse
	require.NoError(c.t, json.Unmarshal(c.scanner.Bytes(), &resp))
	require.Nil(c.t, resp.Error, "unexpected rpc error for %s: %+v", method, resp.Error)
	return resp
}

func (c *c10MCPStdioClient) callTool(name string, args map[string]any, dst any) {
	c.t.Helper()
	resp := c.call("tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	decodeMCPToolResult(c.t, name, resp.Result, dst)
}

type c10MCPHTTPClient struct {
	t      *testing.T
	url    string
	token  string
	nextID int
}

func (c *c10MCPHTTPClient) call(ctx context.Context, method string, params any) c10MCPRPCResponse {
	c.t.Helper()
	c.nextID++
	reqObj := map[string]any{
		"jsonrpc": "2.0",
		"id":      c.nextID,
		"method":  method,
	}
	if params != nil {
		reqObj["params"] = params
	}
	payload, err := json.Marshal(reqObj)
	require.NoError(c.t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	require.NoError(c.t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://127.0.0.1:3000")
	req.Header.Set("Authorization", "Bearer "+c.token)
	httpResp, err := http.DefaultClient.Do(req)
	require.NoError(c.t, err)
	raw, readErr := io.ReadAll(httpResp.Body)
	_ = httpResp.Body.Close()
	require.NoError(c.t, readErr)
	require.Equal(c.t, http.StatusOK, httpResp.StatusCode, "body=%s", string(raw))

	var resp c10MCPRPCResponse
	require.NoError(c.t, json.Unmarshal(raw, &resp))
	require.Nil(c.t, resp.Error, "unexpected rpc error for %s: %+v", method, resp.Error)
	return resp
}

func (c *c10MCPHTTPClient) callTool(ctx context.Context, name string, args map[string]any, dst any) {
	c.t.Helper()
	resp := c.call(ctx, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	decodeMCPToolResult(c.t, name, resp.Result, dst)
}

func decodeMCPToolResult(t *testing.T, toolName string, raw json.RawMessage, dst any) {
	t.Helper()
	var toolRes c10MCPCallToolResult
	require.NoError(t, json.Unmarshal(raw, &toolRes))
	require.False(t, toolRes.IsError, "tool %s returned error: %+v", toolName, toolRes.Content)
	require.NotEmpty(t, toolRes.Content)
	if dst != nil {
		require.NoError(t, json.Unmarshal([]byte(toolRes.Content[0].Text), dst), "tool=%s text=%s", toolName, toolRes.Content[0].Text)
	}
}

func assertAll15MCPTools(t *testing.T, rawResult json.RawMessage) {
	t.Helper()
	var listRes struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(rawResult, &listRes))
	got := make([]string, 0, len(listRes.Tools))
	for _, tool := range listRes.Tools {
		got = append(got, tool.Name)
	}
	want := []string{
		"sandbox_create",
		"sandbox_get",
		"sandbox_list",
		"sandbox_stop",
		"sandbox_delete",
		"exec",
		"fork_many",
		"checkpoint",
		"diff",
		"merge",
		"rewind",
		"hibernate",
		"wake",
		"read_file",
		"write_file",
	}
	require.ElementsMatch(t, want, got)
}

func TestC10Step78_E2BAndMCPFullWorkflow(t *testing.T) {
	ctx := context.Background()
	st := newC10WorkflowStack(t, true)

	t.Run("1_E2BFullLifecycleJourney", func(t *testing.T) {
		e2bBase := st.endpoint + "/e2b/v1"

		createBody := `{"templateID":"base","timeout":300,"metadata":{"agent":"c10-e2e"}}`
		createReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bBase+"/sandboxes", strings.NewReader(createBody))
		require.NoError(t, err)
		createReq.Header.Set("Content-Type", "application/json")
		createReq.Header.Set("X-API-Key", st.bearerToken)
		createResp, err := http.DefaultClient.Do(createReq)
		require.NoError(t, err)
		var sb e2bapi.SandboxResponse
		require.NoError(t, json.NewDecoder(createResp.Body).Decode(&sb))
		_ = createResp.Body.Close()
		require.Equal(t, http.StatusCreated, createResp.StatusCode)
		require.NotEmpty(t, sb.SandboxID)
		require.Equal(t, "running", sb.State)

		filePayload := "hello-zero-vm-e2b\n"
		putFileReq, err := http.NewRequestWithContext(ctx, http.MethodPut, e2bBase+"/sandboxes/"+sb.SandboxID+"/files?path="+url.QueryEscape("/src/app.txt"), strings.NewReader(filePayload))
		require.NoError(t, err)
		putFileReq.Header.Set("X-API-Key", st.bearerToken)
		putFileResp, err := http.DefaultClient.Do(putFileReq)
		require.NoError(t, err)
		var writeRes e2bapi.WriteFileResponse
		require.NoError(t, json.NewDecoder(putFileResp.Body).Decode(&writeRes))
		_ = putFileResp.Body.Close()
		require.Equal(t, http.StatusOK, putFileResp.StatusCode)
		require.Equal(t, "/src/app.txt", writeRes.Path)
		require.Equal(t, len(filePayload), writeRes.Size)

		getFileReq, err := http.NewRequestWithContext(ctx, http.MethodGet, e2bBase+"/sandboxes/"+sb.SandboxID+"/files?path="+url.QueryEscape("/src/app.txt"), http.NoBody)
		require.NoError(t, err)
		getFileReq.Header.Set("Authorization", "Bearer "+st.bearerToken)
		getFileResp, err := http.DefaultClient.Do(getFileReq)
		require.NoError(t, err)
		gotBytes, readErr := io.ReadAll(getFileResp.Body)
		_ = getFileResp.Body.Close()
		require.NoError(t, readErr)
		require.Equal(t, http.StatusOK, getFileResp.StatusCode)
		require.Equal(t, filePayload, string(gotBytes))

		cmdReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bBase+"/sandboxes/"+sb.SandboxID+"/commands", strings.NewReader(`{"cmd":"echo","args":["e2b-cmd-ok"]}`))
		require.NoError(t, err)
		cmdReq.Header.Set("Content-Type", "application/json")
		cmdReq.Header.Set("X-API-Key", st.bearerToken)
		cmdResp, err := http.DefaultClient.Do(cmdReq)
		require.NoError(t, err)
		var cmdOut e2bapi.RunCommandResponse
		require.NoError(t, json.NewDecoder(cmdResp.Body).Decode(&cmdOut))
		_ = cmdResp.Body.Close()
		require.Equal(t, http.StatusOK, cmdResp.StatusCode)
		require.Equal(t, 0, cmdOut.ExitCode)
		require.Contains(t, cmdOut.Stdout, "e2b-cmd-ok")

		pauseReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bBase+"/sandboxes/"+sb.SandboxID+"/pause", http.NoBody)
		require.NoError(t, err)
		pauseReq.Header.Set("X-API-Key", st.bearerToken)
		pauseResp, err := http.DefaultClient.Do(pauseReq)
		require.NoError(t, err)
		_ = pauseResp.Body.Close()
		require.Equal(t, http.StatusNoContent, pauseResp.StatusCode)

		getPausedReq, err := http.NewRequestWithContext(ctx, http.MethodGet, e2bBase+"/sandboxes/"+sb.SandboxID, http.NoBody)
		require.NoError(t, err)
		getPausedReq.Header.Set("X-API-Key", st.bearerToken)
		getPausedResp, err := http.DefaultClient.Do(getPausedReq)
		require.NoError(t, err)
		var pausedSB e2bapi.SandboxResponse
		require.NoError(t, json.NewDecoder(getPausedResp.Body).Decode(&pausedSB))
		_ = getPausedResp.Body.Close()
		require.Equal(t, http.StatusOK, getPausedResp.StatusCode)
		require.Equal(t, "paused", pausedSB.State)

		getPausedFileReq, err := http.NewRequestWithContext(ctx, http.MethodGet, e2bBase+"/sandboxes/"+sb.SandboxID+"/files?path="+url.QueryEscape("/src/app.txt"), http.NoBody)
		require.NoError(t, err)
		getPausedFileReq.Header.Set("X-API-Key", st.bearerToken)
		getPausedFileResp, err := http.DefaultClient.Do(getPausedFileReq)
		require.NoError(t, err)
		pausedBytes, readErr := io.ReadAll(getPausedFileResp.Body)
		_ = getPausedFileResp.Body.Close()
		require.NoError(t, readErr)
		require.Equal(t, http.StatusOK, getPausedFileResp.StatusCode)
		require.Equal(t, filePayload, string(pausedBytes))

		resumeReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e2bBase+"/sandboxes/"+sb.SandboxID+"/resume", strings.NewReader(`{"timeout":300}`))
		require.NoError(t, err)
		resumeReq.Header.Set("Content-Type", "application/json")
		resumeReq.Header.Set("X-API-Key", st.bearerToken)
		resumeResp, err := http.DefaultClient.Do(resumeReq)
		require.NoError(t, err)
		var resumedSB e2bapi.SandboxResponse
		require.NoError(t, json.NewDecoder(resumeResp.Body).Decode(&resumedSB))
		_ = resumeResp.Body.Close()
		require.Equal(t, http.StatusOK, resumeResp.StatusCode)
		require.Equal(t, "running", resumedSB.State)

		prevReq, err := http.NewRequestWithContext(ctx, http.MethodGet, e2bBase+"/sandboxes/"+sb.SandboxID+"/previews/3000?visibility=token", http.NoBody)
		require.NoError(t, err)
		prevReq.Header.Set("X-API-Key", st.bearerToken)
		prevResp, err := http.DefaultClient.Do(prevReq)
		require.NoError(t, err)
		var prevOut e2bapi.PreviewResponse
		require.NoError(t, json.NewDecoder(prevResp.Body).Decode(&prevOut))
		_ = prevResp.Body.Close()
		require.Equal(t, http.StatusOK, prevResp.StatusCode)
		require.Equal(t, uint16(3000), prevOut.Port)
		require.Equal(t, "token", prevOut.Visibility)
		require.NotEmpty(t, prevOut.Token)
		require.Equal(t, "https://3000-"+sb.SandboxID+".preview.example.com", prevOut.URL)

		delReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, e2bBase+"/sandboxes/"+sb.SandboxID, http.NoBody)
		require.NoError(t, err)
		delReq.Header.Set("X-API-Key", st.bearerToken)
		delResp, err := http.DefaultClient.Do(delReq)
		require.NoError(t, err)
		_ = delResp.Body.Close()
		require.Equal(t, http.StatusNoContent, delResp.StatusCode)
	})

	t.Run("2_MCPStdioAndStreamableHTTPGitForLiveVMs", func(t *testing.T) {
		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		stdioCtx, stdioCancel := context.WithCancel(ctx)
		stdioDone := make(chan error, 1)
		go func() {
			stdioDone <- st.mcpServer.ServeStdio(stdioCtx, inR, outW)
			_ = outW.Close()
		}()
		t.Cleanup(func() {
			_ = inW.Close()
			stdioCancel()
			require.NoError(t, <-stdioDone)
			_ = outR.Close()
		})

		scanner := bufio.NewScanner(outR)
		scanner.Buffer(make([]byte, 0, 64<<10), 4<<20)
		stdioClient := &c10MCPStdioClient{t: t, inW: inW, scanner: scanner}
		httpClient := &c10MCPHTTPClient{t: t, url: "http://" + st.mcpAddr + "/mcp", token: st.bearerToken}

		initStdio := stdioClient.call("initialize", map[string]any{"protocolVersion": mcp.DefaultProtocolVersion})
		var initOut struct {
			ProtocolVersion string `json:"protocolVersion"`
			ServerInfo      struct {
				Name string `json:"name"`
			} `json:"serverInfo"`
		}
		require.NoError(t, json.Unmarshal(initStdio.Result, &initOut))
		require.Equal(t, mcp.DefaultProtocolVersion, initOut.ProtocolVersion)
		require.Equal(t, mcp.ServerName, initOut.ServerInfo.Name)
		stdioClient.sendNotification("notifications/initialized")

		listStdio := stdioClient.call("tools/list", nil)
		assertAll15MCPTools(t, listStdio.Result)

		var createdParent map[string]any
		stdioClient.callTool("sandbox_create", map[string]any{"sandbox_id": "sb-mcp-parent"}, &createdParent)
		require.Equal(t, "running", createdParent["state"])

		var writeParent struct {
			BytesWritten int `json:"bytes_written"`
		}
		stdioClient.callTool("write_file", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"path":       "/app/main.txt",
			"content":    "line1\nline2\n",
		}, &writeParent)
		require.Equal(t, len("line1\nline2\n"), writeParent.BytesWritten)

		var readParent map[string]any
		stdioClient.callTool("read_file", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"path":       "/app/main.txt",
		}, &readParent)
		require.Equal(t, "line1\nline2\n", readParent["content"])

		var execOut struct {
			ExitCode int    `json:"exit_code"`
			Stdout   string `json:"stdout"`
		}
		stdioClient.callTool("exec", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"command":    []string{"echo", "mcp-stdio-exec"},
		}, &execOut)
		require.Equal(t, 0, execOut.ExitCode)
		require.Contains(t, execOut.Stdout, "mcp-stdio-exec")

		var baseCkpt map[string]any
		stdioClient.callTool("checkpoint", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"message":    "base-state",
		}, &baseCkpt)
		baseSnapID := mustMapString(t, baseCkpt, "snapshot_id")
		require.NotEmpty(t, baseSnapID)

		var forkRes struct {
			SnapshotID string `json:"snapshot_id"`
			Sandboxes  []struct {
				SandboxID string `json:"sandbox_id"`
				State     string `json:"state"`
			} `json:"sandboxes"`
		}
		stdioClient.callTool("fork_many", map[string]any{
			"snapshot_id": baseSnapID,
			"count":       4,
			"prefix":      "sb-mcp-child",
		}, &forkRes)
		require.Len(t, forkRes.Sandboxes, 4)
		for _, child := range forkRes.Sandboxes {
			require.Equal(t, "running", child.State)
		}
		child0ID := forkRes.Sandboxes[0].SandboxID

		initHTTP := httpClient.call(ctx, "initialize", map[string]any{"protocolVersion": mcp.DefaultProtocolVersion})
		require.Contains(t, string(initHTTP.Result), mcp.ServerName)
		listHTTP := httpClient.call(ctx, "tools/list", nil)
		assertAll15MCPTools(t, listHTTP.Result)

		var getParent map[string]any
		httpClient.callTool(ctx, "sandbox_get", map[string]any{"sandbox_id": "sb-mcp-parent"}, &getParent)
		require.Equal(t, "running", getParent["state"])

		var listAll struct {
			Sandboxes []map[string]any `json:"sandboxes"`
		}
		httpClient.callTool(ctx, "sandbox_list", map[string]any{}, &listAll)
		require.GreaterOrEqual(t, len(listAll.Sandboxes), 5)

		httpClient.callTool(ctx, "write_file", map[string]any{
			"sandbox_id": child0ID,
			"path":       "/app/main.txt",
			"content":    "line1\nline2-from-child\nline3\n",
		}, nil)
		httpClient.callTool(ctx, "checkpoint", map[string]any{
			"sandbox_id": child0ID,
			"message":    "child-divergent-edit",
		}, nil)

		var diffRes struct {
			Summary struct {
				Added    uint64 `json:"added"`
				Modified uint64 `json:"modified"`
				Deleted  uint64 `json:"deleted"`
			} `json:"summary"`
			Entries []struct {
				Path  string `json:"path"`
				Kind  string `json:"kind"`
				Patch string `json:"patch"`
			} `json:"entries"`
		}
		httpClient.callTool(ctx, "diff", map[string]any{
			"sandbox_id":        child0ID,
			"target_sandbox_id": "sb-mcp-parent",
			"patch":             true,
		}, &diffRes)
		require.Equal(t, uint64(1), diffRes.Summary.Modified)
		require.Len(t, diffRes.Entries, 1)
		require.Contains(t, diffRes.Entries[0].Patch, "--- a/app/main.txt")
		require.Contains(t, diffRes.Entries[0].Patch, "+++ b/app/main.txt")
		require.Contains(t, diffRes.Entries[0].Patch, "-line2")
		require.Contains(t, diffRes.Entries[0].Patch, "+line2-from-child")
		require.Contains(t, diffRes.Entries[0].Patch, "+line3")

		var mergeRes map[string]any
		httpClient.callTool(ctx, "merge", map[string]any{
			"source_sandbox_id": child0ID,
			"target_sandbox_id": "sb-mcp-parent",
		}, &mergeRes)
		require.Equal(t, true, mergeRes["target_rebound"])
		require.NotEmpty(t, mergeRes["commit_id"])

		var readAfterMerge map[string]any
		httpClient.callTool(ctx, "read_file", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"path":       "/app/main.txt",
		}, &readAfterMerge)
		require.Equal(t, "line1\nline2-from-child\nline3\n", readAfterMerge["content"])

		var rewindRes map[string]any
		httpClient.callTool(ctx, "rewind", map[string]any{
			"sandbox_id":  "sb-mcp-parent",
			"snapshot_id": baseSnapID,
		}, &rewindRes)
		require.NotEmpty(t, rewindRes["mode_used"])

		var readAfterRewind map[string]any
		httpClient.callTool(ctx, "read_file", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"path":       "/app/main.txt",
		}, &readAfterRewind)
		require.Equal(t, "line1\nline2\n", readAfterRewind["content"])

		var hibRes struct {
			Sandbox map[string]any `json:"sandbox"`
		}
		httpClient.callTool(ctx, "hibernate", map[string]any{"sandbox_id": "sb-mcp-parent"}, &hibRes)
		require.Equal(t, "hibernated", hibRes.Sandbox["state"])

		var wakeRes map[string]any
		httpClient.callTool(ctx, "wake", map[string]any{"sandbox_id": "sb-mcp-parent"}, &wakeRes)
		require.Equal(t, "running", wakeRes["state"])

		var readAfterWake map[string]any
		httpClient.callTool(ctx, "read_file", map[string]any{
			"sandbox_id": "sb-mcp-parent",
			"path":       "/app/main.txt",
		}, &readAfterWake)
		require.Equal(t, "line1\nline2\n", readAfterWake["content"])

		var stoppedChild map[string]any
		httpClient.callTool(ctx, "sandbox_stop", map[string]any{"sandbox_id": child0ID}, &stoppedChild)
		require.Equal(t, "stopped", stoppedChild["state"])

		for _, child := range forkRes.Sandboxes {
			httpClient.callTool(ctx, "sandbox_delete", map[string]any{"sandbox_id": child.SandboxID}, nil)
		}
		httpClient.callTool(ctx, "sandbox_delete", map[string]any{"sandbox_id": "sb-mcp-parent"}, nil)
	})
}

func percentileDuration(samples []time.Duration, pct float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	idx := max(int(float64(len(sorted)-1)*pct), 0)
	idx = min(idx, len(sorted)-1)
	return sorted[idx]
}

func runCoForkLatencyFanoutGate(t *testing.T, ctx context.Context, mgr *sandbox.Manager, sourceSnapID string, roundsPerFanout int) {
	t.Helper()

	fanouts := []int{2, 4, 8, 16}
	allPerFork := make([]time.Duration, 0, len(fanouts)*roundsPerFanout)

	for _, n := range fanouts {
		perFanout := make([]time.Duration, 0, roundsPerFanout)
		for round := range roundsPerFanout {
			prefix := fmt.Sprintf("cofork-n%d-r%d", n, round)
			start := time.Now()
			res, err := mgr.ForkSandbox(ctx, sandbox.ForkSandboxRequest{
				FromSnapshotID: sourceSnapID,
				Count:          n,
				Prefix:         prefix,
			})
			elapsed := time.Since(start)
			require.NoError(t, err, "fanout=%d round=%d", n, round)
			require.Len(t, res.Sandboxes, n)
			for i := range res.Sandboxes {
				require.Equal(t, computestore.StateRunning, res.Sandboxes[i].State)
			}

			perFork := elapsed / time.Duration(n)
			perFanout = append(perFanout, perFork)
			allPerFork = append(allPerFork, perFork)

			for i := range res.Sandboxes {
				require.NoError(t, mgr.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{
					SandboxID: res.Sandboxes[i].SandboxID,
				}))
			}
		}
		t.Logf("co-fork fanout N=%d (%d rounds): p50=%v p95=%v max=%v",
			n,
			roundsPerFanout,
			percentileDuration(perFanout, 0.50),
			percentileDuration(perFanout, 0.95),
			percentileDuration(perFanout, 1.00),
		)
	}

	p50 := percentileDuration(allPerFork, 0.50)
	p95 := percentileDuration(allPerFork, 0.95)
	maxDur := percentileDuration(allPerFork, 1.00)
	t.Logf("co-fork aggregate per-fork latency (%d fanout runs): p50=%v p95=%v max=%v (gate <50ms)", len(allPerFork), p50, p95, maxDur)
	require.Less(t, p95, 50*time.Millisecond, "co-fork per-fork p95 latency %v exceeded 50ms gate", p95)
}

func TestC10Step78_CoForkLatencyGate_Under50msP95(t *testing.T) {
	ctx := context.Background()
	st := newC10WorkflowStack(t, false)

	src, err := st.mgr.CreateSandbox(ctx, sandbox.CreateSandboxRequest{
		SandboxID: "sb-cofork-src",
	})
	require.NoError(t, err)
	require.NoError(t, st.writeWorkspacePath(ctx, src.WorkspaceDiskID, src.WorkspaceBranch, "/seed.txt", []byte("cofork-seed-v1\n")))

	snap, err := st.mgr.CheckpointSandbox(ctx, sandbox.CheckpointRequest{
		SandboxID: "sb-cofork-src",
		Message:   "cofork-base",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, snap.State)

	runCoForkLatencyFanoutGate(t, ctx, st.mgr, snap.SnapshotID, 3)
}

func TestC10Step78_CoForkKVMLatencyGate_Linux66(t *testing.T) {
	if os.Getenv("BOWL_E2E_KVM") != "1" {
		t.Skip("skipping Linux 6.6+ KVM Co-Fork <50ms p95 hardware probe: set BOWL_E2E_KVM=1 on a Linux 6.6+ KVM host")
	}
	if _, err := os.Stat("/dev/kvm"); err != nil {
		t.Skipf("skipping Linux 6.6+ KVM Co-Fork probe: /dev/kvm unavailable (%v)", err)
	}
	if _, err := os.Stat("/dev/ublk-control"); err != nil {
		t.Skipf("skipping Linux 6.6+ KVM Co-Fork probe: /dev/ublk-control unavailable (%v)", err)
	}

	fcBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_FIRECRACKER_BIN"))
	jailerBin := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_JAILER_BIN"))
	kernelPath := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_KERNEL_PATH"))
	baseEROFS := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_BASE_EROFS_PATH"))
	if fcBin == "" || jailerBin == "" || kernelPath == "" || baseEROFS == "" {
		t.Skip("skipping Linux 6.6+ KVM Co-Fork probe: set BOWL_COMPUTE_FIRECRACKER_BIN, BOWL_COMPUTE_JAILER_BIN, BOWL_COMPUTE_KERNEL_PATH, and BOWL_COMPUTE_BASE_EROFS_PATH")
	}

	_, preflightErr := firecracker.RunPreflight(context.Background(), firecracker.PreflightRequest{
		FirecrackerBin:    fcBin,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
	}, firecracker.DefaultHostProbe())
	require.NoError(t, preflightErr, "Linux 6.6+ KVM preflight must succeed when BOWL_E2E_KVM=1")

	ctx := context.Background()
	tmpDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(tmpDir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)

	blkMgr := blk.NewManager(node, logger)

	computeStore, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(tmpDir, "compute"),
		UIDPoolStart: 145000,
		UIDPoolEnd:   146000,
	})
	require.NoError(t, err)

	chrootBase := strings.TrimSpace(os.Getenv("BOWL_COMPUTE_CHROOT_BASE_DIR"))
	if chrootBase == "" {
		chrootBase = filepath.Join(tmpDir, "jailer")
	}
	snapDir := filepath.Join(tmpDir, "snaps")

	mgr, err := sandbox.NewManager(sandbox.ManagerOptions{
		Node:              node,
		BlkManager:        blkMgr,
		ComputeStore:      computeStore,
		FirecrackerBin:    fcBin,
		JailerBin:         jailerBin,
		KernelPath:        kernelPath,
		BaseEROFSPath:     baseEROFS,
		BaseMountMode:     firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
		ChrootBaseDir:     chrootBase,
		ParentCgroup:      "bowl",
		DefaultVCPUs:      2,
		DefaultMemMiB:     512,
		SnapshotDir:       snapDir,
		GlobalBudget:      uffd.NewGlobalBudget(1 << 30),
		RestoreBackend:    firecracker.MemBackendUffd,
		MaxForkFanout:     16,
		Logger:            logger,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = mgr.StopAll(stopCtx)
		_ = blkMgr.DetachAll(stopCtx)
		_ = computeStore.Close()
		_ = node.Close(stopCtx)
	})

	_, err = mgr.CreateSandbox(ctx, sandbox.CreateSandboxRequest{
		SandboxID: "sb-kvm-cofork-src",
	})
	require.NoError(t, err)

	snap, err := mgr.CheckpointSandbox(ctx, sandbox.CheckpointRequest{
		SandboxID: "sb-kvm-cofork-src",
		Message:   "kvm-cofork-base",
	})
	require.NoError(t, err)

	runCoForkLatencyFanoutGate(t, ctx, mgr, snap.SnapshotID, 2)
}
