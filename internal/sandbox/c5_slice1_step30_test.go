package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/wschan"
)

type fakeBlkHandle struct {
	devID   uint32
	devPath string
	done    chan struct{}
	once    sync.Once
	onStop  func(ctx context.Context) error
}

func (h *fakeBlkHandle) DeviceID() uint32   { return h.devID }
func (h *fakeBlkHandle) DevicePath() string { return h.devPath }
func (h *fakeBlkHandle) Wait() <-chan struct{} {
	return h.done
}

func (h *fakeBlkHandle) Stop(ctx context.Context) error {
	var err error
	h.once.Do(func() {
		if h.onStop != nil {
			err = h.onStop(ctx)
		}
		close(h.done)
	})
	return err
}

type fakeBlkDriver struct {
	mu       sync.Mutex
	nextID   uint32
	onAttach func(devID uint32) error
	onDetach func(ctx context.Context, devID uint32) error
	detached []uint32
}

func (d *fakeBlkDriver) Attach(_ context.Context, _ blk.DeviceConfig, _ blk.IOHandler) (blk.DeviceHandle, error) {
	d.mu.Lock()
	devID := d.nextID
	d.nextID++
	onAttach := d.onAttach
	onDetach := d.onDetach
	d.mu.Unlock()

	if onAttach != nil {
		if err := onAttach(devID); err != nil {
			return nil, err
		}
	}
	return &fakeBlkHandle{
		devID:   devID,
		devPath: "/dev/ublkb" + string(rune('0'+devID)),
		done:    make(chan struct{}),
		onStop: func(ctx context.Context) error {
			d.mu.Lock()
			d.detached = append(d.detached, devID)
			d.mu.Unlock()
			if onDetach != nil {
				return onDetach(ctx, devID)
			}
			return nil
		},
	}, nil
}

func (d *fakeBlkDriver) detachedIDs() []uint32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]uint32(nil), d.detached...)
}

type fakeVMHandle struct {
	pid        int
	layout     firecracker.ChrootLayout
	done       chan struct{}
	exitOnce   sync.Once
	mu         sync.Mutex
	exitErr    error
	stopped    atomic.Bool
	onStop     func(ctx context.Context) error
	onGraceful func(ctx context.Context) error
	onSnapshot func(ctx context.Context, spec firecracker.SnapshotSpec) error
	cpuTmpl    string
	mountMode  string
}

func newFakeVMHandle(pid int, layout firecracker.ChrootLayout) *fakeVMHandle {
	return &fakeVMHandle{
		pid:       pid,
		layout:    layout,
		done:      make(chan struct{}),
		cpuTmpl:   firecracker.CPUTemplateAuto,
		mountMode: firecracker.BaseMountModeVirtioPmem,
	}
}

func (v *fakeVMHandle) PID() int                         { return v.pid }
func (v *fakeVMHandle) Layout() firecracker.ChrootLayout { return v.layout }
func (v *fakeVMHandle) VsockUDSPath() string             { return v.layout.HostVsockUDSPath }
func (v *fakeVMHandle) Done() <-chan struct{}            { return v.done }
func (v *fakeVMHandle) ResolvedCPUTemplate() string      { return v.cpuTmpl }
func (v *fakeVMHandle) BaseMountMode() string            { return v.mountMode }
func (v *fakeVMHandle) ExitErr() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.exitErr
}

func (v *fakeVMHandle) CreateSnapshot(ctx context.Context, spec firecracker.SnapshotSpec) error {
	if v.onSnapshot != nil {
		return v.onSnapshot(ctx, spec)
	}
	if err := os.MkdirAll(filepath.Dir(spec.DestVMStatePath), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(spec.DestVMStatePath, []byte("vmstate-"+spec.Type), 0o600); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(spec.DestMemFilePath), 0o700); err != nil {
		return err
	}
	return os.WriteFile(spec.DestMemFilePath, make([]byte, 4096), 0o600)
}

func (v *fakeVMHandle) crash(err error) {
	v.mu.Lock()
	v.exitErr = err
	v.mu.Unlock()
	v.exitOnce.Do(func() { close(v.done) })
}

func (v *fakeVMHandle) GracefulShutdown(ctx context.Context) error {
	if v.onGraceful != nil {
		if err := v.onGraceful(ctx); err != nil {
			return err
		}
	}
	return v.Stop(ctx)
}

func (v *fakeVMHandle) Stop(ctx context.Context) error {
	if v.stopped.Swap(true) {
		return nil
	}
	var err error
	if v.onStop != nil {
		err = v.onStop(ctx)
	}
	v.exitOnce.Do(func() { close(v.done) })
	return err
}

type testGuestServer struct {
	ctrlSrv       *guestproto.ControlServer
	dataMux       *guestproto.DataMux
	ctrlConn      net.Conn
	dataConn      net.Conn
	mu            sync.Mutex
	lastMountReq  guestproto.MountWorkspaceRequest
	mountErr      error
	onMount       func(ctx context.Context, req guestproto.MountWorkspaceRequest) error
	customHandler guestproto.ControlHandler
	cancel        context.CancelFunc
}

func startTestGuest(t *testing.T, onMount func(ctx context.Context, req guestproto.MountWorkspaceRequest) error, custom guestproto.ControlHandler) (*guestproto.Client, *testGuestServer) {
	t.Helper()
	ctrlCli, ctrlSrvConn := net.Pipe()
	dataCli, dataSrvConn := net.Pipe()
	t.Cleanup(func() {
		_ = ctrlCli.Close()
		_ = ctrlSrvConn.Close()
		_ = dataCli.Close()
		_ = dataSrvConn.Close()
	})

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	gs := &testGuestServer{
		ctrlConn:      ctrlSrvConn,
		dataConn:      dataSrvConn,
		onMount:       onMount,
		customHandler: custom,
		cancel:        cancel,
	}
	gs.dataMux = guestproto.NewDataMux(dataSrvConn, guestproto.DataMuxOptions{
		MaxFrameBytes:   1024,
		InitialWindow:   2048,
		MaxStreamBuffer: 2048,
	})
	t.Cleanup(func() { _ = gs.dataMux.Close() })

	gs.ctrlSrv = guestproto.NewControlServer(func(hctx context.Context, method string, params json.RawMessage) (any, error) {
		if gs.customHandler != nil {
			res, err := gs.customHandler(hctx, method, params)
			if !errors.Is(err, guestproto.ErrMethodNotFound) {
				return res, err
			}
		}
		switch method {
		case guestproto.MethodPing:
			return guestproto.PingResponse{PID: 1, Ready: true}, nil
		case guestproto.MethodMountWorkspace:
			var req guestproto.MountWorkspaceRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			gs.mu.Lock()
			gs.lastMountReq = req
			mErr := gs.mountErr
			cb := gs.onMount
			gs.mu.Unlock()
			if mErr != nil {
				return nil, mErr
			}
			if cb != nil {
				if err := cb(hctx, req); err != nil {
					return nil, err
				}
			}
			return guestproto.MountWorkspaceResponse{MountPoint: req.MountPoint, Mounted: true}, nil
		case guestproto.MethodExecStart:
			var req guestproto.ExecStartRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, err
			}
			outStream := gs.dataMux.OpenStream(11)
			errStream := gs.dataMux.OpenStream(12)
			go func() {
				_, _ = outStream.WriteContext(hctx, []byte("ok"))
				_ = outStream.CloseWrite()
				_ = errStream.CloseWrite()
			}()
			return guestproto.ExecStartResponse{
				ProcID:         "proc-1",
				PID:            101,
				StdoutStreamID: 11,
				StderrStreamID: 12,
			}, nil
		case guestproto.MethodProcWait:
			return guestproto.ProcWaitResponse{ProcID: "proc-1", PID: 101, ExitCode: 0, Exited: true}, nil
		case guestproto.MethodPTYSpawn:
			return guestproto.PTYSpawnResponse{PTYID: "pty-1", PID: 202}, nil
		case guestproto.MethodProcStdin:
			return guestproto.ProcStdinResponse{Written: 4}, nil
		case guestproto.MethodShutdown:
			return guestproto.ShutdownResponse{Accepted: true}, nil
		default:
			return nil, guestproto.ErrMethodNotFound
		}
	}, guestproto.ControlServerOptions{})

	go func() {
		_ = gs.ctrlSrv.ServeConn(ctx, ctrlSrvConn)
	}()

	cli := guestproto.NewClient(ctrlCli, dataCli, guestproto.ClientOptions{
		Data: guestproto.DataMuxOptions{
			MaxFrameBytes:   1024,
			InitialWindow:   2048,
			MaxStreamBuffer: 2048,
		},
	})
	return cli, gs
}

func newShortTmpDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-sb-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type sandboxTestHarness struct {
	dir        string
	node       *disk.NodeStore
	blkDriver  *fakeBlkDriver
	blkMgr     *blk.Manager
	store      *computestore.Store
	logBuf     *bytes.Buffer
	logger     *slog.Logger
	chrootBase string
	cgroupRoot string
	uidStart   uint32
	uidEnd     uint32
}

func newSandboxHarness(t *testing.T) *sandboxTestHarness {
	t.Helper()
	dir := newShortTmpDir(t)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: filepath.Join(dir, "node"),
		Logger:  logger,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	blkDrv := &fakeBlkDriver{}
	blkMgr := blk.NewManagerWithDeps(
		node,
		func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) blk.BlockBackend {
			return blk.NewNodeBackend(node, diskID, branch, virtualSizeBytes, readOnly, epoch)
		},
		blkDrv,
		logger,
	)

	uidStart := uint32(100000)
	if curUID := os.Getuid(); curUID > 0 {
		uidStart = uint32(curUID)
	}
	uidEnd := uidStart + 16
	st, err := computestore.Open(computestore.Options{
		Dir:          filepath.Join(dir, "compute"),
		UIDPoolStart: uidStart,
		UIDPoolEnd:   uidEnd,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	return &sandboxTestHarness{
		dir:        dir,
		node:       node,
		blkDriver:  blkDrv,
		blkMgr:     blkMgr,
		store:      st,
		logBuf:     &logBuf,
		logger:     logger,
		chrootBase: filepath.Join(dir, "j"),
		cgroupRoot: filepath.Join(dir, "cg"),
		uidStart:   uidStart,
		uidEnd:     uidEnd,
	}
}

func (h *sandboxTestHarness) baseOptions() ManagerOptions {
	return ManagerOptions{
		Node:                     h.node,
		BlkManager:               h.blkMgr,
		ComputeStore:             h.store,
		FirecrackerBin:           "/usr/bin/firecracker",
		JailerBin:                "/usr/bin/jailer",
		KernelPath:               "/var/lib/bowl/vmlinux",
		BaseEROFSPath:            "/var/lib/bowl/base.erofs",
		BaseMountMode:            firecracker.BaseMountModeVirtioPmem,
		CPUTemplatePolicy:        firecracker.CPUTemplateAuto,
		ChrootBaseDir:            h.chrootBase,
		ParentCgroup:             "bowl",
		CgroupRoot:               h.cgroupRoot,
		DefaultVCPUs:             2,
		DefaultMemMiB:            512,
		DefaultRootFSBytes:       1 << 20,
		DefaultRootFSMaxBytes:    4 << 20,
		DefaultWorkspaceMaxBytes: 4 << 20,
		Logger:                   h.logger,
	}
}

func TestC5Step30_Sandbox_GivenHybridProvisioning_WhenDeletedWithoutForce_ThenDeletesOwnedAndPreservesAttachedDisks(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	userWS, err := h.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:     "user-workspace",
		MaxBytes: 4 << 20,
		Kind:     disk.KindWorkspace,
	})
	require.NoError(t, err)
	userWSID := uuid.MustParse(userWS.DiskID)

	var (
		preExecUblkPersisted bool
		preBoundSockExists   bool
		preBoundSockMode     os.FileMode
		gotChownUID          int
		gotChownGID          int
		chownCalled          bool
	)

	var activeVM *fakeVMHandle
	var activeGuest *testGuestServer

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(lctx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)

			rec, rErr := h.store.GetBySandboxID(lctx, spec.VMID)
			require.NoError(t, rErr)
			preExecUblkPersisted = rec.State == computestore.StateSpawning && rec.UblkDevID != nil

			sockPath := firecracker.VsockGuestControlPortPath(layout.HostVsockUDSPath)
			fi, sErr := os.Lstat(sockPath)
			if sErr == nil {
				preBoundSockExists = true
				preBoundSockMode = fi.Mode().Perm()
			}

			activeVM = newFakeVMHandle(os.Getpid(), layout)
			return activeVM, nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, vm vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			sockPath := firecracker.VsockGuestControlPortPath(vm.VsockUDSPath())
			cli, gs := startTestGuest(t, func(mctx context.Context, req guestproto.MountWorkspaceRequest) error {
				if os.Getuid() == 0 {
					return nil
				}
				conn, _, dErr := wschan.DialConn(mctx, "unix://"+sockPath, wschan.DialConfig{})
				if dErr != nil {
					return dErr
				}
				wsCli := wschan.NewClient(conn, wschan.ClientOptions{})
				diskID, pErr := uuid.Parse(req.DiskID)
				if pErr != nil {
					_ = wsCli.Close()
					return pErr
				}
				_, mountErr := wsCli.Mount(mctx, wschan.MountRequest{
					DiskID:   diskID,
					Branch:   req.Branch,
					ReadOnly: req.ReadOnly,
					Token:    req.Token,
				})
				_ = wsCli.Close()
				return mountErr
			}, nil)
			activeGuest = gs
			return cli, nil
		}),
		socketChown: func(_ string, uid, gid int) error {
			chownCalled = true
			gotChownUID = uid
			gotChownGID = gid
			return nil
		},
	})
	require.NoError(t, err)

	info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:       "sb-hybrid-1",
		WorkspaceDiskID: userWSID,
		WorkspaceBranch: disk.DefaultBranchName,
	})
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, info.State)
	require.True(t, info.OwnsRootFSDisk)
	require.False(t, info.OwnsWorkspaceDisk)
	require.Equal(t, userWSID, info.WorkspaceDiskID)
	require.NotEqual(t, uuid.Nil, info.RootFSDiskID)
	require.NotNil(t, info.UblkDevID)
	require.Equal(t, os.Getpid(), info.VMPID)

	require.True(t, preExecUblkPersisted, "UblkDevID must be persisted to computestore before jailer starts")
	require.True(t, preBoundSockExists, "v.sock_9001 must be pre-bound before jailer starts")
	require.Equal(t, os.FileMode(0o660), preBoundSockMode)
	require.True(t, chownCalled)
	require.Equal(t, 0, gotChownUID)
	require.Equal(t, int(info.JailerGID), gotChownGID)

	secretEnvVal := "SUPER_SECRET_API_KEY_999"
	secretStdin := "TOP_SECRET_STDIN_PAYLOAD_888"
	_, err = mgr.Exec(ctx, "sb-hybrid-1", ExecRequest{
		Command: []string{"echo", "hi"},
		Env:     []string{"API_KEY=" + secretEnvVal},
		Stdin:   []byte(secretStdin),
	}, io.Discard, io.Discard)
	require.NoError(t, err)

	_, err = mgr.PTYSpawn(ctx, "sb-hybrid-1", PTYSpawnRequest{
		Command: []string{"sh"},
		Env:     []string{"PTY_SECRET=" + secretEnvVal},
	})
	require.NoError(t, err)

	require.NoError(t, mgr.ProcStdin(ctx, "sb-hybrid-1", ProcStdinRequest{
		ProcID: "proc-1",
		Data:   []byte(secretStdin),
	}))

	activeGuest.mu.Lock()
	issuedToken := activeGuest.lastMountReq.Token
	activeGuest.mu.Unlock()
	require.NotEmpty(t, issuedToken)

	logs := h.logBuf.String()
	require.NotContains(t, logs, issuedToken)
	require.NotContains(t, logs, secretEnvVal)
	require.NotContains(t, logs, secretStdin)

	storedRec, err := h.store.GetBySandboxID(ctx, "sb-hybrid-1")
	require.NoError(t, err)
	rawRec, err := json.Marshal(storedRec)
	require.NoError(t, err)
	require.NotContains(t, string(rawRec), issuedToken)
	require.NotContains(t, string(rawRec), secretEnvVal)
	require.NotContains(t, string(rawRec), secretStdin)

	err = mgr.DeleteSandbox(ctx, DeleteSandboxRequest{
		SandboxID:        "sb-hybrid-1",
		ForceDeleteDisks: false,
	})
	require.NoError(t, err)
	require.True(t, activeVM.stopped.Load())

	_, err = h.node.GetDisk(ctx, info.RootFSDiskID)
	require.ErrorIs(t, err, disk.ErrNotFound, "owned rootfs disk must be deleted on DeleteSandbox")

	stillThere, err := h.node.GetDisk(ctx, userWSID)
	require.NoError(t, err, "user-attached workspace disk must be preserved when ForceDeleteDisks is false")
	require.Equal(t, userWS.DiskID, stillThere.DiskID)
}

func TestC5Step30_Sandbox_GivenMismatchedPeerPID_WhenMountingWorkspace_ThenWschanRejectsOpMount(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	expectedVMPID := os.Getpid() + 100000
	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			return newFakeVMHandle(expectedVMPID, layout), nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, vm vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			sockPath := firecracker.VsockGuestControlPortPath(vm.VsockUDSPath())
			cli, _ := startTestGuest(t, func(mctx context.Context, req guestproto.MountWorkspaceRequest) error {
				conn, _, dErr := wschan.DialConn(mctx, "unix://"+sockPath, wschan.DialConfig{})
				if dErr != nil {
					return dErr
				}
				wsCli := wschan.NewClient(conn, wschan.ClientOptions{})
				defer func() { _ = wsCli.Close() }()
				diskID, pErr := uuid.Parse(req.DiskID)
				if pErr != nil {
					return pErr
				}
				_, mountErr := wsCli.Mount(mctx, wschan.MountRequest{
					DiskID:   diskID,
					Branch:   req.Branch,
					ReadOnly: req.ReadOnly,
					Token:    req.Token,
				})
				return mountErr
			}, nil)
			return cli, nil
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID: "sb-bad-pid",
	})
	require.Error(t, err)
	require.True(
		t,
		strings.Contains(err.Error(), "peer") || errors.Is(err, wschan.ErrPeerMismatch) || os.Getuid() == 0,
		"got: %v",
		err,
	)
}
