package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
)

func TestC5Step30_Sandbox_GivenForceDeleteAndKindMismatch_ThenEnforcesDiskOwnershipAndKindRules(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	badOpts := h.baseOptions()
	badOpts.MaxProcWaitsPerVM = 32
	_, err := NewManager(badOpts)
	require.ErrorIs(t, err, ErrInvalidOptions)

	badOpts.MaxProcWaitsPerVM = -1
	_, err = NewManager(badOpts)
	require.ErrorIs(t, err, ErrInvalidOptions)

	userRootFS, err := h.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "user-rootfs",
		MaxBytes:         4 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 1 << 20,
	})
	require.NoError(t, err)
	userRootFSID := uuid.MustParse(userRootFS.DiskID)

	userWS, err := h.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:     "user-ws",
		MaxBytes: 4 << 20,
		Kind:     disk.KindWorkspace,
	})
	require.NoError(t, err)
	userWSID := uuid.MustParse(userWS.DiskID)

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			return newFakeVMHandle(os.Getpid(), layout), nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error) {
			cli, _ := startTestGuest(t, nil, nil)
			_ = opts
			return cli, nil
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:    "sb-wrong-kind-rootfs",
		RootFSDiskID: userWSID,
	})
	require.ErrorIs(t, err, disk.ErrDiskKindMismatch)

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:       "sb-wrong-kind-ws",
		WorkspaceDiskID: userRootFSID,
	})
	require.ErrorIs(t, err, disk.ErrDiskKindMismatch)

	info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{
		SandboxID:       "sb-force-del",
		RootFSDiskID:    userRootFSID,
		WorkspaceDiskID: userWSID,
	})
	require.NoError(t, err)
	require.False(t, info.OwnsRootFSDisk)
	require.False(t, info.OwnsWorkspaceDisk)

	err = mgr.DeleteSandbox(ctx, DeleteSandboxRequest{
		SandboxID:        "sb-force-del",
		ForceDeleteDisks: true,
	})
	require.NoError(t, err)

	_, err = h.node.GetDisk(ctx, userRootFSID)
	require.ErrorIs(t, err, disk.ErrNotFound)
	_, err = h.node.GetDisk(ctx, userWSID)
	require.ErrorIs(t, err, disk.ErrNotFound)
}

func TestC5Step31_Sandbox_GivenProcWaitCapAndCanceledStreams_ThenRejectsOverflowAndResetsGuestWriters(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	opts := h.baseOptions()
	opts.MaxProcWaitsPerVM = 4

	releaseWaits := make(chan struct{})
	var activeWaits atomic.Int32
	execWriterErr := make(chan error, 1)
	logsWriterErr := make(chan error, 1)
	ptyWriterErr := make(chan error, 1)
	watchWriterErr := make(chan error, 1)

	var gs *testGuestServer
	mgr, err := newManagerWithRuntime(opts, sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			return newFakeVMHandle(os.Getpid(), layout), nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, cliOpts guestproto.ClientOptions) (*guestproto.Client, error) {
			var cli *guestproto.Client
			cli, gs = startTestGuest(t, nil, func(hctx context.Context, method string, _ json.RawMessage) (any, error) {
				switch method {
				case guestproto.MethodProcWait:
					activeWaits.Add(1)
					defer activeWaits.Add(-1)
					select {
					case <-releaseWaits:
						return guestproto.ProcWaitResponse{ProcID: "p", Exited: true}, nil
					case <-hctx.Done():
						return nil, hctx.Err()
					}
				case guestproto.MethodProcKill:
					return guestproto.ProcKillResponse{Signaled: true}, nil
				case guestproto.MethodExecStart:
					s := gs.dataMux.OpenStream(201)
					go func() {
						_, wErr := s.WriteContext(hctx, bytes.Repeat([]byte("E"), 16384))
						execWriterErr <- wErr
					}()
					return guestproto.ExecStartResponse{
						ProcID:         "proc-stream",
						PID:            77,
						StdoutStreamID: 201,
					}, nil
				case guestproto.MethodProcConnect:
					s := gs.dataMux.OpenStream(205)
					go func() {
						_, wErr := s.WriteContext(hctx, bytes.Repeat([]byte("L"), 16384))
						logsWriterErr <- wErr
					}()
					return guestproto.ProcConnectResponse{
						ProcID:         "proc-bg",
						StdoutStreamID: 205,
					}, nil
				case guestproto.MethodPTYAttach:
					outS := gs.dataMux.OpenStream(202)
					go func() {
						_, wErr := outS.WriteContext(hctx, bytes.Repeat([]byte("P"), 16384))
						ptyWriterErr <- wErr
					}()
					return guestproto.PTYAttachResponse{
						SessionID:      "sess-1",
						OutputStreamID: 202,
						InputStreamID:  203,
					}, nil
				case guestproto.MethodWatchSubscribe:
					wS := gs.dataMux.OpenStream(204)
					go func() {
						_, wErr := wS.WriteContext(hctx, bytes.Repeat([]byte("W"), 16384))
						watchWriterErr <- wErr
					}()
					return guestproto.WatchSubscribeResponse{
						WatchID:  "watch-1",
						StreamID: 204,
					}, nil
				default:
					return nil, guestproto.ErrMethodNotFound
				}
			})
			_ = cliOpts
			return cli, nil
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-step31"})
	require.NoError(t, err)

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_, _ = mgr.ProcWait(ctx, "sb-step31", "p")
		})
	}
	require.Eventually(t, func() bool {
		return activeWaits.Load() == 4
	}, 2*time.Second, 5*time.Millisecond)

	_, err = mgr.ProcWait(ctx, "sb-step31", "overflow")
	require.ErrorIs(t, err, ErrProcWaitLimitReached)

	killStart := time.Now()
	require.NoError(t, mgr.ProcKill(ctx, "sb-step31", guestproto.ProcKillRequest{ProcID: "p", Signal: 9}))
	require.Less(t, time.Since(killStart), 100*time.Millisecond)

	close(releaseWaits)
	wg.Wait()

	execCtx, cancelExec := context.WithCancel(ctx)
	execSess, err := mgr.ExecStream(execCtx, "sb-step31", ExecRequest{Command: []string{"yes"}})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return gs.dataMux.OpenStream(201).AvailableWindow() == 0
	}, 2*time.Second, 5*time.Millisecond)
	cancelExec()
	select {
	case wErr := <-execWriterErr:
		require.ErrorIs(t, wErr, guestproto.ErrStreamReset)
	case <-time.After(2 * time.Second):
		t.Fatal("guest exec writer did not unblock on Stream.Reset")
	}
	require.NoError(t, execSess.Close())

	logsCtx, cancelLogs := context.WithCancel(ctx)
	logsSess, err := mgr.ProcConnect(logsCtx, "sb-step31", "proc-bg")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return gs.dataMux.OpenStream(205).AvailableWindow() == 0
	}, 2*time.Second, 5*time.Millisecond)
	cancelLogs()
	select {
	case wErr := <-logsWriterErr:
		require.ErrorIs(t, wErr, guestproto.ErrStreamReset)
	case <-time.After(2 * time.Second):
		t.Fatal("guest logs writer did not unblock on Stream.Reset")
	}
	require.NoError(t, logsSess.Close())

	ptyCtx, cancelPTY := context.WithCancel(ctx)
	ptySess, err := mgr.PTYAttach(ptyCtx, "sb-step31", guestproto.PTYAttachRequest{PTYID: "pty-1"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return gs.dataMux.OpenStream(202).AvailableWindow() == 0
	}, 2*time.Second, 5*time.Millisecond)
	cancelPTY()
	select {
	case wErr := <-ptyWriterErr:
		require.ErrorIs(t, wErr, guestproto.ErrStreamReset)
	case <-time.After(2 * time.Second):
		t.Fatal("guest pty writer did not unblock on Stream.Reset")
	}
	require.NoError(t, ptySess.Close())

	watchCtx, cancelWatch := context.WithCancel(ctx)
	watchSess, err := mgr.WatchSubscribe(watchCtx, "sb-step31", guestproto.WatchSubscribeRequest{Path: "/workspace"})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return gs.dataMux.OpenStream(204).AvailableWindow() == 0
	}, 2*time.Second, 5*time.Millisecond)
	cancelWatch()
	select {
	case wErr := <-watchWriterErr:
		require.ErrorIs(t, wErr, guestproto.ErrStreamReset)
	case <-time.After(2 * time.Second):
		t.Fatal("guest watch writer did not unblock on Stream.Reset")
	}
	require.NoError(t, watchSess.Close())
}

func TestC5Step32_Sandbox_GivenUnexpectedVMExit_WhenWatcherFires_ThenMarksFailedAndDetachesAfterVMStop(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	var (
		orderMu sync.Mutex
		order   []string
		vm      *fakeVMHandle
	)
	record := func(step string) {
		orderMu.Lock()
		order = append(order, step)
		orderMu.Unlock()
	}

	h.blkDriver.onDetach = func(_ context.Context, _ uint32) error {
		record("blk_detach")
		return nil
	}

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			vm = newFakeVMHandle(os.Getpid(), layout)
			vm.onStop = func(_ context.Context) error {
				record("vm_stop")
				return nil
			}
			return vm, nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			cli, _ := startTestGuest(t, nil, nil)
			return cli, nil
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-crash"})
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, info.State)

	vm.crash(errors.New("oom-killed"))

	require.Eventually(t, func() bool {
		got, gErr := mgr.GetSandbox(ctx, "sb-crash")
		return gErr == nil && got.State == computestore.StateFailed
	}, 2*time.Second, 10*time.Millisecond)

	got, err := mgr.GetSandbox(ctx, "sb-crash")
	require.NoError(t, err)
	require.Equal(t, computestore.StateFailed, got.State)
	require.Contains(t, got.LastError, "oom-killed")

	orderMu.Lock()
	gotOrder := append([]string(nil), order...)
	orderMu.Unlock()
	require.Equal(t, []string{"vm_stop", "blk_detach"}, gotOrder)
	require.Len(t, h.blkDriver.detachedIDs(), 1)
}

func TestC5Step32_Sandbox_GivenCanceledCreateFailureMidFlight_WhenRollingBack_ThenUsesWithoutCancelLIFOAndPreservesUserDisk(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	userWS, err := h.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:     "user-ws-keep",
		MaxBytes: 4 << 20,
		Kind:     disk.KindWorkspace,
	})
	require.NoError(t, err)
	userWSID := uuid.MustParse(userWS.DiskID)

	var (
		orderMu         sync.Mutex
		order           []string
		vmStopCtxErr    error
		blkDetachCtxErr error
	)
	record := func(step string) {
		orderMu.Lock()
		order = append(order, step)
		orderMu.Unlock()
	}

	createCtx, cancelCreate := context.WithCancel(ctx)
	defer cancelCreate()

	h.blkDriver.onDetach = func(dctx context.Context, _ uint32) error {
		blkDetachCtxErr = dctx.Err()
		record("blk_detach")
		return nil
	}

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			v := newFakeVMHandle(os.Getpid(), layout)
			v.onStop = func(sctx context.Context) error {
				vmStopCtxErr = sctx.Err()
				record("vm_stop")
				return nil
			}
			return v, nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			cancelCreate()
			return nil, context.Canceled
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)

	_, err = mgr.CreateSandbox(createCtx, CreateSandboxRequest{
		SandboxID:       "sb-rollback",
		WorkspaceDiskID: userWSID,
	})
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, vmStopCtxErr, "rollback must run under context.WithoutCancel")
	require.NoError(t, blkDetachCtxErr)

	orderMu.Lock()
	gotOrder := append([]string(nil), order...)
	orderMu.Unlock()
	require.Equal(t, []string{"vm_stop", "blk_detach"}, gotOrder)
	require.Len(t, h.blkDriver.detachedIDs(), 1)

	_, err = mgr.GetSandbox(ctx, "sb-rollback")
	require.ErrorIs(t, err, ErrNotFound, "failed create intent must be released from computestore")

	disks, err := h.node.ListDisks(ctx, disk.ListDisksQuery{})
	require.NoError(t, err)
	require.Len(t, disks.Disks, 1, "owned rootfs disk must be deleted on rollback while preserving user workspace disk")
	require.Equal(t, userWS.DiskID, disks.Disks[0].DiskID)
}

func TestC5Step32_Sandbox_GivenMultipleRunningVMsWithOnePanic_WhenStopAllRuns_ThenStopsConcurrentlyRecoversPanicAndDetachesAfterVMs(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	barrier := make(chan struct{})
	var arrived atomic.Int32
	var allVMsStopped atomic.Bool
	var stoppedVMs atomic.Int32
	var detachBeforeAllVMsStopped atomic.Bool

	h.blkDriver.onDetach = func(_ context.Context, _ uint32) error {
		if !allVMsStopped.Load() {
			detachBeforeAllVMsStopped.Store(true)
		}
		return nil
	}

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			v := newFakeVMHandle(os.Getpid(), layout)
			id := spec.VMID
			v.onGraceful = func(gctx context.Context) error {
				if id == "sb-par-3" {
					if stoppedVMs.Add(1) == 3 {
						allVMsStopped.Store(true)
					}
					panic("simulated vm stop panic")
				}
				if arrived.Add(1) == 2 {
					close(barrier)
				}
				select {
				case <-barrier:
				case <-gctx.Done():
					return gctx.Err()
				}
				if stoppedVMs.Add(1) == 3 {
					allVMsStopped.Store(true)
				}
				return nil
			}
			return v, nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			cli, _ := startTestGuest(t, nil, nil)
			return cli, nil
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)

	for _, id := range []string{"sb-par-1", "sb-par-2", "sb-par-3"} {
		_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: id})
		require.NoError(t, err)
	}

	stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stopErr := mgr.StopAll(stopCtx)
	require.Error(t, stopErr)
	require.Contains(t, stopErr.Error(), "simulated vm stop panic")

	require.False(t, detachBeforeAllVMsStopped.Load(), "StopAll must stop all VMs before detaching any ublk devices")
	require.Len(t, h.blkDriver.detachedIDs(), 3, "all 3 ublk devices must be detached even when one VM panics")

	for _, id := range []string{"sb-par-1", "sb-par-2", "sb-par-3"} {
		got, gErr := mgr.GetSandbox(ctx, id)
		require.NoError(t, gErr)
		require.Equal(t, computestore.StateStopped, got.State)
	}

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-after-close"})
	require.ErrorIs(t, err, ErrManagerClosed)
}

func TestC5Step33_DepGuard_InternalSandboxIsProtoFreeWithZeroForbiddenImports(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "github.com/starsrc/bowl/internal/sandbox")
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOOS=linux", "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go list -deps failed: %s", string(out))

	forbiddenPrefixes := []string{
		"github.com/starsrc/bowl/gen/go",
		"github.com/starsrc/bowl/internal/api",
		"github.com/starsrc/bowl/internal/cli",
		"github.com/starsrc/bowl/internal/rpc",
		"github.com/starsrc/bowl/cmd",
	}
	var forbidden []string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		for _, prefix := range forbiddenPrefixes {
			if pkg == prefix || strings.HasPrefix(pkg, prefix+"/") {
				forbidden = append(forbidden, pkg)
				break
			}
		}
	}
	require.Empty(t, forbidden, "internal/sandbox must remain proto-free with zero gen/go, internal/api, internal/cli, internal/rpc, or cmd dependencies")
}
