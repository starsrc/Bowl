package sandbox

import (
	"context"
	"errors"
	"os"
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

func TestC5Step30_Sandbox_GivenVMStopFailureDuringCreateRollback_ThenSkipsBlkDetachAndPreservesSpawningRecord(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	vmStopErr := errors.New("cgroup.procs still has 1 live process")
	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			v := newFakeVMHandle(os.Getpid(), layout)
			v.onStop = func(_ context.Context) error {
				return vmStopErr
			}
			return v, nil
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			return nil, errors.New("guest dial failed")
		}),
		socketChown: func(_ string, _, _ int) error { return nil },
	})
	require.NoError(t, err)

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-rb-stuck-vm"})
	require.Error(t, err)
	require.ErrorIs(t, err, vmStopErr)

	require.Empty(t, h.blkDriver.detachedIDs(), "blkDev.Detach must not run when vm.Stop fails during CreateSandbox rollback")

	rec, err := h.store.GetBySandboxID(ctx, "sb-rb-stuck-vm")
	require.NoError(t, err)
	require.Equal(t, computestore.StateSpawning, rec.State)
	require.NotNil(t, rec.UblkDevID)

	_, err = h.node.GetDisk(ctx, rec.RootFSDiskID)
	require.NoError(t, err, "owned rootfs disk must not be deleted while vm/ublk cleanup failed")

	delErr := mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: "sb-rb-stuck-vm"})
	require.Error(t, delErr, "DeleteSandbox must reject active record without live handle")
	_, err = h.node.GetDisk(ctx, rec.RootFSDiskID)
	require.NoError(t, err)
}

func TestC5Step30_Sandbox_GivenVMStopOrBlkDetachFailure_ThenPreservesStoppingStateAndAllowsRetry(t *testing.T) {
	t.Run("StopSandboxVMStopFailsThenRetrySucceeds", func(t *testing.T) {
		ctx := context.Background()
		h := newSandboxHarness(t)

		var failVMStop atomic.Bool
		failVMStop.Store(true)
		vmStopErr := errors.New("cgroup not empty")

		mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
			launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
				layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
				require.NoError(t, lErr)
				v := newFakeVMHandle(os.Getpid(), layout)
				v.onStop = func(_ context.Context) error {
					if failVMStop.Load() {
						v.stopped.Store(false)
						return vmStopErr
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
		t.Cleanup(func() {
			failVMStop.Store(false)
			_ = mgr.StopAll(context.Background())
		})

		info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-stop-retry"})
		require.NoError(t, err)

		_, err = mgr.StopSandbox(ctx, "sb-stop-retry")
		require.ErrorIs(t, err, vmStopErr)
		require.Empty(t, h.blkDriver.detachedIDs(), "blkDev.Detach must be skipped when vm.Stop fails")

		rec, err := h.store.GetBySandboxID(ctx, "sb-stop-retry")
		require.NoError(t, err)
		require.Equal(t, computestore.StateStopping, rec.State)

		err = mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: "sb-stop-retry"})
		require.Error(t, err)
		_, err = h.node.GetDisk(ctx, info.RootFSDiskID)
		require.NoError(t, err)

		failVMStop.Store(false)
		stopped, err := mgr.StopSandbox(ctx, "sb-stop-retry")
		require.NoError(t, err)
		require.Equal(t, computestore.StateStopped, stopped.State)
		require.Len(t, h.blkDriver.detachedIDs(), 1)
	})

	t.Run("CrashWatcherVMStopFailsSkipsBlkDetachAndKeepsStopping", func(t *testing.T) {
		ctx := context.Background()
		h := newSandboxHarness(t)

		var vm *fakeVMHandle
		vmStopCalled := make(chan struct{})
		mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
			launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
				layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
				require.NoError(t, lErr)
				vm = newFakeVMHandle(os.Getpid(), layout)
				vm.onStop = func(_ context.Context) error {
					defer close(vmStopCalled)
					return errors.New("cgroup cleanup refused")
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

		_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-crash-stuck"})
		require.NoError(t, err)

		vm.crash(errors.New("sigkill"))
		select {
		case <-vmStopCalled:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for crash watcher vm.Stop")
		}

		require.Eventually(t, func() bool {
			rec, gErr := h.store.GetBySandboxID(ctx, "sb-crash-stuck")
			return gErr == nil && rec.State == computestore.StateStopping
		}, 2*time.Second, 10*time.Millisecond)
		require.Empty(t, h.blkDriver.detachedIDs(), "crash watcher must skip blkDev.Detach if vm.Stop fails")
	})

	t.Run("BlkDetachFailureKeepsStoppingState", func(t *testing.T) {
		ctx := context.Background()
		h := newSandboxHarness(t)

		detachErr := errors.New("ublk stop_dev EBUSY")
		h.blkDriver.onDetach = func(_ context.Context, _ uint32) error {
			return detachErr
		}

		mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
			launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
				layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
				require.NoError(t, lErr)
				return newFakeVMHandle(os.Getpid(), layout), nil
			}),
			dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
				cli, _ := startTestGuest(t, nil, nil)
				return cli, nil
			}),
			socketChown: func(_ string, _, _ int) error { return nil },
		})
		require.NoError(t, err)

		_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-blk-fail"})
		require.NoError(t, err)

		_, err = mgr.StopSandbox(ctx, "sb-blk-fail")
		require.ErrorIs(t, err, detachErr)

		rec, err := h.store.GetBySandboxID(ctx, "sb-blk-fail")
		require.NoError(t, err)
		require.Equal(t, computestore.StateStopping, rec.State, "record must stay active when blkDev.Detach fails")
	})
}

func TestC5Step32_Sandbox_GivenStopAllWithPanickingVMStop_ThenSkipsFailedVMBlkDetachWhileDetachingHealthyVMs(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	var (
		mu             sync.Mutex
		devIDBySandbox = make(map[string]int32)
	)
	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			v := newFakeVMHandle(os.Getpid(), layout)
			if spec.VMID == "sb-panic-stop" {
				v.onGraceful = func(_ context.Context) error {
					panic("graceful panic")
				}
				v.onStop = func(_ context.Context) error {
					panic("hard stop panic")
				}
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

	for _, id := range []string{"sb-healthy", "sb-panic-stop"} {
		info, cErr := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: id})
		require.NoError(t, cErr)
		mu.Lock()
		devIDBySandbox[id] = *info.UblkDevID
		mu.Unlock()
	}

	stopErr := mgr.StopAll(ctx)
	require.Error(t, stopErr)
	require.Contains(t, stopErr.Error(), "hard stop panic")

	detached := h.blkDriver.detachedIDs()
	require.Equal(t, []uint32{uint32(devIDBySandbox["sb-healthy"])}, detached, "StopAll must detach only healthy VM and skip panicking/unstopped VM")

	healthyRec, err := h.store.GetBySandboxID(ctx, "sb-healthy")
	require.NoError(t, err)
	require.Equal(t, computestore.StateStopped, healthyRec.State)

	stuckRec, err := h.store.GetBySandboxID(ctx, "sb-panic-stop")
	require.NoError(t, err)
	require.Equal(t, computestore.StateStopping, stuckRec.State)
}

func TestC5Step32_Sandbox_GivenConcurrentStopAndCrashWatcher_ThenSerializesTeardownExactlyOnce(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	var (
		vm           *fakeVMHandle
		stopCalls    atomic.Int32
		detachCalls  atomic.Int32
		inStop       atomic.Int32
		overlapFound atomic.Bool
		stopEntered  = make(chan struct{})
		releaseStop  = make(chan struct{})
		enterOnce    sync.Once
	)

	h.blkDriver.onDetach = func(_ context.Context, _ uint32) error {
		detachCalls.Add(1)
		return nil
	}

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			layout, lErr := firecracker.ComputeChrootLayout(spec, h.cgroupRoot)
			require.NoError(t, lErr)
			vm = newFakeVMHandle(os.Getpid(), layout)
			vm.onGraceful = func(_ context.Context) error {
				if inStop.Add(1) > 1 {
					overlapFound.Store(true)
				}
				stopCalls.Add(1)
				enterOnce.Do(func() { close(stopEntered) })
				<-releaseStop
				inStop.Add(-1)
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

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-race-stop"})
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = mgr.StopSandbox(ctx, "sb-race-stop")
	}()
	go func() {
		defer wg.Done()
		<-stopEntered
		_, _ = mgr.StopSandbox(ctx, "sb-race-stop")
	}()

	<-stopEntered
	time.Sleep(25 * time.Millisecond)
	close(releaseStop)
	wg.Wait()

	require.False(t, overlapFound.Load(), "concurrent StopSandbox calls must never run teardown concurrently")
	require.Equal(t, int32(1), stopCalls.Load())
	require.Equal(t, int32(1), detachCalls.Load())
}

func TestC5Step30_Sandbox_GivenActiveRecordWithoutMemoryHandle_WhenDeleteSandboxCalled_ThenRejectsWithoutDeletingDisks(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	managedRootFS, err := h.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "orphan-rootfs",
		MaxBytes:         4 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 1 << 20,
	})
	require.NoError(t, err)
	rootfsID := uuid.MustParse(managedRootFS.DiskID)

	rec, err := h.store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:      "sb-active-untracked",
		RootFSDiskID:   rootfsID,
		RootFSBranch:   disk.DefaultBranchName,
		OwnsRootFSDisk: true,
		UblkDevID:      new(int32(3)),
	})
	require.NoError(t, err)

	mgr, err := newManagerWithRuntime(h.baseOptions(), sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, _ firecracker.VMSpec) (vmHandle, error) {
			return nil, errors.New("unused")
		}),
		dialer: guestDialerFunc(func(_ context.Context, _ vmHandle, _ guestproto.ClientOptions) (*guestproto.Client, error) {
			return nil, errors.New("unused")
		}),
	})
	require.NoError(t, err)

	err = mgr.DeleteSandbox(ctx, DeleteSandboxRequest{SandboxID: "sb-active-untracked"})
	require.Error(t, err)

	_, err = h.node.GetDisk(ctx, rootfsID)
	require.NoError(t, err, "disk must not be deleted for active untracked sandbox")
	stillRec, err := h.store.Get(ctx, rec.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateSpawning, stillRec.State)
}
