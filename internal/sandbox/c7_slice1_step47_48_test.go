package sandbox

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
)

func TestC7Step47_Sandbox_GivenC7ManagerOptions_ThenValidatesBoundsAndEnablesDirtyTrackingAndEntropy(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	badFanout := h.baseOptions()
	badFanout.MaxForkFanout = MaxForkFanoutCap + 1
	_, err := NewManager(badFanout)
	require.ErrorIs(t, err, ErrInvalidOptions)

	negFanout := h.baseOptions()
	negFanout.MaxForkFanout = -1
	_, err = NewManager(negFanout)
	require.ErrorIs(t, err, ErrInvalidOptions)

	negIdle := h.baseOptions()
	negIdle.IdleTimeout = -time.Second
	_, err = NewManager(negIdle)
	require.ErrorIs(t, err, ErrInvalidOptions)

	negDepth := h.baseOptions()
	negDepth.MaxDiffChainDepth = -1
	_, err = NewManager(negDepth)
	require.ErrorIs(t, err, ErrInvalidOptions)

	badBackend := h.baseOptions()
	badBackend.RestoreBackend = "invalid_backend"
	_, err = NewManager(badBackend)
	require.ErrorIs(t, err, ErrInvalidOptions)

	var capturedSpec firecracker.VMSpec
	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snapshots")
	mgr, err := newManagerWithRuntime(opts, sandboxRuntime{
		launcher: vmLauncherFunc(func(_ context.Context, spec firecracker.VMSpec) (vmHandle, error) {
			capturedSpec = spec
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
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	require.Equal(t, DefaultMaxForkFanout, mgr.opts.MaxForkFanout)
	require.Equal(t, DefaultMaxDiffChainDepth, mgr.opts.MaxDiffChainDepth)
	require.Equal(t, DefaultRestoreBackend, mgr.opts.RestoreBackend)
	require.False(t, mgr.opts.AutoCheckpoint)

	_, err = mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-c7-flags"})
	require.NoError(t, err)
	require.True(t, capturedSpec.TrackDirtyPages, "CreateSandbox must enable TrackDirtyPages for diff snapshots")
	require.True(t, capturedSpec.EnableEntropy, "CreateSandbox must enable virtio-rng entropy device")
}

func TestC7Step47_Sandbox_GivenSharedDiskByChildOrSnapshot_WhenParentDeletedWithForce_ThenProtectsDiskAndCleansChildBranches(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snapshots")
	mgr, err := newManagerWithRuntime(opts, sandboxRuntime{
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
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	parentInfo, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-parent"})
	require.NoError(t, err)

	_, err = h.node.ForkBranch(ctx, parentInfo.RootFSDiskID, parentInfo.RootFSBranch, "child-rootfs-br", uuid.Nil)
	require.NoError(t, err)
	_, err = h.node.ForkBranch(ctx, parentInfo.WorkspaceDiskID, parentInfo.WorkspaceBranch, "child-ws-br", uuid.Nil)
	require.NoError(t, err)

	childRec, err := h.store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:         "sb-child",
		RootFSDiskID:      parentInfo.RootFSDiskID,
		RootFSBranch:      "child-rootfs-br",
		WorkspaceDiskID:   parentInfo.WorkspaceDiskID,
		WorkspaceBranch:   "child-ws-br",
		OwnsRootFSDisk:    false,
		OwnsWorkspaceDisk: false,
		ParentSandboxID:   "sb-parent",
	})
	require.NoError(t, err)
	_, err = h.store.MarkRunning(ctx, childRec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 9999})
	require.NoError(t, err)
	_, err = h.store.MarkStopped(ctx, childRec.SandboxInstanceUID)
	require.NoError(t, err)

	err = mgr.DeleteSandbox(ctx, DeleteSandboxRequest{
		SandboxID:        "sb-parent",
		ForceDeleteDisks: true,
	})
	require.NoError(t, err)

	_, err = h.node.GetDisk(ctx, parentInfo.RootFSDiskID)
	require.NoError(t, err, "shared rootfs disk must NOT be deleted while child sandbox references it, even with ForceDeleteDisks")
	_, err = h.node.GetDisk(ctx, parentInfo.WorkspaceDiskID)
	require.NoError(t, err, "shared workspace disk must NOT be deleted while child sandbox references it, even with ForceDeleteDisks")

	_, err = h.store.GetBySandboxID(ctx, "sb-parent")
	require.ErrorIs(t, err, computestore.ErrNotFound, "deleted parent sandbox records must be removed from computestore")

	err = mgr.DeleteSandbox(ctx, DeleteSandboxRequest{
		SandboxID:        "sb-child",
		ForceDeleteDisks: false,
	})
	require.NoError(t, err)

	rootfsBranches, err := h.node.ListBranches(ctx, parentInfo.RootFSDiskID)
	require.NoError(t, err)
	for _, b := range rootfsBranches {
		require.NotEqual(t, "child-rootfs-br", b.Name, "child forked rootfs branch must be deleted")
	}
	wsBranches, err := h.node.ListBranches(ctx, parentInfo.WorkspaceDiskID)
	require.NoError(t, err)
	for _, b := range wsBranches {
		require.NotEqual(t, "child-ws-br", b.Name, "child forked workspace branch must be deleted")
	}

	_, err = h.node.GetDisk(ctx, parentInfo.RootFSDiskID)
	require.NoError(t, err, "child with OwnsRootFSDisk=false must not delete shared rootfs disk")
	_, err = h.node.GetDisk(ctx, parentInfo.WorkspaceDiskID)
	require.NoError(t, err, "child with OwnsWorkspaceDisk=false must not delete shared workspace disk")

	refsRoot, err := h.store.DiskReferences(ctx, parentInfo.RootFSDiskID, "")
	require.NoError(t, err)
	require.False(t, refsRoot.Referenced(), "disk references must drop to zero once parent and child records are deleted")
}

func TestC7Step47_48_Sandbox_GivenDiffChainRestore_ThenPinsEntireAncestorChainAndPropagatesREAPOffsets(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	srcInfo, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-chain-src"})
	require.NoError(t, err)

	sFull, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-chain-src",
		SnapshotID: "snap-chain-full",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeFull, sFull.MemMode)

	sDiff, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-chain-src",
		SnapshotID: "snap-chain-diff",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotMemModeDiff, sDiff.MemMode)
	require.Equal(t, sFull.SnapshotID, sDiff.ParentSnapshotID)

	fork1, err := mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID:   sDiff.SnapshotID,
		TargetSandboxIDs: []string{"sb-chain-child1"},
	})
	require.NoError(t, err)
	require.Len(t, fork1.Sandboxes, 1)

	var blockedFull *SnapshotBlockedError
	err = mgr.DeleteSnapshot(ctx, sFull.SnapshotID)
	require.ErrorAs(t, err, &blockedFull)
	require.Contains(t, blockedFull.ChildSnapshotIDs, sDiff.SnapshotID)
	require.Contains(t, blockedFull.ActiveLeaseIDs, "sb-chain-child1", "live UFFD lease must pin ancestor full snapshot")

	var blockedDiff *SnapshotBlockedError
	err = mgr.DeleteSnapshot(ctx, sDiff.SnapshotID)
	require.ErrorAs(t, err, &blockedDiff)
	require.Contains(t, blockedDiff.ActiveLeaseIDs, "sb-chain-child1", "live UFFD lease must pin leaf diff snapshot")

	require.NoError(t, mgr.DeleteSandbox(ctx, DeleteSandboxRequest{
		SandboxID:        "sb-chain-src",
		ForceDeleteDisks: true,
	}))
	_, err = h.node.GetDisk(ctx, srcInfo.RootFSDiskID)
	require.NoError(t, err, "ready snapshots and active child must protect shared rootfs disk")

	mgr.mu.Lock()
	child1Inst := mgr.active["sb-chain-child1"]
	mgr.mu.Unlock()
	require.NotNil(t, child1Inst)
	require.NotNil(t, child1Inst.pager)
	require.True(t, child1Inst.pager.REAPRecorder().Record(4096))
	require.True(t, child1Inst.pager.REAPRecorder().Record(8192))

	sChild, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-chain-child1",
		SnapshotID: "snap-chain-child1",
	})
	require.NoError(t, err)
	require.NotEmpty(t, sChild.REAPPath)
	require.FileExists(t, sChild.REAPPath)

	fork2, err := mgr.ForkSandbox(ctx, ForkSandboxRequest{
		FromSnapshotID:   sChild.SnapshotID,
		TargetSandboxIDs: []string{"sb-chain-grandchild"},
	})
	require.NoError(t, err)
	require.Len(t, fork2.Sandboxes, 1)

	mgr.mu.Lock()
	grandInst := mgr.active["sb-chain-grandchild"]
	mgr.mu.Unlock()
	require.NotNil(t, grandInst)
	require.Equal(t, []uint64{4096, 8192}, grandInst.pager.REAPRecorder().Offsets(), "grandchild REAPRecorder must inherit parent REAP offsets")

	cr.mu.Lock()
	require.NotEmpty(t, cr.pagerReqs)
	lastReq := cr.pagerReqs[len(cr.pagerReqs)-1]
	cr.mu.Unlock()
	require.Equal(t, sChild.REAPPath, lastReq.REAPPath)
	require.NotNil(t, lastReq.GlobalBudget)
}
