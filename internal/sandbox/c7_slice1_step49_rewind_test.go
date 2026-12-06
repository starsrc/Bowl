package sandbox

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
)

func writeWorkspaceFile(t *testing.T, ctx context.Context, node *disk.NodeStore, diskID uuid.UUID, branch, name string, data []byte) uint64 {
	t.Helper()
	bmList, err := node.ListBranches(ctx, diskID)
	require.NoError(t, err)
	var epoch uint64
	for _, b := range bmList {
		if b.Name == branch {
			epoch = b.WriterEpoch
			break
		}
	}
	wctx := disk.WithWriterEpoch(ctx, epoch)
	b := disk.NewBranchBackend(node, diskID, branch)
	ino, err := b.Create(wctx, disk.RootIno, name, disk.ModeRegular|0o644, 0, 0)
	if errors.Is(err, disk.ErrExist) {
		_, ino, err = b.Lookup(wctx, disk.RootIno, name)
	}
	require.NoError(t, err)
	size := uint64(0)
	_, err = b.SetAttr(wctx, ino.Ino, disk.SetAttrReq{Size: &size})
	require.NoError(t, err)
	_, _, err = b.WriteWithOptions(wctx, ino.Ino, 0, data, disk.WriteOptions{})
	require.NoError(t, err)
	return ino.Ino
}

func readWorkspaceFile(t *testing.T, ctx context.Context, node *disk.NodeStore, diskID uuid.UUID, branch, name string) ([]byte, error) {
	t.Helper()
	b := disk.NewBranchBackend(node, diskID, branch)
	_, ino, err := b.Lookup(ctx, disk.RootIno, name)
	if err != nil {
		return nil, err
	}
	return b.ReadInto(ctx, ino.Ino, 0, 4096, nil)
}

func TestC7Step49_ExecAutoCheckpoint_OptInOnlyAndReturnsSnapshotID(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	_, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-autockpt"})
	require.NoError(t, err)

	sessOff, err := mgr.ExecStream(ctx, "sb-autockpt", ExecRequest{
		Command: []string{"echo", "no-ckpt"},
	})
	require.NoError(t, err)
	require.Empty(t, sessOff.SnapshotID, "auto-checkpoint must NOT run by default when ManagerOptions.AutoCheckpoint is false")
	require.NoError(t, sessOff.Close())

	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "before-exec.txt", []byte("v1"))
	sessWS, err := mgr.ExecStream(ctx, "sb-autockpt", ExecRequest{
		Command:        []string{"echo", "ws-ckpt"},
		AutoCheckpoint: true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, sessWS.SnapshotID, "opt-in workspace auto-checkpoint must return SnapshotID")
	require.NotEqual(t, uuid.Nil, sessWS.WorkspaceCommitID)
	require.NoError(t, sessWS.Close())

	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "before-exec.txt", []byte("v2-mutated"))
	rwCommit, err := mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:               "sb-autockpt",
		TargetWorkspaceCommitID: sessWS.WorkspaceCommitID,
		Mode:                    RewindModeAuto,
	})
	require.NoError(t, err)
	require.False(t, rwCommit.VMRestarted)
	require.Equal(t, RewindModeFS, rwCommit.ModeUsed)
	rewoundBytes, err := readWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "before-exec.txt")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), rewoundBytes)

	startRes, err := mgr.ExecStartWithResult(ctx, "sb-autockpt", ExecRequest{
		Command:            []string{"echo", "full-ckpt"},
		Background:         true,
		AutoCheckpoint:     true,
		AutoCheckpointMode: AutoCheckpointModeFullVM,
	})
	require.NoError(t, err)
	require.NotEmpty(t, startRes.SnapshotID, "full_vm auto-checkpoint must return SnapshotID")

	snap, err := h.store.GetSnapshot(ctx, startRes.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, snap.State)
}

func TestC7Step49_RewindSandbox_WorkspaceOnlineAndFailClosedOnThawError(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-rewind-ws"})
	require.NoError(t, err)
	origVM := cr.vmHandle("sb-rewind-ws")

	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "a.txt", []byte("v1"))
	snap1, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-rewind-ws",
		SnapshotID: "snap-rw-1",
	})
	require.NoError(t, err)

	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "a.txt", []byte("v2"))
	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "extra.txt", []byte("temp"))

	res, err := mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-ws",
		TargetSnapshotID: snap1.SnapshotID,
		Mode:             RewindModeAuto,
		AllowVMRestart:   false,
	})
	require.NoError(t, err)
	require.Equal(t, RewindModeFS, res.ModeUsed)
	require.False(t, res.VMRestarted)
	require.False(t, origVM.stopped.Load(), "workspace-only rewind must NOT restart VM")

	got, err := readWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "a.txt")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), got)
	_, err = readWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "extra.txt")
	require.ErrorIs(t, err, disk.ErrNotFound)

	gs := cr.guestState("sb-rewind-ws")
	gs.mu.Lock()
	require.True(t, gs.lastPostRestore.DropCaches, "workspace online rewind must drop caches on guest")
	gs.postRestoreErr = errors.New("guest thaw failed after reset")
	gs.mu.Unlock()

	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "a.txt", []byte("v3"))
	_, err = mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-ws",
		TargetSnapshotID: snap1.SnapshotID,
		Mode:             RewindModeFS,
	})
	require.ErrorIs(t, err, ErrThawFailed)

	afterFail, err := mgr.GetSandbox(ctx, "sb-rewind-ws")
	require.NoError(t, err)
	require.Equal(t, computestore.StateFailed, afterFail.State, "post-mutation thaw failure must fail-closed and mark sandbox Failed")
	require.True(t, origVM.stopped.Load())
}

func TestC7Step49_RewindSandbox_RefusesSilentRestartOnRootFSChangeOrOpenInodeConflict_AndRestoresWhenAllowed(t *testing.T) {
	ctx := context.Background()
	h := newSandboxHarness(t)
	cr, rt := newC7RuntimeHarness(t, h)

	opts := h.baseOptions()
	opts.SnapshotDir = filepath.Join(h.dir, "snaps")
	mgr, err := newManagerWithRuntime(opts, rt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mgr.StopAll(context.Background()) })

	info, err := mgr.CreateSandbox(ctx, CreateSandboxRequest{SandboxID: "sb-rewind-guard"})
	require.NoError(t, err)

	openIno := writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "pinned.txt", []byte("initial"))
	snapBase, err := mgr.CheckpointSandbox(ctx, CheckpointRequest{
		SandboxID:  "sb-rewind-guard",
		SnapshotID: "snap-base",
	})
	require.NoError(t, err)

	writeWorkspaceFile(t, ctx, h.node, info.WorkspaceDiskID, info.WorkspaceBranch, "pinned.txt", []byte("modified"))
	gs := cr.guestState("sb-rewind-guard")
	gs.mu.Lock()
	gs.pinnedOpenInos = []uint64{openIno}
	gs.mu.Unlock()

	var restartErr *RewindRestartRequiredError
	_, err = mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-guard",
		TargetSnapshotID: snapBase.SnapshotID,
		Mode:             RewindModeAuto,
		AllowVMRestart:   false,
	})
	require.ErrorAs(t, err, &restartErr)
	require.Equal(t, RewindReasonOpenInodeConflict, restartErr.Reason)
	require.Contains(t, restartErr.ConflictingInos, openIno)
	require.False(t, cr.vmHandle("sb-rewind-guard").stopped.Load())
	gs.mu.Lock()
	require.False(t, gs.quiesced, "guest must be thawed cleanly after refusing silent restart")
	gs.pinnedOpenInos = nil
	gs.mu.Unlock()

	bmList, err := h.node.ListBranches(ctx, info.RootFSDiskID)
	require.NoError(t, err)
	var rootEpoch uint64
	for _, b := range bmList {
		if b.Name == info.RootFSBranch {
			rootEpoch = b.WriterEpoch
		}
	}
	_, err = h.node.WriteBlock(disk.WithWriterEpoch(ctx, rootEpoch), info.RootFSDiskID, info.RootFSBranch, 0, make([]byte, 4096))
	require.NoError(t, err)

	restartErr = nil
	_, err = mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-guard",
		TargetSnapshotID: snapBase.SnapshotID,
		Mode:             RewindModeFS,
	})
	require.ErrorAs(t, err, &restartErr)
	require.Equal(t, RewindReasonRootFSChanged, restartErr.Reason)
	require.False(t, cr.vmHandle("sb-rewind-guard").stopped.Load())

	restartErr = nil
	_, err = mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-guard",
		TargetSnapshotID: snapBase.SnapshotID,
		Mode:             RewindModeAuto,
		AllowVMRestart:   false,
	})
	require.ErrorAs(t, err, &restartErr)
	require.Equal(t, RewindReasonRootFSChanged, restartErr.Reason)

	oldVM := cr.vmHandle("sb-rewind-guard")
	res, err := mgr.RewindSandbox(ctx, RewindSandboxRequest{
		SandboxID:        "sb-rewind-guard",
		TargetSnapshotID: snapBase.SnapshotID,
		Mode:             RewindModeAuto,
		AllowVMRestart:   true,
	})
	require.NoError(t, err)
	require.Equal(t, RewindModeVM, res.ModeUsed)
	require.True(t, res.VMRestarted)
	require.Equal(t, computestore.StateRunning, res.Sandbox.State)
	require.True(t, oldVM.stopped.Load())

	newVM := cr.vmHandle("sb-rewind-guard")
	require.NotEqual(t, oldVM, newVM)
	require.False(t, newVM.stopped.Load())

	gotInfo, err := mgr.GetSandbox(ctx, "sb-rewind-guard")
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, gotInfo.State, "stopWatcher before VM swap must prevent false Failed state")
}
