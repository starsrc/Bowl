package computestore_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func TestC6Step43_SnapshotStore_GivenLineageAndRefCounts_WhenCreatingMarkingReadyAndDeleting_ThenPersistsAtomicallyAndGuardsChildren(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	current := t1

	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 30000,
		UIDPoolEnd:   30010,
		Now:          func() time.Time { return current },
	})
	require.NoError(t, err)

	instUID := uuid.MustParse("01960000-0000-7000-8000-000000000001")
	rootfsDiskID := uuid.MustParse("11111111-1111-7111-8111-111111111111")
	rootfsCommit1 := uuid.MustParse("11111111-1111-7111-8111-222222222222")
	wsDiskID := uuid.MustParse("22222222-2222-7222-8222-222222222222")
	wsCommit1 := uuid.MustParse("22222222-2222-7222-8222-333333333333")

	parent, err := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID:          "sb-snap-1",
		SandboxInstanceUID: instUID,
		Kind:               computestore.SnapshotKindCheckpoint,
		MemMode:            computestore.SnapshotMemModeFull,
		RootFSDiskID:       rootfsDiskID,
		RootFSBranch:       "main",
		RootFSCommitID:     rootfsCommit1,
		WorkspaceDiskID:    wsDiskID,
		WorkspaceBranch:    "main",
		WorkspaceCommitID:  wsCommit1,
		VMStatePath:        "/var/lib/bowl/compute-snapshots/p1/vmstate",
		MemFilePath:        "/var/lib/bowl/compute-snapshots/p1/mem",
		REAPPath:           "/var/lib/bowl/compute-snapshots/p1/mem.reap",
		MemSizeMiB:         512,
		VCPUs:              2,
		BaseMountMode:      "virtio-pmem",
		CPUTemplate:        "T2S",
	})
	require.NoError(t, err)
	parsedID, parseErr := uuid.Parse(parent.SnapshotID)
	require.NoError(t, parseErr)
	require.Equal(t, uuid.Version(7), parsedID.Version())
	require.Equal(t, computestore.SnapshotStateCreating, parent.State)
	require.Equal(t, computestore.SnapshotKindCheckpoint, parent.Kind)
	require.Equal(t, computestore.SnapshotMemModeFull, parent.MemMode)
	require.Equal(t, int64(0), parent.ChildRefCount)
	require.Equal(t, rootfsCommit1, parent.RootFSCommitID)
	require.Equal(t, wsCommit1, parent.WorkspaceCommitID)
	require.Equal(t, 512, parent.MemSizeMiB)
	require.Equal(t, 2, parent.VCPUs)
	require.Equal(t, "virtio-pmem", parent.BaseMountMode)
	require.Equal(t, "T2S", parent.CPUTemplate)
	require.Equal(t, t1, parent.CreatedAt)
	require.Equal(t, t1, parent.UpdatedAt)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		ParentSnapshotID: parent.SnapshotID,
		SandboxID:        "sb-snap-1",
		Kind:             computestore.SnapshotKindHibernate,
		MemMode:          computestore.SnapshotMemModeDiff,
	})
	require.ErrorIs(t, err, computestore.ErrSnapshotParentNotReady)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		ParentSnapshotID: "snap-does-not-exist",
		SandboxID:        "sb-snap-1",
		Kind:             computestore.SnapshotKindHibernate,
		MemMode:          computestore.SnapshotMemModeDiff,
	})
	require.ErrorIs(t, err, computestore.ErrSnapshotParentNotFound)

	current = t1.Add(10 * time.Second)
	parent, err = st.MarkSnapshotReady(ctx, parent.SnapshotID, computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/p1/vmstate.final",
		MemFilePath: "/var/lib/bowl/compute-snapshots/p1/mem.final",
		REAPPath:    "/var/lib/bowl/compute-snapshots/p1/mem.final.reap",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, parent.State)
	require.Equal(t, "/var/lib/bowl/compute-snapshots/p1/vmstate.final", parent.VMStatePath)
	require.Equal(t, "/var/lib/bowl/compute-snapshots/p1/mem.final", parent.MemFilePath)
	require.Equal(t, "/var/lib/bowl/compute-snapshots/p1/mem.final.reap", parent.REAPPath)
	require.Equal(t, t1.Add(10*time.Second), parent.UpdatedAt)

	current = t1.Add(20 * time.Second)
	child, err := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-child-1",
		ParentSnapshotID: parent.SnapshotID,
		SandboxID:        "sb-snap-1",
		Kind:             computestore.SnapshotKindForkBase,
		MemMode:          computestore.SnapshotMemModeDiff,
		MemSizeMiB:       512,
		VCPUs:            2,
		BaseMountMode:    "virtio-pmem",
		CPUTemplate:      "T2S",
	})
	require.NoError(t, err)
	require.Equal(t, "snap-child-1", child.SnapshotID)
	require.Equal(t, parent.SnapshotID, child.ParentSnapshotID)
	require.Equal(t, computestore.SnapshotStateCreating, child.State)

	gotParent, err := st.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(1), gotParent.ChildRefCount)

	_, err = st.MarkSnapshotDeleting(ctx, parent.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrSnapshotHasChildren)
	err = st.DeleteSnapshot(ctx, parent.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrSnapshotHasChildren)

	child, err = st.MarkSnapshotReady(ctx, child.SnapshotID, computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/c1/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/c1/mem.diff",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateReady, child.State)

	require.NoError(t, st.Close())

	reopened := openTestStore(t, dir, 30000, 30010)
	require.False(t, reopened.NeedsReconciliation())

	gotParent, err = reopened.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(1), gotParent.ChildRefCount)
	require.Equal(t, computestore.SnapshotStateReady, gotParent.State)

	byParent, err := reopened.ListSnapshots(ctx, computestore.SnapshotFilter{
		ParentSnapshotID: parent.SnapshotID,
	})
	require.NoError(t, err)
	require.Len(t, byParent, 1)
	require.Equal(t, "snap-child-1", byParent[0].SnapshotID)

	bySandboxReady, err := reopened.ListSnapshots(ctx, computestore.SnapshotFilter{
		SandboxID: "sb-snap-1",
		State:     computestore.SnapshotStateReady,
	})
	require.NoError(t, err)
	require.Len(t, bySandboxReady, 2)
	require.Equal(t, parent.SnapshotID, bySandboxReady[0].SnapshotID)
	require.Equal(t, "snap-child-1", bySandboxReady[1].SnapshotID)

	deletingChild, err := reopened.MarkSnapshotDeleting(ctx, child.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, computestore.SnapshotStateDeleting, deletingChild.State)

	require.NoError(t, reopened.DeleteSnapshot(ctx, child.SnapshotID))
	_, err = reopened.GetSnapshot(ctx, child.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)

	gotParent, err = reopened.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(0), gotParent.ChildRefCount)

	_, err = reopened.MarkSnapshotDeleting(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.NoError(t, reopened.DeleteSnapshot(ctx, parent.SnapshotID))

	remaining, err := reopened.ListSnapshots(ctx, computestore.SnapshotFilter{})
	require.NoError(t, err)
	require.Empty(t, remaining)
}

func TestC6Step43_SnapshotStore_GivenCrashedCreatingAndDeletingSnapshots_WhenReopenedAndReconciled_ThenCleansArtifactsRollsBackParentRefCountAndUnblocksStore(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	stateDir := filepath.Join(root, "compute-state")
	snapBaseDir := filepath.Join(root, "compute-snapshots")

	mkArtifacts := func(id string) (string, string, string) {
		snapDir := filepath.Join(snapBaseDir, id)
		require.NoError(t, os.MkdirAll(snapDir, 0o700))
		vmPath := filepath.Join(snapDir, "vmstate.bin")
		memPath := filepath.Join(snapDir, "mem.bin")
		reapPath := filepath.Join(snapDir, "mem.reap")
		require.NoError(t, os.WriteFile(vmPath, []byte("vm"), 0o600))
		require.NoError(t, os.WriteFile(memPath, []byte("mem"), 0o600))
		require.NoError(t, os.WriteFile(reapPath, []byte("reap"), 0o600))
		return vmPath, memPath, reapPath
	}

	st1, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: 31000,
		UIDPoolEnd:   31010,
	})
	require.NoError(t, err)

	pVM, pMem, pREAP := mkArtifacts("snap-parent")
	parent, err := st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:  "snap-parent",
		SandboxID:   "sb-orphan",
		Kind:        computestore.SnapshotKindForkBase,
		MemMode:     computestore.SnapshotMemModeFull,
		VMStatePath: pVM,
		MemFilePath: pMem,
		REAPPath:    pREAP,
	})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotReady(ctx, parent.SnapshotID, computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	c1VM, c1Mem, c1REAP := mkArtifacts("snap-creating-orphan")
	_, err = st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-creating-orphan",
		ParentSnapshotID: parent.SnapshotID,
		SandboxID:        "sb-orphan",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeDiff,
		VMStatePath:      c1VM,
		MemFilePath:      c1Mem,
		REAPPath:         c1REAP,
	})
	require.NoError(t, err)

	c2VM, c2Mem, c2REAP := mkArtifacts("snap-deleting-orphan")
	_, err = st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-deleting-orphan",
		ParentSnapshotID: parent.SnapshotID,
		SandboxID:        "sb-orphan",
		Kind:             computestore.SnapshotKindHibernate,
		MemMode:          computestore.SnapshotMemModeDiff,
		VMStatePath:      c2VM,
		MemFilePath:      c2Mem,
		REAPPath:         c2REAP,
	})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotReady(ctx, "snap-deleting-orphan", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotDeleting(ctx, "snap-deleting-orphan")
	require.NoError(t, err)

	c3VM, c3Mem, c3REAP := mkArtifacts("snap-ready-child")
	_, err = st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-ready-child",
		ParentSnapshotID: parent.SnapshotID,
		SandboxID:        "sb-orphan",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeDiff,
		VMStatePath:      c3VM,
		MemFilePath:      c3Mem,
		REAPPath:         c3REAP,
	})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotReady(ctx, "snap-ready-child", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	gotParent, err := st1.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(3), gotParent.ChildRefCount)
	require.NoError(t, st1.Close())

	st2, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: 31000,
		UIDPoolEnd:   31010,
	})
	require.NoError(t, err)
	require.True(t, st2.NeedsReconciliation())
	pendingSnaps := st2.PendingOrphanSnapshots()
	require.Len(t, pendingSnaps, 2)

	_, err = st2.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID: "sb-blocked",
		Kind:      computestore.SnapshotKindCheckpoint,
		MemMode:   computestore.SnapshotMemModeFull,
	})
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)

	_, err = st2.ReconcileOrphans(ctx, nil)
	require.ErrorIs(t, err, computestore.ErrNilOrphanCleaner)

	boom := errors.New("unlink busy")
	report1, err := st2.ReconcileOrphans(ctx, computestore.CompositeOrphanCleaner{
		Snapshot: computestore.SnapshotOrphanCleanerFunc(func(ctx context.Context, rec computestore.SnapshotRecord) error {
			if rec.SnapshotID == "snap-creating-orphan" {
				return boom
			}
			return computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
				AllowedSnapshotBaseDir: snapBaseDir,
			}).CleanOrphanSnapshot(ctx, rec)
		}),
	})
	require.ErrorIs(t, err, boom)
	require.Equal(t, 2, report1.SnapshotsFound)
	require.Equal(t, 1, report1.SnapshotsCleaned)
	require.Equal(t, 1, report1.SnapshotsFailed)
	require.True(t, st2.NeedsReconciliation())

	gotC1, err := st2.GetSnapshot(ctx, "snap-creating-orphan")
	require.NoError(t, err)
	require.Contains(t, gotC1.LastError, "unlink busy")

	_, err = st2.GetSnapshot(ctx, "snap-deleting-orphan")
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)
	_, statErr := os.Lstat(c2VM)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(c2Mem)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(c2REAP)
	require.ErrorIs(t, statErr, os.ErrNotExist)

	gotParent, err = st2.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(2), gotParent.ChildRefCount)
	require.NoError(t, st2.Close())

	st3 := openTestStore(t, stateDir, 31000, 31010)
	require.True(t, st3.NeedsReconciliation())
	require.Len(t, st3.PendingOrphanSnapshots(), 1)

	osCleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		AllowedSnapshotBaseDir: snapBaseDir,
	})
	report2, err := st3.ReconcileOrphans(ctx, osCleaner)
	require.NoError(t, err)
	require.Equal(t, 1, report2.SnapshotsFound)
	require.Equal(t, 1, report2.SnapshotsCleaned)
	require.Equal(t, 0, report2.SnapshotsFailed)
	require.False(t, st3.NeedsReconciliation())
	require.Empty(t, st3.PendingOrphanSnapshots())

	_, err = st3.GetSnapshot(ctx, "snap-creating-orphan")
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)
	_, statErr = os.Lstat(c1VM)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(c1Mem)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(c1REAP)
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(filepath.Join(snapBaseDir, "snap-creating-orphan"))
	require.ErrorIs(t, statErr, os.ErrNotExist)
	_, statErr = os.Lstat(filepath.Join(snapBaseDir, "snap-deleting-orphan"))
	require.ErrorIs(t, statErr, os.ErrNotExist)

	gotParent, err = st3.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(1), gotParent.ChildRefCount)

	_, statErr = os.Lstat(pVM)
	require.NoError(t, statErr)
	_, statErr = os.Lstat(c3VM)
	require.NoError(t, statErr)
	_, statErr = os.Lstat(snapBaseDir)
	require.NoError(t, statErr)
}

func TestC6Step43_SnapshotStore_GivenLegacyOrphanCleanerFunc_WhenReconcilingOrphanSnapshots_ThenUsesSafeDefaultArtifactCleanup(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	stateDir := filepath.Join(root, "compute-state")
	snapDir := filepath.Join(root, "compute-snapshots", "snap-legacy-orphan")
	require.NoError(t, os.MkdirAll(snapDir, 0o700))
	vmPath := filepath.Join(snapDir, "vmstate.bin")
	require.NoError(t, os.WriteFile(vmPath, []byte("vm"), 0o600))

	st1, err := computestore.Open(computestore.Options{
		Dir:          stateDir,
		UIDPoolStart: 32000,
		UIDPoolEnd:   32005,
	})
	require.NoError(t, err)
	_, err = st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:  "snap-legacy-orphan",
		SandboxID:   "sb-legacy",
		Kind:        computestore.SnapshotKindCheckpoint,
		MemMode:     computestore.SnapshotMemModeFull,
		VMStatePath: vmPath,
	})
	require.NoError(t, err)
	require.NoError(t, st1.Close())

	st2 := openTestStore(t, stateDir, 32000, 32005)
	require.True(t, st2.NeedsReconciliation())

	report, err := st2.ReconcileOrphans(ctx, computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, 1, report.SnapshotsFound)
	require.Equal(t, 1, report.SnapshotsCleaned)
	require.False(t, st2.NeedsReconciliation())

	_, statErr := os.Lstat(vmPath)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestC6Step43_SnapshotStore_GivenConcurrentChildCreateAndDelete_ThenMaintainsExactParentRefCount(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	st := openTestStore(t, dir, 33000, 33010)

	parent, err := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-concurrent-parent",
		SandboxID:  "sb-conc",
		Kind:       computestore.SnapshotKindForkBase,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, parent.SnapshotID, computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	const workers = 16
	childIDs := make([]string, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec, createErr := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
				ParentSnapshotID: parent.SnapshotID,
				SandboxID:        "sb-conc",
				Kind:             computestore.SnapshotKindCheckpoint,
				MemMode:          computestore.SnapshotMemModeDiff,
			})
			if createErr != nil {
				errs <- createErr
				return
			}
			childIDs[idx] = rec.SnapshotID
		}(i)
	}
	wg.Wait()
	close(errs)
	for createErr := range errs {
		require.NoError(t, createErr)
	}

	gotParent, err := st.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(workers), gotParent.ChildRefCount)

	delErrs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if delErr := st.DeleteSnapshot(ctx, id); delErr != nil {
				delErrs <- delErr
			}
		}(childIDs[i])
	}
	wg.Wait()
	close(delErrs)
	for delErr := range delErrs {
		require.NoError(t, delErr)
	}

	gotParent, err = st.GetSnapshot(ctx, parent.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, int64(0), gotParent.ChildRefCount)
}

func TestC6Step43_SnapshotStore_GivenInvalidRequestsTransitionsOrClosedStore_ThenFailsClosed(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 34000,
		UIDPoolEnd:   34005,
	})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID: "",
		Kind:      computestore.SnapshotKindCheckpoint,
		MemMode:   computestore.SnapshotMemModeFull,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID: "sb-1",
		Kind:      computestore.SnapshotKind("invalid"),
		MemMode:   computestore.SnapshotMemModeFull,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID: "sb-1",
		Kind:      computestore.SnapshotKindCheckpoint,
		MemMode:   computestore.SnapshotMemMode("invalid"),
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "self-loop",
		ParentSnapshotID: "self-loop",
		SandboxID:        "sb-1",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeFull,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	rec, err := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-dup",
		SandboxID:  "sb-1",
		Kind:       computestore.SnapshotKindCheckpoint,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-dup",
		SandboxID:  "sb-1",
		Kind:       computestore.SnapshotKindCheckpoint,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.ErrorIs(t, err, computestore.ErrSnapshotAlreadyExists)

	_, err = st.MarkSnapshotReady(ctx, rec.SnapshotID, computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	_, err = st.MarkSnapshotReady(ctx, rec.SnapshotID, computestore.SnapshotReadyUpdate{})
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	_, err = st.MarkSnapshotDeleting(ctx, rec.SnapshotID)
	require.NoError(t, err)

	_, err = st.MarkSnapshotDeleting(ctx, rec.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	require.NoError(t, st.Close())

	_, err = st.GetSnapshot(ctx, rec.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st.ListSnapshots(ctx, computestore.SnapshotFilter{})
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SandboxID: "sb-closed",
		Kind:      computestore.SnapshotKindCheckpoint,
		MemMode:   computestore.SnapshotMemModeFull,
	})
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
}

func TestC6Step43_OSOrphanCleaner_GivenSnapshotArtifactEscapingBaseDir_ThenRejectsWithoutDeleting(t *testing.T) {
	root := t.TempDir()
	snapBase := filepath.Join(root, "compute-snapshots")
	outsideFile := filepath.Join(root, "outside-secret.bin")
	require.NoError(t, os.MkdirAll(snapBase, 0o700))
	require.NoError(t, os.WriteFile(outsideFile, []byte("keep"), 0o600))

	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		AllowedSnapshotBaseDir: snapBase,
	})

	err := cleaner.CleanOrphanSnapshot(context.Background(), computestore.SnapshotRecord{
		SnapshotID:  "snap-escape",
		VMStatePath: outsideFile,
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "outside allowed snapshot base")

	_, statErr := os.Lstat(outsideFile)
	require.NoError(t, statErr)
}
