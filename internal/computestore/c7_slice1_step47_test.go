package computestore_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func TestC7Step47_HibernateAndWake_GivenRunningSandboxWithReadySnapshot_ThenHibernatesReleasesResourcesPreventsDuplicateSpawnAndWakesCleanly(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	t1 := time.Date(2026, 7, 1, 9, 0, 0, 0, time.UTC)
	now := t1

	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 40000,
		UIDPoolEnd:   40000,
		Now:          func() time.Time { return now },
	})
	require.NoError(t, err)

	rootfsDiskID := uuid.MustParse("10000000-0000-7000-8000-000000000001")
	wsDiskID := uuid.MustParse("20000000-0000-7000-8000-000000000002")
	ublkDev := int32(7)

	spawned, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:         "sb-hib-1",
		RootFSDiskID:      rootfsDiskID,
		RootFSBranch:      "main",
		WorkspaceDiskID:   wsDiskID,
		WorkspaceBranch:   "work",
		OwnsRootFSDisk:    true,
		OwnsWorkspaceDisk: false,
		SourceSnapshotID:  "snap-origin",
		ParentSandboxID:   "sb-parent",
		CgroupPath:        "bowl/sb-hib-1",
		ChrootDir:         "/var/lib/bowl/jailer/sb-hib-1",
		UblkDevID:         &ublkDev,
		VsockUDSPath:      "/var/lib/bowl/jailer/sb-hib-1/vsock.sock",
	})
	require.NoError(t, err)
	require.Equal(t, uint32(40000), spawned.JailerUID)
	require.Equal(t, "snap-origin", spawned.SourceSnapshotID)
	require.Equal(t, "sb-parent", spawned.ParentSandboxID)

	running, err := st.MarkRunning(ctx, spawned.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:        4242,
		UblkDevID:    &ublkDev,
		VsockUDSPath: "/var/lib/bowl/jailer/sb-hib-1/vsock.sock",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, running.State)

	_, err = st.MarkHibernated(ctx, running.SandboxInstanceUID, "snap-missing")
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)

	snap, err := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:      "snap-hib-1",
		SandboxID:       "sb-hib-1",
		Kind:            computestore.SnapshotKindHibernate,
		MemMode:         computestore.SnapshotMemModeFull,
		RootFSDiskID:    rootfsDiskID,
		WorkspaceDiskID: wsDiskID,
	})
	require.NoError(t, err)

	_, err = st.MarkHibernated(ctx, running.SandboxInstanceUID, snap.SnapshotID)
	require.ErrorIs(t, err, computestore.ErrSnapshotNotReady)

	_, err = st.MarkSnapshotReady(ctx, snap.SnapshotID, computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/snap-hib-1/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/snap-hib-1/mem",
	})
	require.NoError(t, err)

	now = t1.Add(30 * time.Second)
	hib, err := st.MarkHibernated(ctx, running.SandboxInstanceUID, snap.SnapshotID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, hib.State)
	require.False(t, hib.State.IsActive())
	require.Equal(t, "snap-hib-1", hib.HibernateSnapshotID)
	require.Equal(t, "snap-origin", hib.SourceSnapshotID)
	require.Equal(t, "sb-parent", hib.ParentSandboxID)
	require.Equal(t, 0, hib.VMPID)
	require.Nil(t, hib.UblkDevID)
	require.Equal(t, uint32(0), hib.JailerUID)
	require.Equal(t, uint32(0), hib.JailerGID)
	require.Empty(t, hib.CgroupPath)
	require.Empty(t, hib.ChrootDir)
	require.Empty(t, hib.VsockUDSPath)

	_, err = st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-hib-1",
	})
	require.ErrorIs(t, err, computestore.ErrSandboxHibernated)

	other, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-other",
		UblkDevID: &ublkDev,
	})
	require.NoError(t, err)
	require.Equal(t, uint32(40000), other.JailerUID)
	require.NoError(t, st.Release(ctx, other.SandboxInstanceUID))

	require.NoError(t, st.Close())

	st2, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 40000,
		UIDPoolEnd:   40001,
		Now:          func() time.Time { return now },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st2.Close()) })

	require.False(t, st2.NeedsReconciliation())
	require.Empty(t, st2.PendingOrphans())
	require.Empty(t, st2.PendingOrphanSnapshots())

	loaded, err := st2.GetBySandboxID(ctx, "sb-hib-1")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, loaded.State)
	require.Equal(t, "snap-hib-1", loaded.HibernateSnapshotID)

	now = t1.Add(60 * time.Second)
	hibRec, wakeRec, err := st2.ReserveWakeIntent(ctx, "sb-hib-1")
	require.NoError(t, err)
	require.Equal(t, hib.SandboxInstanceUID, hibRec.SandboxInstanceUID)
	require.NotEqual(t, hib.SandboxInstanceUID, wakeRec.SandboxInstanceUID)
	require.Equal(t, computestore.StateSpawning, wakeRec.State)
	require.Equal(t, uint32(40000), wakeRec.JailerUID)
	require.Equal(t, uint32(40000), wakeRec.JailerGID)
	require.Equal(t, rootfsDiskID, wakeRec.RootFSDiskID)
	require.Equal(t, "main", wakeRec.RootFSBranch)
	require.True(t, wakeRec.OwnsRootFSDisk)
	require.Equal(t, wsDiskID, wakeRec.WorkspaceDiskID)
	require.Equal(t, "work", wakeRec.WorkspaceBranch)
	require.False(t, wakeRec.OwnsWorkspaceDisk)
	require.Equal(t, "sb-parent", wakeRec.ParentSandboxID)
	require.Equal(t, "snap-origin", wakeRec.SourceSnapshotID)
	require.Equal(t, "snap-hib-1", wakeRec.HibernateSnapshotID)

	_, _, err = st2.ReserveWakeIntent(ctx, "sb-hib-1")
	require.ErrorIs(t, err, computestore.ErrSandboxAlreadyActive)

	_, err = st2.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-hib-1"})
	require.ErrorIs(t, err, computestore.ErrSandboxAlreadyActive)

	reverted, err := st2.AbortWake(ctx, wakeRec.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, reverted.State)
	require.Equal(t, hib.SandboxInstanceUID, reverted.SandboxInstanceUID)

	_, err = st2.Get(ctx, wakeRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrNotFound)

	gotAfterAbort, err := st2.GetBySandboxID(ctx, "sb-hib-1")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, gotAfterAbort.State)

	_, wakeRec2, err := st2.ReserveWakeIntent(ctx, "sb-hib-1")
	require.NoError(t, err)
	wokeRunning, err := st2.MarkRunning(ctx, wakeRec2.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:        5151,
		UblkDevID:    &ublkDev,
		VsockUDSPath: "/var/lib/bowl/jailer/sb-hib-1/vsock2.sock",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, wokeRunning.State)
	require.Equal(t, 5151, wokeRunning.VMPID)

	all, err := st2.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.Equal(t, wakeRec2.SandboxInstanceUID, all[0].SandboxInstanceUID)
}

func TestC7Step47_HibernateCrashDuringWake_WhenReopenedAndReconciled_ThenCleansWakeOrphanAndPreservesHibernatedSandbox(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")

	st1, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 41000,
		UIDPoolEnd:   41005,
	})
	require.NoError(t, err)

	rec, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-crash-wake",
	})
	require.NoError(t, err)
	_, err = st1.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 1234})
	require.NoError(t, err)

	snap, err := st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-crash-wake",
		SandboxID:  "sb-crash-wake",
		Kind:       computestore.SnapshotKindHibernate,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotReady(ctx, snap.SnapshotID, computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	hib, err := st1.MarkHibernated(ctx, rec.SandboxInstanceUID, snap.SnapshotID)
	require.NoError(t, err)

	_, wakeRec, err := st1.ReserveWakeIntent(ctx, "sb-crash-wake")
	require.NoError(t, err)
	require.NoError(t, st1.Close())

	st2 := openTestStore(t, dir, 41000, 41005)
	require.True(t, st2.NeedsReconciliation())
	orphans := st2.PendingOrphans()
	require.Len(t, orphans, 1)
	require.Equal(t, wakeRec.SandboxInstanceUID, orphans[0].SandboxInstanceUID)
	require.Empty(t, st2.PendingOrphanSnapshots())

	report, err := st2.ReconcileOrphans(ctx, computestore.OrphanCleanerFunc(func(_ context.Context, _ computestore.SandboxRecord) error {
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, 1, report.Found)
	require.Equal(t, 1, report.Cleaned)
	require.False(t, st2.NeedsReconciliation())

	got, err := st2.GetBySandboxID(ctx, "sb-crash-wake")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, got.State)
	require.Equal(t, hib.SandboxInstanceUID, got.SandboxInstanceUID)

	_, wakeRec2, err := st2.ReserveWakeIntent(ctx, "sb-crash-wake")
	require.NoError(t, err)
	require.Equal(t, computestore.StateSpawning, wakeRec2.State)
}

func TestC7Step47_HibernateTerminal_GivenHibernatedSandbox_ThenAllowsMarkStoppedAndDeleteSandboxRecordAndRecords(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, filepath.Join(t.TempDir(), "compute-state"), 42000, 42010)

	mkHibernated := func(sandboxID, snapID string) computestore.SandboxRecord {
		rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: sandboxID})
		require.NoError(t, err)
		_, err = st.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 2001})
		require.NoError(t, err)
		_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
			SnapshotID: snapID,
			SandboxID:  sandboxID,
			Kind:       computestore.SnapshotKindHibernate,
			MemMode:    computestore.SnapshotMemModeFull,
		})
		require.NoError(t, err)
		_, err = st.MarkSnapshotReady(ctx, snapID, computestore.SnapshotReadyUpdate{})
		require.NoError(t, err)
		hib, err := st.MarkHibernated(ctx, rec.SandboxInstanceUID, snapID)
		require.NoError(t, err)
		return hib
	}

	hib1 := mkHibernated("sb-stop-from-hib", "snap-stop-1")
	stopped, err := st.MarkStopped(ctx, hib1.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateStopped, stopped.State)

	respawned, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-stop-from-hib"})
	require.NoError(t, err)
	_, err = st.DeleteSandboxRecords(ctx, "sb-stop-from-hib")
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	_, err = st.MarkStopped(ctx, respawned.SandboxInstanceUID)
	require.NoError(t, err)

	deletedCount, err := st.DeleteSandboxRecords(ctx, "sb-stop-from-hib")
	require.NoError(t, err)
	require.Equal(t, 2, deletedCount)

	_, err = st.GetBySandboxID(ctx, "sb-stop-from-hib")
	require.ErrorIs(t, err, computestore.ErrNotFound)

	hib2 := mkHibernated("sb-del-single", "snap-del-2")
	require.NoError(t, st.DeleteSandboxRecord(ctx, hib2.SandboxInstanceUID))
	_, err = st.GetBySandboxID(ctx, "sb-del-single")
	require.ErrorIs(t, err, computestore.ErrNotFound)
}

func TestC7Step47_DiskReferences_GivenActiveHibernatedStoppedSandboxesAndReadySnapshots_ThenReportsAllBlockersAndClearsOnDelete(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, filepath.Join(t.TempDir(), "compute-state"), 43000, 43020)

	sharedRootFS := uuid.MustParse("30000000-0000-7000-8000-000000000001")
	sharedWS := uuid.MustParse("30000000-0000-7000-8000-000000000002")
	unreferencedDisk := uuid.MustParse("30000000-0000-7000-8000-000000000099")

	sbActive, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:       "sb-active",
		RootFSDiskID:    sharedRootFS,
		WorkspaceDiskID: sharedWS,
	})
	require.NoError(t, err)
	_, err = st.MarkRunning(ctx, sbActive.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 3001})
	require.NoError(t, err)

	sbHib, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:       "sb-hib",
		RootFSDiskID:    sharedRootFS,
		WorkspaceDiskID: sharedWS,
	})
	require.NoError(t, err)
	_, err = st.MarkRunning(ctx, sbHib.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 3002})
	require.NoError(t, err)
	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:      "snap-shared-ready",
		SandboxID:       "sb-hib",
		Kind:            computestore.SnapshotKindHibernate,
		MemMode:         computestore.SnapshotMemModeFull,
		RootFSDiskID:    sharedRootFS,
		WorkspaceDiskID: sharedWS,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-shared-ready", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)
	_, err = st.MarkHibernated(ctx, sbHib.SandboxInstanceUID, "snap-shared-ready")
	require.NoError(t, err)

	sbStopped, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:       "sb-stopped",
		RootFSDiskID:    sharedRootFS,
		WorkspaceDiskID: sharedWS,
	})
	require.NoError(t, err)
	_, err = st.MarkStopped(ctx, sbStopped.SandboxInstanceUID)
	require.NoError(t, err)

	report, err := st.DiskReferences(ctx, sharedRootFS, "")
	require.NoError(t, err)
	require.True(t, report.Referenced())
	require.Equal(t, sharedRootFS, report.DiskID)
	require.Equal(t, []string{"sb-active", "sb-hib", "sb-stopped"}, report.SandboxIDs)
	require.Equal(t, []string{"snap-shared-ready"}, report.SnapshotIDs)

	exclReport, err := st.DiskReferences(ctx, sharedWS, "sb-active")
	require.NoError(t, err)
	require.True(t, exclReport.Referenced())
	require.Equal(t, []string{"sb-hib", "sb-stopped"}, exclReport.SandboxIDs)
	require.Equal(t, []string{"snap-shared-ready"}, exclReport.SnapshotIDs)

	emptyReport, err := st.DiskReferences(ctx, unreferencedDisk, "")
	require.NoError(t, err)
	require.False(t, emptyReport.Referenced())
	require.Empty(t, emptyReport.SandboxIDs)
	require.Empty(t, emptyReport.SnapshotIDs)

	_, err = st.DeleteSandboxRecords(ctx, "sb-stopped")
	require.NoError(t, err)

	afterDelStopped, err := st.DiskReferences(ctx, sharedRootFS, "")
	require.NoError(t, err)
	require.Equal(t, []string{"sb-active", "sb-hib"}, afterDelStopped.SandboxIDs)
}

func TestC7Step47_SnapshotGuardsAndLineage_GivenChildrenHibernatedAndActiveLeases_ThenBlocksWithStructuredBlockerIDsAndComputesLineageAndDepth(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, filepath.Join(t.TempDir(), "compute-state"), 44000, 44020)

	_, err := st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-s0-full",
		SandboxID:  "sb-base",
		Kind:       computestore.SnapshotKindForkBase,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-s0-full", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-s1-diff",
		ParentSnapshotID: "snap-s0-full",
		SandboxID:        "sb-base",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeDiff,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-s1-diff", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-s2-diff",
		ParentSnapshotID: "snap-s1-diff",
		SandboxID:        "sb-base",
		Kind:             computestore.SnapshotKindHibernate,
		MemMode:          computestore.SnapshotMemModeDiff,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-s2-diff", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-s3-full",
		ParentSnapshotID: "snap-s2-diff",
		SandboxID:        "sb-base",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-s3-full", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-s4-diff",
		ParentSnapshotID: "snap-s3-full",
		SandboxID:        "sb-base",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeDiff,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-s4-diff", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	lineage, err := st.SnapshotLineage(ctx, "snap-s2-diff")
	require.NoError(t, err)
	require.Len(t, lineage, 3)
	require.Equal(t, "snap-s2-diff", lineage[0].SnapshotID)
	require.Equal(t, "snap-s1-diff", lineage[1].SnapshotID)
	require.Equal(t, "snap-s0-full", lineage[2].SnapshotID)

	depthS0, err := st.DiffChainDepth(ctx, "snap-s0-full")
	require.NoError(t, err)
	require.Equal(t, 0, depthS0)

	depthS1, err := st.DiffChainDepth(ctx, "snap-s1-diff")
	require.NoError(t, err)
	require.Equal(t, 1, depthS1)

	depthS2, err := st.DiffChainDepth(ctx, "snap-s2-diff")
	require.NoError(t, err)
	require.Equal(t, 2, depthS2)

	depthS3, err := st.DiffChainDepth(ctx, "snap-s3-full")
	require.NoError(t, err)
	require.Equal(t, 0, depthS3)

	depthS4, err := st.DiffChainDepth(ctx, "snap-s4-diff")
	require.NoError(t, err)
	require.Equal(t, 1, depthS4)

	sbHib, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-hib-pin"})
	require.NoError(t, err)
	_, err = st.MarkRunning(ctx, sbHib.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 4001})
	require.NoError(t, err)
	_, err = st.MarkHibernated(ctx, sbHib.SandboxInstanceUID, "snap-s2-diff")
	require.NoError(t, err)

	sbActive, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:        "sb-active-lease",
		SourceSnapshotID: "snap-s4-diff",
	})
	require.NoError(t, err)

	err = st.CheckSnapshotDeletable(ctx, "snap-s0-full")
	var blocked *computestore.SnapshotBlockedError
	require.ErrorAs(t, err, &blocked)
	require.ErrorIs(t, err, computestore.ErrSnapshotHasChildren)
	require.ErrorIs(t, err, computestore.ErrSnapshotPinned)
	require.Equal(t, "snap-s0-full", blocked.SnapshotID)
	require.Equal(t, []string{"snap-s1-diff"}, blocked.ChildSnapshotIDs)
	require.Equal(t, []string{"sb-hib-pin"}, blocked.HibernatedSandboxIDs)
	require.Equal(t, []string{"sb-active-lease"}, blocked.ActiveLeaseIDs)

	_, err = st.MarkSnapshotDeleting(ctx, "snap-s4-diff")
	var leafBlocked *computestore.SnapshotBlockedError
	require.ErrorAs(t, err, &leafBlocked)
	require.ErrorIs(t, err, computestore.ErrSnapshotPinned)
	require.Empty(t, leafBlocked.ChildSnapshotIDs)
	require.Empty(t, leafBlocked.HibernatedSandboxIDs)
	require.Equal(t, []string{"sb-active-lease"}, leafBlocked.ActiveLeaseIDs)

	_, err = st.MarkStopped(ctx, sbActive.SandboxInstanceUID)
	require.NoError(t, err)
	require.NoError(t, st.CheckSnapshotDeletable(ctx, "snap-s4-diff"))
	_, err = st.MarkSnapshotDeleting(ctx, "snap-s4-diff")
	require.NoError(t, err)
	require.NoError(t, st.DeleteSnapshot(ctx, "snap-s4-diff"))

	require.NoError(t, st.DeleteSnapshot(ctx, "snap-s3-full"))

	_, err = st.MarkSnapshotDeleting(ctx, "snap-s2-diff")
	var hibBlocked *computestore.SnapshotBlockedError
	require.ErrorAs(t, err, &hibBlocked)
	require.ErrorIs(t, err, computestore.ErrSnapshotPinned)
	require.Equal(t, []string{"sb-hib-pin"}, hibBlocked.HibernatedSandboxIDs)

	_, err = st.MarkStopped(ctx, sbHib.SandboxInstanceUID)
	require.NoError(t, err)
	require.NoError(t, st.CheckSnapshotDeletable(ctx, "snap-s2-diff"))
	_, err = st.MarkSnapshotDeleting(ctx, "snap-s2-diff")
	require.NoError(t, err)
	require.NoError(t, st.DeleteSnapshot(ctx, "snap-s2-diff"))
}

func TestC7Step47_ConcurrentWakeAndStoppingHibernate_ThenEnforcesSingleWinnerAndPinsWakeSnapshot(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, filepath.Join(t.TempDir(), "compute-state"), 45000, 45020)

	rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-stopping-hib"})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-stopping-hib",
		SandboxID:  "sb-stopping-hib",
		Kind:       computestore.SnapshotKindHibernate,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-stopping-hib", computestore.SnapshotReadyUpdate{})
	require.NoError(t, err)

	_, err = st.MarkHibernated(ctx, rec.SandboxInstanceUID, "snap-stopping-hib")
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	_, err = st.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 5001})
	require.NoError(t, err)
	_, err = st.MarkStopping(ctx, rec.SandboxInstanceUID)
	require.NoError(t, err)

	hib, err := st.MarkHibernated(ctx, rec.SandboxInstanceUID, "snap-stopping-hib")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, hib.State)

	const callers = 8
	results := make(chan error, callers)
	winners := make(chan computestore.SandboxRecord, callers)
	for range callers {
		go func() {
			_, wakeRec, wakeErr := st.ReserveWakeIntent(ctx, "sb-stopping-hib")
			if wakeErr == nil {
				winners <- wakeRec
			}
			results <- wakeErr
		}()
	}

	var okCount, activeErrCount int
	for range callers {
		wakeErr := <-results
		if wakeErr == nil {
			okCount++
		} else {
			require.ErrorIs(t, wakeErr, computestore.ErrSandboxAlreadyActive)
			activeErrCount++
		}
	}
	require.Equal(t, 1, okCount)
	require.Equal(t, callers-1, activeErrCount)

	winner := <-winners
	_, err = st.MarkRunning(ctx, winner.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 5002})
	require.NoError(t, err)

	err = st.CheckSnapshotDeletable(ctx, "snap-stopping-hib")
	var blocked *computestore.SnapshotBlockedError
	require.ErrorAs(t, err, &blocked)
	require.Empty(t, blocked.HibernatedSandboxIDs)
	require.Equal(t, []string{"sb-stopping-hib"}, blocked.ActiveLeaseIDs)
}
