package computestore_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func openTestStore(t *testing.T, dir string, startUID, endUID uint32) *computestore.Store {
	t.Helper()
	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: startUID,
		UIDPoolEnd:   endUID,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, st.Close())
	})
	return st
}

func TestC4Step23_Store_GivenInvalidOptions_WhenOpened_ThenFailsClosed(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "compute-state")

	_, err := computestore.Open(computestore.Options{
		Dir:          "",
		UIDPoolStart: 10000,
		UIDPoolEnd:   10010,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidOptions)

	_, err = computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 0,
		UIDPoolEnd:   10010,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidOptions)

	_, err = computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 10010,
		UIDPoolEnd:   10009,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidOptions)
}

func TestC4Step23_Store_GivenCleanPool_WhenReservingTransitioningAndReleasing_ThenPersistsDurablyAndReclaimsUID(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	rootfsID := uuid.MustParse("11111111-1111-7111-8111-111111111111")
	wsID := uuid.MustParse("22222222-2222-7222-8222-222222222222")

	st := openTestStore(t, dir, 20000, 20001)
	require.False(t, st.NeedsReconciliation())

	rec1, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:       "sb-alpha",
		RootFSDiskID:    rootfsID,
		RootFSBranch:    "main",
		WorkspaceDiskID: wsID,
		WorkspaceBranch: "dev",
		CgroupPath:      "bowl/sb-alpha",
		ChrootDir:       "/var/lib/bowl/jailer/sb-alpha",
		UblkDevID:       new(int32(0)),
		VsockUDSPath:    "/var/lib/bowl/jailer/sb-alpha/v.sock",
	})
	require.NoError(t, err)
	require.Equal(t, "sb-alpha", rec1.SandboxID)
	require.Equal(t, uuid.Version(7), rec1.SandboxInstanceUID.Version())
	require.Equal(t, computestore.StateSpawning, rec1.State)
	require.Equal(t, uint32(20000), rec1.JailerUID)
	require.Equal(t, uint32(20000), rec1.JailerGID)
	require.Equal(t, rootfsID, rec1.RootFSDiskID)
	require.Equal(t, "main", rec1.RootFSBranch)
	require.Equal(t, wsID, rec1.WorkspaceDiskID)
	require.Equal(t, "dev", rec1.WorkspaceBranch)
	require.NotNil(t, rec1.UblkDevID)
	require.Equal(t, int32(0), *rec1.UblkDevID)
	require.False(t, rec1.CreatedAt.IsZero())
	require.False(t, rec1.UpdatedAt.IsZero())

	_, err = st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-alpha",
	})
	require.ErrorIs(t, err, computestore.ErrSandboxAlreadyActive)

	_, err = st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-dup-ublk",
		UblkDevID: new(int32(0)),
	})
	require.ErrorIs(t, err, computestore.ErrUblkDevIDInUse)

	rec2, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:  "sb-beta",
		CgroupPath: "bowl/sb-beta",
		ChrootDir:  "/var/lib/bowl/jailer/sb-beta",
		UblkDevID:  new(int32(1)),
	})
	require.NoError(t, err)
	require.Equal(t, uint32(20001), rec2.JailerUID)
	require.Equal(t, uint32(20001), rec2.JailerGID)

	_, err = st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-gamma",
	})
	require.ErrorIs(t, err, computestore.ErrUIDPoolExhausted)

	running1, err := st.MarkRunning(ctx, rec1.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:        4242,
		VsockUDSPath: "/var/lib/bowl/jailer/sb-alpha/run/v.sock",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.StateRunning, running1.State)
	require.Equal(t, 4242, running1.VMPID)
	require.Equal(t, "/var/lib/bowl/jailer/sb-alpha/run/v.sock", running1.VsockUDSPath)

	stopping1, err := st.MarkStopping(ctx, rec1.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateStopping, stopping1.State)

	stopped1, err := st.MarkStopped(ctx, rec1.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateStopped, stopped1.State)

	rec3, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-gamma",
		UblkDevID: new(int32(0)),
	})
	require.NoError(t, err)
	require.Equal(t, uint32(20000), rec3.JailerUID)
	require.Equal(t, uint32(20000), rec3.JailerGID)

	failed2, err := st.MarkFailed(ctx, rec2.SandboxInstanceUID, "boot timeout")
	require.NoError(t, err)
	require.Equal(t, computestore.StateFailed, failed2.State)
	require.Equal(t, "boot timeout", failed2.LastError)

	require.NoError(t, st.Release(ctx, rec1.SandboxInstanceUID))
	_, err = st.Get(ctx, rec1.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrNotFound)

	got3, err := st.GetBySandboxID(ctx, "sb-gamma")
	require.NoError(t, err)
	require.Equal(t, rec3.SandboxInstanceUID, got3.SandboxInstanceUID)

	require.NoError(t, st.Release(ctx, rec3.SandboxInstanceUID))
	require.NoError(t, st.Close())

	reopened := openTestStore(t, dir, 20000, 20001)
	require.False(t, reopened.NeedsReconciliation())
	all, err := reopened.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.Equal(t, rec2.SandboxInstanceUID, all[0].SandboxInstanceUID)
	require.Equal(t, computestore.StateFailed, all[0].State)
}

func TestC4Step23_Store_GivenCrashedActiveRecords_WhenReopened_ThenGatesSpawnsUntilOrphanReconciliationSucceeds(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")

	st1, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 30000,
		UIDPoolEnd:   30002,
	})
	require.NoError(t, err)

	spawningRec, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:  "sb-spawning",
		CgroupPath: "bowl/sb-spawning",
		ChrootDir:  "/var/lib/bowl/jailer/sb-spawning",
		UblkDevID:  new(int32(3)),
	})
	require.NoError(t, err)

	runningRec, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:  "sb-running",
		CgroupPath: "bowl/sb-running",
		ChrootDir:  "/var/lib/bowl/jailer/sb-running",
		UblkDevID:  new(int32(4)),
	})
	require.NoError(t, err)
	runningRec, err = st1.MarkRunning(ctx, runningRec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 8888})
	require.NoError(t, err)

	stoppingRec, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:  "sb-stopping",
		CgroupPath: "bowl/sb-stopping",
		ChrootDir:  "/var/lib/bowl/jailer/sb-stopping",
		UblkDevID:  new(int32(5)),
	})
	require.NoError(t, err)
	stoppingRec, err = st1.MarkStopping(ctx, stoppingRec.SandboxInstanceUID)
	require.NoError(t, err)

	require.NoError(t, st1.Close())

	st2 := openTestStore(t, dir, 30000, 30002)
	require.True(t, st2.NeedsReconciliation())
	require.Len(t, st2.PendingOrphans(), 3)

	_, err = st2.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-new-blocked",
	})
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)

	err = st2.Release(ctx, spawningRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)

	_, err = st2.ReconcileOrphans(ctx, nil)
	require.ErrorIs(t, err, computestore.ErrNilOrphanCleaner)
	require.True(t, st2.NeedsReconciliation())

	cleanedIDs := make([]string, 0, 3)
	report, err := st2.ReconcileOrphans(ctx, computestore.OrphanCleanerFunc(func(_ context.Context, rec computestore.SandboxRecord) error {
		cleanedIDs = append(cleanedIDs, rec.SandboxID)
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, computestore.ReconcileReport{Found: 3, Cleaned: 3, Failed: 0}, report)
	require.ElementsMatch(t, []string{"sb-spawning", "sb-running", "sb-stopping"}, cleanedIDs)
	require.False(t, st2.NeedsReconciliation())
	require.Empty(t, st2.PendingOrphans())

	for _, uid := range []uuid.UUID{spawningRec.SandboxInstanceUID, runningRec.SandboxInstanceUID, stoppingRec.SandboxInstanceUID} {
		got, getErr := st2.Get(ctx, uid)
		require.NoError(t, getErr)
		require.Equal(t, computestore.StateOrphaned, got.State)
	}

	nextRec, err := st2.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-after-reconcile",
		UblkDevID: new(int32(3)),
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, nextRec.JailerUID, uint32(30000))
	require.LessOrEqual(t, nextRec.JailerUID, uint32(30002))
}

func TestC4Step23_Store_GivenPartialOrphanCleanFailure_ThenKeepsFailedUIDLockedAndGateClosedUntilRetrySucceeds(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")

	st1, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 40000,
		UIDPoolEnd:   40001,
	})
	require.NoError(t, err)

	recA, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:  "sb-a",
		CgroupPath: "bowl/sb-a",
		ChrootDir:  "/var/lib/bowl/jailer/sb-a",
		UblkDevID:  new(int32(10)),
	})
	require.NoError(t, err)

	recB, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:  "sb-b",
		CgroupPath: "bowl/sb-b",
		ChrootDir:  "/var/lib/bowl/jailer/sb-b",
		UblkDevID:  new(int32(11)),
	})
	require.NoError(t, err)
	require.NoError(t, st1.Close())

	st2, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 40000,
		UIDPoolEnd:   40001,
	})
	require.NoError(t, err)

	boom := errors.New("cgroup.kill EBUSY")
	report1, err := st2.ReconcileOrphans(ctx, computestore.OrphanCleanerFunc(func(_ context.Context, rec computestore.SandboxRecord) error {
		if rec.SandboxID == "sb-a" {
			return boom
		}
		return nil
	}))
	require.ErrorIs(t, err, boom)
	require.Equal(t, computestore.ReconcileReport{Found: 2, Cleaned: 1, Failed: 1}, report1)
	require.True(t, st2.NeedsReconciliation())

	gotA, err := st2.Get(ctx, recA.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateSpawning, gotA.State)
	require.Contains(t, gotA.LastError, "cgroup.kill EBUSY")

	gotB, err := st2.Get(ctx, recB.SandboxInstanceUID)
	require.NoError(t, err)
	require.Equal(t, computestore.StateOrphaned, gotB.State)

	_, err = st2.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-blocked"})
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)

	require.NoError(t, st2.Close())

	st3 := openTestStore(t, dir, 40000, 40001)
	require.True(t, st3.NeedsReconciliation())
	pending := st3.PendingOrphans()
	require.Len(t, pending, 1)
	require.Equal(t, recA.SandboxInstanceUID, pending[0].SandboxInstanceUID)

	var retrySeen []string
	report2, err := st3.ReconcileOrphans(ctx, computestore.OrphanCleanerFunc(func(_ context.Context, rec computestore.SandboxRecord) error {
		retrySeen = append(retrySeen, rec.SandboxID)
		return nil
	}))
	require.NoError(t, err)
	require.Equal(t, computestore.ReconcileReport{Found: 1, Cleaned: 1, Failed: 0}, report2)
	require.Equal(t, []string{"sb-a"}, retrySeen)
	require.False(t, st3.NeedsReconciliation())

	newRec1, err := st3.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-c", UblkDevID: new(int32(10))})
	require.NoError(t, err)
	newRec2, err := st3.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-d", UblkDevID: new(int32(11))})
	require.NoError(t, err)
	require.NotEqual(t, newRec1.JailerUID, newRec2.JailerUID)
}

func TestC4Step23_Store_GivenConcurrentReservations_ThenAllocatesDisjointUIDsWithoutRace(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	const workers = 16

	st := openTestStore(t, dir, 50000, 50000+workers-1)

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		uids  = make(map[uint32]struct{}, workers)
		insts = make(map[uuid.UUID]struct{}, workers)
	)
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
				SandboxID: "sb-" + uuid.NewString(),
				UblkDevID: new(int32(idx)),
			})
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			uids[rec.JailerUID] = struct{}{}
			insts[rec.SandboxInstanceUID] = struct{}{}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	require.Len(t, uids, workers)
	require.Len(t, insts, workers)
}

func TestC4Step23_Store_GivenCustomClock_ThenStampsCreatedAndUpdatedTimestamps(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	t1 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Second)
	current := t1

	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 60000,
		UIDPoolEnd:   60005,
		Now:          func() time.Time { return current },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-clock"})
	require.NoError(t, err)
	require.Equal(t, t1, rec.CreatedAt)
	require.Equal(t, t1, rec.UpdatedAt)

	current = t2
	rec, err = st.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 123})
	require.NoError(t, err)
	require.Equal(t, t1, rec.CreatedAt)
	require.Equal(t, t2, rec.UpdatedAt)
}

func TestC4Step23_Store_GivenInvalidTransitionsOrClosedStore_ThenRejects(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")

	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 70000,
		UIDPoolEnd:   70002,
	})
	require.NoError(t, err)

	_, err = st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "   "})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-trans"})
	require.NoError(t, err)

	_, err = st.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 10})
	require.NoError(t, err)

	_, err = st.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 11})
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	_, err = st.MarkStopped(ctx, rec.SandboxInstanceUID)
	require.NoError(t, err)

	_, err = st.MarkStopping(ctx, rec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	_, err = st.MarkStopped(ctx, rec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	_, err = st.MarkFailed(ctx, rec.SandboxInstanceUID, "late error")
	require.ErrorIs(t, err, computestore.ErrInvalidStateTransition)

	require.NoError(t, st.Close())
	require.NoError(t, st.Close())

	_, err = st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-closed"})
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st.List(ctx)
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
}

func TestStore_GivenMutableRecordGuards_WhenInvalidContextOrState_ThenEnforcesPrecedence(t *testing.T) {
	ctx := context.Background()
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()

	dir := filepath.Join(t.TempDir(), "compute-state")
	st1, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 71000,
		UIDPoolEnd:   71010,
	})
	require.NoError(t, err)

	orphanRec, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-guard-orphan"})
	require.NoError(t, err)
	require.NoError(t, st1.Close())

	st2, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 71000,
		UIDPoolEnd:   71010,
	})
	require.NoError(t, err)

	unknownUID := uuid.MustParse("33333333-3333-7333-8333-333333333333")

	_, err = st2.UpdateSpawnResources(canceledCtx, orphanRec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{})
	require.ErrorIs(t, err, context.Canceled)
	_, err = st2.MarkRunning(canceledCtx, orphanRec.SandboxInstanceUID, computestore.RunningUpdate{})
	require.ErrorIs(t, err, context.Canceled)
	_, err = st2.MarkStopping(canceledCtx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, context.Canceled)
	_, err = st2.MarkHibernated(canceledCtx, orphanRec.SandboxInstanceUID, "")
	require.ErrorIs(t, err, context.Canceled)
	_, err = st2.AbortWake(canceledCtx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, st2.DeleteSandboxRecord(canceledCtx, orphanRec.SandboxInstanceUID), context.Canceled)
	_, err = st2.MarkStopped(canceledCtx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, st2.Release(canceledCtx, orphanRec.SandboxInstanceUID), context.Canceled)

	_, err = st2.UpdateSpawnResources(ctx, orphanRec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{})
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)
	_, err = st2.MarkRunning(ctx, orphanRec.SandboxInstanceUID, computestore.RunningUpdate{})
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)
	_, err = st2.MarkStopping(ctx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)
	_, err = st2.MarkHibernated(ctx, orphanRec.SandboxInstanceUID, "snap-1")
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)
	_, err = st2.AbortWake(ctx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)
	require.ErrorIs(t, st2.DeleteSandboxRecord(ctx, orphanRec.SandboxInstanceUID), computestore.ErrReconciliationRequired)
	_, err = st2.MarkStopped(ctx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrReconciliationRequired)
	require.ErrorIs(t, st2.Release(ctx, orphanRec.SandboxInstanceUID), computestore.ErrReconciliationRequired)

	_, err = st2.UpdateSpawnResources(ctx, unknownUID, computestore.SpawnResourcesUpdate{})
	require.ErrorIs(t, err, computestore.ErrNotFound)
	_, err = st2.MarkRunning(ctx, unknownUID, computestore.RunningUpdate{})
	require.ErrorIs(t, err, computestore.ErrNotFound)
	_, err = st2.MarkStopping(ctx, unknownUID)
	require.ErrorIs(t, err, computestore.ErrNotFound)
	_, err = st2.MarkHibernated(ctx, unknownUID, "snap-1")
	require.ErrorIs(t, err, computestore.ErrNotFound)
	_, err = st2.AbortWake(ctx, unknownUID)
	require.ErrorIs(t, err, computestore.ErrNotFound)
	require.ErrorIs(t, st2.DeleteSandboxRecord(ctx, unknownUID), computestore.ErrNotFound)
	_, err = st2.MarkStopped(ctx, unknownUID)
	require.ErrorIs(t, err, computestore.ErrNotFound)
	require.ErrorIs(t, st2.Release(ctx, unknownUID), computestore.ErrNotFound)

	require.NoError(t, st2.Close())

	_, err = st2.MarkHibernated(ctx, orphanRec.SandboxInstanceUID, "   ")
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)
	_, err = st2.MarkHibernated(ctx, orphanRec.SandboxInstanceUID, "snap-1")
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st2.UpdateSpawnResources(ctx, orphanRec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{})
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st2.MarkRunning(ctx, orphanRec.SandboxInstanceUID, computestore.RunningUpdate{})
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st2.MarkStopping(ctx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	_, err = st2.AbortWake(ctx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	require.ErrorIs(t, st2.DeleteSandboxRecord(ctx, orphanRec.SandboxInstanceUID), computestore.ErrStoreClosed)
	_, err = st2.MarkStopped(ctx, orphanRec.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrStoreClosed)
	require.ErrorIs(t, st2.Release(ctx, orphanRec.SandboxInstanceUID), computestore.ErrStoreClosed)
}

func TestStore_GivenUblkDevIDSwap_WhenUpdatingOrMarkingRunning_ThenSyncsIndexAndRejectsConflicts(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t, filepath.Join(t.TempDir(), "compute-state"), 72000, 72010)

	rec1, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-ublk-1",
		UblkDevID: new(int32(20)),
	})
	require.NoError(t, err)

	rec2, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-ublk-2",
		UblkDevID: new(int32(21)),
	})
	require.NoError(t, err)

	updated1, err := st.UpdateSpawnResources(ctx, rec1.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		UblkDevID: new(int32(22)),
	})
	require.NoError(t, err)
	require.NotNil(t, updated1.UblkDevID)
	require.Equal(t, int32(22), *updated1.UblkDevID)

	updated2, err := st.UpdateSpawnResources(ctx, rec2.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		UblkDevID: new(int32(20)),
	})
	require.NoError(t, err)
	require.NotNil(t, updated2.UblkDevID)
	require.Equal(t, int32(20), *updated2.UblkDevID)

	_, err = st.MarkRunning(ctx, rec1.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:     1001,
		UblkDevID: new(int32(20)),
	})
	require.ErrorIs(t, err, computestore.ErrUblkDevIDInUse)

	running1, err := st.MarkRunning(ctx, rec1.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:     1001,
		UblkDevID: new(int32(23)),
	})
	require.NoError(t, err)
	require.NotNil(t, running1.UblkDevID)
	require.Equal(t, int32(23), *running1.UblkDevID)

	running2, err := st.MarkRunning(ctx, rec2.SandboxInstanceUID, computestore.RunningUpdate{
		VMPID:     1002,
		UblkDevID: new(int32(22)),
	})
	require.NoError(t, err)
	require.NotNil(t, running2.UblkDevID)
	require.Equal(t, int32(22), *running2.UblkDevID)

	rec3, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-ublk-3",
		UblkDevID: new(int32(20)),
	})
	require.NoError(t, err)
	require.NotNil(t, rec3.UblkDevID)
	require.Equal(t, int32(20), *rec3.UblkDevID)
}

func TestStore_GivenWakingSandbox_WhenMarkedHibernatedFromStopping_ThenSupersedesOldHibernatedRecord(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	st1, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 73000,
		UIDPoolEnd:   73010,
	})
	require.NoError(t, err)

	_, err = st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-hib-old",
		SandboxID:  "sb-rehib",
		Kind:       computestore.SnapshotKindHibernate,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotReady(ctx, "snap-hib-old", computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/snap-hib-old/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/snap-hib-old/mem",
	})
	require.NoError(t, err)

	_, err = st1.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-hib-new",
		SandboxID:  "sb-rehib",
		Kind:       computestore.SnapshotKindHibernate,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st1.MarkSnapshotReady(ctx, "snap-hib-new", computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/snap-hib-new/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/snap-hib-new/mem",
	})
	require.NoError(t, err)

	rec, err := st1.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-rehib"})
	require.NoError(t, err)
	_, err = st1.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 2001})
	require.NoError(t, err)
	oldHib, err := st1.MarkHibernated(ctx, rec.SandboxInstanceUID, "snap-hib-old")
	require.NoError(t, err)

	_, wakeRec, err := st1.ReserveWakeIntent(ctx, "sb-rehib")
	require.NoError(t, err)
	_, err = st1.MarkStopping(ctx, wakeRec.SandboxInstanceUID)
	require.NoError(t, err)

	newHib, err := st1.MarkHibernated(ctx, wakeRec.SandboxInstanceUID, "snap-hib-new")
	require.NoError(t, err)
	require.Equal(t, computestore.StateHibernated, newHib.State)
	require.Equal(t, "snap-hib-new", newHib.HibernateSnapshotID)

	_, err = st1.Get(ctx, oldHib.SandboxInstanceUID)
	require.ErrorIs(t, err, computestore.ErrNotFound)

	got, err := st1.GetBySandboxID(ctx, "sb-rehib")
	require.NoError(t, err)
	require.Equal(t, newHib.SandboxInstanceUID, got.SandboxInstanceUID)
	require.Equal(t, "snap-hib-new", got.HibernateSnapshotID)

	require.NoError(t, st1.Close())

	st2 := openTestStore(t, dir, 73000, 73010)
	require.False(t, st2.NeedsReconciliation())
	all, err := st2.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.Equal(t, newHib.SandboxInstanceUID, all[0].SandboxInstanceUID)
	require.Equal(t, "snap-hib-new", all[0].HibernateSnapshotID)
}

func seedRawPebbleEntry(t *testing.T, dir string, key, val []byte) {
	t.Helper()
	db, err := pebble.Open(dir, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, db.Set(key, val, pebble.Sync))
	require.NoError(t, db.Close())
}

func TestStore_GivenCorruptKeys_WhenOpened_ThenReturnsError(t *testing.T) {
	cases := []struct {
		name      string
		key       string
		errSubstr string
	}{
		{
			name:      "instance",
			key:       "inst/not-a-uuid",
			errSubstr: "invalid compute instance key",
		},
		{
			name:      "snapshot",
			key:       "snap/..",
			errSubstr: "invalid compute snapshot key id",
		},
		{
			name:      "preview",
			key:       "prev/..",
			errSubstr: "invalid compute preview key id",
		},
		{
			name:      "canary",
			key:       "canary/..",
			errSubstr: "invalid compute canary key id",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "compute-state")
			seedRawPebbleEntry(t, dir, []byte(tc.key), []byte("{}"))

			_, err := computestore.Open(computestore.Options{
				Dir:          dir,
				UIDPoolStart: 74000,
				UIDPoolEnd:   74010,
			})
			require.ErrorContains(t, err, tc.errSubstr)
		})
	}
}

func TestStore_GivenCorruptJSONPayloads_WhenOpened_ThenReturnsLabeledDecodeError(t *testing.T) {
	uid := "11111111-1111-7111-8111-111111111111"
	cases := []struct {
		name      string
		key       string
		errSubstr string
	}{
		{
			name:      "instance",
			key:       "inst/" + uid,
			errSubstr: "decode record " + uid + ":",
		},
		{
			name:      "snapshot",
			key:       "snap/snap-corrupt",
			errSubstr: "decode snapshot record snap-corrupt:",
		},
		{
			name:      "preview",
			key:       "prev/prev-corrupt",
			errSubstr: "decode preview route prev-corrupt:",
		},
		{
			name:      "canary",
			key:       "canary/canary-corrupt",
			errSubstr: "decode canary incident canary-corrupt:",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "compute-state")
			seedRawPebbleEntry(t, dir, []byte(tc.key), []byte("{corrupt-json"))

			_, err := computestore.Open(computestore.Options{
				Dir:          dir,
				UIDPoolStart: 74100,
				UIDPoolEnd:   74110,
			})
			require.ErrorContains(t, err, tc.errSubstr)
		})
	}
}

func TestStore_CheckSnapshotDeletableAndDeleteSnapshot_ErrorParity(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "compute-state")
	st, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 74200,
		UIDPoolEnd:   74210,
	})
	require.NoError(t, err)

	assertBothErrorIs := func(callCtx context.Context, store *computestore.Store, snapshotID string, target error) {
		t.Helper()
		require.ErrorIs(t, store.CheckSnapshotDeletable(callCtx, snapshotID), target)
		require.ErrorIs(t, store.DeleteSnapshot(callCtx, snapshotID), target)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	assertBothErrorIs(canceledCtx, st, "snap-any", context.Canceled)
	assertBothErrorIs(ctx, st, "   ", computestore.ErrInvalidRequest)
	assertBothErrorIs(ctx, st, "snap-missing", computestore.ErrSnapshotNotFound)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-parent",
		SandboxID:  "sb-snap",
		Kind:       computestore.SnapshotKindCheckpoint,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-parent", computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/snap-parent/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/snap-parent/mem",
	})
	require.NoError(t, err)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:       "snap-child",
		ParentSnapshotID: "snap-parent",
		SandboxID:        "sb-snap",
		Kind:             computestore.SnapshotKindCheckpoint,
		MemMode:          computestore.SnapshotMemModeDiff,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-child", computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/snap-child/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/snap-child/mem",
	})
	require.NoError(t, err)

	assertBothErrorIs(ctx, st, "snap-parent", computestore.ErrSnapshotHasChildren)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-pinned",
		SandboxID:  "sb-pinned",
		Kind:       computestore.SnapshotKindHibernate,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)
	_, err = st.MarkSnapshotReady(ctx, "snap-pinned", computestore.SnapshotReadyUpdate{
		VMStatePath: "/var/lib/bowl/compute-snapshots/snap-pinned/vmstate",
		MemFilePath: "/var/lib/bowl/compute-snapshots/snap-pinned/mem",
	})
	require.NoError(t, err)

	rec, err := st.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{SandboxID: "sb-pinned"})
	require.NoError(t, err)
	_, err = st.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 3001})
	require.NoError(t, err)
	_, err = st.MarkHibernated(ctx, rec.SandboxInstanceUID, "snap-pinned")
	require.NoError(t, err)

	assertBothErrorIs(ctx, st, "snap-pinned", computestore.ErrSnapshotPinned)

	_, err = st.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID: "snap-orphan",
		SandboxID:  "sb-orphan",
		Kind:       computestore.SnapshotKindCheckpoint,
		MemMode:    computestore.SnapshotMemModeFull,
	})
	require.NoError(t, err)

	require.NoError(t, st.Close())
	assertBothErrorIs(ctx, st, "snap-child", computestore.ErrStoreClosed)

	reopened := openTestStore(t, dir, 74200, 74210)
	assertBothErrorIs(ctx, reopened, "snap-orphan", computestore.ErrReconciliationRequired)

	require.NoError(t, reopened.CheckSnapshotDeletable(ctx, "snap-child"))
	_, err = reopened.GetSnapshot(ctx, "snap-child")
	require.NoError(t, err)

	require.NoError(t, reopened.DeleteSnapshot(ctx, "snap-child"))
	_, err = reopened.GetSnapshot(ctx, "snap-child")
	require.ErrorIs(t, err, computestore.ErrSnapshotNotFound)
}
