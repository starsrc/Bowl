package disk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func findDiskMarkers(t *testing.T, diskDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(diskDir)
	require.NoError(t, err)
	var out []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "marker.catalog.") {
			out = append(out, entry.Name())
		}
	}
	return out
}

func TestStep1_PerDiskPebble_100CleanColdDisks_ListAndGetZeroOpens(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node1, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)

	const diskCount = 100
	diskIDs := make([]uuid.UUID, 0, diskCount)
	for i := range diskCount {
		info, cErr := node1.CreateDisk(ctx, fmt.Sprintf("cold-disk-%03d", i), 16<<20)
		require.NoError(t, cErr)
		id := uuid.MustParse(info.DiskID)
		diskIDs = append(diskIDs, id)

		require.NoError(t, node1.WithDisk(ctx, id, func(ds *DiskStore) error {
			f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "payload.bin", 0o644, 0, 0)
			if fErr != nil {
				return fErr
			}
			_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{byte(i)}, 4096))
			return wErr
		}))
	}

	_, legacyPebbleErr := os.Stat(filepath.Join(dataDir, "pebble"))
	require.True(t, os.IsNotExist(legacyPebbleErr), "legacy shared <DataDir>/pebble directory must not exist")

	catStat, err := os.Stat(filepath.Join(dataDir, "catalog"))
	require.NoError(t, err, "derived <DataDir>/catalog directory must exist")
	require.True(t, catStat.IsDir())

	firstMetaStat, err := os.Stat(filepath.Join(dataDir, "disks", diskIDs[0].String(), "meta"))
	require.NoError(t, err, "per-disk <DataDir>/disks/<uuid>/meta directory must exist")
	require.True(t, firstMetaStat.IsDir())

	require.NoError(t, node1.Close(ctx))

	for _, id := range diskIDs {
		markers := findDiskMarkers(t, filepath.Join(dataDir, "disks", id.String()))
		require.Len(t, markers, 1, "disk %s must have exactly 1 marker after clean close", id)
		require.True(t, strings.HasSuffix(markers[0], ".clean"), "disk %s marker %q must be .clean", id, markers[0])
	}

	node2, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node2.Close(ctx))
	})

	require.Zero(t, node2.MetricsSnapshot().DisksLoaded, "OpenNode must not keep clean cold disks open")

	var listed []DiskInfo
	token := ""
	for {
		page, lErr := node2.ListDisks(ctx, ListDisksQuery{PageSize: 25, PageToken: token})
		require.NoError(t, lErr)
		listed = append(listed, page.Disks...)
		if page.NextPageToken == "" {
			break
		}
		token = page.NextPageToken
	}
	require.Len(t, listed, diskCount)
	require.Zero(t, node2.MetricsSnapshot().DisksLoaded, "ListDisks on 100 clean cold disks must open 0 per-disk Pebbles")

	for _, id := range diskIDs {
		got, gErr := node2.GetDisk(ctx, id)
		require.NoError(t, gErr)
		require.Equal(t, uint64(4096), got.UsedBytes)
	}
	require.Zero(t, node2.MetricsSnapshot().DisksLoaded, "GetDisk on 100 clean cold disks must open 0 per-disk Pebbles")
}

func TestStep1And3_DeletedCatalog_Rebuilds100PercentOnRestartWithZeroOpenDisks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node1, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)

	const diskCount = 6
	wantUsed := make(map[uuid.UUID]uint64, diskCount)
	for i := range diskCount {
		info, cErr := node1.CreateDisk(ctx, fmt.Sprintf("rebuild-disk-%d", i), 16<<20)
		require.NoError(t, cErr)
		id := uuid.MustParse(info.DiskID)
		blocks := i + 1
		require.NoError(t, node1.WithDisk(ctx, id, func(ds *DiskStore) error {
			f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "data.bin", 0o644, 0, 0)
			if fErr != nil {
				return fErr
			}
			_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte("R"), blocks*4096))
			return wErr
		}))
		wantUsed[id] = uint64(blocks * 4096)
	}
	require.NoError(t, node1.Close(ctx))

	require.NoError(t, os.RemoveAll(filepath.Join(dataDir, "catalog")))

	node2, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node2.Close(ctx))
	})

	require.Zero(t, node2.MetricsSnapshot().DisksLoaded, "rebuilt node must have 0 open disks after startup calibration")

	page, err := node2.ListDisks(ctx, ListDisksQuery{PageSize: 50})
	require.NoError(t, err)
	require.Len(t, page.Disks, diskCount)
	for _, d := range page.Disks {
		id := uuid.MustParse(d.DiskID)
		require.Equal(t, wantUsed[id], d.UsedBytes)
		markers := findDiskMarkers(t, filepath.Join(dataDir, "disks", id.String()))
		require.Len(t, markers, 1)
		require.True(t, strings.HasSuffix(markers[0], ".clean"))
	}
	require.Zero(t, node2.MetricsSnapshot().DisksLoaded)
}

func TestStep1And3_DirtyMarker_StartupCalibrationAndQuotaShrinkReject(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node1, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)

	cleanInfo, err := node1.CreateDisk(ctx, "clean-sibling", 16<<20)
	require.NoError(t, err)
	cleanDiskID := uuid.MustParse(cleanInfo.DiskID)
	require.NoError(t, node1.WithDisk(ctx, cleanDiskID, func(ds *DiskStore) error {
		f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "clean.bin", 0o644, 0, 0)
		if fErr != nil {
			return fErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte("C"), 4096))
		return wErr
	}))

	info, err := node1.CreateDisk(ctx, "dirty-disk", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	require.NoError(t, node1.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "big.bin", 0o644, 0, 0)
		if fErr != nil {
			return fErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte("D"), 3*4096))
		return wErr
	}))
	require.NoError(t, node1.Close(ctx))

	cleanDiskDir := filepath.Join(dataDir, "disks", cleanDiskID.String())
	cleanMarkersBefore := findDiskMarkers(t, cleanDiskDir)
	require.Len(t, cleanMarkersBefore, 1)
	require.True(t, strings.HasSuffix(cleanMarkersBefore[0], ".clean"))

	diskDir := filepath.Join(dataDir, "disks", diskID.String())
	markers := findDiskMarkers(t, diskDir)
	require.Len(t, markers, 1)
	require.NoError(t, os.Rename(
		filepath.Join(diskDir, markers[0]),
		filepath.Join(diskDir, "marker.catalog.99.dirty"),
	))

	node2, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node2.Close(ctx))
	})

	require.Zero(t, node2.MetricsSnapshot().DisksLoaded)

	cleanMarkersAfter := findDiskMarkers(t, cleanDiskDir)
	require.Equal(t, cleanMarkersBefore, cleanMarkersAfter, "clean sibling disk marker/epoch must remain untouched when only dirty disk calibrates")
	gotClean, err := node2.GetDisk(ctx, cleanDiskID)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), gotClean.UsedBytes)
	require.Zero(t, node2.MetricsSnapshot().DisksLoaded)

	got, err := node2.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, uint64(3*4096), got.UsedBytes)

	calibratedMarkers := findDiskMarkers(t, diskDir)
	require.Len(t, calibratedMarkers, 1)
	require.True(t, strings.HasSuffix(calibratedMarkers[0], ".clean"))

	tooSmall := uint64(2 * 4096)
	_, err = node2.UpdateDisk(ctx, diskID, nil, &tooSmall)
	require.ErrorIs(t, err, ErrQuotaShrinkBelowUsed)
}

func TestStep3_GracefulShutdownWithActiveMount_RestartZeroOpensAndProtectsIdleSince(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()
	clk := newStepClock(time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC))

	node1, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   64 << 10,
		Now:           clk.Now,
		MountLeaseTTL: 5 * time.Minute,
		GCMode:        GCModeDisabled,
	})
	require.NoError(t, err)

	info, err := node1.CreateDisk(ctx, "mounted-cold", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	mnt, err := node1.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	require.NoError(t, node1.Close(ctx))

	clk.Advance(1 * time.Minute)
	bootTime := clk.Now()

	node2, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   64 << 10,
		Now:           clk.Now,
		MountLeaseTTL: 5 * time.Minute,
		DiskIdleTTL:   10 * time.Second,
		GCMode:        GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node2.Close(ctx))
	})

	require.Zero(t, node2.MetricsSnapshot().DisksLoaded, "clean mounted disk restart must open 0 Pebbles")
	got, err := node2.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, diskID.String(), got.DiskID)
	require.Zero(t, node2.MetricsSnapshot().DisksLoaded)

	idleSince, err := node2.DiskIdleSince(diskID)
	require.NoError(t, err)
	require.GreaterOrEqual(t, idleSince.UnixNano(), mnt.Mount.ExpiresAt)
	require.GreaterOrEqual(t, idleSince.UnixNano(), bootTime.UnixNano())
}

func TestStep4_PerDiskSyncGate_CrossDiskZeroBlocking(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:     t.TempDir(),
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	infoA, err := node.CreateDisk(ctx, "disk-a-slow-sync", 16<<20)
	require.NoError(t, err)
	idA := uuid.MustParse(infoA.DiskID)

	infoB, err := node.CreateDisk(ctx, "disk-b-fast-sync", 16<<20)
	require.NoError(t, err)
	idB := uuid.MustParse(infoB.DiskID)

	var (
		dsA, dsB *DiskStore
		fA, fB   Inode
	)
	require.NoError(t, node.WithDisk(ctx, idA, func(ds *DiskStore) error {
		dsA = ds
		var cErr error
		fA, cErr = ds.Create(ctx, DefaultBranchName, RootIno, "a.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, fA.Ino, 0, bytes.Repeat([]byte("A"), 4096))
		return wErr
	}))
	require.NoError(t, node.WithDisk(ctx, idB, func(ds *DiskStore) error {
		dsB = ds
		var cErr error
		fB, cErr = ds.Create(ctx, DefaultBranchName, RootIno, "b.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, fB.Ino, 0, bytes.Repeat([]byte("B"), 4096))
		return wErr
	}))

	syncAEntered := make(chan struct{})
	releaseSyncA := make(chan struct{})
	dsA.packs.syncFileHook = func(_ uint64) error {
		close(syncAEntered)
		<-releaseSyncA
		return nil
	}

	syncADone := make(chan error, 1)
	go func() {
		syncADone <- dsA.Fsync(ctx, DefaultBranchName, fA.Ino)
	}()
	<-syncAEntered

	diskBDone := make(chan error, 1)
	go func() {
		if sErr := dsB.Fsync(ctx, DefaultBranchName, fB.Ino); sErr != nil {
			diskBDone <- sErr
			return
		}
		if _, wErr := dsB.Write(ctx, DefaultBranchName, fB.Ino, 4096, bytes.Repeat([]byte("b"), 4096)); wErr != nil {
			diskBDone <- wErr
			return
		}
		_, cErr := dsB.Commit(ctx, DefaultBranchName, "b-commit")
		diskBDone <- cErr
	}()

	select {
	case bErr := <-diskBDone:
		require.NoError(t, bErr)
	case <-time.After(1 * time.Second):
		close(releaseSyncA)
		t.Fatalf("Disk B Fsync/Write/Commit blocked while Disk A was syncing (disk A err=%v)", <-syncADone)
	}

	close(releaseSyncA)
	require.NoError(t, <-syncADone)
}

func TestStep4_PerDiskSyncGate_IOErrorLatchesSyncErrPersistently(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	td, err := openTestDisk(testDiskOptions{
		Dir:       t.TempDir(),
		DiskID:    "step4-errseq-latch",
		BlockSize: 4096,
	})
	require.NoError(t, err)

	injectedErr := errors.New("injected disk EIO")
	failSync := true
	t.Cleanup(func() {
		td.packs.syncFileHook = nil
		require.NoError(t, td.Close())
	})

	f, err := td.Create(ctx, DefaultBranchName, RootIno, "latch.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = td.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte("X"), 4096))
	require.NoError(t, err)

	td.packs.syncFileHook = func(_ uint64) error {
		if failSync {
			return injectedErr
		}
		return nil
	}

	require.ErrorIs(t, td.Fsync(ctx, DefaultBranchName, f.Ino), injectedErr)

	failSync = false
	require.ErrorIs(t, td.Fsync(ctx, DefaultBranchName, f.Ino), injectedErr, "second Fsync must fail persistently with latched syncErr (errseq_t guard)")
	_, commitErr := td.Commit(ctx, DefaultBranchName, "after-latched-eio")
	require.ErrorIs(t, commitErr, injectedErr, "subsequent sync Commit must fail persistently with latched syncErr")
}

func TestStep2_FiveState_DiskGCAndDiskSyncFailFastAndAtomicHandoff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "maint-disk", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	_, _, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "feat", "fork")
	require.NoError(t, err)

	st, err := node.DiskState(diskID)
	require.NoError(t, err)
	require.Equal(t, DiskIdle, st)

	handle, err := node.EnterDiskSync(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, DiskSync, handle.State())
	require.NotNil(t, handle.DiskStore())

	st, err = node.DiskState(diskID)
	require.NoError(t, err)
	require.Equal(t, DiskSync, st)

	assertAllBusinessOpsReturn := func(wantErr error) {
		t.Helper()
		_, mErr := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
		require.ErrorIs(t, mErr, wantErr)
		wErr := node.WithDisk(ctx, diskID, func(_ *DiskStore) error { return nil })
		require.ErrorIs(t, wErr, wantErr)
		_, cErr := node.Commit(ctx, diskID, DefaultBranchName, "blocked")
		require.ErrorIs(t, cErr, wantErr)
		_, _, fErr := node.ForkBranch(ctx, diskID, DefaultBranchName, "b2", "blocked")
		require.ErrorIs(t, fErr, wantErr)
		_, mgErr := node.MergeBranch(ctx, diskID, MergeOptions{SourceBranch: "feat", TargetBranch: DefaultBranchName})
		require.ErrorIs(t, mgErr, wantErr)
		newName := "renamed"
		_, uErr := node.UpdateDisk(ctx, diskID, &newName, nil)
		require.ErrorIs(t, uErr, wantErr)
		dErr := node.DeleteDisk(ctx, diskID)
		require.ErrorIs(t, dErr, wantErr)
		_, lbErr := node.ListBranches(ctx, diskID)
		require.ErrorIs(t, lbErr, wantErr)
		_, lcErr := node.ListCommits(ctx, ListCommitsQuery{DiskID: diskID})
		require.ErrorIs(t, lcErr, wantErr)
		_, lmErr := node.ListMounts(ctx, diskID, "")
		require.ErrorIs(t, lmErr, wantErr)
	}

	assertAllBusinessOpsReturn(ErrDiskInSync)

	stopHammer := make(chan struct{})
	unexpectedSuccess := make(chan string, 1)
	doneHammer := make(chan struct{})
	go func() {
		defer close(doneHammer)
		for {
			select {
			case <-stopHammer:
				return
			default:
			}
			opErr := node.WithDisk(ctx, diskID, func(_ *DiskStore) error { return nil })
			if opErr == nil {
				select {
				case unexpectedSuccess <- "WithDisk succeeded during atomic DiskSync->DiskGC handoff":
				default:
				}
				return
			}
			if !errors.Is(opErr, ErrDiskInSync) && !errors.Is(opErr, ErrDiskInGC) {
				select {
				case unexpectedSuccess <- fmt.Sprintf("unexpected error during handoff: %v", opErr):
				default:
				}
				return
			}
		}
	}()

	time.Sleep(10 * time.Millisecond)
	require.NoError(t, handle.TransitionToGC())
	require.Equal(t, DiskGC, handle.State())
	time.Sleep(10 * time.Millisecond)

	close(stopHammer)
	<-doneHammer
	select {
	case msg := <-unexpectedSuccess:
		t.Fatal(msg)
	default:
	}

	st, err = node.DiskState(diskID)
	require.NoError(t, err)
	require.Equal(t, DiskGC, st)
	assertAllBusinessOpsReturn(ErrDiskInGC)

	require.NoError(t, handle.Finish(ctx, false))
	st, err = node.DiskState(diskID)
	require.NoError(t, err)
	require.Equal(t, DiskIdle, st)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "after-gc.txt", 0o644, 0, 0)
		return cErr
	}))

	handle2, err := node.EnterDiskSync(ctx, diskID)
	require.NoError(t, err)
	require.NoError(t, handle2.TransitionToGC())
	require.NoError(t, handle2.Finish(ctx, true))

	st, err = node.DiskState(diskID)
	require.NoError(t, err)
	require.Equal(t, DiskClosed, st)
	require.Zero(t, node.MetricsSnapshot().DisksLoaded)

	markers := findDiskMarkers(t, filepath.Join(dataDir, "disks", diskID.String()))
	require.Len(t, markers, 1)
	require.True(t, strings.HasSuffix(markers[0], ".clean"))
}

type failingCatalog struct {
	inner    diskCatalog
	failPuts bool
	putErr   error
}

func (f *failingCatalog) LoadAll() (map[uuid.UUID]catalogRecord, error) {
	return f.inner.LoadAll()
}

func (f *failingCatalog) Put(diskID uuid.UUID, rec catalogRecord, sync bool) error {
	if f.failPuts {
		return f.putErr
	}
	return f.inner.Put(diskID, rec, sync)
}

func (f *failingCatalog) Delete(diskID uuid.UUID, sync bool) error {
	return f.inner.Delete(diskID, sync)
}

func (f *failingCatalog) Metrics() *pebble.Metrics {
	return f.inner.Metrics()
}

func (f *failingCatalog) Close() error {
	return f.inner.Close()
}

func TestStep1_CatalogWriteFailure_NeverBlocksDiskAndLeavesDirtyMarker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node1, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)

	info, err := node1.CreateDisk(ctx, "orig-name", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	node1.catalog = &failingCatalog{
		inner:    node1.catalog,
		failPuts: true,
		putErr:   errors.New("injected catalog io error"),
	}

	require.NoError(t, node1.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "ok.bin", 0o644, 0, 0)
		if fErr != nil {
			return fErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte("K"), 4096))
		return wErr
	}))
	renamed := "renamed-despite-cat-fail"
	updated, err := node1.UpdateDisk(ctx, diskID, &renamed, nil)
	require.NoError(t, err)
	require.Equal(t, renamed, updated.Name)
	_, err = node1.Commit(ctx, diskID, DefaultBranchName, "commit-ok")
	require.NoError(t, err)

	require.NoError(t, node1.Close(ctx))

	markers := findDiskMarkers(t, filepath.Join(dataDir, "disks", diskID.String()))
	require.Len(t, markers, 1)
	require.True(t, strings.HasSuffix(markers[0], ".dirty"), "failed catalog sync on close must leave marker .dirty")

	node2, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node2.Close(ctx))
	})

	got, err := node2.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, renamed, got.Name)
	require.Equal(t, uint64(4096), got.UsedBytes)

	healedMarkers := findDiskMarkers(t, filepath.Join(dataDir, "disks", diskID.String()))
	require.Len(t, healedMarkers, 1)
	require.True(t, strings.HasSuffix(healedMarkers[0], ".clean"))
}

func TestStep4_PerDiskSyncGate_SingleSnapshotDoesNotStarveUnderContinuousNoSyncWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	td, err := openTestDisk(testDiskOptions{
		Dir:         t.TempDir(),
		DiskID:      "step4-no-starve",
		BlockSize:   4096,
		MaxPackSize: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, td.Close())
	})

	f, err := td.Create(ctx, DefaultBranchName, RootIno, "stream.bin", 0o644, 0, 0)
	require.NoError(t, err)

	stopWriter := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		blk := bytes.Repeat([]byte("S"), 4096)
		for i := range 2000 {
			select {
			case <-stopWriter:
				writerDone <- nil
				return
			default:
			}
			if _, wErr := td.Write(ctx, DefaultBranchName, f.Ino, int64(i%16)*4096, blk); wErr != nil {
				writerDone <- wErr
				return
			}
		}
		writerDone <- nil
	}()

	const fsyncCallers = 32
	fsyncDone := make(chan error, fsyncCallers)
	for range fsyncCallers {
		go func() {
			fsyncDone <- td.Fsync(ctx, DefaultBranchName, f.Ino)
		}()
	}

	deadline := time.After(5 * time.Second)
	for range fsyncCallers {
		select {
		case fErr := <-fsyncDone:
			require.NoError(t, fErr)
		case <-deadline:
			close(stopWriter)
			t.Fatalf("Fsync starved under continuous NoSync writes (writer err=%v)", <-writerDone)
		}
	}

	close(stopWriter)
	require.NoError(t, <-writerDone)
}

func TestStep5_MaxOpenIdleDisks_EvictsOldestIdleNeverEvictsActive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()
	clk := newStepClock(time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC))

	node, err := OpenNode(NodeOptions{
		DataDir:          dataDir,
		BlockSize:        4096,
		MaxPackSize:      64 << 10,
		Now:              clk.Now,
		MountLeaseTTL:    10 * time.Minute,
		DiskIdleTTL:      10 * time.Minute,
		MaxOpenIdleDisks: 2,
		GCMode:           GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	activeIDs := make([]uuid.UUID, 2)
	for i := range activeIDs {
		info, cErr := node.CreateDisk(ctx, fmt.Sprintf("active-%d", i), 16<<20)
		require.NoError(t, cErr)
		activeIDs[i] = uuid.MustParse(info.DiskID)
		_, mErr := node.MountBranch(ctx, activeIDs[i], DefaultBranchName, false, false)
		require.NoError(t, mErr)
		clk.Advance(time.Second)
	}

	idleIDs := make([]uuid.UUID, 4)
	for i := range idleIDs {
		info, cErr := node.CreateDisk(ctx, fmt.Sprintf("idle-%d", i), 16<<20)
		require.NoError(t, cErr)
		idleIDs[i] = uuid.MustParse(info.DiskID)
		clk.Advance(time.Second)
	}

	require.Eventually(t, func() bool {
		return node.MetricsSnapshot().DisksLoaded == 4
	}, 2*time.Second, 5*time.Millisecond)

	for _, id := range activeIDs {
		st, stErr := node.DiskState(id)
		require.NoError(t, stErr)
		require.Equal(t, DiskActive, st, "active mounted disk %s must never be evicted", id)
	}
	for _, id := range idleIDs[:2] {
		st, stErr := node.DiskState(id)
		require.NoError(t, stErr)
		require.Equal(t, DiskClosed, st, "oldest idle disk %s must be evicted to DiskClosed", id)
		markers := findDiskMarkers(t, filepath.Join(dataDir, "disks", id.String()))
		require.Len(t, markers, 1)
		require.True(t, strings.HasSuffix(markers[0], ".clean"))
	}
	for _, id := range idleIDs[2:] {
		st, stErr := node.DiskState(id)
		require.NoError(t, stErr)
		require.Equal(t, DiskIdle, st, "newest idle disk %s must remain DiskIdle", id)
	}
}

func TestStep5_MaxOpenDisks_HardCapEvictsIdleFirstThenRejectsActiveOverflow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()
	clk := newStepClock(time.Date(2026, 11, 29, 13, 0, 0, 0, time.UTC))

	node, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   64 << 10,
		Now:           clk.Now,
		MountLeaseTTL: 10 * time.Minute,
		MaxOpenDisks:  3,
		GCMode:        GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	ids := make([]uuid.UUID, 4)
	for i := range 3 {
		info, cErr := node.CreateDisk(ctx, fmt.Sprintf("cap-disk-%d", i), 16<<20)
		require.NoError(t, cErr)
		ids[i] = uuid.MustParse(info.DiskID)
		clk.Advance(time.Second)
	}

	_, err = node.MountBranch(ctx, ids[0], DefaultBranchName, false, false)
	require.NoError(t, err)
	_, err = node.MountBranch(ctx, ids[1], DefaultBranchName, false, false)
	require.NoError(t, err)

	info3, err := node.CreateDisk(ctx, "cap-disk-3", 16<<20)
	require.NoError(t, err, "creating 4th disk must evict idle disk 2 first")
	ids[3] = uuid.MustParse(info3.DiskID)

	st2, err := node.DiskState(ids[2])
	require.NoError(t, err)
	require.Equal(t, DiskClosed, st2, "idle disk 2 must have been evicted to make room")
	require.Equal(t, 3, node.MetricsSnapshot().DisksLoaded)

	_, err = node.MountBranch(ctx, ids[3], DefaultBranchName, false, false)
	require.NoError(t, err)

	_, err = node.MountBranch(ctx, ids[2], DefaultBranchName, false, false)
	require.ErrorIs(t, err, ErrTooManyOpenDisks, "opening cold disk when all 3 slots are DiskActive must fail with ErrTooManyOpenDisks")

	_, err = node.CreateDisk(ctx, "cap-disk-overflow", 16<<20)
	require.ErrorIs(t, err, ErrTooManyOpenDisks, "creating disk when all 3 slots are DiskActive must fail with ErrTooManyOpenDisks")
}

func TestStep5_100DisksConcurrentChurn_SharedCachesAndMonotonicMetrics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:           dataDir,
		BlockSize:         4096,
		MaxPackSize:       64 << 10,
		CacheSizeBytes:    16 << 20,
		MemTableSizeBytes: 1 << 20,
		FileCacheSize:     128,
		MaxOpenIdleDisks:  8,
		DiskIdleTTL:       10 * time.Second,
		GCMode:            GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	const totalDisks = 100
	diskIDs := make([]uuid.UUID, totalDisks)
	for i := range totalDisks {
		info, cErr := node.CreateDisk(ctx, fmt.Sprintf("churn-%03d", i), 16<<20)
		require.NoError(t, cErr)
		diskIDs[i] = uuid.MustParse(info.DiskID)
	}

	var (
		prevWALIn     uint64
		prevWALWrite  uint64
		prevFiltHits  int64
		prevFiltMiss  int64
		prevCacheHits int64
		prevCacheMiss int64
	)
	checkMonotonic := func() {
		snap := node.MetricsSnapshot()
		require.NotNil(t, snap.Pebble)
		require.GreaterOrEqual(t, snap.Pebble.WAL.BytesIn, prevWALIn, "WAL.BytesIn counter must never decrease")
		require.GreaterOrEqual(t, snap.Pebble.WAL.BytesWritten, prevWALWrite, "WAL.BytesWritten counter must never decrease")
		require.GreaterOrEqual(t, snap.Pebble.Filter.Hits, prevFiltHits, "Filter.Hits counter must never decrease")
		require.GreaterOrEqual(t, snap.Pebble.Filter.Misses, prevFiltMiss, "Filter.Misses counter must never decrease")
		require.GreaterOrEqual(t, snap.BlockCache.Hits, prevCacheHits, "BlockCache.Hits counter must never decrease")
		require.GreaterOrEqual(t, snap.BlockCache.Misses, prevCacheMiss, "BlockCache.Misses counter must never decrease")
		prevWALIn = snap.Pebble.WAL.BytesIn
		prevWALWrite = snap.Pebble.WAL.BytesWritten
		prevFiltHits = snap.Pebble.Filter.Hits
		prevFiltMiss = snap.Pebble.Filter.Misses
		prevCacheHits = snap.BlockCache.Hits
		prevCacheMiss = snap.BlockCache.Misses
	}

	checkMonotonic()

	const workers = 10
	errCh := make(chan error, workers)
	for w := range workers {
		go func(workerID int) {
			for j := range totalDisks / workers {
				id := diskIDs[workerID*(totalDisks/workers)+j]
				if opErr := node.WithDisk(ctx, id, func(ds *DiskStore) error {
					f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "d.bin", 0o644, 0, 0)
					if fErr != nil {
						return fErr
					}
					if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte("M"), 4096)); wErr != nil {
						return wErr
					}
					return ds.Fsync(ctx, DefaultBranchName, f.Ino)
				}); opErr != nil {
					errCh <- opErr
					return
				}
			}
			errCh <- nil
		}(w)
	}

	for range workers {
		require.NoError(t, <-errCh)
		checkMonotonic()
	}

	require.Eventually(t, func() bool {
		checkMonotonic()
		return node.MetricsSnapshot().DisksLoaded <= 8
	}, 10*time.Second, 20*time.Millisecond)

	checkMonotonic()
	require.Positive(t, prevWALIn)
	require.Positive(t, prevWALWrite)
}

func TestStep2And5_EnterDiskMaintenance_ColdDiskWhenMaxOpenDisksFullReturnsErrWithoutPanic(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clk := newStepClock(time.Date(2026, 11, 29, 14, 0, 0, 0, time.UTC))

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		BlockSize:     4096,
		MaxPackSize:   64 << 10,
		Now:           clk.Now,
		MountLeaseTTL: 10 * time.Minute,
		MaxOpenDisks:  2,
		GCMode:        GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info0, err := node.CreateDisk(ctx, "active-0", 16<<20)
	require.NoError(t, err)
	id0 := uuid.MustParse(info0.DiskID)
	clk.Advance(time.Second)

	info1, err := node.CreateDisk(ctx, "cold-1", 16<<20)
	require.NoError(t, err)
	id1 := uuid.MustParse(info1.DiskID)
	clk.Advance(time.Second)

	_, err = node.MountBranch(ctx, id0, DefaultBranchName, false, false)
	require.NoError(t, err)

	info2, err := node.CreateDisk(ctx, "active-2", 16<<20)
	require.NoError(t, err)
	id2 := uuid.MustParse(info2.DiskID)

	st1, err := node.DiskState(id1)
	require.NoError(t, err)
	require.Equal(t, DiskClosed, st1)

	_, err = node.MountBranch(ctx, id2, DefaultBranchName, false, false)
	require.NoError(t, err)

	_, err = node.EnterDiskGC(ctx, id1)
	require.ErrorIs(t, err, ErrTooManyOpenDisks)
	_, err = node.EnterDiskSync(ctx, id1)
	require.ErrorIs(t, err, ErrTooManyOpenDisks)
}

type countingCatalog struct {
	inner diskCatalog
	puts  atomic.Int64
}

func (c *countingCatalog) LoadAll() (map[uuid.UUID]catalogRecord, error) {
	return c.inner.LoadAll()
}

func (c *countingCatalog) Put(diskID uuid.UUID, rec catalogRecord, sync bool) error {
	c.puts.Add(1)
	return c.inner.Put(diskID, rec, sync)
}

func (c *countingCatalog) Delete(diskID uuid.UUID, sync bool) error {
	return c.inner.Delete(diskID, sync)
}

func (c *countingCatalog) Metrics() *pebble.Metrics {
	return c.inner.Metrics()
}

func (c *countingCatalog) Close() error {
	return c.inner.Close()
}

func TestStep1_POSIXWriteAndFsyncHotPath_ZeroCatalogWrites(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:     t.TempDir(),
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
		GCMode:      GCModeDisabled,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	info, err := node.CreateDisk(ctx, "hotpath-disk", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	probe := &countingCatalog{inner: node.catalog}
	node.catalog = probe

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, fErr := ds.Create(ctx, DefaultBranchName, RootIno, "hot.bin", 0o644, 0, 0)
		if fErr != nil {
			return fErr
		}
		payload := bytes.Repeat([]byte("H"), 4096)
		for i := range 8 {
			if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, int64(i)*4096, payload); wErr != nil {
				return wErr
			}
		}
		if sErr := ds.Fsync(ctx, DefaultBranchName, f.Ino); sErr != nil {
			return sErr
		}
		if sErr := ds.FsyncDir(ctx, DefaultBranchName, RootIno); sErr != nil {
			return sErr
		}
		got, rErr := ds.Read(ctx, DefaultBranchName, f.Ino, 0, 4096)
		if rErr != nil {
			return rErr
		}
		require.Equal(t, payload, got)
		return nil
	}))
	require.Zero(t, probe.puts.Load(), "POSIX Create/Write/Read/Fsync/FsyncDir hot paths must perform 0 catalog writes")

	_, err = node.Commit(ctx, diskID, DefaultBranchName, "control-op-probe")
	require.NoError(t, err)
	require.Equal(t, int64(1), probe.puts.Load(), "control-plane Commit must push absolute snapshot to catalog")
}
