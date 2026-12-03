package disk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	return sha256.Sum256(raw)
}

func TestSlice3B_Step9_ImmutableCommitPacksAndSyncBoundWorkOnlyGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	clk := newStepClock(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
		DiskIdleTTL: 5 * time.Second,
		GCIdleTTL:   10 * time.Second,
		Now:         clk.Now,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	info, err := node.CreateDisk(ctx, "step9-sync-bound", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	require.False(t, info.SyncBound)

	var fileIno uint64
	payload1 := bytes.Repeat([]byte{0x41}, 64<<10)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "live.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, payload1)
		return wErr
	}))
	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "c1-live")
	require.NoError(t, err)

	commitDir := filepath.Join(dataDir, "disks", diskID.String(), "packs", "commit")
	c1PacksBefore := listPackFilesInSubdir(t, commitDir)
	require.Len(t, c1PacksBefore, 1)
	c1PackPath := filepath.Join(commitDir, c1PacksBefore[0])
	c1PackHash := sha256File(t, c1PackPath)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f2, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "dead.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f2.Ino, 0, bytes.Repeat([]byte{0x55}, 32<<10))
		return wErr
	}))
	c2, err := node.Commit(ctx, diskID, DefaultBranchName, "c2-will-be-unreachable")
	require.NoError(t, err)
	_, err = node.ResetBranch(ctx, diskID, DefaultBranchName, c1.ID)
	require.NoError(t, err)

	boundInfo, err := node.BindSync(ctx, diskID, true)
	require.NoError(t, err)
	require.True(t, boundInfo.SyncBound)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		for i := range 8 {
			_, wErr := ds.Write(ctx, DefaultBranchName, fileIno, 0, bytes.Repeat([]byte{byte(0x70 + i)}, 8192))
			if wErr != nil {
				return wErr
			}
		}
		return nil
	}))

	workOnlyStats, err := node.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.Zero(t, workOnlyStats.CommitsPruned)
	require.GreaterOrEqual(t, workOnlyStats.PacksDeleted, 1)

	require.Len(t, listPackFilesInSubdir(t, commitDir), 2)
	require.Equal(t, c1PackHash, sha256File(t, c1PackPath))
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, getErr := ds.GetCommit(c2.ID)
		require.NoError(t, getErr)
		return nil
	}))

	clk.Advance(6 * time.Second)
	require.Equal(t, 1, node.evictIdleDisks(ctx))
	require.Zero(t, node.MetricsSnapshot().DisksLoaded)

	clk.Advance(15 * time.Second)
	markerBefore, err := scanDiskMarker(node.diskDir(diskID))
	require.NoError(t, err)
	require.True(t, markerBefore.clean)

	coldStats, err := node.RunDiskGC(ctx, diskID, false)
	require.NoError(t, err)
	require.True(t, coldStats.Skipped)
	markerAfter, err := scanDiskMarker(node.diskDir(diskID))
	require.NoError(t, err)
	require.Equal(t, markerBefore, markerAfter)
	require.Zero(t, node.MetricsSnapshot().DisksLoaded)

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
		DiskIdleTTL: 5 * time.Second,
		GCIdleTTL:   10 * time.Second,
		Now:         clk.Now,
	})
	require.NoError(t, err)
	defer func() { _ = reopened.Close(ctx) }()

	reopenedInfo, err := reopened.GetDisk(ctx, diskID)
	require.NoError(t, err)
	require.True(t, reopenedInfo.SyncBound)
	require.Zero(t, reopened.MetricsSnapshot().DisksLoaded)

	unboundInfo, err := reopened.BindSync(ctx, diskID, false)
	require.NoError(t, err)
	require.False(t, unboundInfo.SyncBound)

	fullStats, err := reopened.RunDiskGC(ctx, diskID, true)
	require.NoError(t, err)
	require.Equal(t, 1, fullStats.CommitsPruned)
	require.Equal(t, c1PacksBefore, listPackFilesInSubdir(t, commitDir))
	require.Equal(t, c1PackHash, sha256File(t, c1PackPath))
}

func TestSlice3B_Step6_PurifyHardening_FragmentedWorkPackRewritesAndCrashRetryPromotedPack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	info, err := node.CreateDisk(ctx, "step6-purify", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var (
		fragIno    uint64
		fragPackID uuid.UUID
	)
	partA := bytes.Repeat([]byte{0x11}, 4096)
	partB := bytes.Repeat([]byte{0x22}, 4096)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "reverse.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fragIno = f.Ino
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 4096, partB); wErr != nil {
			return wErr
		}
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, partA); wErr != nil {
			return wErr
		}
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, f.Ino, 8192)
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 2)
		fragPackID = exts[0].Val.PackID
		return nil
	}))

	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "commit-fragmented")
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{c1.ID}, fragIno, 8192)
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1, "fragmented 100%-live work pack must be rewritten and coalesced into a single unfragmented commit extent")
		require.NotEqual(t, fragPackID, exts[0].Val.PackID, "fragmented work pack must NOT be O(1) promoted by rename")
		got, rErr := ds.Read(ctx, DefaultBranchName, fragIno, 0, 8192)
		if rErr != nil {
			return rErr
		}
		require.Equal(t, append(append([]byte(nil), partA...), partB...), got)
		return nil
	}))

	var (
		crashIno       uint64
		promotedPackID uuid.UUID
		initialBytes   = bytes.Repeat([]byte{0x88}, 16384)
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "crash-retry.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		crashIno = f.Ino
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, initialBytes); wErr != nil {
			return wErr
		}
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, f.Ino, 16384)
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1)
		promotedPackID = exts[0].Val.PackID
		if promErr := ds.packs.PromoteWorkPackToCommit(ctx, promotedPackID); promErr != nil {
			return promErr
		}
		newSize := uint64(4096)
		_, truncErr := ds.SetAttr(ctx, DefaultBranchName, f.Ino, SetAttrReq{Size: &newSize})
		return truncErr
	}))

	c2, err := node.Commit(ctx, diskID, DefaultBranchName, "commit-after-crash-retry")
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{c2.ID}, crashIno, 4096)
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1)
		require.NotEqual(t, promotedPackID, exts[0].Val.PackID, "sparse crash-retry promoted pack must be rewritten into a clean 100%-live commit pack")
		sz, ok := ds.packs.CommitPackSize(exts[0].Val.PackID)
		require.True(t, ok)
		require.Equal(t, uint64(4096), sz)
		got, rErr := ds.Read(ctx, DefaultBranchName, crashIno, 0, 4096)
		if rErr != nil {
			return rErr
		}
		require.Equal(t, initialBytes[:4096], got)
		return nil
	}))
}

func TestSlice3B_Step6_PackStore_AdoptCommitPackAndCloneCommitPack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ps, err := newPackStore(t.TempDir(), 4<<20, nil)
	require.NoError(t, err)
	defer func() { _ = ps.Close() }()

	packID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	payload := bytes.Repeat([]byte{0x5a}, 12288)

	sz, err := ps.AdoptCommitPack(ctx, packID, bytes.NewReader(payload))
	require.NoError(t, err)
	require.Equal(t, uint64(len(payload)), sz)
	gotSz, ok := ps.CommitPackSize(packID)
	require.True(t, ok)
	require.Equal(t, uint64(len(payload)), gotSz)
	require.Equal(t, uint64(len(payload)), ps.PhysicalBytes())

	got, err := ps.ReadSlice(packID, 0, uint32(len(payload)))
	require.NoError(t, err)
	require.Equal(t, payload, got)

	szAgain, err := ps.AdoptCommitPack(ctx, packID, bytes.NewReader(payload))
	require.NoError(t, err)
	require.Equal(t, uint64(len(payload)), szAgain)
	require.Equal(t, uint64(len(payload)), ps.PhysicalBytes())

	clonedID, clonedSz, err := ps.CloneCommitPack(ctx, packID)
	require.NoError(t, err)
	require.NotEqual(t, packID, clonedID)
	require.Equal(t, uint64(len(payload)), clonedSz)
	require.Equal(t, uint64(len(payload)*2), ps.PhysicalBytes())

	clonedData, err := ps.ReadSlice(clonedID, 0, uint32(len(payload)))
	require.NoError(t, err)
	require.Equal(t, payload, clonedData)

	missingID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	_, _, err = ps.CloneCommitPack(ctx, missingID)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestSlice3B_Step2_FinishProjectionRefreshAndDeepSyncSeams(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	info, err := node.CreateDisk(ctx, "step2-finish-projection", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	payload := bytes.Repeat([]byte{0x3c}, 16384)
	var fileIno uint64
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "doc.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, payload)
		return wErr
	}))
	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "c1")
	require.NoError(t, err)

	dstNode, err := OpenNode(NodeOptions{
		DataDir:     t.TempDir(),
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = dstNode.Close(ctx) }()

	_, err = dstNode.CreateEmptySyncDisk(ctx, diskID, "step2-finish-projection", 64<<20)
	require.NoError(t, err)

	srcHandle, err := node.EnterDiskSync(ctx, diskID)
	require.NoError(t, err)
	srcDS := srcHandle.DiskStore()

	sstPath := filepath.Join(srcDS.StagingDir(), "export.sst")
	keyCount, packIDs, err := srcDS.ExportCommitSST(ctx, c1.ID, sstPath)
	require.NoError(t, err)
	require.Positive(t, keyCount)
	require.Len(t, packIDs, 1)

	rawPack, err := srcDS.Packs().ReadCommitPackBytes(packIDs[0])
	require.NoError(t, err)
	rawSST, err := os.ReadFile(sstPath)
	require.NoError(t, err)

	mainBr, err := srcDS.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	hasKeyEmptyWork, err := srcDS.LayerHasAnyKey(mainBr.WorkDeltaID)
	require.NoError(t, err)
	require.False(t, hasKeyEmptyWork)

	initCommit, err := srcDS.GetCommit(c1.ParentID)
	require.NoError(t, err)
	initSSTPath := filepath.Join(srcDS.StagingDir(), "init.sst")
	initKeys, _, err := srcDS.ExportCommitSST(ctx, initCommit.ID, initSSTPath)
	require.NoError(t, err)
	require.Positive(t, initKeys)
	rawInitSST, err := os.ReadFile(initSSTPath)
	require.NoError(t, err)

	require.NoError(t, srcHandle.Finish(ctx, false))

	dstHandle, err := dstNode.EnterDiskSync(ctx, diskID)
	require.NoError(t, err)
	dstDS := dstHandle.DiskStore()

	_, err = dstDS.Packs().AdoptCommitPack(ctx, packIDs[0], bytes.NewReader(rawPack))
	require.NoError(t, err)

	dstInitSST, err := dstDS.StageSSTBytes(rawInitSST)
	require.NoError(t, err)
	require.NoError(t, dstDS.IngestCommitSST(ctx, dstInitSST, initCommit))

	dstC1SST, err := dstDS.StageSSTBytes(rawSST)
	require.NoError(t, err)
	require.NoError(t, dstDS.IngestCommitSST(ctx, dstC1SST, c1))

	_, err = dstDS.PutBranchForSync(ctx, DefaultBranchName, c1.ID)
	require.NoError(t, err)

	wantState := SyncState{
		SyncedBranches:         map[string]uuid.UUID{DefaultBranchName: c1.ID},
		CommitSSTKeys:          map[uuid.UUID]string{c1.ID: "disks/d/ssts/1.sst"},
		AttemptedUploadCommits: map[uuid.UUID]bool{c1.ID: true},
		PendingDeletePacks:     []uuid.UUID{packIDs[0]},
	}
	require.NoError(t, dstDS.PutSyncState(ctx, wantState))
	gotState, err := dstDS.GetSyncState()
	require.NoError(t, err)
	require.Equal(t, wantState, gotState)

	deletedPacks, stillLivePacks, _, err := dstDS.ReapPendingCommitPacks(ctx, []uuid.UUID{packIDs[0]})
	require.NoError(t, err)
	require.Empty(t, deletedPacks)
	require.Equal(t, []uuid.UUID{packIDs[0]}, stillLivePacks)

	clonedPackID, _, err := dstDS.Packs().CloneCommitPack(ctx, packIDs[0])
	require.NoError(t, err)
	remapped, err := dstDS.RemapCommitPackIDs(ctx, c1.ID, map[uuid.UUID]uuid.UUID{packIDs[0]: clonedPackID})
	require.NoError(t, err)
	require.True(t, remapped)

	remappedSSTPath := filepath.Join(dstDS.StagingDir(), "remapped.sst")
	remapKeys, remapPackIDs, err := dstDS.ExportCommitSST(ctx, c1.ID, remappedSSTPath)
	require.NoError(t, err)
	require.Positive(t, remapKeys)
	require.Equal(t, []uuid.UUID{clonedPackID}, remapPackIDs)
	rawRemappedSST, err := os.ReadFile(remappedSSTPath)
	require.NoError(t, err)

	require.NoError(t, dstDS.ReplaceCommitSST(ctx, c1.ID, "", c1))
	hasAfterEmptyReplace, err := dstDS.LayerHasAnyKey(c1.ID)
	require.NoError(t, err)
	require.False(t, hasAfterEmptyReplace)

	stagedRemapped, err := dstDS.StageSSTBytes(rawRemappedSST)
	require.NoError(t, err)
	require.NoError(t, dstDS.ReplaceCommitSST(ctx, c1.ID, stagedRemapped, c1))
	hasAfterRestoreReplace, err := dstDS.LayerHasAnyKey(c1.ID)
	require.NoError(t, err)
	require.True(t, hasAfterRestoreReplace)

	deletedPacks, stillLivePacks, _, err = dstDS.ReapPendingCommitPacks(ctx, []uuid.UUID{packIDs[0]})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{packIDs[0]}, deletedPacks)
	require.Empty(t, stillLivePacks)

	require.NoError(t, dstDS.RefreshAfterSync())
	require.NoError(t, dstHandle.Finish(ctx, false))

	catRec, ok := dstNode.lookupCatalogProjection(diskID)
	require.True(t, ok)
	require.Equal(t, c1.OwnedBytes, catRec.UsedBytes, "Finish(ctx, false) must refresh catalog UsedBytes")
	require.Equal(t, uint64(len(rawPack)), catRec.PackPhysicalBytes, "Finish(ctx, false) must refresh catalog PackPhysicalBytes")

	require.NoError(t, dstNode.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		got, rErr := ds.Read(ctx, DefaultBranchName, fileIno, 0, len(payload))
		if rErr != nil {
			return rErr
		}
		require.Equal(t, payload, got)
		return nil
	}))
}

func TestSlice3B_Step18_SyncBoundRejectsLocalDeleteAndPruneCommits(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:     t.TempDir(),
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	info, err := node.CreateDisk(ctx, "step18-guard", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "c1")
	require.NoError(t, err)
	c2, err := node.Commit(ctx, diskID, DefaultBranchName, "c2")
	require.NoError(t, err)
	_, err = node.ResetBranch(ctx, diskID, DefaultBranchName, c1.ID)
	require.NoError(t, err)

	_, err = node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	err = node.DeleteCommit(ctx, diskID, c2.ID)
	require.ErrorIs(t, err, ErrSyncBoundDisk)

	_, err = node.PruneCommits(ctx, diskID)
	require.ErrorIs(t, err, ErrSyncBoundDisk)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, gErr := ds.GetCommit(c2.ID)
		require.NoError(t, gErr)
		return nil
	}))

	_, err = node.BindSync(ctx, diskID, false)
	require.NoError(t, err)

	pruned, err := node.PruneCommits(ctx, diskID)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)
}

func TestSlice3B_Step9_ReapDeadCommitPacksProtectsWorkDeltaIDReferences(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:     t.TempDir(),
		MaxPackSize: 4 << 20,
	})
	require.NoError(t, err)
	defer func() { _ = node.Close(ctx) }()

	info, err := node.CreateDisk(ctx, "work-delta-pack-guard", 64<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	payload := bytes.Repeat([]byte{0xde}, 8192)
	var (
		fileIno        uint64
		promotedPackID uuid.UUID
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "work-promoted.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		fileIno = f.Ino
		if _, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, payload); wErr != nil {
			return wErr
		}
		bm, bErr := ds.GetBranch(DefaultBranchName)
		if bErr != nil {
			return bErr
		}
		exts, eErr := resolveEffectiveExtents(ds.db, ds.keys, []uuid.UUID{bm.WorkDeltaID}, f.Ino, uint64(len(payload)))
		if eErr != nil {
			return eErr
		}
		require.Len(t, exts, 1)
		promotedPackID = exts[0].Val.PackID
		return ds.packs.PromoteWorkPackToCommit(ctx, promotedPackID)
	}))

	handle, err := node.EnterDiskSync(ctx, diskID)
	require.NoError(t, err)
	ds := handle.DiskStore()
	deleted, stillLive, _, err := ds.ReapPendingCommitPacks(ctx, []uuid.UUID{promotedPackID})
	require.NoError(t, err)
	require.Empty(t, deleted, "pack referenced by a branch WorkDeltaID must never be reaped")
	require.Equal(t, []uuid.UUID{promotedPackID}, stillLive)
	require.NoError(t, handle.Finish(ctx, false))

	require.NoError(t, node.WithDisk(ctx, diskID, func(s *DiskStore) error {
		got, rErr := s.Read(ctx, DefaultBranchName, fileIno, 0, len(payload))
		if rErr != nil {
			return rErr
		}
		require.Equal(t, payload, got)
		return nil
	}))
}
