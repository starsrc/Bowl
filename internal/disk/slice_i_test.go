package disk

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep30_MetaCodecs_RoundTripWorkOwnedAndOwnedBytes(t *testing.T) {
	t.Parallel()

	bm := BranchMeta{
		Name:           "feat-accounting",
		HeadCommitID:   uuid.Must(nextMonotonicUUIDv7()),
		WorkDeltaID:    uuid.Must(nextMonotonicUUIDv7()),
		WriterEpoch:    7,
		WorkOwnedBytes: 12288,
		CreatedAt:      1000,
		UpdatedAt:      2000,
	}
	bmDecoded, err := DecodeBranchMeta(EncodeBranchMeta(bm))
	require.NoError(t, err)
	require.Equal(t, bm, bmDecoded)

	cm := CommitMeta{
		ID:            uuid.Must(nextMonotonicUUIDv7()),
		ParentID:      uuid.Must(nextMonotonicUUIDv7()),
		MergeParentID: uuid.Must(nextMonotonicUUIDv7()),
		Kind:          CommitKindManual,
		OwnedBytes:    16384,
		Message:       "accounting",
		CreatedAt:     3000,
	}
	cmDecoded, err := DecodeCommitMeta(EncodeCommitMeta(cm))
	require.NoError(t, err)
	require.Equal(t, cm, cmDecoded)
}

func TestStep30_QuotaAndAccounting_WriteOverwriteUnlinkTruncateFallocateOrphanAndReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	metaF1 := entryQuotaBytes("f1.bin")
	metaF2 := entryQuotaBytes("f2.bin")
	metaF3 := entryQuotaBytes("f3.bin")
	metaF2Link := entryQuotaBytes("f2-hardlink.bin")
	metaF4 := entryQuotaBytes("f4.bin")
	maxQuota := uint64(16384) + metaF1 + metaF2 + metaF3 + metaF2Link

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-step30-core",
		MaxBytes:    maxQuota,
		BlockSize:   4096,
		MaxPackSize: 8192,
	})
	require.NoError(t, err)

	f1, err := disk.Create(ctx, DefaultBranchName, RootIno, "f1.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f1.Ino, 0, bytes.Repeat([]byte{0x11}, 8192))
	require.NoError(t, err)

	require.Equal(t, uint64(8192)+metaF1, disk.UsedBytes())
	bm, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(8192)+metaF1, bm.WorkOwnedBytes)

	f2, err := disk.Create(ctx, DefaultBranchName, RootIno, "f2.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f2.Ino, 0, bytes.Repeat([]byte{0x22}, 8192))
	require.NoError(t, err)
	require.Equal(t, uint64(16384)+metaF1+metaF2, disk.UsedBytes())

	_, err = disk.Write(ctx, DefaultBranchName, f1.Ino, 0, bytes.Repeat([]byte{0x33}, 8192))
	require.NoError(t, err)
	require.Equal(t, uint64(16384)+metaF1+metaF2, disk.UsedBytes())
	require.Greater(t, disk.PackPhysicalBytes(), uint64(16384))

	f3, err := disk.Create(ctx, DefaultBranchName, RootIno, "f3.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f3.Ino, 0, bytes.Repeat([]byte{0x44}, 4096))
	require.ErrorIs(t, err, ErrNoSpace)
	usedFull := uint64(16384) + metaF1 + metaF2 + metaF3
	require.Equal(t, usedFull, disk.UsedBytes())

	_, err = disk.Link(ctx, DefaultBranchName, f2.Ino, RootIno, "f2-hardlink.bin")
	require.NoError(t, err)
	require.NoError(t, disk.Unlink(ctx, DefaultBranchName, RootIno, "f2-hardlink.bin", false))
	require.Equal(t, usedFull, disk.UsedBytes())

	require.NoError(t, disk.Unlink(ctx, DefaultBranchName, RootIno, "f2.bin", true))
	require.Equal(t, usedFull-uint64(len("f2.bin")), disk.UsedBytes())

	require.NoError(t, disk.PurgeOrphanInode(ctx, DefaultBranchName, f2.Ino))
	require.Equal(t, uint64(8192)+metaF1+metaF3, disk.UsedBytes())
	bm, err = disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(8192)+metaF1+metaF3, bm.WorkOwnedBytes)

	truncSize := uint64(5000)
	_, err = disk.SetAttr(ctx, DefaultBranchName, f1.Ino, SetAttrReq{Size: &truncSize})
	require.NoError(t, err)
	require.Equal(t, uint64(5000)+metaF1+metaF3, disk.UsedBytes())
	bm, err = disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(5000)+metaF1+metaF3, bm.WorkOwnedBytes)

	require.NoError(t, disk.Fallocate(ctx, DefaultBranchName, f1.Ino, 0, 4096, FallocPunchHole|FallocKeepSize))
	require.Equal(t, uint64(904)+metaF1+metaF3, disk.UsedBytes())
	bm, err = disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(904)+metaF1+metaF3, bm.WorkOwnedBytes)

	_, err = disk.Write(ctx, DefaultBranchName, f3.Ino, 65536, []byte("sparse"))
	require.NoError(t, err)
	require.Equal(t, uint64(910)+metaF1+metaF3, disk.UsedBytes())

	f4, err := disk.Create(ctx, DefaultBranchName, RootIno, "f4.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f4.Ino, 0, bytes.Repeat([]byte{0x55}, 4096))
	require.NoError(t, err)
	require.Equal(t, uint64(910+4096)+metaF1+metaF3+metaF4, disk.UsedBytes())

	require.NoError(t, disk.Rename(ctx, DefaultBranchName, RenameReq{
		OldParentIno: RootIno,
		OldName:      "f3.bin",
		NewParentIno: RootIno,
		NewName:      "f4.bin",
	}))
	wantFinal := uint64(910) + metaF1 + metaF4
	require.Equal(t, wantFinal, disk.UsedBytes())

	metrics := disk.MetricsSnapshot()
	require.Equal(t, wantFinal, metrics.UsedBytes)
	require.Equal(t, disk.PackPhysicalBytes(), metrics.PackPhysicalBytes)
	require.Greater(t, metrics.PackPhysicalBytes, metrics.UsedBytes)

	snap, err := disk.SnapshotControlMeta(time.Now())
	require.NoError(t, err)
	require.Equal(t, wantFinal, snap.UsedBytes)

	tooSmall := wantFinal - 1
	_, err = disk.UpdateDiskMeta(ctx, nil, &tooSmall)
	require.ErrorIs(t, err, ErrQuotaShrinkBelowUsed)

	exactShrink := wantFinal
	_, err = disk.UpdateDiskMeta(ctx, nil, &exactShrink)
	require.NoError(t, err)

	require.NoError(t, disk.Close())

	reopened, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		MaxPackSize: 8192,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})

	require.Equal(t, wantFinal, reopened.UsedBytes())
	bmReopened, err := reopened.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, wantFinal, bmReopened.WorkOwnedBytes)
}

func TestStep30_GitOpsAndMergeAccounting_CommitForkOrphanMigrationResetDeletePruneAndMerge(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-step30-git",
		MaxBytes:    1 << 20,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)

	fBase, err := disk.Create(ctx, DefaultBranchName, RootIno, "base.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fBase.Ino, 0, bytes.Repeat([]byte{0xaa}, 4096))
	require.NoError(t, err)

	fOrphan, err := disk.Create(ctx, DefaultBranchName, RootIno, "orphan.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fOrphan.Ino, 0, bytes.Repeat([]byte{0xbb}, 2048))
	require.NoError(t, err)
	require.NoError(t, disk.Unlink(ctx, DefaultBranchName, RootIno, "orphan.bin", true))

	c1, err := disk.Commit(ctx, DefaultBranchName, "c1 auto-sweeps orphan")
	require.NoError(t, err)
	wantC1 := uint64(4096) + entryQuotaBytes("base.bin")
	require.Equal(t, wantC1, c1.OwnedBytes)
	require.Equal(t, wantC1, disk.UsedBytes())

	mainAfterC1, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), mainAfterC1.WorkOwnedBytes)

	fOrphan2, err := disk.Create(ctx, DefaultBranchName, RootIno, "orphan2.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fOrphan2.Ino, 0, bytes.Repeat([]byte{0xbb}, 2048))
	require.NoError(t, err)
	require.NoError(t, disk.Unlink(ctx, DefaultBranchName, RootIno, "orphan2.bin", true))
	wantWithOrphan2 := wantC1 + uint64(2048) + MetadataBaseBytes
	require.Equal(t, wantWithOrphan2, disk.UsedBytes())

	featBranch, err := disk.Fork(ctx, DefaultBranchName, "feat", uuid.Nil)
	require.NoError(t, err)
	require.Equal(t, c1.ID, featBranch.HeadCommitID)
	require.Equal(t, uint64(0), featBranch.WorkOwnedBytes)
	require.Equal(t, wantWithOrphan2, disk.UsedBytes())

	_, err = disk.MountBranch(ctx, DefaultBranchName, false, true, time.Minute)
	require.NoError(t, err)
	require.Equal(t, wantC1, disk.UsedBytes())
	mainAfterMount, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), mainAfterMount.WorkOwnedBytes)
	_, err = disk.EvictMounts(ctx, DefaultBranchName, "")
	require.NoError(t, err)

	fMainNew, err := disk.Create(ctx, DefaultBranchName, RootIno, "main-only.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fMainNew.Ino, 0, bytes.Repeat([]byte{0xcc}, 3000))
	require.NoError(t, err)
	cMain, err := disk.Commit(ctx, DefaultBranchName, "main-only")
	require.NoError(t, err)
	wantCMain := uint64(3000) + entryQuotaBytes("main-only.bin")
	require.Equal(t, wantCMain, cMain.OwnedBytes)

	fFeatNew, err := disk.Create(ctx, "feat", RootIno, "feat-only.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, "feat", fFeatNew.Ino, 0, bytes.Repeat([]byte{0xdd}, 5000))
	require.NoError(t, err)
	cFeat, err := disk.Commit(ctx, "feat", "feat-only")
	require.NoError(t, err)
	wantCFeat := uint64(5000) + entryQuotaBytes("feat-only.bin")
	require.Equal(t, wantCFeat, cFeat.OwnedBytes)
	totalCommitted := wantC1 + wantCMain + wantCFeat
	require.Equal(t, totalCommitted, disk.UsedBytes())

	mergeRes, err := disk.Merge(ctx, MergeOptions{
		SourceBranch: "feat",
		TargetBranch: DefaultBranchName,
		Message:      "merge feat into main",
	})
	require.NoError(t, err)
	cMerge, err := disk.GetCommit(mergeRes.CommitID)
	require.NoError(t, err)
	require.Equal(t, CommitKindMerge, cMerge.Kind)
	require.Equal(t, uint64(0), cMerge.OwnedBytes)
	require.Equal(t, totalCommitted, disk.UsedBytes())

	mainAfterMerge, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), mainAfterMerge.WorkOwnedBytes)

	_, err = disk.Write(ctx, "feat", fFeatNew.Ino, 0, bytes.Repeat([]byte{0xee}, 4096))
	require.NoError(t, err)
	require.Equal(t, totalCommitted+4096, disk.UsedBytes())

	featReset, err := disk.Reset(ctx, "feat", c1.ID)
	require.NoError(t, err)
	require.Equal(t, uint64(0), featReset.WorkOwnedBytes)
	require.Equal(t, totalCommitted, disk.UsedBytes())

	fFeatTemp, err := disk.Create(ctx, "feat", RootIno, "temp.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, "feat", fFeatTemp.Ino, 0, bytes.Repeat([]byte{0xff}, 2000))
	require.NoError(t, err)
	require.Equal(t, totalCommitted+2000+entryQuotaBytes("temp.bin"), disk.UsedBytes())

	require.NoError(t, disk.DeleteBranch(ctx, "feat"))
	require.Equal(t, totalCommitted, disk.UsedBytes())

	_, err = disk.Reset(ctx, DefaultBranchName, c1.ID)
	require.NoError(t, err)
	pruned, err := disk.PruneCommits(ctx)
	require.NoError(t, err)
	require.Positive(t, pruned)
	require.Equal(t, wantC1, disk.UsedBytes())

	require.NoError(t, disk.Close())

	reopened, err := openTestDisk(testDiskOptions{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})
	require.Equal(t, wantC1, reopened.UsedBytes())
}

func TestStep30_ConcurrentBranchActorsCASQuotaAndCommitFailureRollback(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	raceMeta := 4 * entryQuotaBytes("race.bin")
	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-step30-concurrent",
		MaxBytes:    16384 + raceMeta,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	branches := []string{DefaultBranchName, "b1", "b2", "b3"}
	for _, b := range branches[1:] {
		_, err = disk.Fork(ctx, DefaultBranchName, b, uuid.Nil)
		require.NoError(t, err)
	}

	files := make([]uint64, len(branches))
	for i, b := range branches {
		f, cErr := disk.Create(ctx, b, RootIno, "race.bin", 0o644, 0, 0)
		require.NoError(t, cErr)
		files[i] = f.Ino
	}

	var (
		wg        sync.WaitGroup
		succeeded atomic.Int32
		noSpace   atomic.Int32
	)
	for i, b := range branches {
		for j := range 2 {
			wg.Add(1)
			go func(branch string, ino uint64, blk int) {
				defer wg.Done()
				_, wErr := disk.Write(ctx, branch, ino, int64(blk*4096), bytes.Repeat([]byte{byte(blk + 1)}, 4096))
				if wErr == nil {
					succeeded.Add(1)
				} else if errors.Is(wErr, ErrNoSpace) {
					noSpace.Add(1)
				}
			}(b, files[i], j)
		}
	}
	wg.Wait()

	require.Equal(t, int32(4), succeeded.Load())
	require.Equal(t, int32(4), noSpace.Load())
	require.Equal(t, uint64(16384)+raceMeta, disk.UsedBytes())

	newQuota := uint64(32768)
	_, err = disk.UpdateDiskMeta(ctx, nil, &newQuota)
	require.NoError(t, err)

	fFail, err := disk.Create(ctx, DefaultBranchName, RootIno, "rollback.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fFail.Ino, 0, bytes.Repeat([]byte{0x77}, 4096))
	require.NoError(t, err)

	injectedSyncErr := errors.New("injected pack sync failure")
	disk.packs.syncFileHook = func(uuid.UUID) error {
		return injectedSyncErr
	}

	mainBM, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	usedBefore := disk.UsedBytes()
	_, resetErr := disk.Reset(ctx, DefaultBranchName, mainBM.HeadCommitID)
	require.ErrorIs(t, resetErr, injectedSyncErr)
	require.Equal(t, usedBefore, disk.UsedBytes())

	disk.packs.syncFileHook = nil
	require.ErrorIs(t, disk.Fsync(ctx, DefaultBranchName, fFail.Ino), injectedSyncErr)
	require.Equal(t, usedBefore, disk.UsedBytes())
}

func TestStep31_StatFSBranch_UnifiedPoolQuotaAcrossBranches(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	const totalQuota uint64 = 100 * 4096
	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-step31-statfs",
		MaxBytes:    totalQuota,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	fMain, err := disk.Create(ctx, DefaultBranchName, RootIno, "shared.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fMain.Ino, 0, bytes.Repeat([]byte{0x11}, 4*4096))
	require.NoError(t, err)
	_, err = disk.Commit(ctx, DefaultBranchName, "base 16KB")
	require.NoError(t, err)

	_, err = disk.Fork(ctx, DefaultBranchName, "feat", uuid.Nil)
	require.NoError(t, err)

	fFeat, err := disk.Create(ctx, "feat", RootIno, "big.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, "feat", fFeat.Ino, 0, bytes.Repeat([]byte{0x22}, 36*4096))
	require.NoError(t, err)

	wantPoolUsed := uint64(40*4096) + entryQuotaBytes("shared.bin") + entryQuotaBytes("big.bin")
	wantPoolAvail := totalQuota - wantPoolUsed

	stMain, err := disk.StatFSBranch(ctx, DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, totalQuota, stMain.TotalBytes)
	require.Equal(t, wantPoolUsed, stMain.UsedBytes)
	require.Equal(t, wantPoolAvail, stMain.AvailBytes)
	require.Equal(t, DefaultStatFSBlockSize, stMain.Bsize)
	require.Equal(t, DefaultStatFSBlockSize, stMain.Frsize)
	require.Equal(t, uint64(100), stMain.Blocks)
	require.Equal(t, uint64(59), stMain.Bfree)
	require.Equal(t, uint64(59), stMain.Bavail)

	stFeat, err := disk.StatFSBranch(ctx, "feat")
	require.NoError(t, err)
	require.Equal(t, totalQuota, stFeat.TotalBytes)
	require.Equal(t, wantPoolUsed, stFeat.UsedBytes)
	require.Equal(t, wantPoolAvail, stFeat.AvailBytes)
	require.Equal(t, uint64(100), stFeat.Blocks)
	require.Equal(t, uint64(59), stFeat.Bfree)
	require.Equal(t, uint64(59), stFeat.Bavail)

	stDisk, err := disk.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, totalQuota, stDisk.TotalBytes)
	require.Equal(t, wantPoolUsed, stDisk.UsedBytes)
	require.Equal(t, wantPoolAvail, stDisk.AvailBytes)
	require.Equal(t, uint64(100), stDisk.Blocks)
	require.Equal(t, uint64(59), stDisk.Bfree)
	require.Equal(t, uint64(59), stDisk.Bavail)

	fSmall, err := disk.Create(ctx, DefaultBranchName, RootIno, "tiny.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fSmall.Ino, 0, []byte("hello"))
	require.NoError(t, err)

	stMainTiny, err := disk.StatFSBranch(ctx, DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, wantPoolUsed+entryQuotaBytes("tiny.bin")+5, stMainTiny.UsedBytes)
	require.Equal(t, uint64(59), stMainTiny.Bfree)
	require.Equal(t, uint64(59), stMainTiny.Bavail)
}

func TestStep30_FastForwardMergeAndCommittedFileZeroPackIOTruncateFallocateAndReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-step30-ff-cow",
		MaxBytes:    1 << 20,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)

	f1, err := disk.Create(ctx, DefaultBranchName, RootIno, "committed.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f1.Ino, 0, bytes.Repeat([]byte{0xaa}, 8192))
	require.NoError(t, err)
	c1, err := disk.Commit(ctx, DefaultBranchName, "c1")
	require.NoError(t, err)
	wantC1 := uint64(8192) + entryQuotaBytes("committed.bin")
	require.Equal(t, wantC1, c1.OwnedBytes)

	_, err = disk.Fork(ctx, DefaultBranchName, "ff-src", uuid.Nil)
	require.NoError(t, err)
	f2, err := disk.Create(ctx, "ff-src", RootIno, "extra.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, "ff-src", f2.Ino, 0, bytes.Repeat([]byte{0xbb}, 4096))
	require.NoError(t, err)
	cFF, err := disk.Commit(ctx, "ff-src", "ff commit")
	require.NoError(t, err)
	wantCFF := uint64(4096) + entryQuotaBytes("extra.bin")
	require.Equal(t, wantCFF, cFF.OwnedBytes)

	usedBeforeFF := disk.UsedBytes()
	wantTotal := wantC1 + wantCFF
	require.Equal(t, wantTotal, usedBeforeFF)

	ffRes, err := disk.Merge(ctx, MergeOptions{
		SourceBranch: "ff-src",
		TargetBranch: DefaultBranchName,
	})
	require.NoError(t, err)
	require.True(t, ffRes.FastForward)
	require.Equal(t, usedBeforeFF, disk.UsedBytes())

	mainAfterFF, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), mainAfterFF.WorkOwnedBytes)

	physBeforeHoles := disk.PackPhysicalBytes()
	truncSize := uint64(1000)
	_, err = disk.SetAttr(ctx, DefaultBranchName, f1.Ino, SetAttrReq{Size: &truncSize})
	require.NoError(t, err)
	require.Equal(t, physBeforeHoles, disk.PackPhysicalBytes())

	mainAfterTrunc, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), mainAfterTrunc.WorkOwnedBytes)
	require.Equal(t, wantTotal, disk.UsedBytes())

	require.NoError(t, disk.Fallocate(ctx, DefaultBranchName, f2.Ino, 100, 200, FallocPunchHole|FallocKeepSize))
	require.Equal(t, physBeforeHoles, disk.PackPhysicalBytes())
	mainAfterFalloc, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), mainAfterFalloc.WorkOwnedBytes)
	require.Equal(t, wantTotal, disk.UsedBytes())

	gotF1, err := disk.Read(ctx, DefaultBranchName, f1.Ino, 0, 2000)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0xaa}, 1000), gotF1)

	gotF2, err := disk.Read(ctx, DefaultBranchName, f2.Ino, 0, 4096)
	require.NoError(t, err)
	wantF2 := bytes.Repeat([]byte{0xbb}, 4096)
	clear(wantF2[100:300])
	require.Equal(t, wantF2, gotF2)

	require.NoError(t, disk.Close())

	reopened, err := openTestDisk(testDiskOptions{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})
	require.Equal(t, wantTotal, reopened.UsedBytes())
	bmReopened, err := reopened.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, uint64(0), bmReopened.WorkOwnedBytes)
	cFFReopened, err := reopened.GetCommit(cFF.ID)
	require.NoError(t, err)
	require.Equal(t, wantCFF, cFFReopened.OwnedBytes)
}
