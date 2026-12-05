package disk

import (
	"bytes"
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep6_GC_ReapsDeadPacksAfterResetAndPruneCommits(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-gc-dead",
		MaxBytes:    64 << 10,
		BlockSize:   4096,
		MaxPackSize: 8192,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	initBranch, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	initCmtID := initBranch.HeadCommitID

	f, err := disk.Create(ctx, DefaultBranchName, RootIno, "dead.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f.Ino, 0, bytes.Repeat([]byte{0x33}, 8192))
	require.NoError(t, err)
	_, err = disk.Commit(ctx, DefaultBranchName, "will-be-pruned")
	require.NoError(t, err)

	f2, err := disk.Create(ctx, DefaultBranchName, RootIno, "live.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f2.Ino, 0, bytes.Repeat([]byte{0x44}, 4096))
	require.NoError(t, err)

	_, err = disk.Reset(ctx, DefaultBranchName, initCmtID)
	require.NoError(t, err)

	pruned, err := disk.PruneCommits(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, pruned)

	stats, err := disk.node.RunDiskGC(ctx, disk.diskID, true)
	require.NoError(t, err)
	require.Equal(t, 2, stats.PacksDeleted)
	require.Equal(t, uint64(12288), stats.BytesReclaimed)
	require.Zero(t, disk.PackPhysicalBytes())

	require.Empty(t, listPackFilesInSubdir(t, disk.packs.commitDir))
	require.Empty(t, listPackFilesInSubdir(t, disk.packs.workDir))
}

func TestStep6_GC_RelocatesLowWatermarkPacksAcrossWorkingAndImmutableCommitBuckets(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-gc-relocate",
		MaxBytes:    1 << 20,
		BlockSize:   4096,
		MaxPackSize: 16384,
	})
	require.NoError(t, err)

	fCommit, err := disk.Create(ctx, DefaultBranchName, RootIno, "committed.bin", 0o644, 0, 0)
	require.NoError(t, err)
	commitPayload := bytes.Repeat([]byte{0xa1}, 4096)
	_, err = disk.Write(ctx, DefaultBranchName, fCommit.Ino, 0, commitPayload)
	require.NoError(t, err)
	c1, err := disk.Commit(ctx, DefaultBranchName, "keep-commit-block")
	require.NoError(t, err)

	_, err = disk.Fork(ctx, DefaultBranchName, "feat-gc", uuid.Nil)
	require.NoError(t, err)

	fWork, err := disk.Create(ctx, "feat-gc", RootIno, "working.bin", 0o644, 0, 0)
	require.NoError(t, err)
	workPayload := bytes.Repeat([]byte{0xb2}, 4096)
	_, err = disk.Write(ctx, "feat-gc", fWork.Ino, 0, workPayload)
	require.NoError(t, err)

	fDead, err := disk.Create(ctx, "feat-gc", RootIno, "ephemeral.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, "feat-gc", fDead.Ino, 0, bytes.Repeat([]byte{0xc3}, 8192))
	require.NoError(t, err)
	require.NoError(t, disk.Unlink(ctx, "feat-gc", RootIno, "ephemeral.bin", false))

	stats, err := disk.node.RunDiskGC(ctx, disk.diskID, true)
	require.NoError(t, err)
	require.GreaterOrEqual(t, stats.PacksDeleted, 1)
	require.GreaterOrEqual(t, stats.ExtentsRelocated, 1)
	require.Equal(t, uint64(8192), disk.PackPhysicalBytes())

	gotCommit, err := disk.ReadAtCommit(ctx, c1.ID, fCommit.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, commitPayload, gotCommit)

	gotMainCommit, err := disk.Read(ctx, DefaultBranchName, fCommit.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, commitPayload, gotMainCommit)

	gotWork, err := disk.Read(ctx, "feat-gc", fWork.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, workPayload, gotWork)

	require.NoError(t, disk.Close())

	reopened, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		MaxPackSize: 16384,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})

	gotCommitAfter, err := reopened.ReadAtCommit(ctx, c1.ID, fCommit.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, commitPayload, gotCommitAfter)

	gotWorkAfter, err := reopened.Read(ctx, "feat-gc", fWork.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, workPayload, gotWorkAfter)
}

func TestStep7_GC_QuotaExemptRelocationReclaimsSpaceOnFullDisk(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	metaKeep := entryQuotaBytes("keep.bin")
	metaDrop := entryQuotaBytes("drop.bin")
	metaFull := entryQuotaBytes("full.bin")
	metaExtra := entryQuotaBytes("extra.bin")
	maxQuota := uint64(16384) + metaKeep + metaDrop + metaFull + metaExtra

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-gc-full",
		MaxBytes:    maxQuota,
		BlockSize:   4096,
		MaxPackSize: 8192,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	fKeep, err := disk.Create(ctx, DefaultBranchName, RootIno, "keep.bin", 0o644, 0, 0)
	require.NoError(t, err)
	keepPayload := bytes.Repeat([]byte{0xaa}, 4096)
	_, err = disk.Write(ctx, DefaultBranchName, fKeep.Ino, 0, keepPayload)
	require.NoError(t, err)

	fDrop, err := disk.Create(ctx, DefaultBranchName, RootIno, "drop.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fDrop.Ino, 0, bytes.Repeat([]byte{0xbb}, 4096))
	require.NoError(t, err)

	fFull, err := disk.Create(ctx, DefaultBranchName, RootIno, "full.bin", 0o644, 0, 0)
	require.NoError(t, err)
	fullPayload := bytes.Repeat([]byte{0xcc}, 8192)
	_, err = disk.Write(ctx, DefaultBranchName, fFull.Ino, 0, fullPayload)
	require.NoError(t, err)

	fExtra, err := disk.Create(ctx, DefaultBranchName, RootIno, "extra.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, fExtra.Ino, 0, bytes.Repeat([]byte{0xdd}, 4096))
	require.ErrorIs(t, err, ErrNoSpace)

	require.NoError(t, disk.Unlink(ctx, DefaultBranchName, RootIno, "drop.bin", false))

	_, err = disk.node.RunDiskGC(ctx, disk.diskID, true)
	require.NoError(t, err)

	statAfter, err := disk.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(12288)+metaKeep+metaFull+metaExtra, statAfter.UsedBytes)
	require.Equal(t, uint64(4096)+metaDrop, statAfter.AvailBytes)

	extraPayload := bytes.Repeat([]byte{0xee}, 4096)
	_, err = disk.Write(ctx, DefaultBranchName, fExtra.Ino, 0, extraPayload)
	require.NoError(t, err)

	gotKeep, err := disk.Read(ctx, DefaultBranchName, fKeep.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, keepPayload, gotKeep)

	gotFull, err := disk.Read(ctx, DefaultBranchName, fFull.Ino, 0, 8192)
	require.NoError(t, err)
	require.Equal(t, fullPayload, gotFull)

	gotExtra, err := disk.Read(ctx, DefaultBranchName, fExtra.Ino, 0, 4096)
	require.NoError(t, err)
	require.Equal(t, extraPayload, gotExtra)
}
