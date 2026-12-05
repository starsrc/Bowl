package disk

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep1_OpenDisk_InitializesSinglePebbleAndSharedPacksWithMainBranch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	disk, err := openTestDisk(testDiskOptions{
		Dir:       dir,
		DiskID:    "disk-alpha",
		MaxBytes:  16 << 20,
		BlockSize: 4096,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	meta := disk.DiskMeta()
	_, err = uuid.Parse(meta.DiskID)
	require.NoError(t, err)

	pebbleInfo, err := os.Stat(filepath.Join(dir, "disks", meta.DiskID, "meta"))
	require.NoError(t, err)
	require.True(t, pebbleInfo.IsDir())

	packsInfo, err := os.Stat(filepath.Join(dir, "disks", meta.DiskID, "packs"))
	require.NoError(t, err)
	require.True(t, packsInfo.IsDir())

	require.Equal(t, DefaultBranchName, meta.DefaultBranch)
	require.Equal(t, uint64(16<<20), meta.MaxBytes)
	require.Equal(t, uint32(4096), meta.BlockSize)

	mainBranch, err := disk.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, DefaultBranchName, mainBranch.Name)
	require.NotEqual(t, uuid.Nil, mainBranch.HeadCommitID)
	require.NotEqual(t, uuid.Nil, mainBranch.WorkDeltaID)
	require.Equal(t, uint64(1), mainBranch.WriterEpoch)

	branches, err := disk.ListBranches()
	require.NoError(t, err)
	require.Len(t, branches, 1)
	require.Equal(t, DefaultBranchName, branches[0].Name)
}

func TestStep1_OpenDisk_ReopenPersistsDiskMetaAndRecoversPackAccounting(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-persist",
		MaxBytes:    64 << 10,
		BlockSize:   4096,
		MaxPackSize: 8192,
	})
	require.NoError(t, err)

	workID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	payload := bytes.Repeat([]byte{0x5a}, 4096)
	vals, err := disk.packs.AppendWork(ctx, workID, [][]byte{payload})
	require.NoError(t, err)
	require.Len(t, vals, 1)

	origDiskID := disk.DiskMeta().DiskID
	require.NoError(t, disk.Close())

	reopened, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		MaxPackSize: 8192,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})

	require.Equal(t, origDiskID, reopened.DiskMeta().DiskID)
	require.Equal(t, uint64(64<<10), reopened.DiskMeta().MaxBytes)
	require.Equal(t, uint64(4096), reopened.PackPhysicalBytes())

	stat, err := reopened.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(64<<10), stat.TotalBytes)
	require.Zero(t, stat.UsedBytes)
	require.Equal(t, uint64(64<<10), stat.AvailBytes)

	got, err := reopened.packs.ReadSlice(vals[0].PackID, vals[0].PackOff, vals[0].Length)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	nextVals, err := reopened.packs.AppendWork(ctx, workID, [][]byte{payload})
	require.NoError(t, err)
	require.Len(t, nextVals, 1)
	require.Positive(t, compareUUID(nextVals[0].PackID, vals[0].PackID))
}

func TestStep3_KeysAndSplitKey_SupportPrefixBloomAndTombstoneEnvelope(t *testing.T) {
	t.Parallel()

	dk := newDiskKeys()
	lid := uuid.MustParse("01936a1b-1234-7000-8000-000000000042")

	entryKey := dk.LayerEntryKey(lid, 7, []byte("hello.txt"))
	entryPrefix := dk.LayerEntryPrefix(lid, 7)
	require.Equal(t, len(entryPrefix), DiskSplitKey(entryKey))
	require.Equal(t, entryPrefix, entryKey[:DiskSplitKey(entryKey)])
	require.Equal(t, len(entryPrefix), DiskSplitKey(entryPrefix))

	xattrKey := dk.LayerXattrKey(lid, 7, []byte("user.tag"))
	xattrPrefix := dk.LayerXattrPrefix(lid, 7)
	require.Equal(t, len(xattrPrefix), DiskSplitKey(xattrKey))
	require.Equal(t, xattrPrefix, xattrKey[:DiskSplitKey(xattrKey)])
	require.Equal(t, len(xattrPrefix), DiskSplitKey(xattrPrefix))

	extentKey := dk.LayerExtentKey(lid, 7, 99)
	extentPrefix := dk.LayerExtentPrefix(lid, 7)
	require.Equal(t, len(extentPrefix), DiskSplitKey(extentKey))
	require.Equal(t, extentPrefix, extentKey[:DiskSplitKey(extentKey)])
	require.Equal(t, len(extentPrefix), DiskSplitKey(extentPrefix))

	inodeKey := dk.LayerInodeKey(lid, 7)
	require.Equal(t, len(inodeKey), DiskSplitKey(inodeKey))

	orphanKey := dk.LayerOrphanKey(lid, 7)
	require.Equal(t, len(orphanKey), DiskSplitKey(orphanKey))

	require.Equal(t, []byte("meta:disk"), dk.MetaDiskKey())
	require.Equal(t, []byte("meta:branch:feat-1"), dk.MetaBranchKey("feat-1"))
	require.Equal(t, []byte("meta:mount:mnt-1"), dk.MetaMountKey("mnt-1"))
	require.NotEmpty(t, dk.MetaCommitKey(lid))

	liveEnv := EncodeLiveEnvelope([]byte("payload"))
	tag, val, err := DecodeEnvelope(liveEnv)
	require.NoError(t, err)
	require.Equal(t, TagLive, tag)
	require.Equal(t, []byte("payload"), val)

	emptyLiveEnv := EncodeLiveEnvelope(nil)
	tag, val, err = DecodeEnvelope(emptyLiveEnv)
	require.NoError(t, err)
	require.Equal(t, TagLive, tag)
	require.Empty(t, val)

	tombstoneEnv := EncodeTombstone()
	tag, val, err = DecodeEnvelope(tombstoneEnv)
	require.NoError(t, err)
	require.Equal(t, TagTombstone, tag)
	require.Empty(t, val)
}

func TestStep4_PackStore_SerializesConcurrentAppendsAndServesConcurrentReads(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-packstore-sync",
		MaxBytes:    1 << 20,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	const workers = 8
	refs := make([]ExtentVal, workers)
	payloads := make([][]byte, workers)
	errs := make([]error, workers)

	workID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	var wg sync.WaitGroup
	for i := range workers {
		idx := i
		payloads[idx] = bytes.Repeat([]byte{byte(idx + 1)}, 4096)
		wg.Go(func() {
			gotVals, appendErr := disk.packs.AppendWork(ctx, workID, [][]byte{payloads[idx]})
			if appendErr != nil {
				errs[idx] = appendErr
				return
			}
			refs[idx] = gotVals[0]
		})
	}
	wg.Wait()

	offsets := make(map[uint32]struct{}, workers)
	for i := range workers {
		require.NoError(t, errs[i])
		require.Equal(t, refs[0].PackID, refs[i].PackID)
		require.NotEqual(t, uuid.Nil, refs[i].PackID)
		require.Equal(t, uint32(4096), refs[i].Length)
		offsets[refs[i].PackOff] = struct{}{}
		got, readErr := disk.packs.ReadSlice(refs[i].PackID, refs[i].PackOff, refs[i].Length)
		require.NoError(t, readErr)
		require.Equal(t, payloads[i], got)
	}
	require.Len(t, offsets, workers)
	require.Equal(t, uint64(workers*4096), disk.PackPhysicalBytes())
}

func TestStep30_MetadataQuota_EnforcesDiskWideLimitAndReclaimsImmediatelyOnUnlink(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := context.Background()

	metaA := entryQuotaBytes("a.bin")
	metaB := entryQuotaBytes("b.bin")
	metaC := entryQuotaBytes("c.bin")
	maxQuota := uint64(8192) + metaA + metaB + metaC

	disk, err := openTestDisk(testDiskOptions{
		Dir:         dir,
		DiskID:      "disk-quota",
		MaxBytes:    maxQuota,
		BlockSize:   4096,
		MaxPackSize: 4096,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, disk.Close())
	})

	blk := bytes.Repeat([]byte{0xab}, 4096)
	f1, err := disk.Create(ctx, DefaultBranchName, RootIno, "a.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f1.Ino, 0, blk)
	require.NoError(t, err)

	f2, err := disk.Create(ctx, DefaultBranchName, RootIno, "b.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f2.Ino, 0, blk)
	require.NoError(t, err)

	f3, err := disk.Create(ctx, DefaultBranchName, RootIno, "c.bin", 0o644, 0, 0)
	require.NoError(t, err)
	_, err = disk.Write(ctx, DefaultBranchName, f3.Ino, 0, blk)
	require.ErrorIs(t, err, ErrNoSpace)

	stat, err := disk.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, maxQuota, stat.TotalBytes)
	require.Equal(t, maxQuota, stat.UsedBytes)
	require.Zero(t, stat.AvailBytes)

	require.NoError(t, disk.Unlink(ctx, DefaultBranchName, RootIno, "a.bin", false))

	statAfter, err := disk.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(4096)+metaB+metaC, statAfter.UsedBytes)
	require.Equal(t, uint64(4096)+metaA, statAfter.AvailBytes)

	_, err = disk.Write(ctx, DefaultBranchName, f3.Ino, 0, blk)
	require.NoError(t, err)
}
