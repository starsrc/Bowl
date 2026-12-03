package disk

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestStep39_RootFSMountLifecycle_GivenRootFSDisk_AllowsLeaseOpsAndCommitWithROMount(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		BlockSize:     4096,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close(ctx)) }()

	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "rootfs-mount",
		MaxBytes:         16 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	rwRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	require.Equal(t, uint64(0), rwRes.RootInode.Ino)
	require.Equal(t, uint64(2), rwRes.Mount.WriterEpoch)
	rwID := uuid.MustParse(rwRes.Mount.ID)

	_, err = node.RenewMount(ctx, diskID, DefaultBranchName, rwID, false, rwRes.Mount.WriterEpoch)
	require.NoError(t, err)

	mounts, err := node.ListMounts(ctx, diskID, DefaultBranchName)
	require.NoError(t, err)
	require.Len(t, mounts, 1)

	_, err = node.Commit(ctx, diskID, DefaultBranchName, "blocked-by-rw")
	require.ErrorIs(t, err, ErrDiskMounted)

	evicted, err := node.EvictMounts(ctx, diskID, DefaultBranchName, rwID)
	require.NoError(t, err)
	require.Equal(t, uint32(1), evicted.EvictedCount)

	roRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, true, false)
	require.NoError(t, err)
	require.Equal(t, uint64(0), roRes.RootInode.Ino)
	roID := uuid.MustParse(roRes.Mount.ID)

	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, 0, bytes.Repeat([]byte{0x33}, 4096))
	require.NoError(t, err)

	cmt, err := node.Commit(ctx, diskID, DefaultBranchName, "allowed-with-ro")
	require.NoError(t, err)
	require.Equal(t, uint64(4096), cmt.OwnedBytes)

	require.NoError(t, node.UnmountBranch(ctx, diskID, roID))
	mounts, err = node.ListMounts(ctx, diskID, DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}

func TestStep39_OpaqueKindBoundaries_GivenCrossKindCalls_RejectsWithKindMismatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:   t.TempDir(),
		BlockSize: 4096,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close(ctx)) }()

	wsInfo, err := node.CreateDisk(ctx, "ws", 16<<20)
	require.NoError(t, err)
	wsID := uuid.MustParse(wsInfo.DiskID)

	rootfsInfo, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "rootfs",
		MaxBytes:         16 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 16 << 20,
	})
	require.NoError(t, err)
	rootfsID := uuid.MustParse(rootfsInfo.DiskID)

	require.NoError(t, node.WithDisk(ctx, wsID, func(ds *DiskStore) error {
		_, rErr := ds.ReadBlock(ctx, DefaultBranchName, 0, make([]byte, 512))
		require.ErrorIs(t, rErr, ErrDiskKindMismatch)
		require.ErrorIs(t, rErr, ErrNotSupported)
		_, wErr := ds.WriteBlock(ctx, DefaultBranchName, 0, make([]byte, 512))
		require.ErrorIs(t, wErr, ErrDiskKindMismatch)
		require.ErrorIs(t, ds.DiscardBlock(ctx, DefaultBranchName, 0, 512), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.WriteZeroesBlock(ctx, DefaultBranchName, 0, 512), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.FlushBlock(ctx, DefaultBranchName), ErrDiskKindMismatch)
		return nil
	}))

	require.NoError(t, node.WithDisk(ctx, rootfsID, func(ds *DiskStore) error {
		bm, bErr := ds.GetBranch(DefaultBranchName)
		require.NoError(t, bErr)

		_, opErr := ds.Create(ctx, DefaultBranchName, RootIno, "a", 0o644, 0, 0)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		require.ErrorIs(t, opErr, ErrNotSupported)
		_, opErr = ds.Mkdir(ctx, DefaultBranchName, RootIno, "d", 0o755, 0, 0)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.Symlink(ctx, DefaultBranchName, RootIno, "l", "/t", 0, 0)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.Link(ctx, DefaultBranchName, RootIno, RootIno, "h")
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		require.ErrorIs(t, ds.Unlink(ctx, DefaultBranchName, RootIno, "a", false), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.Rmdir(ctx, DefaultBranchName, RootIno, "d"), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.Rename(ctx, DefaultBranchName, RenameReq{OldParentIno: RootIno, OldName: "a", NewParentIno: RootIno, NewName: "b"}), ErrDiskKindMismatch)
		mode := uint32(0o644)
		_, opErr = ds.SetAttr(ctx, DefaultBranchName, RootIno, SetAttrReq{Mode: &mode})
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		require.ErrorIs(t, ds.SetXattr(ctx, DefaultBranchName, RootIno, "user.k", []byte("v"), 0), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.RemoveXattr(ctx, DefaultBranchName, RootIno, "user.k"), ErrDiskKindMismatch)
		_, opErr = ds.Write(ctx, DefaultBranchName, RootIno, 0, []byte("x"))
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.Mknod(ctx, DefaultBranchName, RootIno, "n", ModeRegular|0o644, 0, 0, 0)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		require.ErrorIs(t, ds.Fsync(ctx, DefaultBranchName, RootIno), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.FsyncDir(ctx, DefaultBranchName, RootIno), ErrDiskKindMismatch)
		require.ErrorIs(t, ds.Fallocate(ctx, DefaultBranchName, RootIno, 0, 4096, 0), ErrDiskKindMismatch)
		_, opErr = ds.CreateTmpfile(ctx, DefaultBranchName, RootIno, 0o644, 0, 0, false)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		require.ErrorIs(t, ds.PurgeOrphanInode(ctx, DefaultBranchName, 2), ErrDiskKindMismatch)
		_, opErr = ds.GetAttr(ctx, DefaultBranchName, RootIno)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, _, opErr = ds.Lookup(ctx, DefaultBranchName, RootIno, "a")
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadDir(ctx, DefaultBranchName, RootIno)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.Readlink(ctx, DefaultBranchName, RootIno)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadDirPage(ctx, DefaultBranchName, RootIno, 0, 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadDirPlus(ctx, DefaultBranchName, RootIno, 0, 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadDirPlusAfter(ctx, DefaultBranchName, RootIno, "", 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.GetXattr(ctx, DefaultBranchName, RootIno, "user.k")
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ListXattr(ctx, DefaultBranchName, RootIno)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.Read(ctx, DefaultBranchName, RootIno, 0, 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.StatFS(ctx)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.StatFSBranch(ctx, DefaultBranchName)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.GetAttrAtCommit(ctx, bm.HeadCommitID, RootIno)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, _, opErr = ds.LookupAtCommit(ctx, bm.HeadCommitID, RootIno, "a")
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadDirAtCommit(ctx, bm.HeadCommitID, RootIno)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadAtCommit(ctx, bm.HeadCommitID, RootIno, 0, 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadCommitNode(ctx, bm.HeadCommitID, RootIno, 0, 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.ReadBranchNode(ctx, DefaultBranchName, RootIno, 0, 10)
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.Diff(ctx, DiffOptions{SourceBranch: DefaultBranchName, TargetBranch: DefaultBranchName})
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.DiffCommits(ctx, DiffCommitsOptions{BaseCommitID: bm.HeadCommitID, SourceCommitID: bm.HeadCommitID})
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		_, opErr = ds.DiffWork(ctx, DefaultBranchName, DiffWorkOptions{})
		require.ErrorIs(t, opErr, ErrDiskKindMismatch)
		return nil
	}))
}

func TestStep39_RootFSMerge_GivenDivergedBranches_MasksTargetOnlyRangesOnTheirsWithoutPackCopy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:   t.TempDir(),
		BlockSize: 4096,
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, node.Close(ctx)) }()

	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "rootfs-merge",
		MaxBytes:         64 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 32 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	shard0 := uint64(0)
	shard1 := RootFSShardSize
	shard2 := 2 * RootFSShardSize

	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, shard0, bytes.Repeat([]byte{0xAA}, 4096))
	require.NoError(t, err)
	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, shard2, bytes.Repeat([]byte{0xBB}, 4096))
	require.NoError(t, err)
	_, err = node.Commit(ctx, diskID, DefaultBranchName, "base")
	require.NoError(t, err)

	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "ff-branch", uuid.Nil)
	require.NoError(t, err)
	_, err = node.WriteBlock(ctx, diskID, "ff-branch", shard0+4096, bytes.Repeat([]byte{0x44}, 4096))
	require.NoError(t, err)
	_, err = node.Commit(ctx, diskID, "ff-branch", "ff-c1")
	require.NoError(t, err)

	ffRes, err := node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "ff-branch",
		TargetBranch: DefaultBranchName,
	})
	require.NoError(t, err)
	require.True(t, ffRes.FastForward)

	upRes, err := node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "ff-branch",
		TargetBranch: DefaultBranchName,
	})
	require.NoError(t, err)
	require.True(t, upRes.UpToDate)

	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "src", uuid.Nil)
	require.NoError(t, err)
	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "tgt-ours", uuid.Nil)
	require.NoError(t, err)
	_, err = node.ForkBranch(ctx, diskID, DefaultBranchName, "tgt-theirs", uuid.Nil)
	require.NoError(t, err)

	_, err = node.WriteBlock(ctx, diskID, "src", shard0, bytes.Repeat([]byte{0x11}, 4096))
	require.NoError(t, err)
	_, err = node.WriteBlock(ctx, diskID, "src", shard1, bytes.Repeat([]byte{0x22}, 4096))
	require.NoError(t, err)
	require.NoError(t, node.DiscardBlock(ctx, diskID, "src", shard2, 4096))
	_, err = node.Commit(ctx, diskID, "src", "src-diverge")
	require.NoError(t, err)

	for _, tgt := range []string{"tgt-ours", "tgt-theirs"} {
		_, err = node.WriteBlock(ctx, diskID, tgt, shard0, bytes.Repeat([]byte{0xEE}, 2048))
		require.NoError(t, err)
		_, err = node.WriteBlock(ctx, diskID, tgt, shard0+8192, bytes.Repeat([]byte{0xCC}, 4096))
		require.NoError(t, err)
		_, err = node.WriteBlock(ctx, diskID, tgt, shard1+4096, bytes.Repeat([]byte{0xDD}, 4096))
		require.NoError(t, err)
		_, err = node.Commit(ctx, diskID, tgt, tgt+"-diverge")
		require.NoError(t, err)
	}

	_, err = node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "src",
		TargetBranch: "tgt-theirs",
		Strategy:     MergeStrategyUnspecified,
	})
	require.ErrorIs(t, err, ErrDiskKindMismatch)

	_, err = node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "src",
		TargetBranch: "tgt-theirs",
		Strategy:     MergeStrategyFail,
	})
	require.ErrorIs(t, err, ErrDiskKindMismatch)

	_, err = node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch:   "src",
		TargetBranch:   "tgt-theirs",
		Strategy:       MergeStrategyTheirs,
		PathStrategies: map[string]MergeStrategy{"/etc/hosts": MergeStrategyOurs},
	})
	require.ErrorIs(t, err, ErrDiskKindMismatch)

	oursRes, err := node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "src",
		TargetBranch: "tgt-ours",
		Strategy:     MergeStrategyOurs,
	})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, oursRes.CommitID)
	oursRead := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID, "tgt-ours", shard0+8192, oursRead)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0xCC}, 4096), oursRead)

	var packsBefore int
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, commitPacks := ds.Packs().ListPacksByTier()
		packsBefore = len(commitPacks)
		return nil
	}))

	theirsRes, err := node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "src",
		TargetBranch: "tgt-theirs",
		Strategy:     MergeStrategyTheirs,
	})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, theirsRes.CommitID)

	var packsAfter int
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, commitPacks := ds.Packs().ListPacksByTier()
		packsAfter = len(commitPacks)
		return nil
	}))
	require.Equal(t, packsBefore, packsAfter, "MergeStrategyTheirs on RootFS must reference existing commit packs with zero pack copy")

	buf := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID, "tgt-theirs", shard0, buf)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x11}, 4096), buf)

	_, err = node.ReadBlock(ctx, diskID, "tgt-theirs", shard0+4096, buf)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x44}, 4096), buf)

	_, err = node.ReadBlock(ctx, diskID, "tgt-theirs", shard0+8192, buf)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 4096), buf, "target-only range in shard 0 must be masked to zeroes after theirs merge")

	_, err = node.ReadBlock(ctx, diskID, "tgt-theirs", shard1, buf)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x22}, 4096), buf)

	_, err = node.ReadBlock(ctx, diskID, "tgt-theirs", shard1+4096, buf)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 4096), buf, "target-only range in shard 1 must be masked to zeroes after theirs merge")

	_, err = node.ReadBlock(ctx, diskID, "tgt-theirs", shard2, buf)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 4096), buf, "source hole over base must remain zeroes after theirs merge")
}
