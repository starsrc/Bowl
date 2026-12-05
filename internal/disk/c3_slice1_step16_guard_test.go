package disk

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestC3Step16_ResetBranchOnline_FailClosedOnPinnedInodeConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		BlockSize:     4096,
		MaxPackSize:   8192,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	info, err := node.CreateDisk(ctx, "c3-step16-conflict", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var (
		untouched Inode
		toModify  Inode
		toXattr   Inode
		dirA      Inode
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var opErr error
		untouched, opErr = ds.Create(ctx, DefaultBranchName, RootIno, "untouched.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(ctx, DefaultBranchName, untouched.Ino, 0, []byte("base-untouched")); opErr != nil {
			return opErr
		}
		toModify, opErr = ds.Create(ctx, DefaultBranchName, RootIno, "to_modify.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(ctx, DefaultBranchName, toModify.Ino, 0, []byte("v1-data")); opErr != nil {
			return opErr
		}
		toXattr, opErr = ds.Create(ctx, DefaultBranchName, RootIno, "to_xattr.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		dirA, opErr = ds.Mkdir(ctx, DefaultBranchName, RootIno, "dirA", 0o755, 0, 0)
		return opErr
	}))
	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "c1-base")
	require.NoError(t, err)

	_, err = node.ForkBranch(ctx, diskID, "", "alt", c1.ID)
	require.NoError(t, err)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, wErr := ds.Write(ctx, "alt", untouched.Ino, 0, []byte("alt-modified"))
		return wErr
	}))
	cAlt, err := node.Commit(ctx, diskID, "alt", "cAlt")
	require.NoError(t, err)

	mntRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	var (
		c2Only   Inode
		workOnly Inode
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		if _, wErr := ds.Write(epochCtx, DefaultBranchName, toModify.Ino, 0, []byte("v2-data")); wErr != nil {
			return wErr
		}
		var cErr error
		c2Only, cErr = ds.Create(epochCtx, DefaultBranchName, RootIno, "c2_only.txt", 0o644, 0, 0)
		return cErr
	}))
	c2, err := node.SealOnlineCommit(epochCtx, diskID, DefaultBranchName, SealOnlineCommitOptions{Message: "c2-online"})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, c2.StorageLayerID)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		if xErr := ds.SetXattr(epochCtx, DefaultBranchName, toXattr.Ino, "user.k", []byte("val"), 0); xErr != nil {
			return xErr
		}
		var cErr error
		workOnly, cErr = ds.Create(epochCtx, DefaultBranchName, dirA.Ino, "work_only.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(epochCtx, DefaultBranchName, workOnly.Ino, 0, []byte("work-bytes"))
		return wErr
	}))

	var (
		bmBefore         BranchMeta
		usedBytesBefore  uint64
		usedInodesBefore uint64
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var gErr error
		bmBefore, gErr = ds.GetBranch(DefaultBranchName)
		usedBytesBefore = ds.UsedBytes()
		usedInodesBefore = ds.UsedInodes()
		return gErr
	}))

	assertZeroMutation := func(t *testing.T) {
		t.Helper()
		require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
			bmNow, gErr := ds.GetBranch(DefaultBranchName)
			require.NoError(t, gErr)
			require.Equal(t, bmBefore.HeadCommitID, bmNow.HeadCommitID)
			require.Equal(t, bmBefore.WorkDeltaID, bmNow.WorkDeltaID)
			require.Equal(t, bmBefore.WriterEpoch, bmNow.WriterEpoch)
			require.Equal(t, bmBefore.WorkOwnedBytes, bmNow.WorkOwnedBytes)
			require.Equal(t, usedBytesBefore, ds.UsedBytes())
			require.Equal(t, usedInodesBefore, ds.UsedInodes())
			gotWork, rErr := ds.Read(ctx, DefaultBranchName, workOnly.Ino, 0, 32)
			require.NoError(t, rErr)
			require.Equal(t, []byte("work-bytes"), gotWork)
			return nil
		}))
	}

	_, err = node.ResetBranchOnline(WithWriterEpoch(ctx, epoch+1), diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{})
	require.ErrorIs(t, err, ErrStaleEpoch)
	assertZeroMutation(t)

	_, err = node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{workOnly.Ino, toXattr.Ino, workOnly.Ino, untouched.Ino},
	})
	require.ErrorIs(t, err, ErrPinnedInodeConflict)
	var conflictErr *PinnedInodeConflictError
	require.ErrorAs(t, err, &conflictErr)
	wantAB := []uint64{toXattr.Ino, workOnly.Ino}
	slices.Sort(wantAB)
	require.Equal(t, wantAB, conflictErr.ConflictingInos)
	assertZeroMutation(t)

	_, err = node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{dirA.Ino},
	})
	require.ErrorIs(t, err, ErrPinnedInodeConflict)
	conflictErr = nil
	require.ErrorAs(t, err, &conflictErr)
	require.Equal(t, []uint64{dirA.Ino}, conflictErr.ConflictingInos)
	assertZeroMutation(t)

	_, err = node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{toModify.Ino, c2Only.Ino, untouched.Ino},
	})
	require.ErrorIs(t, err, ErrPinnedInodeConflict)
	conflictErr = nil
	require.ErrorAs(t, err, &conflictErr)
	wantC2 := []uint64{toModify.Ino, c2Only.Ino}
	slices.Sort(wantC2)
	require.Equal(t, wantC2, conflictErr.ConflictingInos)
	assertZeroMutation(t)

	_, err = node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, cAlt.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{untouched.Ino},
	})
	require.ErrorIs(t, err, ErrPinnedInodeConflict)
	conflictErr = nil
	require.ErrorAs(t, err, &conflictErr)
	require.Equal(t, []uint64{untouched.Ino}, conflictErr.ConflictingInos)
	assertZeroMutation(t)
}

func TestC3Step16_ResetBranchOnline_DisjointRewindPreservesEpochAndReleasesQuota(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   8192,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "c3-step16-rewind", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var (
		pinnedBase Inode
		otherFile  Inode
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var opErr error
		pinnedBase, opErr = ds.Create(ctx, DefaultBranchName, RootIno, "pinned_base.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(ctx, DefaultBranchName, pinnedBase.Ino, 0, []byte("immutable-base")); opErr != nil {
			return opErr
		}
		otherFile, opErr = ds.Create(ctx, DefaultBranchName, RootIno, "other.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		_, opErr = ds.Write(ctx, DefaultBranchName, otherFile.Ino, 0, []byte("other-v1"))
		return opErr
	}))
	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "c1")
	require.NoError(t, err)

	mntRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, wErr := ds.Write(epochCtx, DefaultBranchName, otherFile.Ino, 0, []byte("other-v2"))
		return wErr
	}))
	_, err = node.SealOnlineCommit(epochCtx, diskID, DefaultBranchName, SealOnlineCommitOptions{Message: "c2-online"})
	require.NoError(t, err)

	var (
		usedBytesAfterC2  uint64
		usedInodesAfterC2 uint64
		oldWorkDeltaID    uuid.UUID
		workNewIno        uint64
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		usedBytesAfterC2 = ds.UsedBytes()
		usedInodesAfterC2 = ds.UsedInodes()
		bm, gErr := ds.GetBranch(DefaultBranchName)
		if gErr != nil {
			return gErr
		}
		oldWorkDeltaID = bm.WorkDeltaID

		fNew, cErr := ds.Create(epochCtx, DefaultBranchName, RootIno, "work_new.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		workNewIno = fNew.Ino
		if _, wErr := ds.Write(epochCtx, DefaultBranchName, fNew.Ino, 0, bytes.Repeat([]byte("W"), 4096)); wErr != nil {
			return wErr
		}
		tmpOrphan, cErr := ds.CreateTmpfile(epochCtx, DefaultBranchName, RootIno, 0o600, 0, 0, false)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(epochCtx, DefaultBranchName, tmpOrphan.Ino, 0, []byte("orphan-bytes"))
		return wErr
	}))

	_, err = node.ResetBranch(epochCtx, diskID, DefaultBranchName, c1.ID)
	require.ErrorIs(t, err, ErrDiskMounted)

	bmAfter, err := node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{pinnedBase.Ino},
	})
	require.NoError(t, err)
	require.Equal(t, c1.ID, bmAfter.HeadCommitID)
	require.Equal(t, epoch, bmAfter.WriterEpoch)
	require.NotEqual(t, oldWorkDeltaID, bmAfter.WorkDeltaID)
	require.Equal(t, uint64(0), bmAfter.WorkOwnedBytes)

	var (
		usedBytesAfterReset  uint64
		usedInodesAfterReset uint64
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.Equal(t, usedBytesAfterC2, ds.UsedBytes())
		require.Equal(t, usedInodesAfterC2, ds.UsedInodes())
		usedBytesAfterReset = ds.UsedBytes()
		usedInodesAfterReset = ds.UsedInodes()

		gotPinned, rErr := ds.Read(ctx, DefaultBranchName, pinnedBase.Ino, 0, 32)
		require.NoError(t, rErr)
		require.Equal(t, []byte("immutable-base"), gotPinned)

		gotOther, rErr := ds.Read(ctx, DefaultBranchName, otherFile.Ino, 0, 32)
		require.NoError(t, rErr)
		require.Equal(t, []byte("other-v1"), gotOther)

		_, gErr := ds.GetAttr(ctx, DefaultBranchName, workNewIno)
		require.ErrorIs(t, gErr, ErrNotFound)

		fPost, cErr := ds.Create(epochCtx, DefaultBranchName, RootIno, "post_rewind.txt", 0o644, 0, 0)
		require.NoError(t, cErr)
		_, wErr := ds.Write(epochCtx, DefaultBranchName, fPost.Ino, 0, []byte("alive-after-rewind"))
		require.NoError(t, wErr)

		stats, gcErr := ds.runExclusiveGC(ctx, DefaultGCSparsePackLiveRatio, gcModeWorkOnly)
		require.NoError(t, gcErr)
		require.GreaterOrEqual(t, stats.PacksDeleted, 1)

		usedBytesAfterReset = ds.UsedBytes()
		usedInodesAfterReset = ds.UsedInodes()
		return nil
	}))
	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   8192,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(context.Background()))
	})

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.Equal(t, usedBytesAfterReset, ds.UsedBytes())
		require.Equal(t, usedInodesAfterReset, ds.UsedInodes())
		return nil
	}))
}

func TestC3Step16_ResetBranchOnline_RootFS_ConflictAndRewind(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		BlockSize:     4096,
		MaxPackSize:   8192,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "c3-step16-rootfs",
		MaxBytes:         16 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 16 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	shard1Data := bytes.Repeat([]byte{0x11}, 4096)
	shard2Base := bytes.Repeat([]byte{0x22}, 4096)
	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, 0, shard1Data)
	require.NoError(t, err)
	_, err = node.WriteBlock(ctx, diskID, DefaultBranchName, RootFSShardSize, shard2Base)
	require.NoError(t, err)
	c1, err := node.Commit(ctx, diskID, DefaultBranchName, "rootfs-c1")
	require.NoError(t, err)

	mntRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	shard2Work := bytes.Repeat([]byte{0x99}, 4096)
	_, err = node.WriteBlock(epochCtx, diskID, DefaultBranchName, RootFSShardSize, shard2Work)
	require.NoError(t, err)

	_, err = node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{rootFSShardObjID(RootFSShardSize)},
	})
	require.ErrorIs(t, err, ErrPinnedInodeConflict)
	var conflictErr *PinnedInodeConflictError
	require.ErrorAs(t, err, &conflictErr)
	require.Equal(t, []uint64{rootFSShardObjID(RootFSShardSize)}, conflictErr.ConflictingInos)

	gotBefore := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID, DefaultBranchName, RootFSShardSize, gotBefore)
	require.NoError(t, err)
	require.Equal(t, shard2Work, gotBefore)

	bmAfter, err := node.ResetBranchOnline(epochCtx, diskID, DefaultBranchName, c1.ID, ResetBranchOnlineOptions{
		PinnedOpenInos: []uint64{rootFSShardObjID(0)},
	})
	require.NoError(t, err)
	require.Equal(t, c1.ID, bmAfter.HeadCommitID)
	require.Equal(t, epoch, bmAfter.WriterEpoch)
	require.Equal(t, uint64(0), bmAfter.WorkOwnedBytes)

	gotAfter := make([]byte, 4096)
	_, err = node.ReadBlock(ctx, diskID, DefaultBranchName, RootFSShardSize, gotAfter)
	require.NoError(t, err)
	require.Equal(t, shard2Base, gotAfter)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.Equal(t, uint64(8192), ds.UsedBytes())
		return nil
	}))

	_, err = node.WriteBlock(epochCtx, diskID, DefaultBranchName, 4096, bytes.Repeat([]byte{0x33}, 4096))
	require.NoError(t, err)
}
