package disk

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestC3Slice3_ReattachBranch_PreservesEpochAndLiveOrphansWithoutSweep(t *testing.T) {
	ctx := context.Background()
	node, err := OpenNode(NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	info, err := node.CreateDisk(ctx, "reattach-disk", 1<<30)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	mnt1, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epoch := mnt1.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	backend := NewBranchBackend(node, diskID, DefaultBranchName)
	fileIno, err := backend.Create(epochCtx, RootIno, "live-orphan.txt", ModeRegular|0o644, 0, 0)
	require.NoError(t, err)
	_, _, err = backend.WriteWithOptions(epochCtx, fileIno.Ino, 0, []byte("still-open"), WriteOptions{})
	require.NoError(t, err)
	require.NoError(t, backend.Unlink(epochCtx, RootIno, "live-orphan.txt", true))

	_, err = node.ReattachBranch(ctx, diskID, DefaultBranchName, false, epoch+1)
	require.ErrorIs(t, err, ErrStaleEpoch)

	mnt2, err := node.ReattachBranch(ctx, diskID, DefaultBranchName, false, epoch)
	require.NoError(t, err)
	require.Equal(t, epoch, mnt2.Mount.WriterEpoch)
	require.NotEqual(t, mnt1.Mount.ID, mnt2.Mount.ID)
	require.Equal(t, RootIno, mnt2.RootInode.Ino)

	_, err = node.RenewMount(ctx, diskID, DefaultBranchName, uuid.MustParse(mnt1.Mount.ID), false, epoch)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = node.RenewMount(ctx, diskID, DefaultBranchName, uuid.MustParse(mnt2.Mount.ID), false, epoch)
	require.NoError(t, err)

	got, err := backend.ReadInto(ctx, fileIno.Ino, 0, 32, make([]byte, 32))
	require.NoError(t, err)
	require.Equal(t, []byte("still-open"), got)

	_, _, err = backend.WriteWithOptions(epochCtx, fileIno.Ino, 10, []byte("-ok"), WriteOptions{})
	require.NoError(t, err)
	got2, err := backend.ReadInto(ctx, fileIno.Ino, 0, 32, make([]byte, 32))
	require.NoError(t, err)
	require.Equal(t, []byte("still-open-ok"), got2)

	forkMeta, err := node.ForkBranch(ctx, diskID, DefaultBranchName, "forked", uuid.Nil)
	require.NoError(t, err)

	forkMnt, err := node.ReattachBranch(ctx, diskID, "forked", false, forkMeta.WriterEpoch)
	require.NoError(t, err)
	require.Equal(t, forkMeta.WriterEpoch, forkMnt.Mount.WriterEpoch)
	require.Equal(t, "forked", forkMnt.Mount.BranchName)
}
