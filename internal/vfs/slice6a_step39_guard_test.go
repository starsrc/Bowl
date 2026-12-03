package vfs

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func TestStep39_VFSManager_GivenRootFSDisk_RejectsMountWithoutAcquiringLease(t *testing.T) {
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir:       t.TempDir(),
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	ctx := context.Background()
	info, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-vfs-reject",
		MaxBytes:         16 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 64 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	mgr := NewManager(node, nil)
	mgr.factory = func(_ fuse.RawFileSystem, _ string, _ *fuse.MountOptions) (fuseServer, error) {
		t.Fatal("fuse server factory must not be called for RootFS disk")
		return nil, nil
	}

	_, err = mgr.Mount(ctx, MountRequest{
		DiskID:     diskID,
		Branch:     disk.DefaultBranchName,
		MountPoint: t.TempDir(),
		Force:      true,
	})
	require.ErrorIs(t, err, disk.ErrDiskKindMismatch)
	require.ErrorIs(t, err, disk.ErrNotSupported)
	require.Contains(t, err.Error(), "bowl blk attach")

	mounts, err := node.ListMounts(ctx, diskID, disk.DefaultBranchName)
	require.NoError(t, err)
	require.Empty(t, mounts)
}
