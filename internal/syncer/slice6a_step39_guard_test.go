package syncer

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

func TestStep39_Syncer_GivenRootFSDisk_SyncsAcrossTwoNodesAndRejectsKindOrSizeMismatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	clk := newManualClock(start)
	store := NewMemObjectStore(clk.Now)

	n1 := newTestSyncNode(t, "node-1", store, nil, start)
	n2 := newTestSyncNode(t, "node-2", store, nil, start)
	n3 := newTestSyncNode(t, "node-3", store, nil, start)
	n4 := newTestSyncNode(t, "node-4", store, nil, start)

	const virtSize = uint64(16 << 20)
	info, err := n1.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             "rootfs-sync",
		MaxBytes:         8 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: virtSize,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)
	_, err = n1.node.BindSync(ctx, diskID, true)
	require.NoError(t, err)

	crossOff := disk.RootFSShardSize - 2048
	payload := append(bytes.Repeat([]byte{0x5A}, 2048), bytes.Repeat([]byte{0xA5}, 2048)...)
	_, err = n1.node.WriteBlock(ctx, diskID, disk.DefaultBranchName, crossOff, payload)
	require.NoError(t, err)
	_, err = n1.node.Commit(ctx, diskID, disk.DefaultBranchName, "rootfs-c1")
	require.NoError(t, err)

	res1, err := n1.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 2, res1.CommitsPushed)

	m1 := readManifest(t, store, diskID)
	require.Equal(t, uint8(disk.KindRootFS), m1.DiskKind)
	require.Equal(t, virtSize, m1.VirtualSizeBytes)

	_, err = n2.node.CreateEmptySyncDiskWithOptions(ctx, diskID, disk.CreateDiskOptions{
		Name:             "rootfs-sync-peer",
		MaxBytes:         8 << 20,
		Kind:             disk.DiskKind(m1.DiskKind),
		VirtualSizeBytes: m1.VirtualSizeBytes,
	})
	require.NoError(t, err)

	res2, err := n2.syncer.Sync(ctx, diskID, SyncOptions{})
	require.NoError(t, err)
	require.Equal(t, 2, res2.CommitsPulled)

	got := make([]byte, 4096)
	_, err = n2.node.ReadBlock(ctx, diskID, disk.DefaultBranchName, crossOff, got)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	_, err = n3.node.CreateEmptySyncDisk(ctx, diskID, "wrong-kind-ws", 8<<20)
	require.NoError(t, err)
	_, err = n3.syncer.Sync(ctx, diskID, SyncOptions{})
	require.ErrorIs(t, err, ErrDiskMetaMismatch)
	_, err = n3.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.ErrorIs(t, err, ErrDiskMetaMismatch)

	_, err = n4.node.CreateEmptySyncDiskWithOptions(ctx, diskID, disk.CreateDiskOptions{
		Name:             "wrong-size-rootfs",
		MaxBytes:         8 << 20,
		Kind:             disk.KindRootFS,
		VirtualSizeBytes: 32 << 20,
	})
	require.NoError(t, err)
	_, err = n4.syncer.Sync(ctx, diskID, SyncOptions{})
	require.ErrorIs(t, err, ErrDiskMetaMismatch)

	_, err = n1.syncer.RunGlobalGC(ctx, diskID, GlobalGCOptions{})
	require.NoError(t, err)
	mAfterGC := readManifest(t, store, diskID)
	require.Equal(t, uint8(disk.KindRootFS), mAfterGC.DiskKind)
	require.Equal(t, virtSize, mAfterGC.VirtualSizeBytes)
}
