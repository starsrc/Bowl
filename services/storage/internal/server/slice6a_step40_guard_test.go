package server

import (
	"bytes"
	"context"
	"math"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
)

func TestStep40_StorageValidator_GivenRootFSCreateDiskAndMountResponse_ValidatesRules(t *testing.T) {
	v, err := NewStorageValidator()
	require.NoError(t, err)

	require.NoError(t, v.Validate(&storagev1.CreateDiskRequest{
		Name:             "rootfs-ok",
		MaxBytes:         16 << 20,
		Kind:             storagev1.DiskKind_DISK_KIND_ROOTFS,
		VirtualSizeBytes: 10 << 30,
	}))

	require.NoError(t, v.Validate(&storagev1.CreateDiskRequest{
		Name:     "ws-ok",
		MaxBytes: 16 << 20,
		Kind:     storagev1.DiskKind_DISK_KIND_WORKSPACE,
	}))

	require.NoError(t, v.Validate(&storagev1.MountBranchResponse{
		Epoch:           2,
		RootInode:       nil,
		MountId:         "22222222-2222-7222-8222-222222222222",
		LeaseTtlSeconds: 30,
	}))

	invalidReqs := []*storagev1.CreateDiskRequest{
		{Name: "rootfs-zero-virt", MaxBytes: 16 << 20, Kind: storagev1.DiskKind_DISK_KIND_ROOTFS, VirtualSizeBytes: 0},
		{Name: "rootfs-too-small", MaxBytes: 16 << 20, Kind: storagev1.DiskKind_DISK_KIND_ROOTFS, VirtualSizeBytes: 2048},
		{Name: "rootfs-unaligned", MaxBytes: 16 << 20, Kind: storagev1.DiskKind_DISK_KIND_ROOTFS, VirtualSizeBytes: 4097},
		{Name: "rootfs-over-max", MaxBytes: 16 << 20, Kind: storagev1.DiskKind_DISK_KIND_ROOTFS, VirtualSizeBytes: uint64(math.MaxInt64) + 1},
		{Name: "ws-nonzero-virt", MaxBytes: 16 << 20, Kind: storagev1.DiskKind_DISK_KIND_WORKSPACE, VirtualSizeBytes: 4096},
		{Name: "unspec-nonzero-virt", MaxBytes: 16 << 20, Kind: storagev1.DiskKind_DISK_KIND_UNSPECIFIED, VirtualSizeBytes: 4096},
		{Name: "bad-kind", MaxBytes: 16 << 20, Kind: storagev1.DiskKind(99), VirtualSizeBytes: 0},
	}
	for _, req := range invalidReqs {
		valErr := v.Validate(req)
		require.Error(t, valErr, "case=%s", req.GetName())
		reason, ok := ErrnoReason(valErr)
		require.True(t, ok)
		require.Equal(t, ReasonInvalidArgument, reason)
	}
}

func TestStep40_ServerControlPlane_GivenRootFSDisk_SupportsCRUDMountMergeRejectsDiffAndAttachRemote(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := syncer.NewMemObjectStore(func() time.Time {
		return time.Date(2026, 12, 3, 14, 0, 0, 0, time.UTC)
	})

	envA := newSyncTestEnv(t, "node-a", store, 4)
	envB := newSyncTestEnv(t, "node-b", store, 4)

	const virtSize = uint64(10 << 30)
	const maxBytes = uint64(16 << 20)
	createResp, err := envA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:             "vm-rootfs",
		MaxBytes:         maxBytes,
		Kind:             storagev1.DiskKind_DISK_KIND_ROOTFS,
		VirtualSizeBytes: virtSize,
	}))
	require.NoError(t, err)
	created := createResp.Msg.GetDisk()
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, created.GetKind())
	require.Equal(t, virtSize, created.GetVirtualSizeBytes())
	require.Equal(t, maxBytes, created.GetMaxBytes())
	diskID := created.GetDiskId()
	uid := uuid.MustParse(diskID)

	getResp, err := envA.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, getResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, getResp.Msg.GetDisk().GetVirtualSizeBytes())

	newMax := uint64(32 << 20)
	updResp, err := envA.client.UpdateDisk(ctx, connect.NewRequest(&storagev1.UpdateDiskRequest{
		DiskId:   diskID,
		MaxBytes: &newMax,
	}))
	require.NoError(t, err)
	require.Equal(t, newMax, updResp.Msg.GetDisk().GetMaxBytes())
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, updResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, updResp.Msg.GetDisk().GetVirtualSizeBytes())

	v, err := NewStorageValidator()
	require.NoError(t, err)

	mntResp, err := envA.client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId:   diskID,
		Branch:   disk.DefaultBranchName,
		ReadOnly: false,
	}))
	require.NoError(t, err)
	require.Nil(t, mntResp.Msg.GetRootInode())
	require.NoError(t, v.Validate(mntResp.Msg))

	_, err = envA.client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mntResp.Msg.GetMountId(),
	}))
	require.NoError(t, err)

	_, err = envA.client.DiffWork(ctx, connect.NewRequest(&storagev1.DiffWorkRequest{
		DiskId: diskID,
		Branch: disk.DefaultBranchName,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "EDISKKIND")

	_, err = envA.client.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: disk.DefaultBranchName,
		Ino:    disk.RootIno,
		Offset: 0,
		Size:   512,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "EDISKKIND")

	_, err = envA.node.WriteBlock(ctx, uid, disk.DefaultBranchName, 0, bytes.Repeat([]byte{0x12}, 4096))
	require.NoError(t, err)
	c1Resp, err := envA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  disk.DefaultBranchName,
		Message: "base",
	}))
	require.NoError(t, err)
	c1ID := c1Resp.Msg.GetCommit().GetCommitId()

	_, err = envA.client.ReadCommitNode(ctx, connect.NewRequest(&storagev1.ReadCommitNodeRequest{
		DiskId:   diskID,
		CommitId: c1ID,
		Ino:      disk.RootIno,
		Offset:   0,
		Size:     512,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "EDISKKIND")

	_, err = envA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: disk.DefaultBranchName,
		NewBranch:    "feat",
	}))
	require.NoError(t, err)

	_, err = envA.node.WriteBlock(ctx, uid, disk.DefaultBranchName, 4096, bytes.Repeat([]byte{0x34}, 4096))
	require.NoError(t, err)
	_, err = envA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  disk.DefaultBranchName,
		Message: "main-div",
	}))
	require.NoError(t, err)

	_, err = envA.node.WriteBlock(ctx, uid, "feat", 0, bytes.Repeat([]byte{0x56}, 4096))
	require.NoError(t, err)
	_, err = envA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "feat",
		Message: "feat-div",
	}))
	require.NoError(t, err)

	_, err = envA.client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:       diskID,
		SourceBranch: "feat",
		TargetBranch: disk.DefaultBranchName,
		Strategy:     storagev1.MergeStrategy_MERGE_STRATEGY_FAIL,
	}))
	requireConnectErr(t, err, connect.CodeFailedPrecondition, "EDISKKIND")

	_, err = envA.client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:       diskID,
		SourceBranch: "feat",
		TargetBranch: disk.DefaultBranchName,
		Strategy:     storagev1.MergeStrategy_MERGE_STRATEGY_THEIRS,
	}))
	require.NoError(t, err)

	_, err = envA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)
	_, err = envA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	attachMax := uint64(32 << 20)
	attachResp, err := envB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		MaxBytes:     &attachMax,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, attachResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, attachResp.Msg.GetDisk().GetVirtualSizeBytes())

	buf := make([]byte, 4096)
	_, err = envB.node.ReadBlock(ctx, uid, disk.DefaultBranchName, 0, buf)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x56}, 4096), buf)

	buf2 := make([]byte, 4096)
	_, err = envB.node.ReadBlock(ctx, uid, disk.DefaultBranchName, 4096, buf2)
	require.NoError(t, err)
	require.Equal(t, make([]byte, 4096), buf2)
}
