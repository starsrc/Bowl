package storage

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
)

func TestStep8_GetDisk_ExposesUsedInodesAndMaxInodes(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, nil)

	const maxBytes = uint64(16 << 20)
	created := env.createDisk(t, "inode-api-disk", maxBytes)
	require.Equal(t, uint64(1), created.GetUsedInodes())
	require.Equal(t, disk.DeriveMaxInodes(maxBytes), created.GetMaxInodes())

	mount := env.mountBranchRW(t, created.GetDiskId(), defaultBranch(), false)
	rwCtx := disk.WithWriterEpoch(ctx, mount.GetEpoch())
	diskUUID := uuid.MustParse(created.GetDiskId())

	require.NoError(t, env.node.WithDisk(ctx, diskUUID, func(ds *disk.DiskStore) error {
		_, cErr := ds.Create(rwCtx, defaultBranch(), disk.RootIno, "a.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, cErr = ds.Mkdir(rwCtx, defaultBranch(), disk.RootIno, "sub", 0o755, 0, 0)
		return cErr
	}))

	got, err := env.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{
		DiskId: created.GetDiskId(),
	}))
	require.NoError(t, err)
	require.Equal(t, uint64(3), got.Msg.GetDisk().GetUsedInodes())
	require.Equal(t, disk.DeriveMaxInodes(maxBytes), got.Msg.GetDisk().GetMaxInodes())
	require.Equal(t, uint64(256+len("a.txt")+256+len("sub")), got.Msg.GetDisk().GetUsedBytes())
}

func TestStep9_MergeBranchRPC_StripPrivBitsAndDryRunAndCleanFF(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, nil)

	created := env.createDisk(t, "merge-strip-api", 16<<20)
	diskID := created.GetDiskId()
	diskUUID := uuid.MustParse(diskID)

	_, err := env.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: defaultBranch(),
		NewBranch:    "feat",
	}))
	require.NoError(t, err)

	var privIno uint64
	require.NoError(t, env.node.WithDisk(ctx, diskUUID, func(ds *disk.DiskStore) error {
		f, cErr := ds.Create(ctx, "feat", disk.RootIno, "suid.bin", 0o4755, 0, 0)
		if cErr != nil {
			return cErr
		}
		privIno = f.Ino
		return ds.SetXattr(ctx, "feat", f.Ino, "security.capability", []byte{0x01}, 0)
	}))

	_, err = env.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "feat",
		Message: "add priv file",
	}))
	require.NoError(t, err)

	dryResp, err := env.client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:        diskID,
		SourceBranch:  "feat",
		TargetBranch:  defaultBranch(),
		DryRun:        true,
		StripPrivBits: true,
	}))
	require.NoError(t, err)
	require.False(t, dryResp.Msg.GetFastForward())
	require.Equal(t, uint64(1), dryResp.Msg.GetStrippedCount())

	mergeResp, err := env.client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:        diskID,
		SourceBranch:  "feat",
		TargetBranch:  defaultBranch(),
		StripPrivBits: true,
	}))
	require.NoError(t, err)
	require.False(t, mergeResp.Msg.GetFastForward())
	require.Equal(t, uint64(1), mergeResp.Msg.GetStrippedCount())

	require.NoError(t, env.node.WithDisk(ctx, diskUUID, func(ds *disk.DiskStore) error {
		attr, gErr := ds.GetAttr(ctx, defaultBranch(), privIno)
		require.NoError(t, gErr)
		require.Equal(t, disk.ModeRegular|0o755, attr.Mode)
		_, xErr := ds.GetXattr(ctx, defaultBranch(), privIno, "security.capability")
		require.ErrorIs(t, xErr, disk.ErrNoData)
		return nil
	}))
}
