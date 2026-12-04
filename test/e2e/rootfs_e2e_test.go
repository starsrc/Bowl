//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/starsrc/pkg/serverx"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/test/e2e/testutil"
)

func TestE2E_Step44_RootFSControlPlaneAndOpaqueMerge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := testutil.NewStorageClient()

	const (
		virtSize = uint64(64 << 20)
		maxBytes = uint64(16 << 20)
	)
	diskName := fmt.Sprintf("e2e-step44-rootfs-%d", time.Now().UnixNano())
	createResp, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:             diskName,
		MaxBytes:         maxBytes,
		Kind:             storagev1.DiskKind_DISK_KIND_ROOTFS,
		VirtualSizeBytes: virtSize,
	}))
	require.NoError(t, err)
	created := createResp.Msg.GetDisk()
	require.NotNil(t, created)
	diskID := created.GetDiskId()
	registerDiskCleanup(t, client, diskID)

	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, created.GetKind())
	require.Equal(t, virtSize, created.GetVirtualSizeBytes())
	require.Equal(t, maxBytes, created.GetMaxBytes())

	getResp, err := client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, getResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, getResp.Msg.GetDisk().GetVirtualSizeBytes())

	listResp, err := client.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 100}))
	require.NoError(t, err)
	foundInList := false
	for _, d := range listResp.Msg.GetDisks() {
		if d.GetDiskId() == diskID {
			foundInList = true
			require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, d.GetKind())
			require.Equal(t, virtSize, d.GetVirtualSizeBytes())
		}
	}
	require.True(t, foundInList, "created rootfs disk %s must appear in ListDisks", diskID)

	mntResp, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		ReadOnly: false,
	}))
	require.NoError(t, err)
	require.Nil(t, mntResp.Msg.GetRootInode())
	mountID := mntResp.Msg.GetMountId()
	epoch := mntResp.Msg.GetEpoch()
	require.NotEmpty(t, mountID)
	require.Positive(t, epoch)

	renewResp, err := client.RenewMount(ctx, connect.NewRequest(&storagev1.RenewMountRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		MountId:  mountID,
		ReadOnly: false,
		Epoch:    epoch,
	}))
	require.NoError(t, err)
	require.Positive(t, renewResp.Msg.GetLeaseTtlSeconds())

	_, err = client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mountID,
	}))
	require.NoError(t, err)

	baseCommitResp, err := client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "rootfs-base",
	}))
	require.NoError(t, err)
	baseCommitID := baseCommitResp.Msg.GetCommit().GetCommitId()
	require.NotEmpty(t, baseCommitID)

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "ff-feat",
	}))
	require.NoError(t, err)

	ffCommitResp, err := client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "ff-feat",
		Message: "rootfs-ff-advance",
	}))
	require.NoError(t, err)
	ffCommitID := ffCommitResp.Msg.GetCommit().GetCommitId()

	ffMergeResp, err := client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:       diskID,
		SourceBranch: "ff-feat",
		TargetBranch: testutil.DefaultBranch,
		Strategy:     storagev1.MergeStrategy_MERGE_STRATEGY_UNSPECIFIED,
	}))
	require.NoError(t, err)
	require.True(t, ffMergeResp.Msg.GetFastForward())
	require.Equal(t, ffCommitID, ffMergeResp.Msg.GetCommitId())

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "div-ours",
	}))
	require.NoError(t, err)

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "div-theirs",
	}))
	require.NoError(t, err)

	_, err = client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "main-diverge",
	}))
	require.NoError(t, err)

	_, err = client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "div-ours",
		Message: "ours-diverge",
	}))
	require.NoError(t, err)

	_, err = client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "div-theirs",
		Message: "theirs-diverge",
	}))
	require.NoError(t, err)

	_, failMergeErr := client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:       diskID,
		SourceBranch: "div-ours",
		TargetBranch: testutil.DefaultBranch,
		Strategy:     storagev1.MergeStrategy_MERGE_STRATEGY_FAIL,
	}))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(failMergeErr))
	require.Equal(t, "EDISKKIND", serverx.ExtractErrorInfo(failMergeErr).GetReason())

	oursMergeResp, err := client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:       diskID,
		SourceBranch: "div-ours",
		TargetBranch: testutil.DefaultBranch,
		Strategy:     storagev1.MergeStrategy_MERGE_STRATEGY_OURS,
	}))
	require.NoError(t, err)
	require.False(t, oursMergeResp.Msg.GetFastForward())
	require.NotEmpty(t, oursMergeResp.Msg.GetCommitId())

	theirsMergeResp, err := client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:       diskID,
		SourceBranch: "div-theirs",
		TargetBranch: testutil.DefaultBranch,
		Strategy:     storagev1.MergeStrategy_MERGE_STRATEGY_THEIRS,
	}))
	require.NoError(t, err)
	require.False(t, theirsMergeResp.Msg.GetFastForward())
	require.NotEmpty(t, theirsMergeResp.Msg.GetCommitId())

	_, diffBranchesErr := client.DiffBranches(ctx, connect.NewRequest(&storagev1.DiffBranchesRequest{
		DiskId:       diskID,
		SourceBranch: "div-theirs",
		TargetBranch: testutil.DefaultBranch,
	}))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(diffBranchesErr))
	require.Equal(t, "EDISKKIND", serverx.ExtractErrorInfo(diffBranchesErr).GetReason())

	_, diffCommitsErr := client.DiffCommits(ctx, connect.NewRequest(&storagev1.DiffCommitsRequest{
		DiskId:         diskID,
		BaseCommitId:   baseCommitID,
		SourceCommitId: ffCommitID,
	}))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(diffCommitsErr))
	require.Equal(t, "EDISKKIND", serverx.ExtractErrorInfo(diffCommitsErr).GetReason())

	_, diffWorkErr := client.DiffWork(ctx, connect.NewRequest(&storagev1.DiffWorkRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	}))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(diffWorkErr))
	require.Equal(t, "EDISKKIND", serverx.ExtractErrorInfo(diffWorkErr).GetReason())

	_, readCommitNodeErr := client.ReadCommitNode(ctx, connect.NewRequest(&storagev1.ReadCommitNodeRequest{
		DiskId:   diskID,
		CommitId: baseCommitID,
		Ino:      disk.RootIno,
		Offset:   0,
		Size:     512,
	}))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(readCommitNodeErr))
	require.Equal(t, "EDISKKIND", serverx.ExtractErrorInfo(readCommitNodeErr).GetReason())

	_, readBranchNodeErr := client.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Ino:    disk.RootIno,
		Offset: 0,
		Size:   512,
	}))
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(readBranchNodeErr))
	require.Equal(t, "EDISKKIND", serverx.ExtractErrorInfo(readBranchNodeErr).GetReason())
}
