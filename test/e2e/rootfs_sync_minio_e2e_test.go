//go:build e2e

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
	"github.com/starsrc/bowl/test/e2e/testutil"
)

func TestSyncMinIO_Step44_RootFSTwoNodeAttachAndSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	defer cancel()

	minioEnv := newMinIOTestEnv(t)
	binary := buildStorageBinary(t)

	nodeA := startSyncStorageNode(t, binary, minioEnv)
	nodeB := startSyncStorageNode(t, binary, minioEnv)

	const (
		virtSize = uint64(64 << 20)
		maxBytes = uint64(16 << 20)
	)

	createResp, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:             "minio-rootfs-sync",
		MaxBytes:         maxBytes,
		Kind:             storagev1.DiskKind_DISK_KIND_ROOTFS,
		VirtualSizeBytes: virtSize,
	}))
	require.NoError(t, err)
	diskID := createResp.Msg.GetDisk().GetDiskId()
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, createResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, createResp.Msg.GetDisk().GetVirtualSizeBytes())

	_, err = nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)

	c1Resp, err := nodeA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "nodeA-c1",
	}))
	require.NoError(t, err)
	c1ID := c1Resp.Msg.GetCommit().GetCommitId()

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "feat-a",
	}))
	require.NoError(t, err)

	featCommitResp, err := nodeA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "feat-a",
		Message: "nodeA-feat-c1",
	}))
	require.NoError(t, err)
	featCommitID := featCommitResp.Msg.GetCommit().GetCommitId()

	syncAResp, err := nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.GreaterOrEqual(t, syncAResp.Msg.GetCommitsPushed(), uint64(3))

	manifest := minioEnv.readManifest(t, ctx, diskID)
	require.Equal(t, uint8(disk.KindRootFS), manifest.DiskKind)
	require.Equal(t, virtSize, manifest.VirtualSizeBytes)

	attachQuota := maxBytes
	attachResp, err := nodeB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		Name:         aws.String("minio-rootfs-sync-b"),
		MaxBytes:     &attachQuota,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, attachResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, attachResp.Msg.GetDisk().GetVirtualSizeBytes())

	getBResp, err := nodeB.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, storagev1.DiskKind_DISK_KIND_ROOTFS, getBResp.Msg.GetDisk().GetKind())
	require.Equal(t, virtSize, getBResp.Msg.GetDisk().GetVirtualSizeBytes())

	branchesBResp, err := nodeB.client.ListBranches(ctx, connect.NewRequest(&storagev1.ListBranchesRequest{DiskId: diskID}))
	require.NoError(t, err)
	branchHeadsB := make(map[string]string, len(branchesBResp.Msg.GetBranches()))
	for _, b := range branchesBResp.Msg.GetBranches() {
		branchHeadsB[b.GetName()] = b.GetHeadCommitId()
	}
	require.Equal(t, c1ID, branchHeadsB[testutil.DefaultBranch])
	require.Equal(t, featCommitID, branchHeadsB["feat-a"])

	_, err = nodeB.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: "feat-a",
		NewBranch:    "feat-b",
	}))
	require.NoError(t, err)
	featBCommitResp, err := nodeB.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "feat-b",
		Message: "nodeB-feat-c1",
	}))
	require.NoError(t, err)
	featBCommitID := featBCommitResp.Msg.GetCommit().GetCommitId()

	_, err = nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	branchesAResp, err := nodeA.client.ListBranches(ctx, connect.NewRequest(&storagev1.ListBranchesRequest{DiskId: diskID}))
	require.NoError(t, err)
	branchHeadsA := make(map[string]string, len(branchesAResp.Msg.GetBranches()))
	for _, b := range branchesAResp.Msg.GetBranches() {
		branchHeadsA[b.GetName()] = b.GetHeadCommitId()
	}
	require.Equal(t, featBCommitID, branchHeadsA["feat-b"])

	badManifest := manifest
	badManifest.DiskKind = uint8(disk.KindWorkspace)
	badManifest.VirtualSizeBytes = 0
	badBytes, err := json.Marshal(badManifest)
	require.NoError(t, err)
	_, err = minioEnv.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(minioEnv.bucket),
		Key:    aws.String(syncer.ManifestKey(uuid.MustParse(diskID))),
		Body:   bytes.NewReader(badBytes),
	})
	require.NoError(t, err)

	_, mismatchSyncErr := nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.Error(t, mismatchSyncErr)
	require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(mismatchSyncErr))

	invalidRemoteID := uuid.NewString()
	invalidManifest := manifest
	invalidManifest.DiskKind = uint8(disk.KindRootFS)
	invalidManifest.VirtualSizeBytes = 0
	invalidBytes, err := json.Marshal(invalidManifest)
	require.NoError(t, err)
	_, err = minioEnv.s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(minioEnv.bucket),
		Key:    aws.String(syncer.ManifestKey(uuid.MustParse(invalidRemoteID))),
		Body:   bytes.NewReader(invalidBytes),
	})
	require.NoError(t, err)

	_, invalidAttachErr := nodeB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       invalidRemoteID,
		Bound:        true,
		AttachRemote: true,
		Name:         aws.String("invalid-rootfs-remote"),
		MaxBytes:     &attachQuota,
	}))
	require.Error(t, invalidAttachErr)
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(invalidAttachErr))
}
