//go:build e2e

package e2e_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/e2e/testutil"
	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/syncer"
)

const (
	defaultE2EMinioEndpoint  = "http://127.0.0.1:19000"
	defaultE2EMinioAccessKey = "minioadmin"
	defaultE2EMinioSecretKey = "minioadmin"
	defaultE2EMinioRegion    = "us-east-1"
	syncE2ETimeout           = 2 * time.Minute
	syncE2EDiskQuota         = uint64(64 << 20)
)

type minioTestEnv struct {
	endpoint  string
	accessKey string
	secretKey string
	region    string
	bucket    string
	s3Client  *s3.Client
}

type syncNodeProcess struct {
	pubURL   string
	adminURL string
	client   storagev1connect.StorageServiceClient
	logs     *syncBuffer
	stop     func() int
}

func newMinIOTestEnv(t *testing.T) *minioTestEnv {
	t.Helper()
	endpoint := cmp.Or(strings.TrimSpace(os.Getenv("BOWL_E2E_MINIO_ENDPOINT")), defaultE2EMinioEndpoint)
	accessKey := cmp.Or(strings.TrimSpace(os.Getenv("BOWL_E2E_MINIO_ACCESS_KEY")), defaultE2EMinioAccessKey)
	secretKey := cmp.Or(strings.TrimSpace(os.Getenv("BOWL_E2E_MINIO_SECRET_KEY")), defaultE2EMinioSecretKey)
	region := cmp.Or(strings.TrimSpace(os.Getenv("BOWL_E2E_MINIO_REGION")), defaultE2EMinioRegion)

	s3Client := s3.New(s3.Options{
		Region:                     region,
		BaseEndpoint:               aws.String(endpoint),
		Credentials:                credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		UsePathStyle:               true,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})

	bucket := "bowl-e2e-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	_, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(bucket),
	})
	require.NoError(t, err, "creating MinIO test bucket %s at %s failed", bucket, endpoint)

	env := &minioTestEnv{
		endpoint:  endpoint,
		accessKey: accessKey,
		secretKey: secretKey,
		region:    region,
		bucket:    bucket,
		s3Client:  s3Client,
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		paginator := s3.NewListObjectsV2Paginator(s3Client, &s3.ListObjectsV2Input{
			Bucket: aws.String(bucket),
		})
		for paginator.HasMorePages() {
			page, listErr := paginator.NextPage(cleanupCtx)
			if listErr != nil {
				return
			}
			for _, obj := range page.Contents {
				_, _ = s3Client.DeleteObject(cleanupCtx, &s3.DeleteObjectInput{
					Bucket: aws.String(bucket),
					Key:    obj.Key,
				})
			}
		}
		_, _ = s3Client.DeleteBucket(cleanupCtx, &s3.DeleteBucketInput{
			Bucket: aws.String(bucket),
		})
	})

	return env
}

func (m *minioTestEnv) storageS3Env() []string {
	return []string{
		"STORAGE_S3_ENDPOINT=" + m.endpoint,
		"STORAGE_S3_REGION=" + m.region,
		"STORAGE_S3_BUCKET=" + m.bucket,
		"STORAGE_S3_ACCESS_KEY_ID=" + m.accessKey,
		"STORAGE_S3_SECRET_ACCESS_KEY=" + m.secretKey,
		"STORAGE_S3_PATH_STYLE=true",
	}
}

func (m *minioTestEnv) getObjectBytes(t *testing.T, ctx context.Context, key string) []byte {
	t.Helper()
	out, err := m.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(m.bucket),
		Key:    aws.String(key),
	})
	require.NoError(t, err, "MinIO GetObject %s/%s failed", m.bucket, key)
	defer func() { _ = out.Body.Close() }()
	raw, readErr := io.ReadAll(out.Body)
	require.NoError(t, readErr)
	return raw
}

func (m *minioTestEnv) objectExists(t *testing.T, ctx context.Context, key string) bool {
	t.Helper()
	_, err := m.s3Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(m.bucket),
		Key:    aws.String(key),
	})
	if err == nil {
		return true
	}
	if respErr, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && respErr.HTTPStatusCode() == http.StatusNotFound {
		return false
	}
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok && (apiErr.ErrorCode() == "NotFound" || apiErr.ErrorCode() == "NoSuchKey") {
		return false
	}
	if _, ok := errors.AsType[*s3types.NotFound](err); ok {
		return false
	}
	if _, ok := errors.AsType[*s3types.NoSuchKey](err); ok {
		return false
	}
	require.NoError(t, err, "MinIO HeadObject %s/%s failed unexpectedly", m.bucket, key)
	return false
}

func (m *minioTestEnv) readManifest(t *testing.T, ctx context.Context, diskID string) syncer.Manifest {
	t.Helper()
	parsed := uuid.MustParse(diskID)
	raw := m.getObjectBytes(t, ctx, syncer.ManifestKey(parsed))
	var manifest syncer.Manifest
	require.NoError(t, json.Unmarshal(raw, &manifest))
	return manifest
}

func (m *minioTestEnv) readGCLock(t *testing.T, ctx context.Context, diskID string) syncer.GCLockDocument {
	t.Helper()
	parsed := uuid.MustParse(diskID)
	raw := m.getObjectBytes(t, ctx, syncer.GCLockKey(parsed))
	var doc syncer.GCLockDocument
	require.NoError(t, json.Unmarshal(raw, &doc))
	return doc
}

func baseEnvWithoutS3() []string {
	raw := os.Environ()
	filtered := make([]string, 0, len(raw)+1)
	for _, entry := range raw {
		if strings.HasPrefix(entry, "STORAGE_S3_") {
			continue
		}
		filtered = append(filtered, entry)
	}
	return append(filtered, "OTEL_ENABLED=false")
}

func startSyncStorageNode(t *testing.T, binary string, minioEnv *minioTestEnv) *syncNodeProcess {
	t.Helper()
	pubPort, adminPort := freeTCPPortPair(t)
	dataDir := t.TempDir()

	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	t.Cleanup(cancel)

	extraEnv := append([]string{
		"METRICS_ENABLED=true",
		"PPROF_ENABLED=false",
		"LOG_FORMAT=json",
		"LOG_LEVEL=info",
		"LOG_CONNECT_MESSAGE=handled rpc",
	}, minioEnv.storageS3Env()...)

	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(
		baseEnvWithoutS3(),
		storageProcessEnv(pubPort, adminPort, dataDir, extraEnv...)...,
	)
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	require.NoError(t, cmd.Start())

	var stopOnce sync.Once
	var waitErr error
	var exitCode int
	t.Cleanup(func() {
		stopOnce.Do(func() {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case waitErr = <-done:
			case <-time.After(10 * time.Second):
				_ = cmd.Process.Kill()
				waitErr = <-done
			}
			if cmd.ProcessState != nil {
				exitCode = cmd.ProcessState.ExitCode()
			}
		})
	})

	pubURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(pubPort))
	adminURL := "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(adminPort))
	readyBody := waitHTTPStatus(t, adminURL+"/readyz", http.StatusOK)
	require.Contains(t, readyBody, `"storage":"ok"`, "storage node not ready: %s", logs.String())

	httpClient := &http.Client{Timeout: 60 * time.Second}
	client := storagev1connect.NewStorageServiceClient(httpClient, pubURL)

	stopFn := func() int {
		stopOnce.Do(func() {
			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			waitErr = cmd.Wait()
			if cmd.ProcessState != nil {
				exitCode = cmd.ProcessState.ExitCode()
			}
		})
		require.NoError(t, waitErr, "graceful SIGTERM shutdown failed: %s", logs.String())
		return exitCode
	}

	return &syncNodeProcess{
		pubURL:   pubURL,
		adminURL: adminURL,
		client:   client,
		logs:     logs,
		stop:     stopFn,
	}
}

func syncWriteNewFileAndCommit(
	t *testing.T,
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch, name string,
	data []byte,
	message string,
) string {
	t.Helper()
	mnt, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: branch,
	}))
	require.NoError(t, err)

	e2eWriteNewFile(t, ctx, client, diskID, branch, mnt.Msg.GetEpoch(), name, data)

	_, err = client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mnt.Msg.GetMountId(),
	}))
	require.NoError(t, err)

	cmt, err := client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  branch,
		Message: message,
	}))
	require.NoError(t, err)
	return cmt.Msg.GetCommit().GetCommitId()
}

func syncOverwriteFileAndCommit(
	t *testing.T,
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch, name string,
	data []byte,
	message string,
) string {
	t.Helper()
	mnt, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: branch,
	}))
	require.NoError(t, err)

	e2eOverwriteFile(t, ctx, client, diskID, branch, mnt.Msg.GetEpoch(), name, data)

	_, err = client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mnt.Msg.GetMountId(),
	}))
	require.NoError(t, err)

	cmt, err := client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  branch,
		Message: message,
	}))
	require.NoError(t, err)
	return cmt.Msg.GetCommit().GetCommitId()
}

func syncWriteDirtyFile(
	t *testing.T,
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch, name string,
	data []byte,
) {
	t.Helper()
	mnt, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: branch,
	}))
	require.NoError(t, err)

	e2eWriteNewFile(t, ctx, client, diskID, branch, mnt.Msg.GetEpoch(), name, data)

	_, err = client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mnt.Msg.GetMountId(),
	}))
	require.NoError(t, err)
}

func syncReadFile(
	t *testing.T,
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch, name string,
) []byte {
	t.Helper()
	lookupResp, err := client.Lookup(ctx, connect.NewRequest(&storagev1.LookupRequest{
		DiskId:    diskID,
		Branch:    branch,
		ParentIno: 1,
		Name:      []byte(name),
	}))
	require.NoError(t, err)
	ino := lookupResp.Msg.GetInode()
	size := ino.GetAttr().GetSize()
	if size == 0 {
		return nil
	}
	readResp, err := client.Read(ctx, connect.NewRequest(&storagev1.ReadRequest{
		DiskId: diskID,
		Branch: branch,
		Ino:    ino.GetIno(),
		Offset: 0,
		Size:   uint32(size),
	}))
	require.NoError(t, err)
	return readResp.Msg.GetData()
}

func syncAttachRemote(
	t *testing.T,
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, name string,
) *storagev1.BindDiskSyncResponse {
	t.Helper()
	quota := syncE2EDiskQuota
	resp, err := client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId:       diskID,
		Bound:        true,
		AttachRemote: true,
		Name:         &name,
		MaxBytes:     &quota,
	}))
	require.NoError(t, err)
	return resp.Msg
}

func TestSyncMinIO_Scenario1_LocalVsBoundIsolationAndPeerEqualGC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	defer cancel()

	minioEnv := newMinIOTestEnv(t)
	binary := buildStorageBinary(t)
	nodeA := startSyncStorageNode(t, binary, minioEnv)
	nodeB := startSyncStorageNode(t, binary, minioEnv)

	localDiskResp, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "pure-local-disk",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	localDiskID := localDiskResp.Msg.GetDisk().GetDiskId()
	require.False(t, localDiskResp.Msg.GetDisk().GetSyncBound())

	syncWriteNewFileAndCommit(t, ctx, nodeA.client, localDiskID, testutil.DefaultBranch, "local.bin", bytes.Repeat([]byte{0x11}, 4096), "local-c1")

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       localDiskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "local-dead-1",
	}))
	require.NoError(t, err)
	dead1 := syncWriteNewFileAndCommit(t, ctx, nodeA.client, localDiskID, "local-dead-1", "d1.bin", bytes.Repeat([]byte{0x12}, 4096), "d1")
	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: localDiskID,
		Branch: "local-dead-1",
	}))
	require.NoError(t, err)

	_, err = nodeA.client.DeleteCommit(ctx, connect.NewRequest(&storagev1.DeleteCommitRequest{
		DiskId:   localDiskID,
		CommitId: dead1,
	}))
	require.NoError(t, err, "unbound local disk must allow DeleteCommit")

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       localDiskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "local-dead-2",
	}))
	require.NoError(t, err)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, localDiskID, "local-dead-2", "d2.bin", bytes.Repeat([]byte{0x13}, 4096), "d2")
	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: localDiskID,
		Branch: "local-dead-2",
	}))
	require.NoError(t, err)

	pruneResp, err := nodeA.client.PruneCommits(ctx, connect.NewRequest(&storagev1.PruneCommitsRequest{
		DiskId: localDiskID,
	}))
	require.NoError(t, err, "unbound local disk must allow PruneCommits")
	require.GreaterOrEqual(t, pruneResp.Msg.GetReclaimedCount(), uint32(1))

	localGCResp, err := nodeA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    localDiskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_LOCAL_FULL, localGCResp.Msg.GetMode())

	boundDiskResp, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "s3-bound-disk",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	boundDiskID := boundDiskResp.Msg.GetDisk().GetDiskId()

	bindResp, err := nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: boundDiskID,
		Bound:  true,
	}))
	require.NoError(t, err)
	require.True(t, bindResp.Msg.GetDisk().GetSyncBound())

	basePayload := bytes.Repeat([]byte{0x2a}, 16384)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, boundDiskID, testutil.DefaultBranch, "base.bin", basePayload, "bound-base")

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       boundDiskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "bound-dead",
	}))
	require.NoError(t, err)
	boundDeadCommit := syncWriteNewFileAndCommit(t, ctx, nodeA.client, boundDiskID, "bound-dead", "dead.bin", bytes.Repeat([]byte{0x2b}, 8192), "bound-dead")

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: boundDiskID}))
	require.NoError(t, err)

	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: boundDiskID,
		Branch: "bound-dead",
	}))
	require.NoError(t, err)

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: boundDiskID}))
	require.NoError(t, err)

	_, err = nodeA.client.DeleteCommit(ctx, connect.NewRequest(&storagev1.DeleteCommitRequest{
		DiskId:   boundDiskID,
		CommitId: boundDeadCommit,
	}))
	testutil.RequireConnectError(t, err, connect.CodeFailedPrecondition, "EPERM")

	_, err = nodeA.client.PruneCommits(ctx, connect.NewRequest(&storagev1.PruneCommitsRequest{
		DiskId: boundDiskID,
	}))
	testutil.RequireConnectError(t, err, connect.CodeFailedPrecondition, "EPERM")

	localOnlyGC, err := nodeA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    boundDiskID,
		LocalOnly: true,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_LOCAL_WORK_ONLY, localOnlyGC.Msg.GetMode())
	require.Zero(t, localOnlyGC.Msg.GetCommitsPruned())

	unbindResp, err := nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: boundDiskID,
		Bound:  false,
	}))
	require.NoError(t, err)
	require.False(t, unbindResp.Msg.GetDisk().GetSyncBound())

	manifestKey := syncer.ManifestKey(uuid.MustParse(boundDiskID))
	require.True(t, minioEnv.objectExists(t, ctx, manifestKey), "unbinding must leave S3 objects intact")

	_, err = nodeA.client.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{
		DiskId: boundDiskID,
	}))
	require.NoError(t, err)

	_, err = nodeA.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: boundDiskID}))
	testutil.RequireConnectError(t, err, connect.CodeNotFound, "ENOENT")
	require.True(t, minioEnv.objectExists(t, ctx, manifestKey), "DeleteDisk on Node A must delete only local replica")

	attached := syncAttachRemote(t, ctx, nodeB.client, boundDiskID, "s3-bound-node-b")
	require.True(t, attached.GetDisk().GetSyncBound())
	require.NotNil(t, attached.GetInitialSync())
	require.Positive(t, attached.GetInitialSync().GetCommitsPulled())
	require.Equal(t, basePayload, syncReadFile(t, ctx, nodeB.client, boundDiskID, testutil.DefaultBranch, "base.bin"))

	peerGC, err := nodeB.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    boundDiskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_GLOBAL_S3, peerGC.Msg.GetMode())
	require.GreaterOrEqual(t, peerGC.Msg.GetRemoteObjectsDeleted(), uint64(2))

	manifestAfterGC := minioEnv.readManifest(t, ctx, boundDiskID)
	_, deadStillPresent := manifestAfterGC.Commits[boundDeadCommit]
	require.False(t, deadStillPresent)
	require.Equal(t, basePayload, syncReadFile(t, ctx, nodeB.client, boundDiskID, testutil.DefaultBranch, "base.bin"))
}

func TestSyncMinIO_Scenario2_ZeroRepullOfSurvivingHistoryAcrossGlobalGC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	defer cancel()

	minioEnv := newMinIOTestEnv(t)
	binary := buildStorageBinary(t)
	nodeA := startSyncStorageNode(t, binary, minioEnv)
	nodeB := startSyncStorageNode(t, binary, minioEnv)

	created, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "zero-repull-disk",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()

	_, err = nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)

	basePayload := bytes.Repeat([]byte{0xaa}, 16384)
	c1ID := syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "base.bin", basePayload, "c1-base")

	emptyResp, err := nodeA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "empty-commit",
	}))
	require.NoError(t, err)
	emptyCommitID := emptyResp.Msg.GetCommit().GetCommitId()

	syncA1, err := nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, uint64(3), syncA1.Msg.GetCommitsPushed())

	manifest1 := minioEnv.readManifest(t, ctx, diskID)
	require.Empty(t, manifest1.Commits[emptyCommitID].SSTKey)
	require.NotEmpty(t, manifest1.Commits[c1ID].SSTKey)

	attachB := syncAttachRemote(t, ctx, nodeB.client, diskID, "zero-repull-node-b")
	require.Equal(t, uint64(3), attachB.GetInitialSync().GetCommitsPulled())
	require.Equal(t, basePayload, syncReadFile(t, ctx, nodeB.client, diskID, testutil.DefaultBranch, "base.bin"))

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "temp-dead",
	}))
	require.NoError(t, err)
	deadCommitID := syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, "temp-dead", "dead.bin", bytes.Repeat([]byte{0xbb}, 8192), "dead")

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	manifestWithDead := minioEnv.readManifest(t, ctx, diskID)
	deadMeta := manifestWithDead.Commits[deadCommitID]
	require.NotEmpty(t, deadMeta.SSTKey)
	require.Len(t, deadMeta.PackIDs, 1)
	deadPackKey := syncer.PackObjectKey(uuid.MustParse(diskID), uuid.MustParse(deadMeta.PackIDs[0]))
	require.True(t, minioEnv.objectExists(t, ctx, deadMeta.SSTKey))
	require.True(t, minioEnv.objectExists(t, ctx, deadPackKey))

	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "temp-dead",
	}))
	require.NoError(t, err)

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	gcResp, err := nodeA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_GLOBAL_S3, gcResp.Msg.GetMode())
	require.Equal(t, uint64(1), gcResp.Msg.GetCommitsPruned())
	require.GreaterOrEqual(t, gcResp.Msg.GetRemoteObjectsDeleted(), uint64(2))
	require.False(t, minioEnv.objectExists(t, ctx, deadMeta.SSTKey))
	require.False(t, minioEnv.objectExists(t, ctx, deadPackKey))

	offlinePayload := bytes.Repeat([]byte{0xcc}, 12288)
	syncWriteNewFileAndCommit(t, ctx, nodeB.client, diskID, testutil.DefaultBranch, "offline.bin", offlinePayload, "offline-b")

	syncBAfterGC, err := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Zero(t, syncBAfterGC.Msg.GetCommitsPulled(), "surviving history must NOT be re-pulled after Global GC")
	require.Equal(t, uint64(1), syncBAfterGC.Msg.GetCommitsPushed())

	syncAFinal, err := nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, uint64(1), syncAFinal.Msg.GetCommitsPulled())
	require.Equal(t, offlinePayload, syncReadFile(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "offline.bin"))
	require.Equal(t, basePayload, syncReadFile(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "base.bin"))
}

func TestSyncMinIO_Scenario3_OfflineThreeWayMergeWithoutDanglingExtents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	defer cancel()

	minioEnv := newMinIOTestEnv(t)
	binary := buildStorageBinary(t)
	nodeA := startSyncStorageNode(t, binary, minioEnv)
	nodeB := startSyncStorageNode(t, binary, minioEnv)

	created, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "offline-merge-disk",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()

	_, err = nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)

	untouchedData := bytes.Repeat([]byte{0x55}, 16384)
	origLeftData := bytes.Repeat([]byte{0x61}, 4096)
	origRightData := bytes.Repeat([]byte{0x62}, 4096)

	mntA, err := nodeA.client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	}))
	require.NoError(t, err)
	e2eWriteNewFile(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, mntA.Msg.GetEpoch(), "untouched.bin", untouchedData)
	e2eWriteNewFile(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, mntA.Msg.GetEpoch(), "left.bin", origLeftData)
	e2eWriteNewFile(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, mntA.Msg.GetEpoch(), "right.bin", origRightData)
	_, err = nodeA.client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mntA.Msg.GetMountId(),
	}))
	require.NoError(t, err)

	_, err = nodeA.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "ancestor-base",
	}))
	require.NoError(t, err)

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	syncAttachRemote(t, ctx, nodeB.client, diskID, "offline-merge-node-b")

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "unrelated-dead",
	}))
	require.NoError(t, err)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, "unrelated-dead", "trash.bin", bytes.Repeat([]byte{0xdd}, 8192), "trash")
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "unrelated-dead",
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	gcResp, err := nodeA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_GLOBAL_S3, gcResp.Msg.GetMode())
	require.Equal(t, uint64(1), gcResp.Msg.GetCommitsPruned())

	_, err = nodeB.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "left",
	}))
	require.NoError(t, err)
	_, err = nodeB.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "right",
	}))
	require.NoError(t, err)

	updatedLeftData := bytes.Repeat([]byte{0x71}, 12288)
	updatedRightData := bytes.Repeat([]byte{0x72}, 10240)
	syncOverwriteFileAndCommit(t, ctx, nodeB.client, diskID, "left", "left.bin", updatedLeftData, "edit-left")
	syncOverwriteFileAndCommit(t, ctx, nodeB.client, diskID, "right", "right.bin", updatedRightData, "edit-right")

	mergeResp, err := nodeB.client.MergeBranch(ctx, connect.NewRequest(&storagev1.MergeBranchRequest{
		DiskId:        diskID,
		SourceBranch:  "right",
		TargetBranch:  "left",
		NoFastForward: true,
		Message:       "offline-3way-merge",
	}))
	require.NoError(t, err)
	require.False(t, mergeResp.Msg.GetFastForward())
	require.NotEmpty(t, mergeResp.Msg.GetCommitId())

	syncB, err := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, uint64(3), syncB.Msg.GetCommitsPushed())

	syncA, err := nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, uint64(3), syncA.Msg.GetCommitsPulled())

	require.Equal(t, updatedLeftData, syncReadFile(t, ctx, nodeA.client, diskID, "left", "left.bin"))
	require.Equal(t, updatedRightData, syncReadFile(t, ctx, nodeA.client, diskID, "left", "right.bin"))
	require.Equal(t, untouchedData, syncReadFile(t, ctx, nodeA.client, diskID, "left", "untouched.bin"))
}

func TestSyncMinIO_Scenario4_ThreeWayReconcileAncestorCloneRescueAndConflicts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	defer cancel()

	minioEnv := newMinIOTestEnv(t)
	binary := buildStorageBinary(t)
	nodeA := startSyncStorageNode(t, binary, minioEnv)
	nodeB := startSyncStorageNode(t, binary, minioEnv)
	nodeC := startSyncStorageNode(t, binary, minioEnv)

	created, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "three-node-reconcile",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()

	_, err = nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)

	baseData := bytes.Repeat([]byte{0x10}, 8192)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "base.bin", baseData, "base")

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "feat",
	}))
	require.NoError(t, err)

	c1Data := bytes.Repeat([]byte{0x21}, 16384)
	c1ID := syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, "feat", "c1.bin", c1Data, "c1")

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	manifestBefore := minioEnv.readManifest(t, ctx, diskID)
	origC1 := manifestBefore.Commits[c1ID]
	require.NotEmpty(t, origC1.SSTKey)
	require.Len(t, origC1.PackIDs, 1)
	origPackKey := syncer.PackObjectKey(uuid.MustParse(diskID), uuid.MustParse(origC1.PackIDs[0]))

	syncAttachRemote(t, ctx, nodeB.client, diskID, "reconcile-node-b")
	syncAttachRemote(t, ctx, nodeC.client, diskID, "reconcile-node-c")

	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "feat",
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	gcResp, err := nodeA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_GLOBAL_S3, gcResp.Msg.GetMode())
	require.Equal(t, uint64(1), gcResp.Msg.GetCommitsPruned())
	require.False(t, minioEnv.objectExists(t, ctx, origC1.SSTKey))
	require.False(t, minioEnv.objectExists(t, ctx, origPackKey))

	c2Data := bytes.Repeat([]byte{0x32}, 12288)
	c2ID := syncWriteNewFileAndCommit(t, ctx, nodeB.client, diskID, "feat", "c2.bin", c2Data, "c2-offline")

	syncBRescue, err := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Len(t, syncBRescue.Msg.GetResurrectedBranches(), 1)
	resurrected := syncBRescue.Msg.GetResurrectedBranches()[0]
	require.Equal(t, "feat", resurrected.GetBranch())
	require.Equal(t, c2ID, resurrected.GetCommitId())
	require.Equal(t, storagev1.ResurrectDirection_RESURRECT_DIRECTION_LOCAL_TO_REMOTE, resurrected.GetDirection())
	require.True(t, resurrected.GetAncestorCloneRescue())

	manifestRescued := minioEnv.readManifest(t, ctx, diskID)
	rescuedC1 := manifestRescued.Commits[c1ID]
	require.NotEqual(t, origC1.SSTKey, rescuedC1.SSTKey)
	require.Len(t, rescuedC1.PackIDs, 1)
	require.NotEqual(t, origC1.PackIDs[0], rescuedC1.PackIDs[0])

	syncCConverge, err := nodeC.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.GreaterOrEqual(t, syncCConverge.Msg.GetCommitsReplaced(), uint64(1))
	require.Equal(t, c1Data, syncReadFile(t, ctx, nodeC.client, diskID, "feat", "c1.bin"))
	require.Equal(t, c2Data, syncReadFile(t, ctx, nodeC.client, diskID, "feat", "c2.bin"))

	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, c1Data, syncReadFile(t, ctx, nodeA.client, diskID, "feat", "c1.bin"))
	require.Equal(t, c2Data, syncReadFile(t, ctx, nodeA.client, diskID, "feat", "c2.bin"))

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "wip-branch",
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, err = nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "wip-branch",
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	wipData := []byte("uncommitted-work-must-survive")
	syncWriteDirtyFile(t, ctx, nodeB.client, diskID, "wip-branch", "wip.txt", wipData)

	_, dirtyErr := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT,
	}))
	dirtyReport := testutil.RequireSyncConflictReport(t, dirtyErr)
	require.Len(t, dirtyReport.GetConflicts(), 1)
	require.Equal(t, "wip-branch", dirtyReport.GetConflicts()[0].GetBranch())
	require.Equal(t, storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIRTY_WORK_LAYER, dirtyReport.GetConflicts()[0].GetKind())
	require.Equal(t, wipData, syncReadFile(t, ctx, nodeB.client, diskID, "wip-branch", "wip.txt"))

	_, dirtyPreferRemoteErr := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE,
	}))
	dirtyReport2 := testutil.RequireSyncConflictReport(t, dirtyPreferRemoteErr)
	require.Equal(t, storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIRTY_WORK_LAYER, dirtyReport2.GetConflicts()[0].GetKind())
	require.Equal(t, wipData, syncReadFile(t, ctx, nodeB.client, diskID, "wip-branch", "wip.txt"))

	_, err = nodeB.client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "wip-branch",
		Message: "commit-wip",
	}))
	require.NoError(t, err)
	_, err = nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE,
	}))
	require.NoError(t, err)

	localWinData := []byte("node-b-wins-prefer-local")
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "div-a.txt", []byte("node-a-diverged"), "div-a")
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	syncWriteNewFileAndCommit(t, ctx, nodeB.client, diskID, testutil.DefaultBranch, "div-b.txt", localWinData, "div-b")

	_, divErr := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT,
	}))
	divReport := testutil.RequireSyncConflictReport(t, divErr)
	require.Len(t, divReport.GetConflicts(), 1)
	require.Equal(t, testutil.DefaultBranch, divReport.GetConflicts()[0].GetBranch())
	require.Equal(t, storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED, divReport.GetConflicts()[0].GetKind())

	_, err = nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_LOCAL,
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, localWinData, syncReadFile(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "div-b.txt"))

	remoteWinData := []byte("node-a-wins-prefer-remote")
	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "div-remote",
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, err = nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, "div-remote", "winner.txt", remoteWinData, "remote-win")
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	syncWriteNewFileAndCommit(t, ctx, nodeB.client, diskID, "div-remote", "loser.txt", []byte("local-lose"), "local-lose")

	_, divRemoteErr := nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT,
	}))
	divRemoteReport := testutil.RequireSyncConflictReport(t, divRemoteErr)
	require.Equal(t, storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED, divRemoteReport.GetConflicts()[0].GetKind())

	_, err = nodeB.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{
		DiskId:         diskID,
		ConflictPolicy: storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE,
	}))
	require.NoError(t, err)
	require.Equal(t, remoteWinData, syncReadFile(t, ctx, nodeB.client, diskID, "div-remote", "winner.txt"))
}

func buildBowlCLIBinary(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "bowl")
	ctx, cancel := context.WithTimeout(context.Background(), storageBuildTimeout)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "-C", "..", "build", "-o", binary, "./client/cmd/bowl")
	build.Env = append(os.Environ(), "GOWORK=off", "CGO_ENABLED=0")
	output, err := build.CombinedOutput()
	require.NoError(t, ctx.Err(), "building bowl CLI timed out: %s", output)
	require.NoError(t, err, "building bowl CLI failed: %s", output)
	return binary
}

func runBowlCLI(t *testing.T, ctx context.Context, bowlBin, endpoint string, args ...string) string {
	t.Helper()
	fullArgs := append([]string{"--endpoint", endpoint}, args...)
	cmd := exec.CommandContext(ctx, bowlBin, fullArgs...)
	cmd.Env = append(baseEnvWithoutS3(), "BOWL_STORAGE_ENDPOINT="+endpoint)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	require.NoError(t, err, "bowl %v failed: stdout=%s stderr=%s", fullArgs, stdout.String(), stderr.String())
	return stdout.String()
}

func TestSyncMinIO_Scenario5_PermanentObjectsConcurrentAttachAndCLISmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), syncE2ETimeout)
	defer cancel()

	minioEnv := newMinIOTestEnv(t)
	binary := buildStorageBinary(t)
	bowlBin := buildBowlCLIBinary(t)
	nodeA := startSyncStorageNode(t, binary, minioEnv)
	nodeB := startSyncStorageNode(t, binary, minioEnv)

	created, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "permanent-and-attach",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()

	_, err = nodeA.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
		DiskId: diskID,
		Bound:  true,
	}))
	require.NoError(t, err)

	helloData := bytes.Repeat([]byte{0x42}, 8192)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, testutil.DefaultBranch, "hello.bin", helloData, "hello")

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "ephemeral",
	}))
	require.NoError(t, err)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, diskID, "ephemeral", "gone.bin", bytes.Repeat([]byte{0x99}, 4096), "gone")
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "ephemeral",
	}))
	require.NoError(t, err)
	_, err = nodeA.client.SyncDisk(ctx, connect.NewRequest(&storagev1.SyncDiskRequest{DiskId: diskID}))
	require.NoError(t, err)

	gcResp, err := nodeA.client.RunDiskGC(ctx, connect.NewRequest(&storagev1.RunDiskGCRequest{
		DiskId:    diskID,
		LocalOnly: false,
	}))
	require.NoError(t, err)
	require.Equal(t, storagev1.GCMode_GC_MODE_GLOBAL_S3, gcResp.Msg.GetMode())
	require.Equal(t, uint64(1), gcResp.Msg.GetCommitsPruned())

	manifest := minioEnv.readManifest(t, ctx, diskID)
	require.Equal(t, diskID, manifest.DiskID)
	require.Equal(t, testutil.DefaultBranch, manifest.DefaultBranch)

	lockDoc := minioEnv.readGCLock(t, ctx, diskID)
	require.Equal(t, syncer.GCLockStateUnlocked, lockDoc.State, "gc.lock must remain in MinIO with state=unlocked after Global GC")

	const workers = 6
	startCh := make(chan struct{})
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			<-startCh
			name := "concurrent-attach"
			quota := syncE2EDiskQuota
			_, attachErr := nodeB.client.BindDiskSync(ctx, connect.NewRequest(&storagev1.BindDiskSyncRequest{
				DiskId:       diskID,
				Bound:        true,
				AttachRemote: true,
				Name:         &name,
				MaxBytes:     &quota,
			}))
			errCh <- attachErr
		}()
	}
	close(startCh)
	wg.Wait()
	close(errCh)

	successCount := 0
	alreadyExistsCount := 0
	for attachErr := range errCh {
		if attachErr == nil {
			successCount++
			continue
		}
		testutil.RequireConnectError(t, attachErr, connect.CodeAlreadyExists, "EEXIST")
		alreadyExistsCount++
	}
	require.Equal(t, 1, successCount, "exactly 1 concurrent attach must succeed")
	require.Equal(t, workers-1, alreadyExistsCount, "remaining concurrent attaches must return CodeAlreadyExists")

	gotDisk, err := nodeB.client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.True(t, gotDisk.Msg.GetDisk().GetSyncBound())
	require.Equal(t, helloData, syncReadFile(t, ctx, nodeB.client, diskID, testutil.DefaultBranch, "hello.bin"))

	cliCreated, err := nodeA.client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     "cli-smoke-disk",
		MaxBytes: syncE2EDiskQuota,
	}))
	require.NoError(t, err)
	cliDiskID := cliCreated.Msg.GetDisk().GetDiskId()

	cliPayload := bytes.Repeat([]byte{0x5a}, 6144)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, cliDiskID, testutil.DefaultBranch, "cli.bin", cliPayload, "cli-init")

	var bindOut struct {
		DiskID    string `json:"disk_id"`
		SyncBound bool   `json:"sync_bound"`
	}
	bindRaw := runBowlCLI(t, ctx, bowlBin, nodeA.pubURL, "disk", "bind-sync", cliDiskID, "--json")
	require.NoError(t, json.Unmarshal([]byte(bindRaw), &bindOut))
	require.Equal(t, cliDiskID, bindOut.DiskID)
	require.True(t, bindOut.SyncBound)

	var getOut struct {
		DiskID    string `json:"disk_id"`
		Name      string `json:"name"`
		SyncBound bool   `json:"sync_bound"`
	}
	getRaw := runBowlCLI(t, ctx, bowlBin, nodeA.pubURL, "disk", "get", cliDiskID, "--json")
	require.NoError(t, json.Unmarshal([]byte(getRaw), &getOut))
	require.Equal(t, cliDiskID, getOut.DiskID)
	require.True(t, getOut.SyncBound)

	_, err = nodeA.client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       cliDiskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "cli-dead",
	}))
	require.NoError(t, err)
	syncWriteNewFileAndCommit(t, ctx, nodeA.client, cliDiskID, "cli-dead", "dead.bin", bytes.Repeat([]byte{0x7f}, 4096), "cli-dead")

	var syncOut struct {
		DiskID        string `json:"disk_id"`
		CommitsPushed uint64 `json:"commits_pushed"`
		ManifestETag  string `json:"manifest_etag"`
	}
	syncRaw := runBowlCLI(t, ctx, bowlBin, nodeA.pubURL, "disk", "sync", cliDiskID, "--json")
	require.NoError(t, json.Unmarshal([]byte(syncRaw), &syncOut))
	require.Equal(t, cliDiskID, syncOut.DiskID)
	require.GreaterOrEqual(t, syncOut.CommitsPushed, uint64(3))
	require.NotEmpty(t, syncOut.ManifestETag)

	var attachOut struct {
		DiskID string `json:"disk_id"`
		Disk   struct {
			DiskID    string `json:"disk_id"`
			Name      string `json:"name"`
			SyncBound bool   `json:"sync_bound"`
		} `json:"disk"`
		InitialSync struct {
			CommitsPulled uint64 `json:"commits_pulled"`
		} `json:"initial_sync"`
	}
	attachRaw := runBowlCLI(t, ctx, bowlBin, nodeB.pubURL, "disk", "attach", cliDiskID, "--size", "64MiB", "--name", "cli-attached-b", "--json")
	require.NoError(t, json.Unmarshal([]byte(attachRaw), &attachOut))
	require.Equal(t, cliDiskID, attachOut.DiskID)
	require.True(t, attachOut.Disk.SyncBound)
	require.Equal(t, "cli-attached-b", attachOut.Disk.Name)
	require.GreaterOrEqual(t, attachOut.InitialSync.CommitsPulled, uint64(3))
	require.Equal(t, cliPayload, syncReadFile(t, ctx, nodeB.client, cliDiskID, testutil.DefaultBranch, "cli.bin"))

	getNodeBRaw := runBowlCLI(t, ctx, bowlBin, nodeB.pubURL, "disk", "get", cliDiskID, "--json")
	require.NoError(t, json.Unmarshal([]byte(getNodeBRaw), &getOut))
	require.Equal(t, "cli-attached-b", getOut.Name)
	require.True(t, getOut.SyncBound)

	_, err = nodeA.client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: cliDiskID,
		Branch: "cli-dead",
	}))
	require.NoError(t, err)
	_ = runBowlCLI(t, ctx, bowlBin, nodeA.pubURL, "disk", "sync", cliDiskID, "--json")

	var gcOut struct {
		DiskID               string `json:"disk_id"`
		Mode                 string `json:"mode"`
		CommitsPruned        uint64 `json:"commits_pruned"`
		RemoteObjectsDeleted uint64 `json:"remote_objects_deleted"`
	}
	gcLocalRaw := runBowlCLI(t, ctx, bowlBin, nodeB.pubURL, "disk", "gc", cliDiskID, "--local-only", "--json")
	require.NoError(t, json.Unmarshal([]byte(gcLocalRaw), &gcOut))
	require.Equal(t, cliDiskID, gcOut.DiskID)
	require.Equal(t, "local_work_only", gcOut.Mode)

	gcGlobalRaw := runBowlCLI(t, ctx, bowlBin, nodeA.pubURL, "disk", "gc", cliDiskID, "--json")
	require.NoError(t, json.Unmarshal([]byte(gcGlobalRaw), &gcOut))
	require.Equal(t, cliDiskID, gcOut.DiskID)
	require.Equal(t, "global_s3", gcOut.Mode)
	require.Equal(t, uint64(1), gcOut.CommitsPruned)
	require.GreaterOrEqual(t, gcOut.RemoteObjectsDeleted, uint64(2))

	unbindRaw := runBowlCLI(t, ctx, bowlBin, nodeA.pubURL, "disk", "bind-sync", cliDiskID, "--unbind", "--yes", "--json")
	require.NoError(t, json.Unmarshal([]byte(unbindRaw), &bindOut))
	require.Equal(t, cliDiskID, bindOut.DiskID)
	require.False(t, bindOut.SyncBound)
	require.True(t, minioEnv.objectExists(t, ctx, syncer.ManifestKey(uuid.MustParse(cliDiskID))))
}
