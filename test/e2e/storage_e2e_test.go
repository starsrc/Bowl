//go:build e2e

package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/test/e2e/testutil"
)

func registerDiskCleanup(t *testing.T, client storagev1connect.StorageServiceClient, diskID string) {
	t.Helper()
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_, _ = client.EvictMounts(cleanupCtx, connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: diskID}))
		_, _ = client.DeleteDisk(cleanupCtx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	})
}

func branchWriterEpoch(
	t *testing.T,
	ctx context.Context,
	client storagev1connect.StorageServiceClient,
	diskID, branch string,
) uint64 {
	t.Helper()
	resp, err := client.ListBranches(ctx, connect.NewRequest(&storagev1.ListBranchesRequest{DiskId: diskID}))
	require.NoError(t, err)
	for _, br := range resp.Msg.GetBranches() {
		if br.GetName() == branch {
			return br.GetWriterEpoch()
		}
	}
	require.Failf(t, "branch not found", "disk=%s branch=%s", diskID, branch)
	return 0
}

func TestStorageLive_ProbesAndMetricsReachable(t *testing.T) {
	adminAddr := testutil.GetStorageAdminAddr()

	healthBody := getHTTPStatusAndBody(t, adminAddr+"/healthz", http.StatusOK)
	require.Contains(t, healthBody, `"status":"ok"`)

	readyBody := getHTTPStatusAndBody(t, adminAddr+"/readyz", http.StatusOK)
	require.Contains(t, readyBody, `"storage":"ok"`)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := testutil.NewStorageClient().ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{PageSize: 1}))
	require.NoError(t, err)

	metricsBody := getHTTPStatusAndBody(t, adminAddr+"/metrics", http.StatusOK)
	require.Contains(t, metricsBody, "bowl_storage_disks_loaded")
	require.Contains(t, metricsBody, "bowl_storage_logical_bytes")
	require.Contains(t, metricsBody, "bowl_storage_pack_physical_bytes")
	require.Contains(t, metricsBody, "rpc_server_call_duration")
}

func TestStorageLive_Step23BranchFieldStrictnessGuards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := testutil.NewStorageClient()

	created, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-step23-guards-%d", time.Now().UnixNano()),
		MaxBytes: 16 << 20,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	registerDiskCleanup(t, client, diskID)

	mainWS := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)
	mainEpoch := mainWS.Mount.Mount.WriterEpoch
	mainMountID := mainWS.Mount.Mount.ID

	fileInode, err := mainWS.Client.Create(ctx, disk.RootIno, "guard.txt", 0o100644, 0, 0)
	require.NoError(t, err)
	fileIno := fileInode.Ino

	_, err = client.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: "",
		Ino:    fileIno,
		Offset: 0,
		Size:   64,
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: "",
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  "",
		Message: "empty branch",
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: "",
		NewBranch:    "feat",
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "",
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.ResetBranch(ctx, connect.NewRequest(&storagev1.ResetBranchRequest{
		DiskId:         diskID,
		Branch:         "",
		TargetCommitId: uuid.NewString(),
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "",
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.DiffWork(ctx, connect.NewRequest(&storagev1.DiffWorkRequest{
		DiskId: diskID,
		Branch: "",
	}))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "feat",
	}))
	require.NoError(t, err)

	featBaseEpoch := branchWriterEpoch(t, ctx, client, diskID, "feat")
	featMnt, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: "feat",
	}))
	require.NoError(t, err)
	require.Equal(t, featBaseEpoch+1, featMnt.Msg.GetEpoch())

	allMounts, err := client.ListMounts(ctx, connect.NewRequest(&storagev1.ListMountsRequest{
		DiskId: diskID,
		Branch: "",
	}))
	require.NoError(t, err)
	require.Len(t, allMounts.Msg.GetMounts(), 2)

	mainOnlyMounts, err := client.ListMounts(ctx, connect.NewRequest(&storagev1.ListMountsRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	}))
	require.NoError(t, err)
	require.Len(t, mainOnlyMounts.Msg.GetMounts(), 1)
	require.Equal(t, testutil.DefaultBranch, mainOnlyMounts.Msg.GetMounts()[0].GetBranch())
	require.Equal(t, mainMountID, mainOnlyMounts.Msg.GetMounts()[0].GetMountId())

	featOnlyMounts, err := client.ListMounts(ctx, connect.NewRequest(&storagev1.ListMountsRequest{
		DiskId: diskID,
		Branch: "feat",
	}))
	require.NoError(t, err)
	require.Len(t, featOnlyMounts.Msg.GetMounts(), 1)
	require.Equal(t, "feat", featOnlyMounts.Msg.GetMounts()[0].GetBranch())
	require.Equal(t, featMnt.Msg.GetMountId(), featOnlyMounts.Msg.GetMounts()[0].GetMountId())

	evictFeat, err := client.EvictMounts(ctx, connect.NewRequest(&storagev1.EvictMountsRequest{
		DiskId: diskID,
		Branch: "feat",
	}))
	require.NoError(t, err)
	require.Equal(t, uint32(1), evictFeat.Msg.GetEvictedCount())
	require.Len(t, evictFeat.Msg.GetUpdatedBranches(), 1)
	require.Equal(t, "feat", evictFeat.Msg.GetUpdatedBranches()[0].GetName())
	require.Equal(t, featMnt.Msg.GetEpoch()+1, evictFeat.Msg.GetUpdatedBranches()[0].GetWriterEpoch())

	remainingMounts, err := client.ListMounts(ctx, connect.NewRequest(&storagev1.ListMountsRequest{
		DiskId: diskID,
	}))
	require.NoError(t, err)
	require.Len(t, remainingMounts.Msg.GetMounts(), 1)
	require.Equal(t, testutil.DefaultBranch, remainingMounts.Msg.GetMounts()[0].GetBranch())

	evictAll, err := client.EvictMounts(ctx, connect.NewRequest(&storagev1.EvictMountsRequest{
		DiskId: diskID,
		Branch: "",
	}))
	require.NoError(t, err)
	require.Equal(t, uint32(1), evictAll.Msg.GetEvictedCount())
	require.Len(t, evictAll.Msg.GetUpdatedBranches(), 1)
	require.Equal(t, testutil.DefaultBranch, evictAll.Msg.GetUpdatedBranches()[0].GetName())
	require.Equal(t, mainEpoch+1, evictAll.Msg.GetUpdatedBranches()[0].GetWriterEpoch())
}

func TestStorageLive_DiskLifecycleQuotaPaginationAndEpochFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := testutil.NewStorageClient()
	suffix := time.Now().UnixNano()

	created, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-live-lifecycle-%d", suffix),
		MaxBytes: 4 << 20,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	registerDiskCleanup(t, client, diskID)
	require.Equal(t, testutil.DefaultBranch, created.Msg.GetDisk().GetDefaultBranch())
	require.Equal(t, uint64(4<<20), created.Msg.GetDisk().GetMaxBytes())
	require.Zero(t, created.Msg.GetDisk().GetUsedBytes())

	extraDiskIDs := make([]string, 0, 2)
	for i := range 2 {
		extra, createErr := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
			Name:     fmt.Sprintf("e2e-live-page-%d-%d", suffix, i),
			MaxBytes: 4 << 20,
		}))
		require.NoError(t, createErr)
		extraID := extra.Msg.GetDisk().GetDiskId()
		registerDiskCleanup(t, client, extraID)
		extraDiskIDs = append(extraDiskIDs, extraID)
	}

	got, err := client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, testutil.DefaultBranch, got.Msg.GetDisk().GetDefaultBranch())
	require.Equal(t, uint64(4<<20), got.Msg.GetDisk().GetMaxBytes())
	require.Zero(t, got.Msg.GetDisk().GetUsedBytes())

	foundIDs := make(map[string]bool)
	pageToken := ""
	pagesRead := 0
	for {
		page, listErr := client.ListDisks(ctx, connect.NewRequest(&storagev1.ListDisksRequest{
			PageSize:  2,
			PageToken: pageToken,
		}))
		require.NoError(t, listErr)
		pagesRead++
		for _, d := range page.Msg.GetDisks() {
			foundIDs[d.GetDiskId()] = true
		}
		if page.Msg.GetNextPageToken() == "" || (foundIDs[diskID] && foundIDs[extraDiskIDs[0]] && foundIDs[extraDiskIDs[1]]) {
			break
		}
		pageToken = page.Msg.GetNextPageToken()
		require.Less(t, pagesRead, 500, "ListDisks pagination did not terminate")
	}
	require.GreaterOrEqual(t, pagesRead, 2)
	require.True(t, foundIDs[diskID], "disk list must contain %s", diskID)
	require.True(t, foundIDs[extraDiskIDs[0]])
	require.True(t, foundIDs[extraDiskIDs[1]])

	mountRO, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		ReadOnly: true,
	}))
	require.NoError(t, err)
	require.Zero(t, mountRO.Msg.GetEpoch())
	require.NotEmpty(t, mountRO.Msg.GetMountId())
	require.Positive(t, mountRO.Msg.GetLeaseTtlSeconds())
	require.Equal(t, uint64(1), mountRO.Msg.GetRootInode().GetIno())

	renewRO, err := client.RenewMount(ctx, connect.NewRequest(&storagev1.RenewMountRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		MountId:  mountRO.Msg.GetMountId(),
		ReadOnly: true,
		Epoch:    0,
	}))
	require.NoError(t, err)
	require.Positive(t, renewRO.Msg.GetLeaseTtlSeconds())

	baseEpoch := branchWriterEpoch(t, ctx, client, diskID, testutil.DefaultBranch)
	ws1 := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)
	epoch1 := ws1.Mount.Mount.WriterEpoch
	mount1ID := ws1.Mount.Mount.ID
	require.Equal(t, baseEpoch+1, epoch1)

	renewRW, err := client.RenewMount(ctx, connect.NewRequest(&storagev1.RenewMountRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		MountId:  mount1ID,
		ReadOnly: false,
		Epoch:    epoch1,
	}))
	require.NoError(t, err)
	require.Positive(t, renewRW.Msg.GetLeaseTtlSeconds())

	_, conflictMountErr := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	}))
	testutil.RequireConnectError(t, conflictMountErr, connect.CodeAborted, "EBUSY")

	expanded, err := client.UpdateDisk(ctx, connect.NewRequest(&storagev1.UpdateDiskRequest{
		DiskId:   diskID,
		Name:     new("e2e-live-expanded"),
		MaxBytes: new(uint64(16 << 20)),
	}))
	require.NoError(t, err)
	require.Equal(t, "e2e-live-expanded", expanded.Msg.GetDisk().GetName())
	require.Equal(t, uint64(16<<20), expanded.Msg.GetDisk().GetMaxBytes())

	statfs, err := ws1.Client.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(16<<20), statfs.TotalBytes)

	bigFile, err := ws1.Client.Create(ctx, disk.RootIno, "wschan_8m.bin", 0o100644, 0, 0)
	require.NoError(t, err)
	bigIno := bigFile.Ino

	const chunkBytes = 4 * 1024 * 1024
	chunk0 := bytes.Repeat([]byte{0x11, 0xa1, 0x3c, 0xc3}, chunkBytes/4)
	chunk1 := bytes.Repeat([]byte{0x22, 0xb2, 0x5a, 0xa5}, chunkBytes/4)

	var (
		wg           sync.WaitGroup
		n0, n1       int
		wErr0, wErr1 error
	)
	wg.Go(func() {
		n0, _, wErr0 = ws1.Client.WriteWithOptions(ctx, bigIno, 0, chunk0, disk.WriteOptions{})
	})
	wg.Go(func() {
		n1, _, wErr1 = ws1.Client.WriteWithOptions(ctx, bigIno, chunkBytes, chunk1, disk.WriteOptions{})
	})
	wg.Wait()
	require.NoError(t, wErr0)
	require.NoError(t, wErr1)
	require.Equal(t, chunkBytes, n0)
	require.Equal(t, chunkBytes, n1)

	h2cClient := testutil.NewH2CStorageClient(testutil.GetStorageServiceAddr())
	r0, err := h2cClient.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Ino:    bigIno,
		Offset: 0,
		Size:   chunkBytes,
	}))
	require.NoError(t, err)
	r1, err := h2cClient.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Ino:    bigIno,
		Offset: chunkBytes,
		Size:   chunkBytes,
	}))
	require.NoError(t, err)
	require.Equal(t, chunk0, r0.Msg.GetData())
	require.False(t, r0.Msg.GetEof())
	require.Equal(t, chunk1, r1.Msg.GetData())
	require.True(t, r1.Msg.GetEof())

	statAfterWrite, err := ws1.Client.StatFS(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, statAfterWrite.UsedBytes, uint64(2*chunkBytes))

	_, shrinkErr := client.UpdateDisk(ctx, connect.NewRequest(&storagev1.UpdateDiskRequest{
		DiskId:   diskID,
		MaxBytes: new(uint64(1 << 20)),
	}))
	testutil.RequireConnectError(t, shrinkErr, connect.CodeFailedPrecondition, "EINVAL")

	mount2, err := client.MountBranch(ctx, connect.NewRequest(&storagev1.MountBranchRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Force:  true,
	}))
	require.NoError(t, err)
	epoch2 := mount2.Msg.GetEpoch()
	require.Equal(t, epoch1+1, epoch2)

	_, staleRenewErr := client.RenewMount(ctx, connect.NewRequest(&storagev1.RenewMountRequest{
		DiskId:   diskID,
		Branch:   testutil.DefaultBranch,
		MountId:  mount1ID,
		ReadOnly: false,
		Epoch:    epoch1,
	}))
	testutil.RequireConnectError(t, staleRenewErr, connect.CodeFailedPrecondition, "EBUSY")

	_, _, fencedErr := ws1.Client.WriteWithOptions(ctx, bigIno, 0, []byte("stale"), disk.WriteOptions{})
	require.ErrorIs(t, fencedErr, disk.ErrStaleEpoch)

	_, busyDelErr := client.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	testutil.RequireConnectError(t, busyDelErr, connect.CodeAborted, "EBUSY")

	mountsResp, err := client.ListMounts(ctx, connect.NewRequest(&storagev1.ListMountsRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
	}))
	require.NoError(t, err)
	require.Len(t, mountsResp.Msg.GetMounts(), 2)
	require.True(t, slices.IsSortedFunc(mountsResp.Msg.GetMounts(), func(a, b *storagev1.MountLease) int {
		switch {
		case a.GetMountId() < b.GetMountId():
			return -1
		case a.GetMountId() > b.GetMountId():
			return 1
		default:
			return 0
		}
	}))

	evictResp, err := client.EvictMounts(ctx, connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: diskID}))
	require.NoError(t, err)
	require.Equal(t, uint32(2), evictResp.Msg.GetEvictedCount())
	require.Len(t, evictResp.Msg.GetUpdatedBranches(), 1)
	require.Equal(t, testutil.DefaultBranch, evictResp.Msg.GetUpdatedBranches()[0].GetName())
	require.Equal(t, epoch2+1, evictResp.Msg.GetUpdatedBranches()[0].GetWriterEpoch())

	_, err = client.DeleteDisk(ctx, connect.NewRequest(&storagev1.DeleteDiskRequest{DiskId: diskID}))
	require.NoError(t, err)
	_, getDeletedErr := client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
	testutil.RequireConnectError(t, getDeletedErr, connect.CodeNotFound, "ENOENT")
}

func TestStorageLive_OnlineForkBranchIsolationAndOrphanPreservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := testutil.NewStorageClient()

	created, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-live-branch-fork-%d", time.Now().UnixNano()),
		MaxBytes: 16 << 20,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	registerDiskCleanup(t, client, diskID)

	mainWS := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)

	sharedInode, err := mainWS.Client.Create(ctx, disk.RootIno, "shared.bin", 0o100644, 0, 0)
	require.NoError(t, err)
	sharedIno := sharedInode.Ino
	sharedPayload := bytes.Repeat([]byte("FORK-BASE-DATA-"), 4096)
	_, _, err = mainWS.Client.WriteWithOptions(ctx, sharedIno, 0, sharedPayload, disk.WriteOptions{})
	require.NoError(t, err)

	require.NoError(t, mainWS.Close(ctx))
	baseCmtResp, err := client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "commit shared base",
	}))
	require.NoError(t, err)

	mainWS = testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)

	orphanInode, err := mainWS.Client.Create(ctx, disk.RootIno, "orphan.bin", 0o100644, 0, 0)
	require.NoError(t, err)
	orphanIno := orphanInode.Ino
	orphanPayload := bytes.Repeat([]byte{0xEE}, 64*1024)
	_, _, err = mainWS.Client.WriteWithOptions(ctx, orphanIno, 0, orphanPayload, disk.WriteOptions{})
	require.NoError(t, err)
	require.NoError(t, mainWS.Client.Unlink(ctx, disk.RootIno, "orphan.bin", true))

	forkResp, err := client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "feat",
	}))
	require.NoError(t, err)
	require.Equal(t, "feat", forkResp.Msg.GetBranch().GetName())
	require.Equal(t, baseCmtResp.Msg.GetCommit().GetCommitId(), forkResp.Msg.GetBranch().GetHeadCommitId())

	mainMutated := []byte("MAIN-NEW-PAYLOAD-AFTER-FORK")
	_, _, err = mainWS.Client.WriteWithOptions(ctx, sharedIno, 0, mainMutated, disk.WriteOptions{})
	require.NoError(t, err)

	orphanRead, err := mainWS.Client.ReadInto(ctx, orphanIno, 0, len(orphanPayload), nil)
	require.NoError(t, err)
	require.Equal(t, orphanPayload, orphanRead)

	featWS := testutil.OpenWSChan(ctx, t, diskID, "feat", false, false)

	_, featOrphanErr := featWS.Client.GetAttr(ctx, orphanIno)
	require.ErrorIs(t, featOrphanErr, disk.ErrNotFound)

	_, featSharedInode, err := featWS.Client.Lookup(ctx, disk.RootIno, "shared.bin")
	require.NoError(t, err)
	featRead, err := featWS.Client.ReadInto(ctx, featSharedInode.Ino, 0, len(sharedPayload), nil)
	require.NoError(t, err)
	require.Equal(t, sharedPayload, featRead)

	mainNewFile, err := mainWS.Client.Create(ctx, disk.RootIno, "main-only.txt", 0o100644, 0, 0)
	require.NoError(t, err)
	featNewFile, err := featWS.Client.Create(ctx, disk.RootIno, "feat-only.txt", 0o100644, 0, 0)
	require.NoError(t, err)
	require.NotEqual(t, mainNewFile.Ino, featNewFile.Ino)

	_, _, featMissingMainErr := featWS.Client.Lookup(ctx, disk.RootIno, "main-only.txt")
	require.ErrorIs(t, featMissingMainErr, disk.ErrNotFound)

	_, _, mainMissingFeatErr := mainWS.Client.Lookup(ctx, disk.RootIno, "feat-only.txt")
	require.ErrorIs(t, mainMissingFeatErr, disk.ErrNotFound)

	mainMountID := mainWS.Mount.Mount.ID
	require.NoError(t, mainWS.Close(ctx))
	_, err = client.UnmountBranch(ctx, connect.NewRequest(&storagev1.UnmountBranchRequest{
		DiskId:  diskID,
		MountId: mainMountID,
	}))
	require.NoError(t, err)
	require.NoError(t, featWS.Close(ctx))
}

func TestStorageLive_CreateTmpfileLinkPromotionAndOrphanSweepOnRemount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := testutil.NewStorageClient()

	created, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-live-tmpfile-%d", time.Now().UnixNano()),
		MaxBytes: 16 << 20,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	registerDiskCleanup(t, client, diskID)

	ws1 := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)
	epoch1 := ws1.Mount.Mount.WriterEpoch
	require.Positive(t, epoch1)

	linkableInode, err := ws1.Client.CreateTmpfile(ctx, disk.RootIno, 0o100644, 0, 0, false)
	require.NoError(t, err)
	linkableIno := linkableInode.Ino
	require.NotZero(t, linkableIno)
	require.Zero(t, linkableInode.Nlink)
	require.Equal(t, uint32(0o100644), linkableInode.Mode)

	linkablePayload := bytes.Repeat([]byte{0xA5}, 8192)
	written, _, err := ws1.Client.WriteWithOptions(ctx, linkableIno, 0, linkablePayload, disk.WriteOptions{})
	require.NoError(t, err)
	require.Equal(t, len(linkablePayload), written)

	readBack, err := ws1.Client.ReadInto(ctx, linkableIno, 0, len(linkablePayload), nil)
	require.NoError(t, err)
	require.Equal(t, linkablePayload, readBack)

	linkedInode, err := ws1.Client.Link(ctx, linkableIno, disk.RootIno, "promoted.bin")
	require.NoError(t, err)
	require.Equal(t, linkableIno, linkedInode.Ino)
	require.Equal(t, uint32(1), linkedInode.Nlink)

	_, lookupInode, err := ws1.Client.Lookup(ctx, disk.RootIno, "promoted.bin")
	require.NoError(t, err)
	require.Equal(t, linkableIno, lookupInode.Ino)
	require.Equal(t, uint32(1), lookupInode.Nlink)
	require.Equal(t, uint64(len(linkablePayload)), lookupInode.Size)

	exclInode, err := ws1.Client.CreateTmpfile(ctx, disk.RootIno, 0o100600, 0, 0, true)
	require.NoError(t, err)
	exclIno := exclInode.Ino
	require.NotZero(t, exclIno)
	require.Zero(t, exclInode.Nlink)

	exclPayload := bytes.Repeat([]byte{0x5B}, 4096)
	_, _, err = ws1.Client.WriteWithOptions(ctx, exclIno, 0, exclPayload, disk.WriteOptions{})
	require.NoError(t, err)

	_, linkExclErr := ws1.Client.Link(ctx, exclIno, disk.RootIno, "exclusive.bin")
	require.ErrorIs(t, linkExclErr, disk.ErrNotFound)

	require.NoError(t, ws1.Client.PurgeOrphanInode(ctx, exclIno))

	_, err = ws1.Client.GetAttr(ctx, exclIno)
	require.ErrorIs(t, err, disk.ErrNotFound)

	lingeringInode, err := ws1.Client.CreateTmpfile(ctx, disk.RootIno, 0o100600, 0, 0, false)
	require.NoError(t, err)
	lingeringIno := lingeringInode.Ino
	require.NotZero(t, lingeringIno)

	_, _, err = ws1.Client.WriteWithOptions(ctx, lingeringIno, 0, bytes.Repeat([]byte{0x7C}, 2048), disk.WriteOptions{})
	require.NoError(t, err)

	ws2 := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, true)
	require.Equal(t, epoch1+1, ws2.Mount.Mount.WriterEpoch)

	_, err = ws2.Client.GetAttr(ctx, lingeringIno)
	require.ErrorIs(t, err, disk.ErrNotFound)

	promotedRead, err := client.ReadBranchNode(ctx, connect.NewRequest(&storagev1.ReadBranchNodeRequest{
		DiskId: diskID,
		Branch: testutil.DefaultBranch,
		Ino:    linkableIno,
		Offset: 0,
		Size:   uint32(len(linkablePayload)),
	}))
	require.NoError(t, err)
	require.Equal(t, linkablePayload, promotedRead.Msg.GetData())
	require.True(t, promotedRead.Msg.GetEof())
}

func TestStorageLive_Step28_30_31_MetadataQuotaExt4StatFSInstantUsedBytesAndGC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := testutil.NewStorageClient()

	const (
		twoMiB    = uint64(2 << 20)
		oneMiB    = uint64(1 << 20)
		threeMiB  = uint64(3 << 20)
		chunkSize = uint64(64 << 10)
	)
	metaBytes := func(name string) uint64 {
		return disk.MetadataBaseBytes + uint64(len(name))
	}
	quotaBytes := uint64(4<<20) + metaBytes("a.bin") + metaBytes("b.bin") + metaBytes("c.bin") + metaBytes("overflow.bin")

	created, err := client.CreateDisk(ctx, connect.NewRequest(&storagev1.CreateDiskRequest{
		Name:     fmt.Sprintf("e2e-step28-30-31-%d", time.Now().UnixNano()),
		MaxBytes: quotaBytes,
	}))
	require.NoError(t, err)
	diskID := created.Msg.GetDisk().GetDiskId()
	registerDiskCleanup(t, client, diskID)

	mainWS := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)

	payload := bytes.Repeat([]byte{0x5A, 0xA5, 0x3C, 0xC3}, int(chunkSize/4))
	createAndWrite := func(ws *testutil.WSChanSession, name string, size uint64) uint64 {
		t.Helper()
		inode, cErr := ws.Client.Create(ctx, disk.RootIno, name, 0o100644, 0, 0)
		require.NoError(t, cErr)
		for off := uint64(0); off < size; off += chunkSize {
			n := min(chunkSize, size-off)
			_, _, wErr := ws.Client.WriteWithOptions(ctx, inode.Ino, int64(off), payload[:n], disk.WriteOptions{})
			require.NoError(t, wErr)
		}
		return inode.Ino
	}

	assertDiskUsed := func(want uint64) {
		t.Helper()
		got, gErr := client.GetDisk(ctx, connect.NewRequest(&storagev1.GetDiskRequest{DiskId: diskID}))
		require.NoError(t, gErr)
		require.Equal(t, want, got.Msg.GetDisk().GetUsedBytes())
	}

	createAndWrite(mainWS, "temp.bin", oneMiB)
	assertDiskUsed(oneMiB + metaBytes("temp.bin"))
	require.NoError(t, mainWS.Client.Unlink(ctx, disk.RootIno, "temp.bin", false))
	assertDiskUsed(0)

	createAndWrite(mainWS, "a.bin", twoMiB)
	bIno := createAndWrite(mainWS, "b.bin", oneMiB)
	wantThree := threeMiB + metaBytes("a.bin") + metaBytes("b.bin")
	assertDiskUsed(wantThree)

	stBeforeFull, err := mainWS.Client.StatFS(ctx)
	require.NoError(t, err)
	frsize := uint64(stBeforeFull.Frsize)
	require.Equal(t, quotaBytes, stBeforeFull.TotalBytes)
	require.Equal(t, wantThree, stBeforeFull.UsedBytes)
	require.Equal(t, quotaBytes-wantThree, stBeforeFull.AvailBytes)
	require.Equal(t, quotaBytes/frsize, stBeforeFull.Blocks)

	createAndWrite(mainWS, "c.bin", oneMiB)
	wantFour := uint64(4<<20) + metaBytes("a.bin") + metaBytes("b.bin") + metaBytes("c.bin")
	assertDiskUsed(wantFour)

	overflowInode, err := mainWS.Client.Create(ctx, disk.RootIno, "overflow.bin", 0o100644, 0, 0)
	require.NoError(t, err)
	_, _, overflowErr := mainWS.Client.WriteWithOptions(ctx, overflowInode.Ino, 0, payload, disk.WriteOptions{})
	require.ErrorIs(t, overflowErr, disk.ErrNoSpace)

	_, _, err = mainWS.Client.WriteWithOptions(ctx, bIno, 0, payload, disk.WriteOptions{})
	require.NoError(t, err)

	require.NoError(t, mainWS.Close(ctx))

	cFullResp, err := client.CreateCommit(ctx, connect.NewRequest(&storagev1.CreateCommitRequest{
		DiskId:  diskID,
		Branch:  testutil.DefaultBranch,
		Message: "full-4m",
	}))
	require.NoError(t, err)
	initCommitID := cFullResp.Msg.GetCommit().GetParentId()

	mainWS = testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, false, false)

	require.NoError(t, mainWS.Client.Unlink(ctx, disk.RootIno, "a.bin", false))

	stAfterUnlink, err := mainWS.Client.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, quotaBytes, stAfterUnlink.TotalBytes)
	require.Equal(t, quotaBytes, stAfterUnlink.UsedBytes)
	require.Zero(t, stAfterUnlink.AvailBytes)
	require.Zero(t, stAfterUnlink.Bavail)
	assertDiskUsed(quotaBytes)

	require.NoError(t, mainWS.Close(ctx))

	_, err = client.ResetBranch(ctx, connect.NewRequest(&storagev1.ResetBranchRequest{
		DiskId:         diskID,
		Branch:         testutil.DefaultBranch,
		TargetCommitId: initCommitID,
	}))
	require.NoError(t, err)
	assertDiskUsed(quotaBytes)

	pruneResp, err := client.PruneCommits(ctx, connect.NewRequest(&storagev1.PruneCommitsRequest{
		DiskId: diskID,
	}))
	require.NoError(t, err)
	require.Equal(t, uint32(1), pruneResp.Msg.GetReclaimedCount())
	assertDiskUsed(0)

	roWS := testutil.OpenWSChan(ctx, t, diskID, testutil.DefaultBranch, true, false)
	stAfterPrune, err := roWS.Client.StatFS(ctx)
	require.NoError(t, err)
	require.Equal(t, quotaBytes, stAfterPrune.TotalBytes)
	require.Zero(t, stAfterPrune.UsedBytes)
	require.Equal(t, quotaBytes, stAfterPrune.AvailBytes)
	require.NoError(t, roWS.Close(ctx))

	_, err = client.ForkBranch(ctx, connect.NewRequest(&storagev1.ForkBranchRequest{
		DiskId:       diskID,
		SourceBranch: testutil.DefaultBranch,
		NewBranch:    "feat-drop",
	}))
	require.NoError(t, err)

	featWS := testutil.OpenWSChan(ctx, t, diskID, "feat-drop", false, false)
	createAndWrite(featWS, "feat.bin", oneMiB)
	assertDiskUsed(oneMiB + metaBytes("feat.bin"))

	require.NoError(t, featWS.Close(ctx))

	_, err = client.DeleteBranch(ctx, connect.NewRequest(&storagev1.DeleteBranchRequest{
		DiskId: diskID,
		Branch: "feat-drop",
	}))
	require.NoError(t, err)
	assertDiskUsed(0)

	metricsBody := getHTTPStatusAndBody(t, testutil.GetStorageAdminAddr()+"/metrics", http.StatusOK)
	require.Contains(t, metricsBody, "bowl_storage_logical_bytes")
	require.Contains(t, metricsBody, "bowl_storage_pack_physical_bytes")
}
