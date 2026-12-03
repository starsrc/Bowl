package cli

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
)

func newConnectReasonErr(t *testing.T, code connect.Code, reason, msg string) *connect.Error {
	t.Helper()
	connectErr := connect.NewError(code, errors.New(msg))
	detail, err := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Domain: "bowl.storage",
		Reason: reason,
	})
	require.NoError(t, err)
	connectErr.AddDetail(detail)
	return connectErr
}

func newSyncConflictConnectErr(t *testing.T, conflicts ...*storagev1.SyncBranchConflict) *connect.Error {
	t.Helper()
	connectErr := newConnectReasonErr(t, connect.CodeAborted, "ECONFLICT", "sync conflict")
	reportDetail, err := connect.NewErrorDetail(&storagev1.SyncConflictReport{
		Conflicts: conflicts,
	})
	require.NoError(t, err)
	connectErr.AddDetail(reportDetail)
	return connectErr
}

func TestDiskBindSync_GivenBindUnbindAndTimeout_SendsExpectedRPCAndRequiresUnbindConfirm(t *testing.T) {
	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "bind-sync")
	requireCLIError2(t, "invalid disk-id", "disk", "bind-sync", "not-a-uuid")
	requireCLIError2(t, "invalid --timeout", "disk", "bind-sync", testDiskID1, "--timeout", "0s")
	requireCLIError2(t, "invalid --timeout", "disk", "bind-sync", testDiskID1, "--timeout", "-5s")

	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "sync-target", 2<<30, 0)
	setDiskStorageFake(rt, storage)

	beforeBind := time.Now()
	code, out, errOut := runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Contains(t, out, "Disk ID:        "+testDiskID1)
	require.Contains(t, out, "Sync Bound:     true")
	require.NotNil(t, storage.lastBindSyncReq)
	require.True(t, storage.lastBindSyncReq.GetBound())
	require.False(t, storage.lastBindSyncReq.GetAttachRemote())
	require.True(t, storage.lastHasDeadline)
	require.Greater(t, storage.lastRPCDeadline.Sub(beforeBind), 14*time.Minute)

	beforeCustom := time.Now()
	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1, "--timeout", "2m", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &dj))
	require.True(t, dj.SyncBound)
	require.True(t, storage.lastHasDeadline)
	remaining := storage.lastRPCDeadline.Sub(beforeCustom)
	require.Greater(t, remaining, 1*time.Minute)
	require.Less(t, remaining, 3*time.Minute)

	callsBeforeCancel := storage.bindSyncCalls
	setDiskStdin(rt, strings.NewReader("n\n"))
	code, out, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1, "--unbind")
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "meta:sync_state")
	require.Contains(t, errOut, "remote S3 objects")
	require.Contains(t, errOut, "Operation canceled")
	require.Equal(t, callsBeforeCancel, storage.bindSyncCalls)

	setDiskStdin(rt, strings.NewReader("y\n"))
	code, out, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1, "--unbind")
	require.Equal(t, 0, code, errOut)
	require.Contains(t, errOut, "meta:sync_state")
	require.Contains(t, out, "Sync Bound:     false")
	require.False(t, storage.lastBindSyncReq.GetBound())
	require.False(t, storage.lastBindSyncReq.GetAttachRemote())

	storage.setDiskSyncBound(testDiskID1, true)
	code, jsonOut, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1, "--unbind", "--yes", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &dj))
	require.False(t, dj.SyncBound)

	storage.forcedErr["BindDiskSync"] = newConnectReasonErr(t, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED", "sync not configured")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "STORAGE_S3_")

	storage.forcedErr["BindDiskSync"] = newConnectReasonErr(t, connect.CodeAborted, "EBUSY", "disk in sync")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1)
	require.Equal(t, 1, code)
	require.NotContains(t, errOut, "before deleting")
	require.Contains(t, errOut, "sync/GC")

	storage.forcedErr["BindDiskSync"] = connect.NewError(connect.CodeDeadlineExceeded, errors.New("deadline exceeded"))
	code, _, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "--timeout")
	require.Contains(t, errOut, "retry")
}

func TestDiskAttach_GivenValidRemoteDiskAndErrors_RendersDiskAndInitialSyncAndMapsConflicts(t *testing.T) {
	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "attach")
	requireCLIError2(t, "invalid disk-id", "disk", "attach", testNilUUID, "--size", "1GiB")
	requireCLIError2(t, "--size is required", "disk", "attach", testDiskID1)
	requireCLIError2(t, "invalid --size", "disk", "attach", testDiskID1, "--size", "bad")
	requireCLIError2(t, "cannot exceed 255 bytes", "disk", "attach", testDiskID1, "--size", "1GiB", "--name", strings.Repeat("a", 256))
	requireCLIError2(t, "cannot contain NUL", "disk", "attach", testDiskID1, "--size", "1GiB", "--name", "bad\x00name")
	requireCLIError2(t, "invalid --timeout", "disk", "attach", testDiskID1, "--size", "1GiB", "--timeout", "0s")

	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.bindSyncInitialSync = &storagev1.SyncDiskResponse{
		CommitsPulled:      3,
		CommitsPushed:      0,
		CommitsReplaced:    1,
		CommitsPrunedLocal: 0,
		LocalPacksDeleted:  2,
		ManifestEtag:       "etag-init-1",
		ResurrectedBranches: []*storagev1.ResurrectedBranch{
			{
				Branch:              "main",
				CommitId:            fakeCommitUUID(10),
				Direction:           storagev1.ResurrectDirection_RESURRECT_DIRECTION_REMOTE_TO_LOCAL,
				AncestorCloneRescue: true,
			},
		},
	}
	setDiskStorageFake(rt, storage)

	beforeAttach := time.Now()
	code, out, errOut := runCLIWithRuntime(rt, "disk", "attach", testDiskID1, "--size", "4GiB", "--name", "peer-disk", "--timeout", "5m")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.NotNil(t, storage.lastBindSyncReq)
	require.True(t, storage.lastBindSyncReq.GetBound())
	require.True(t, storage.lastBindSyncReq.GetAttachRemote())
	require.Equal(t, uint64(4<<30), storage.lastBindSyncReq.GetMaxBytes())
	require.Equal(t, "peer-disk", storage.lastBindSyncReq.GetName())
	require.True(t, storage.lastHasDeadline)
	remaining := storage.lastRPCDeadline.Sub(beforeAttach)
	require.Greater(t, remaining, 4*time.Minute)
	require.Less(t, remaining, 6*time.Minute)
	require.Contains(t, out, "Disk ID:        "+testDiskID1)
	require.Contains(t, out, "Sync Bound:     true")
	require.Contains(t, out, "Commits Pulled:       3")
	require.Contains(t, out, "Manifest ETag:        etag-init-1")
	require.Contains(t, out, "remote_to_local")
	require.Contains(t, out, fakeCommitUUID(10))

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "attach", testDiskID2, "--size", "2GiB", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Nil(t, storage.lastBindSyncReq.Name)
	var attachMap struct {
		DiskID      string         `json:"disk_id"`
		Disk        map[string]any `json:"disk"`
		InitialSync struct {
			CommitsPulled       uint64 `json:"commits_pulled"`
			CommitsReplaced     uint64 `json:"commits_replaced"`
			LocalPacksDeleted   uint64 `json:"local_packs_deleted"`
			ManifestETag        string `json:"manifest_etag"`
			ResurrectedBranches []struct {
				Branch              string `json:"branch"`
				CommitID            string `json:"commit_id"`
				Direction           string `json:"direction"`
				AncestorCloneRescue bool   `json:"ancestor_clone_rescue"`
			} `json:"resurrected_branches"`
		} `json:"initial_sync"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &attachMap))
	require.Equal(t, testDiskID2, attachMap.DiskID)
	require.Equal(t, true, attachMap.Disk["sync_bound"])
	require.Equal(t, uint64(3), attachMap.InitialSync.CommitsPulled)
	require.Equal(t, "etag-init-1", attachMap.InitialSync.ManifestETag)
	require.Len(t, attachMap.InitialSync.ResurrectedBranches, 1)
	require.Equal(t, "remote_to_local", attachMap.InitialSync.ResurrectedBranches[0].Direction)
	require.True(t, attachMap.InitialSync.ResurrectedBranches[0].AncestorCloneRescue)

	code, _, errOut = runCLIWithRuntime(rt, "disk", "attach", testDiskID1, "--size", "1GiB")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "already exists")

	storage.forcedErr["BindDiskSync"] = newSyncConflictConnectErr(t, &storagev1.SyncBranchConflict{
		Branch:         "main",
		Kind:           storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED,
		BaseCommitId:   fakeCommitUUID(1),
		LocalCommitId:  fakeCommitUUID(2),
		RemoteCommitId: fakeCommitUUID(3),
	})
	code, out, errOut = runCLIWithRuntime(rt, "disk", "attach", testDiskID1, "--size", "1GiB")
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "ECONFLICT")
	require.Contains(t, errOut, "diverged")
	require.Contains(t, errOut, "bowl disk sync "+testDiskID1+" --prefer-local")
	require.Contains(t, errOut, "--prefer-remote")

	code, jsonOut, errOut = runCLIWithRuntime(rt, "disk", "attach", testDiskID1, "--size", "1GiB", "--json")
	require.Equal(t, 1, code)
	require.Empty(t, errOut)
	var conflictMap struct {
		DiskID         string                  `json:"disk_id"`
		ConflictReport *syncConflictReportJSON `json:"conflict_report"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &conflictMap))
	require.Equal(t, testDiskID1, conflictMap.DiskID)
	require.NotNil(t, conflictMap.ConflictReport)
	require.Len(t, conflictMap.ConflictReport.Conflicts, 1)
	require.Equal(t, "diverged", conflictMap.ConflictReport.Conflicts[0].Kind)

	storage.forcedErr["BindDiskSync"] = connect.NewError(connect.CodeNotFound, errors.New("manifest not found"))
	code, _, errOut = runCLIWithRuntime(rt, "disk", "attach", testDiskID1, "--size", "1GiB")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "manifest")
}

func TestDiskSync_GivenPoliciesResurrectionsAndConflicts_RendersSummaryAndRecoveryCommands(t *testing.T) {
	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "sync")
	requireCLIError2(t, "invalid disk-id", "disk", "sync", "bad")
	requireCLIError2(t, "cannot be used together", "disk", "sync", testDiskID1, "--prefer-local", "--prefer-remote")
	requireCLIError2(t, "invalid --timeout", "disk", "sync", testDiskID1, "--timeout", "0s")

	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "sync-disk", 2<<30, 0)
	storage.setDiskSyncBound(testDiskID1, true)
	storage.syncDiskResponse = &storagev1.SyncDiskResponse{
		CommitsPulled:      4,
		CommitsPushed:      2,
		CommitsReplaced:    1,
		CommitsPrunedLocal: 3,
		LocalPacksDeleted:  5,
		ManifestEtag:       "etag-sync-9",
		ResurrectedBranches: []*storagev1.ResurrectedBranch{
			{
				Branch:              "feat",
				CommitId:            fakeCommitUUID(20),
				Direction:           storagev1.ResurrectDirection_RESURRECT_DIRECTION_LOCAL_TO_REMOTE,
				AncestorCloneRescue: false,
			},
			{
				Branch:              "hotfix",
				CommitId:            fakeCommitUUID(21),
				Direction:           storagev1.ResurrectDirection_RESURRECT_DIRECTION_REMOTE_TO_LOCAL,
				AncestorCloneRescue: true,
			},
		},
	}
	setDiskStorageFake(rt, storage)

	beforeSync := time.Now()
	code, out, errOut := runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Equal(t, storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT, storage.lastSyncDiskReq.GetConflictPolicy())
	require.True(t, storage.lastHasDeadline)
	require.Greater(t, storage.lastRPCDeadline.Sub(beforeSync), 14*time.Minute)
	require.Contains(t, out, "Disk ID:              "+testDiskID1)
	require.Contains(t, out, "Commits Pulled:       4")
	require.Contains(t, out, "Commits Pushed:       2")
	require.Contains(t, out, "Commits Replaced:     1")
	require.Contains(t, out, "Commits Pruned Local: 3")
	require.Contains(t, out, "Local Packs Deleted:  5")
	require.Contains(t, out, "Manifest ETag:        etag-sync-9")
	require.Contains(t, out, "feat")
	require.Contains(t, out, "local_to_remote")
	require.Contains(t, out, "hotfix")
	require.Contains(t, out, "remote_to_local")

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "sync", testDiskID1, "--prefer-local", "--timeout", "3m", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Equal(t, storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_LOCAL, storage.lastSyncDiskReq.GetConflictPolicy())
	var syncRes struct {
		DiskID              string                  `json:"disk_id"`
		CommitsPulled       uint64                  `json:"commits_pulled"`
		CommitsPushed       uint64                  `json:"commits_pushed"`
		CommitsReplaced     uint64                  `json:"commits_replaced"`
		CommitsPrunedLocal  uint64                  `json:"commits_pruned_local"`
		LocalPacksDeleted   uint64                  `json:"local_packs_deleted"`
		ManifestETag        string                  `json:"manifest_etag"`
		ResurrectedBranches []resurrectedBranchJSON `json:"resurrected_branches"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &syncRes))
	require.Equal(t, testDiskID1, syncRes.DiskID)
	require.Equal(t, uint64(4), syncRes.CommitsPulled)
	require.Equal(t, uint64(2), syncRes.CommitsPushed)
	require.Equal(t, uint64(1), syncRes.CommitsReplaced)
	require.Equal(t, uint64(3), syncRes.CommitsPrunedLocal)
	require.Equal(t, uint64(5), syncRes.LocalPacksDeleted)
	require.Equal(t, "etag-sync-9", syncRes.ManifestETag)
	require.Len(t, syncRes.ResurrectedBranches, 2)
	require.Equal(t, "local_to_remote", syncRes.ResurrectedBranches[0].Direction)
	require.True(t, syncRes.ResurrectedBranches[1].AncestorCloneRescue)

	code, _, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1, "--prefer-remote")
	require.Equal(t, 0, code, errOut)
	require.Equal(t, storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE, storage.lastSyncDiskReq.GetConflictPolicy())

	storage.forcedErr["SyncDisk"] = newSyncConflictConnectErr(t,
		&storagev1.SyncBranchConflict{
			Branch:         "wip",
			Kind:           storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIRTY_WORK_LAYER,
			BaseCommitId:   fakeCommitUUID(1),
			LocalCommitId:  fakeCommitUUID(2),
			RemoteCommitId: fakeCommitUUID(3),
		},
		&storagev1.SyncBranchConflict{
			Branch:         "main",
			Kind:           storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED,
			BaseCommitId:   fakeCommitUUID(4),
			LocalCommitId:  fakeCommitUUID(5),
			RemoteCommitId: fakeCommitUUID(6),
		},
	)
	code, out, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "ECONFLICT")
	require.Contains(t, errOut, "dirty_work_layer")
	require.Contains(t, errOut, "diverged")
	require.Contains(t, errOut, fakeCommitUUID(5))
	require.Contains(t, errOut, fakeCommitUUID(6))
	require.Contains(t, errOut, `bowl commit create -d `+testDiskID1+` --branch wip -m "..."`)
	require.Contains(t, errOut, "bowl disk sync "+testDiskID1+" --prefer-local")
	require.Contains(t, errOut, "--prefer-remote")

	code, jsonOut, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1, "--json")
	require.Equal(t, 1, code)
	require.Empty(t, errOut)
	var conflictRes struct {
		DiskID         string                  `json:"disk_id"`
		ConflictReport *syncConflictReportJSON `json:"conflict_report"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &conflictRes))
	require.Equal(t, testDiskID1, conflictRes.DiskID)
	require.NotNil(t, conflictRes.ConflictReport)
	require.Len(t, conflictRes.ConflictReport.Conflicts, 2)
	require.Equal(t, "dirty_work_layer", conflictRes.ConflictReport.Conflicts[0].Kind)
	require.Equal(t, "diverged", conflictRes.ConflictReport.Conflicts[1].Kind)

	storage.forcedErr["SyncDisk"] = newConnectReasonErr(t, connect.CodeFailedPrecondition, "ENOTSYNCBOUND", "not sync bound")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "bowl disk bind-sync "+testDiskID1)

	storage.forcedErr["SyncDisk"] = newConnectReasonErr(t, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED", "sync not configured")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "STORAGE_S3_")

	storage.forcedErr["SyncDisk"] = newConnectReasonErr(t, connect.CodeAborted, "EBUSY", "disk mounted")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 1, code)
	require.NotContains(t, errOut, "before deleting")
	require.Contains(t, errOut, "sync/GC")

	storage.forcedErr["SyncDisk"] = connect.NewError(connect.CodeDeadlineExceeded, errors.New("deadline exceeded"))
	code, _, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "--timeout")
}

func TestDiskGC_GivenModesPreGCSyncConflictsAndLockErrors_RendersExpectedOutputs(t *testing.T) {
	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "gc")
	requireCLIError2(t, "invalid disk-id", "disk", "gc", "bad")
	requireCLIError2(t, "cannot be used together", "disk", "gc", testDiskID1, "--prefer-local", "--prefer-remote")
	requireCLIError2(t, "invalid --timeout", "disk", "gc", testDiskID1, "--timeout", "-1s")

	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "gc-disk", 2<<30, 0)
	storage.setDiskSyncBound(testDiskID1, true)
	storage.runDiskGCResponse = &storagev1.RunDiskGCResponse{
		Mode:                 storagev1.GCMode_GC_MODE_GLOBAL_S3,
		CommitsPruned:        7,
		LocalPacksReaped:     3,
		LocalBytesReclaimed:  4096,
		RemoteObjectsDeleted: 11,
		OrphansDeleted:       2,
		ManifestEtag:         "etag-gc-3",
		PreGcSync: &storagev1.SyncDiskResponse{
			CommitsPulled:     1,
			CommitsPushed:     2,
			ManifestEtag:      "etag-pre-gc",
			LocalPacksDeleted: 1,
		},
	}
	setDiskStorageFake(rt, storage)

	beforeGC := time.Now()
	code, out, errOut := runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.False(t, storage.lastRunDiskGCReq.GetLocalOnly())
	require.Equal(t, storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT, storage.lastRunDiskGCReq.GetConflictPolicy())
	require.True(t, storage.lastHasDeadline)
	require.Greater(t, storage.lastRPCDeadline.Sub(beforeGC), 14*time.Minute)
	require.Contains(t, out, "Disk ID:                "+testDiskID1)
	require.Contains(t, out, "Mode:                   global_s3")
	require.Contains(t, out, "Commits Pruned:         7")
	require.Contains(t, out, "Local Packs Reaped:     3")
	require.Contains(t, out, "Local Bytes Reclaimed:  4096")
	require.Contains(t, out, "Remote Objects Deleted: 11")
	require.Contains(t, out, "Orphans Deleted:        2")
	require.Contains(t, out, "Manifest ETag:          etag-gc-3")
	require.Contains(t, out, "Pre-GC Sync:")
	require.Contains(t, out, "Commits Pulled:       1")
	require.Contains(t, out, "Commits Pushed:       2")

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "gc", testDiskID1, "--prefer-remote", "--timeout", "4m", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Equal(t, storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE, storage.lastRunDiskGCReq.GetConflictPolicy())
	var gcRes struct {
		DiskID               string           `json:"disk_id"`
		Mode                 string           `json:"mode"`
		CommitsPruned        uint64           `json:"commits_pruned"`
		LocalPacksReaped     uint64           `json:"local_packs_reaped"`
		LocalBytesReclaimed  uint64           `json:"local_bytes_reclaimed"`
		RemoteObjectsDeleted uint64           `json:"remote_objects_deleted"`
		OrphansDeleted       uint64           `json:"orphans_deleted"`
		ManifestETag         string           `json:"manifest_etag"`
		PreGCSync            *syncSummaryJSON `json:"pre_gc_sync"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &gcRes))
	require.Equal(t, testDiskID1, gcRes.DiskID)
	require.Equal(t, "global_s3", gcRes.Mode)
	require.Equal(t, uint64(7), gcRes.CommitsPruned)
	require.Equal(t, uint64(3), gcRes.LocalPacksReaped)
	require.Equal(t, uint64(4096), gcRes.LocalBytesReclaimed)
	require.Equal(t, uint64(11), gcRes.RemoteObjectsDeleted)
	require.Equal(t, uint64(2), gcRes.OrphansDeleted)
	require.Equal(t, "etag-gc-3", gcRes.ManifestETag)
	require.NotNil(t, gcRes.PreGCSync)
	require.Equal(t, uint64(2), gcRes.PreGCSync.CommitsPushed)

	storage.runDiskGCResponse = nil
	code, jsonOut, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1, "--local-only", "--prefer-local", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.True(t, storage.lastRunDiskGCReq.GetLocalOnly())
	require.Equal(t, storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_LOCAL, storage.lastRunDiskGCReq.GetConflictPolicy())
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &gcRes))
	require.Equal(t, "local_work_only", gcRes.Mode)

	storage.setDiskSyncBound(testDiskID1, false)
	code, jsonOut, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1, "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &gcRes))
	require.Equal(t, "local_full", gcRes.Mode)

	storage.forcedErr["RunDiskGC"] = newSyncConflictConnectErr(t, &storagev1.SyncBranchConflict{
		Branch:         "main",
		Kind:           storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIRTY_WORK_LAYER,
		LocalCommitId:  fakeCommitUUID(8),
		RemoteCommitId: fakeCommitUUID(9),
	})
	code, out, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "ECONFLICT")
	require.Contains(t, errOut, "dirty_work_layer")
	require.Contains(t, errOut, `bowl commit create -d `+testDiskID1+` --branch main -m "..."`)

	code, jsonOut, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1, "--json")
	require.Equal(t, 1, code)
	require.Empty(t, errOut)
	var conflictRes struct {
		DiskID         string                  `json:"disk_id"`
		ConflictReport *syncConflictReportJSON `json:"conflict_report"`
	}
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &conflictRes))
	require.NotNil(t, conflictRes.ConflictReport)
	require.Len(t, conflictRes.ConflictReport.Conflicts, 1)
	require.Equal(t, "dirty_work_layer", conflictRes.ConflictReport.Conflicts[0].Kind)

	storage.forcedErr["RunDiskGC"] = newConnectReasonErr(t, connect.CodeAborted, "EGCLOCKED", "gc lock held")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "global GC lock")
	require.Contains(t, errOut, "retry later")

	storage.forcedErr["RunDiskGC"] = newConnectReasonErr(t, connect.CodeDeadlineExceeded, "EGCTIMEOUT", "gc lock deadline exceeded")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "global GC lock hold deadline")
	require.Contains(t, errOut, "safe to retry")

	storage.forcedErr["RunDiskGC"] = connect.NewError(connect.CodeDeadlineExceeded, errors.New("rpc deadline exceeded"))
	code, _, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "--timeout")

	storage.forcedErr["RunDiskGC"] = newConnectReasonErr(t, connect.CodeFailedPrecondition, "ESYNCUNCONFIGURED", "sync not configured")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "STORAGE_S3_")

	storage.forcedErr["RunDiskGC"] = newConnectReasonErr(t, connect.CodeAborted, "EBUSY", "disk mounted")
	code, _, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 1, code)
	require.NotContains(t, errOut, "before deleting")
	require.Contains(t, errOut, "sync/GC")
}

func TestDiskSyncSubcommands_GivenHelpAndOTelTracer_RegistersCommandsAndEmitsSpans(t *testing.T) {
	for _, sub := range []string{"attach", "bind-sync", "sync", "gc"} {
		requireHelpExit0(t, sub, "disk", "--help")
		requireHelpExit0(t, "bowl disk "+sub, "help", "disk", sub)
	}

	exporter := setupDiskTestTracer(t)
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	setDiskStorageFake(rt, storage)

	exporter.Reset()
	code, _, errOut := runCLIWithRuntime(rt, "disk", "attach", testDiskID1, "--size", "1GiB")
	require.Equal(t, 0, code, errOut)
	attachSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.attach")
	require.Contains(t, storage.lastTraceparent, attachSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "bind-sync", testDiskID1)
	require.Equal(t, 0, code, errOut)
	bindSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.bind_sync")
	require.Contains(t, storage.lastTraceparent, bindSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "sync", testDiskID1)
	require.Equal(t, 0, code, errOut)
	syncSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.sync")
	require.Contains(t, storage.lastTraceparent, syncSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "gc", testDiskID1)
	require.Equal(t, 0, code, errOut)
	gcSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.gc")
	require.Contains(t, storage.lastTraceparent, gcSpan.SpanContext.TraceID().String())
}
