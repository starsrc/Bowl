package server_test

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/services/storage/internal/server"
)

const (
	testValidDiskID    = "11111111-1111-7111-8111-111111111111"
	testValidMountID   = "22222222-2222-7222-8222-222222222222"
	testValidCommitID1 = "33333333-3333-7333-8333-333333333333"
	testValidCommitID2 = "44444444-4444-7444-8444-444444444444"
	testNilUUID        = "00000000-0000-0000-0000-000000000000"
	testBranchMain     = "main"
	testBranchFeat     = "feat"
	testOverMaxInt64   = uint64(math.MaxInt64) + 1
	testMaxReadWrite   = 4 << 20
)

func requireValidationErrorInfo(t *testing.T, st *status.Status, wantReason string) {
	t.Helper()
	require.NotNil(t, st, "gRPC status must not be nil")
	require.Equal(t, codes.InvalidArgument, st.Code(), "gRPC code want=%s, got=%s", codes.InvalidArgument, st.Code())
	details := st.Details()
	require.Len(t, details, 1, "ErrorInfo details len want=1, got=%d", len(details))
	info, ok := details[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "detail type want=*errdetails.ErrorInfo, got=%T", details[0])
	require.Equal(t, server.ErrorDomain, info.GetDomain(), "ErrorInfo.Domain want=%s, got=%s", server.ErrorDomain, info.GetDomain())
	require.Equal(t, wantReason, info.GetReason(), "ErrorInfo.Reason want=%s, got=%s", wantReason, info.GetReason())
}

func runValidationSubtests[T any](t *testing.T, cases []T, nameFn func(T) string, runFn func(*testing.T, T)) {
	t.Helper()
	for _, tc := range cases {
		t.Run(nameFn(tc), func(t *testing.T) {
			runFn(t, tc)
		})
	}
}

func assertValidationReason(t *testing.T, err error, wantReason string) {
	t.Helper()
	require.Error(t, err, "expected validation failure with reason %s, got nil", wantReason)

	var pvErr *protovalidate.ValidationError
	require.ErrorAs(t, err, &pvErr, "errors.As must unwrap *protovalidate.ValidationError")

	reason, ok := server.ErrnoReason(err)
	require.True(t, ok, "server.ErrnoReason must recognize validation error: %v", err)
	require.Equal(t, wantReason, reason, "ErrnoReason want=%s, got=%s", wantReason, reason)

	requireValidationErrorInfo(t, server.ToStatus(err), wantReason)

	grpcStatus, ok := status.FromError(err)
	require.True(t, ok, "validation error must implement GRPCStatus(): %v", err)
	requireValidationErrorInfo(t, grpcStatus, wantReason)

	connectErr := server.ToConnectError(err)
	require.Error(t, connectErr)
	info := server.ExtractErrorInfo(connectErr)
	require.NotNil(t, info)
	require.Equal(t, wantReason, info.GetReason())
	require.Equal(t, server.ErrorDomain, info.GetDomain())
}

func TestStorageValidator_GivenValidExtremeRequests_WhenValidated_ThenSucceeds(t *testing.T) {
	v, err := server.NewStorageValidator()
	require.NoError(t, err)

	now := timestamppb.Now()
	maxInt := uint64(math.MaxInt64)
	renamed := "renamed"
	maxBytes := uint64(1 << 30)

	validDisk := &storagev1.Disk{
		DiskId:        testValidDiskID,
		Name:          "root-disk",
		DefaultBranch: testBranchMain,
		MaxBytes:      maxBytes,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	validBranch := &storagev1.Branch{
		DiskId:       testValidDiskID,
		Name:         testBranchFeat,
		HeadCommitId: testValidCommitID2,
		WriterEpoch:  1,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	validCommit := &storagev1.Commit{
		DiskId:    testValidDiskID,
		CommitId:  testValidCommitID2,
		ParentId:  testValidCommitID1,
		Kind:      storagev1.CommitKind_COMMIT_KIND_MANUAL,
		Message:   "manual commit",
		CreatedAt: now,
	}

	type validCase struct {
		name string
		msg  proto.Message
	}
	cases := []validCase{
		{
			name: "mount_branch_ro",
			msg:  &storagev1.MountBranchRequest{DiskId: testValidDiskID, Branch: testBranchMain, ReadOnly: true},
		},
		{
			name: "renew_mount_ro",
			msg:  &storagev1.RenewMountRequest{DiskId: testValidDiskID, Branch: testBranchMain, MountId: testValidMountID, ReadOnly: true, Epoch: 0},
		},
		{
			name: "renew_mount_rw",
			msg:  &storagev1.RenewMountRequest{DiskId: testValidDiskID, Branch: testBranchMain, MountId: testValidMountID, ReadOnly: false, Epoch: 1},
		},
		{
			name: "unmount_branch_valid",
			msg:  &storagev1.UnmountBranchRequest{DiskId: testValidDiskID, MountId: testValidMountID},
		},
		{
			name: "list_mounts_whole_disk_valid",
			msg:  &storagev1.ListMountsRequest{DiskId: testValidDiskID},
		},
		{
			name: "list_mounts_branch_valid",
			msg:  &storagev1.ListMountsRequest{DiskId: testValidDiskID, Branch: testBranchMain},
		},
		{
			name: "evict_mounts_all_valid",
			msg:  &storagev1.EvictMountsRequest{DiskId: testValidDiskID},
		},
		{
			name: "evict_mounts_single_valid",
			msg:  &storagev1.EvictMountsRequest{DiskId: testValidDiskID, Branch: testBranchMain, MountId: new(testValidMountID)},
		},
		{
			name: "create_disk_valid",
			msg:  &storagev1.CreateDiskRequest{Name: "disk", MaxBytes: maxBytes},
		},
		{
			name: "get_disk_valid",
			msg:  &storagev1.GetDiskRequest{DiskId: testValidDiskID},
		},
		{
			name: "list_disks_max_page_size",
			msg:  &storagev1.ListDisksRequest{PageSize: 1000, PageToken: "next"},
		},
		{
			name: "update_disk_name_only",
			msg:  &storagev1.UpdateDiskRequest{DiskId: testValidDiskID, Name: &renamed},
		},
		{
			name: "update_disk_max_bytes_only",
			msg:  &storagev1.UpdateDiskRequest{DiskId: testValidDiskID, MaxBytes: &maxBytes},
		},
		{
			name: "delete_disk_valid",
			msg:  &storagev1.DeleteDiskRequest{DiskId: testValidDiskID},
		},
		{
			name: "disk_entity",
			msg:  validDisk,
		},
		{
			name: "fork_branch_valid",
			msg:  &storagev1.ForkBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchMain, NewBranch: testBranchFeat},
		},
		{
			name: "fork_branch_from_commit_valid",
			msg:  &storagev1.ForkBranchRequest{DiskId: testValidDiskID, NewBranch: testBranchFeat, FromCommitId: testValidCommitID1},
		},
		{
			name: "fork_branch_response",
			msg:  &storagev1.ForkBranchResponse{Branch: validBranch},
		},
		{
			name: "commit_entity",
			msg:  validCommit,
		},
		{
			name: "list_branches_valid",
			msg:  &storagev1.ListBranchesRequest{DiskId: testValidDiskID},
		},
		{
			name: "delete_branch_valid",
			msg:  &storagev1.DeleteBranchRequest{DiskId: testValidDiskID, Branch: testBranchFeat},
		},
		{
			name: "reset_branch_valid",
			msg:  &storagev1.ResetBranchRequest{DiskId: testValidDiskID, Branch: testBranchFeat, TargetCommitId: testValidCommitID1},
		},
		{
			name: "merge_branch_valid",
			msg: &storagev1.MergeBranchRequest{
				DiskId:         testValidDiskID,
				SourceBranch:   testBranchFeat,
				TargetBranch:   testBranchMain,
				Strategy:       storagev1.MergeStrategy_MERGE_STRATEGY_THEIRS,
				PathStrategies: map[string]storagev1.MergeStrategy{"a/b": storagev1.MergeStrategy_MERGE_STRATEGY_OURS},
				NoFastForward:  true,
				Message:        "merge feat",
			},
		},
		{
			name: "create_commit_valid",
			msg:  &storagev1.CreateCommitRequest{DiskId: testValidDiskID, Branch: testBranchMain, Message: strings.Repeat("m", 4096)},
		},
		{
			name: "list_commits_valid",
			msg:  &storagev1.ListCommitsRequest{DiskId: testValidDiskID, Kind: storagev1.CommitKind_COMMIT_KIND_MANUAL, PageSize: 1000},
		},
		{
			name: "delete_commit_valid",
			msg:  &storagev1.DeleteCommitRequest{DiskId: testValidDiskID, CommitId: testValidCommitID2},
		},
		{
			name: "prune_commits_valid",
			msg:  &storagev1.PruneCommitsRequest{DiskId: testValidDiskID},
		},
		{
			name: "read_commit_node_valid",
			msg:  &storagev1.ReadCommitNodeRequest{DiskId: testValidDiskID, CommitId: testValidCommitID1, Ino: 2, Offset: 0, Size: testMaxReadWrite},
		},
		{
			name: "read_branch_node_valid_max_fields",
			msg:  &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: testBranchMain, Ino: maxInt, Offset: maxInt, Size: testMaxReadWrite},
		},
		{
			name: "diff_branches_valid",
			msg:  &storagev1.DiffBranchesRequest{DiskId: testValidDiskID, SourceBranch: testBranchFeat, TargetBranch: testBranchMain, PageSize: 1000},
		},
		{
			name: "diff_commits_valid",
			msg:  &storagev1.DiffCommitsRequest{DiskId: testValidDiskID, BaseCommitId: testValidCommitID1, SourceCommitId: testValidCommitID2, PageSize: 1000},
		},
		{
			name: "diff_work_valid",
			msg:  &storagev1.DiffWorkRequest{DiskId: testValidDiskID, Branch: testBranchMain, PageSize: 1000},
		},
	}

	runValidationSubtests(t, cases, func(tc validCase) string { return tc.name }, func(t *testing.T, tc validCase) {
		require.NoError(t, v.Validate(tc.msg), "valid extreme request %s must pass", tc.name)
	})
}

func TestStorageValidator_GivenInvalidNames_WhenValidated_ThenMapsErrnoReason(t *testing.T) {
	v, err := server.NewStorageValidator()
	require.NoError(t, err)

	long256Str := strings.Repeat("a", 256)

	type reasonCase struct {
		name       string
		msg        proto.Message
		wantReason string
	}
	cases := []reasonCase{
		{name: "create_disk_name_too_long", msg: &storagev1.CreateDiskRequest{Name: long256Str, MaxBytes: 1}, wantReason: server.ReasonNameTooLong},
		{name: "create_disk_name_has_nul", msg: &storagev1.CreateDiskRequest{Name: "a\x00b", MaxBytes: 1}, wantReason: server.ReasonInvalidArgument},
		{name: "update_disk_name_too_long", msg: &storagev1.UpdateDiskRequest{DiskId: testValidDiskID, Name: &long256Str}, wantReason: server.ReasonNameTooLong},
		{name: "update_disk_name_has_nul", msg: &storagev1.UpdateDiskRequest{DiskId: testValidDiskID, Name: new("a\x00b")}, wantReason: server.ReasonInvalidArgument},
	}

	runValidationSubtests(t, cases, func(tc reasonCase) string { return tc.name }, func(t *testing.T, tc reasonCase) {
		assertValidationReason(t, v.Validate(tc.msg), tc.wantReason)
	})
}

func TestStorageValidator_GivenOutOfRangeNumericOrControlFields_WhenValidated_ThenReturnsEINVAL(t *testing.T) {
	v, err := server.NewStorageValidator()
	require.NoError(t, err)

	now := timestamppb.Now()
	type invalidCase struct {
		name string
		msg  proto.Message
	}
	cases := []invalidCase{
		{name: "mount_branch_empty_id", msg: &storagev1.MountBranchRequest{Branch: testBranchMain}},
		{name: "mount_branch_bad_id", msg: &storagev1.MountBranchRequest{DiskId: "bad", Branch: testBranchMain}},
		{name: "mount_branch_nil_uuid", msg: &storagev1.MountBranchRequest{DiskId: testNilUUID, Branch: testBranchMain}},
		{name: "mount_branch_empty_branch", msg: &storagev1.MountBranchRequest{DiskId: testValidDiskID}},
		{name: "renew_mount_empty_branch", msg: &storagev1.RenewMountRequest{DiskId: testValidDiskID, MountId: testValidMountID, ReadOnly: true}},
		{name: "renew_mount_ro_nonzero_epoch", msg: &storagev1.RenewMountRequest{DiskId: testValidDiskID, Branch: testBranchMain, MountId: testValidMountID, ReadOnly: true, Epoch: 1}},
		{name: "renew_mount_rw_zero_epoch", msg: &storagev1.RenewMountRequest{DiskId: testValidDiskID, Branch: testBranchMain, MountId: testValidMountID, ReadOnly: false, Epoch: 0}},
		{name: "unmount_branch_nil_mount", msg: &storagev1.UnmountBranchRequest{DiskId: testValidDiskID, MountId: testNilUUID}},
		{name: "list_mounts_empty_id", msg: &storagev1.ListMountsRequest{}},
		{name: "list_mounts_bad_id", msg: &storagev1.ListMountsRequest{DiskId: "bad"}},
		{name: "list_mounts_nil_uuid", msg: &storagev1.ListMountsRequest{DiskId: testNilUUID}},
		{name: "list_mounts_nul_branch", msg: &storagev1.ListMountsRequest{DiskId: testValidDiskID, Branch: "a\x00b"}},
		{name: "evict_mounts_empty_id", msg: &storagev1.EvictMountsRequest{}},
		{name: "evict_mounts_bad_id", msg: &storagev1.EvictMountsRequest{DiskId: "bad"}},
		{name: "evict_mounts_nil_uuid", msg: &storagev1.EvictMountsRequest{DiskId: testNilUUID}},
		{name: "evict_mounts_empty_mount_id", msg: &storagev1.EvictMountsRequest{DiskId: testValidDiskID, MountId: new("")}},
		{name: "evict_mounts_bad_mount_id", msg: &storagev1.EvictMountsRequest{DiskId: testValidDiskID, MountId: new("bad")}},
		{name: "evict_mounts_nil_mount_id", msg: &storagev1.EvictMountsRequest{DiskId: testValidDiskID, MountId: new(testNilUUID)}},
		{name: "create_disk_zero_max_bytes", msg: &storagev1.CreateDiskRequest{Name: "disk", MaxBytes: 0}},
		{name: "create_disk_over_max_int64_bytes", msg: &storagev1.CreateDiskRequest{Name: "disk", MaxBytes: testOverMaxInt64}},
		{name: "get_disk_bad_id", msg: &storagev1.GetDiskRequest{DiskId: "bad"}},
		{name: "get_disk_nil_uuid", msg: &storagev1.GetDiskRequest{DiskId: testNilUUID}},
		{name: "list_disks_page_size_over_1000", msg: &storagev1.ListDisksRequest{PageSize: 1001}},
		{name: "update_disk_no_updates", msg: &storagev1.UpdateDiskRequest{DiskId: testValidDiskID}},
		{name: "update_disk_bad_id", msg: &storagev1.UpdateDiskRequest{DiskId: "bad", Name: new("renamed")}},
		{name: "update_disk_zero_max_bytes", msg: &storagev1.UpdateDiskRequest{DiskId: testValidDiskID, MaxBytes: new(uint64(0))}},
		{name: "update_disk_over_max_int64_bytes", msg: &storagev1.UpdateDiskRequest{DiskId: testValidDiskID, MaxBytes: new(testOverMaxInt64)}},
		{name: "delete_disk_nil_uuid", msg: &storagev1.DeleteDiskRequest{DiskId: testNilUUID}},
		{name: "disk_missing_default_branch", msg: &storagev1.Disk{DiskId: testValidDiskID, MaxBytes: 1024, CreatedAt: now, UpdatedAt: now}},
		{name: "fork_branch_same_name", msg: &storagev1.ForkBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchMain, NewBranch: testBranchMain}},
		{name: "fork_branch_empty_source_and_commit", msg: &storagev1.ForkBranchRequest{DiskId: testValidDiskID, SourceBranch: "", NewBranch: testBranchFeat}},
		{name: "fork_branch_both_source_and_commit", msg: &storagev1.ForkBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchMain, NewBranch: testBranchFeat, FromCommitId: testValidCommitID1}},
		{name: "fork_branch_invalid_from_commit", msg: &storagev1.ForkBranchRequest{DiskId: testValidDiskID, NewBranch: testBranchFeat, FromCommitId: "not-a-uuid"}},
		{name: "fork_branch_nil_from_commit", msg: &storagev1.ForkBranchRequest{DiskId: testValidDiskID, NewBranch: testBranchFeat, FromCommitId: testNilUUID}},
		{name: "fork_branch_empty_new", msg: &storagev1.ForkBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchMain, NewBranch: ""}},
		{name: "fork_branch_response_missing_fields", msg: &storagev1.ForkBranchResponse{}},
		{name: "list_branches_nil_disk", msg: &storagev1.ListBranchesRequest{DiskId: testNilUUID}},
		{name: "delete_branch_empty_branch", msg: &storagev1.DeleteBranchRequest{DiskId: testValidDiskID}},
		{name: "reset_branch_empty_commit", msg: &storagev1.ResetBranchRequest{DiskId: testValidDiskID, Branch: testBranchMain, TargetCommitId: ""}},
		{name: "reset_branch_invalid_commit", msg: &storagev1.ResetBranchRequest{DiskId: testValidDiskID, Branch: testBranchMain, TargetCommitId: "not-a-uuid"}},
		{name: "reset_branch_nil_commit", msg: &storagev1.ResetBranchRequest{DiskId: testValidDiskID, Branch: testBranchMain, TargetCommitId: testNilUUID}},
		{name: "merge_branch_same_branch", msg: &storagev1.MergeBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchMain, TargetBranch: testBranchMain}},
		{name: "merge_branch_invalid_strategy", msg: &storagev1.MergeBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchFeat, TargetBranch: testBranchMain, Strategy: storagev1.MergeStrategy(99)}},
		{name: "merge_branch_unspecified_path_strategy", msg: &storagev1.MergeBranchRequest{DiskId: testValidDiskID, SourceBranch: testBranchFeat, TargetBranch: testBranchMain, PathStrategies: map[string]storagev1.MergeStrategy{"a": storagev1.MergeStrategy_MERGE_STRATEGY_UNSPECIFIED}}},
		{name: "create_commit_empty_branch", msg: &storagev1.CreateCommitRequest{DiskId: testValidDiskID}},
		{name: "create_commit_overlong_message", msg: &storagev1.CreateCommitRequest{DiskId: testValidDiskID, Branch: testBranchMain, Message: strings.Repeat("m", 4097)}},
		{name: "create_commit_nul_message", msg: &storagev1.CreateCommitRequest{DiskId: testValidDiskID, Branch: testBranchMain, Message: "a\x00b"}},
		{name: "list_commits_invalid_kind", msg: &storagev1.ListCommitsRequest{DiskId: testValidDiskID, Kind: storagev1.CommitKind(99)}},
		{name: "list_commits_page_size_over_1000", msg: &storagev1.ListCommitsRequest{DiskId: testValidDiskID, PageSize: 1001}},
		{name: "delete_commit_empty_id", msg: &storagev1.DeleteCommitRequest{DiskId: testValidDiskID, CommitId: ""}},
		{name: "delete_commit_invalid_id", msg: &storagev1.DeleteCommitRequest{DiskId: testValidDiskID, CommitId: "bad-uuid"}},
		{name: "delete_commit_nil_id", msg: &storagev1.DeleteCommitRequest{DiskId: testValidDiskID, CommitId: testNilUUID}},
		{name: "prune_commits_nil_disk", msg: &storagev1.PruneCommitsRequest{DiskId: testNilUUID}},
		{name: "read_commit_node_empty_commit", msg: &storagev1.ReadCommitNodeRequest{DiskId: testValidDiskID, CommitId: "", Ino: 1, Size: 64}},
		{name: "read_commit_node_invalid_commit", msg: &storagev1.ReadCommitNodeRequest{DiskId: testValidDiskID, CommitId: "bad", Ino: 1, Size: 64}},
		{name: "read_commit_node_zero_ino", msg: &storagev1.ReadCommitNodeRequest{DiskId: testValidDiskID, CommitId: testValidCommitID1, Ino: 0, Size: 64}},
		{name: "read_commit_node_size_over_4mib", msg: &storagev1.ReadCommitNodeRequest{DiskId: testValidDiskID, CommitId: testValidCommitID1, Ino: 1, Size: testMaxReadWrite + 1}},
		{name: "read_branch_node_empty_branch", msg: &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: "", Ino: 1, Size: 64}},
		{name: "read_branch_node_nul_branch", msg: &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: "a\x00b", Ino: 1, Size: 64}},
		{name: "read_branch_node_zero_ino", msg: &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: testBranchMain, Ino: 0, Size: 64}},
		{name: "read_branch_node_ino_over_max_int64", msg: &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: testBranchMain, Ino: testOverMaxInt64, Size: 64}},
		{name: "read_branch_node_offset_over_max_int64", msg: &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: testBranchMain, Ino: 1, Offset: testOverMaxInt64, Size: 64}},
		{name: "read_branch_node_size_over_4mib", msg: &storagev1.ReadBranchNodeRequest{DiskId: testValidDiskID, Branch: testBranchMain, Ino: 1, Size: testMaxReadWrite + 1}},
		{name: "diff_branches_same_branch", msg: &storagev1.DiffBranchesRequest{DiskId: testValidDiskID, SourceBranch: testBranchMain, TargetBranch: testBranchMain}},
		{name: "diff_commits_same_commit", msg: &storagev1.DiffCommitsRequest{DiskId: testValidDiskID, BaseCommitId: testValidCommitID1, SourceCommitId: testValidCommitID1}},
		{name: "diff_commits_empty_base", msg: &storagev1.DiffCommitsRequest{DiskId: testValidDiskID, BaseCommitId: "", SourceCommitId: testValidCommitID2}},
		{name: "diff_commits_bad_source", msg: &storagev1.DiffCommitsRequest{DiskId: testValidDiskID, BaseCommitId: testValidCommitID1, SourceCommitId: "bad-uuid"}},
		{name: "diff_work_empty_branch", msg: &storagev1.DiffWorkRequest{DiskId: testValidDiskID}},
	}

	runValidationSubtests(t, cases, func(tc invalidCase) string { return tc.name }, func(t *testing.T, tc invalidCase) {
		assertValidationReason(t, v.Validate(tc.msg), server.ReasonInvalidArgument)
	})
}

func TestStorageValidator_GivenMultipleViolations_WhenValidated_ThenSelectsHighestPriorityReason(t *testing.T) {
	v, err := server.NewStorageValidator()
	require.NoError(t, err)

	now := timestamppb.Now()
	long256Str := strings.Repeat("a", 256)

	type reasonCase struct {
		name       string
		msg        proto.Message
		wantReason string
	}
	cases := []reasonCase{
		{
			name:       "disk_empty_default_branch_beats_long_name",
			msg:        &storagev1.Disk{DiskId: testValidDiskID, Name: long256Str, DefaultBranch: "", MaxBytes: 1024, CreatedAt: now, UpdatedAt: now},
			wantReason: server.ReasonInvalidArgument,
		},
		{
			name:       "update_disk_bad_id_beats_long_name",
			msg:        &storagev1.UpdateDiskRequest{DiskId: "bad", Name: &long256Str},
			wantReason: server.ReasonInvalidArgument,
		},
	}

	runValidationSubtests(t, cases, func(tc reasonCase) string { return tc.name }, func(t *testing.T, tc reasonCase) {
		assertValidationReason(t, v.Validate(tc.msg), tc.wantReason)
	})
}

func TestStorageValidator_GivenExternalProtovalidateError_WhenTranslated_ThenMapsReason(t *testing.T) {
	rawValidator, err := protovalidate.New()
	require.NoError(t, err)

	rawErr := rawValidator.Validate(&storagev1.CreateDiskRequest{
		Name:     strings.Repeat("a", 256),
		MaxBytes: 1024,
	})
	require.Error(t, rawErr)
	requireValidationErrorInfo(t, server.ToStatus(rawErr), server.ReasonNameTooLong)

	rawReason, ok := server.ErrnoReason(rawErr)
	require.True(t, ok)
	require.Equal(t, server.ReasonNameTooLong, rawReason)

	wrappedRaw := fmt.Errorf("wrap: %w", rawErr)
	requireValidationErrorInfo(t, server.ToStatus(wrappedRaw), server.ReasonNameTooLong)
}

func TestStorageValidator_GivenNilOrNonValidationError_WhenTranslated_ThenReturnsEmptyOrUnknown(t *testing.T) {
	plainErr := errors.New("plain non-validation failure")
	plainReason, ok := server.ErrnoReason(plainErr)
	require.False(t, ok)
	require.Empty(t, plainReason)
	unknownStatus := server.ToStatus(plainErr)
	require.Equal(t, codes.Unknown, unknownStatus.Code(), "non-validation error code want=%s, got=%s", codes.Unknown, unknownStatus.Code())

	nilReason, ok := server.ErrnoReason(nil)
	require.False(t, ok)
	require.Empty(t, nilReason)
	require.Nil(t, server.ToStatus(nil))
	require.NoError(t, server.ToConnectError(nil))
}
