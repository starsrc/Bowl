package server

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
)

const (
	validTestDiskUUID    = "019440e0-5b9a-7a31-a8d0-1b2c3d4e5f60"
	validTestMountUUID   = "019440e0-5b9a-7a31-a8d0-1b2c3d4e5f61"
	validTestCommitUUID1 = "019440e0-5b9a-7a31-a8d0-1b2c3d4e5f62"
	validTestCommitUUID2 = "019440e0-5b9a-7a31-a8d0-1b2c3d4e5f63"
)

func TestValidationInterceptor_GivenReadWriteBranchVariants_WhenValidatedUnconditionally_ThenMatchesProtoContract(t *testing.T) {
	v, err := NewStorageValidator()
	require.NoError(t, err)
	interceptor := NewValidationInterceptor(v)
	noopNext := func(_ context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
		return connect.NewResponse(&storagev1.ReadResponse{}), nil
	}
	wrapped := interceptor(noopNext)

	longBranch := strings.Repeat("a", 256)

	writeCases := []struct {
		name      string
		branch    string
		wantValid bool
	}{
		{name: "valid main branch", branch: "main", wantValid: true},
		{name: "valid max 255 byte branch", branch: strings.Repeat("b", 255), wantValid: true},
		{name: "empty branch rejected", branch: "", wantValid: false},
		{name: "too long branch rejected", branch: longBranch, wantValid: false},
		{name: "NUL byte branch rejected", branch: "feat\x00x", wantValid: false},
	}

	for _, tc := range writeCases {
		t.Run("WriteRequest/"+tc.name, func(t *testing.T) {
			msg := &storagev1.WriteRequest{
				Ino:    2,
				Fh:     1,
				Offset: 0,
				Data:   []byte("abc"),
				DiskId: validTestDiskUUID,
				Epoch:  2,
				Branch: tc.branch,
			}
			_, callErr := wrapped(context.Background(), connect.NewRequest(msg))
			if tc.wantValid {
				require.NoError(t, callErr)
			} else {
				requireConnectErr(t, callErr, connect.CodeInvalidArgument, ReasonInvalidArgument)
			}
		})

		t.Run("ReadRequest/"+tc.name, func(t *testing.T) {
			msg := &storagev1.ReadRequest{
				Ino:    2,
				Fh:     1,
				Offset: 0,
				Size:   64,
				DiskId: validTestDiskUUID,
				Branch: tc.branch,
			}
			_, callErr := wrapped(context.Background(), connect.NewRequest(msg))
			if tc.wantValid {
				require.NoError(t, callErr)
			} else {
				requireConnectErr(t, callErr, connect.CodeInvalidArgument, ReasonInvalidArgument)
			}
		})
	}
}

func TestValidator_Step23AndStep24RPCRequests(t *testing.T) {
	v, err := NewStorageValidator()
	require.NoError(t, err)
	interceptor := NewValidationInterceptor(v)
	noopNext := func(_ context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
		return connect.NewResponse(&storagev1.LookupResponse{}), nil
	}
	wrapped := interceptor(noopNext)

	invalidReqs := []struct {
		name string
		req  connect.AnyRequest
	}{
		{
			name: "Lookup empty branch",
			req:  connect.NewRequest(&storagev1.LookupRequest{DiskId: validTestDiskUUID, ParentIno: 1, Name: []byte("f")}),
		},
		{
			name: "Lookup parent_ino over max int64",
			req:  connect.NewRequest(&storagev1.LookupRequest{DiskId: validTestDiskUUID, Branch: "main", ParentIno: (1 << 63), Name: []byte("f")}),
		},
		{
			name: "GetAttr empty branch",
			req:  connect.NewRequest(&storagev1.GetAttrRequest{DiskId: validTestDiskUUID, Ino: 1}),
		},
		{
			name: "Create empty branch",
			req:  connect.NewRequest(&storagev1.CreateRequest{DiskId: validTestDiskUUID, ParentIno: 1, Name: []byte("f"), Mode: 0o644, Epoch: 1}),
		},
		{
			name: "MountBranch empty branch",
			req:  connect.NewRequest(&storagev1.MountBranchRequest{DiskId: validTestDiskUUID}),
		},
		{
			name: "RenewMount empty branch",
			req:  connect.NewRequest(&storagev1.RenewMountRequest{DiskId: validTestDiskUUID, MountId: validTestMountUUID, ReadOnly: true}),
		},
		{
			name: "RenewMount RO with non-zero epoch",
			req:  connect.NewRequest(&storagev1.RenewMountRequest{DiskId: validTestDiskUUID, Branch: "main", MountId: validTestMountUUID, ReadOnly: true, Epoch: 2}),
		},
		{
			name: "RenewMount RW with zero epoch",
			req:  connect.NewRequest(&storagev1.RenewMountRequest{DiskId: validTestDiskUUID, Branch: "main", MountId: validTestMountUUID, ReadOnly: false, Epoch: 0}),
		},
		{
			name: "ForkBranch same source and new",
			req:  connect.NewRequest(&storagev1.ForkBranchRequest{DiskId: validTestDiskUUID, SourceBranch: "main", NewBranch: "main"}),
		},
		{
			name: "DeleteBranch empty branch",
			req:  connect.NewRequest(&storagev1.DeleteBranchRequest{DiskId: validTestDiskUUID}),
		},
		{
			name: "ResetBranch empty branch",
			req:  connect.NewRequest(&storagev1.ResetBranchRequest{DiskId: validTestDiskUUID, TargetCommitId: validTestCommitUUID1}),
		},
		{
			name: "CreateCommit empty branch",
			req:  connect.NewRequest(&storagev1.CreateCommitRequest{DiskId: validTestDiskUUID}),
		},
		{
			name: "MergeBranch same source and target",
			req:  connect.NewRequest(&storagev1.MergeBranchRequest{DiskId: validTestDiskUUID, SourceBranch: "main", TargetBranch: "main"}),
		},
		{
			name: "DiffBranches same source and target",
			req:  connect.NewRequest(&storagev1.DiffBranchesRequest{DiskId: validTestDiskUUID, SourceBranch: "main", TargetBranch: "main"}),
		},
		{
			name: "DiffCommits same base and source",
			req:  connect.NewRequest(&storagev1.DiffCommitsRequest{DiskId: validTestDiskUUID, BaseCommitId: validTestCommitUUID2, SourceCommitId: validTestCommitUUID2}),
		},
		{
			name: "DiffWork empty branch",
			req:  connect.NewRequest(&storagev1.DiffWorkRequest{DiskId: validTestDiskUUID}),
		},
		{
			name: "ReadCommitNode empty commit_id",
			req:  connect.NewRequest(&storagev1.ReadCommitNodeRequest{DiskId: validTestDiskUUID, CommitId: "", Ino: 2, Size: 64}),
		},
		{
			name: "ListMounts NUL branch",
			req:  connect.NewRequest(&storagev1.ListMountsRequest{DiskId: validTestDiskUUID, Branch: "a\x00b"}),
		},
		{
			name: "EvictMounts too long branch",
			req:  connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: validTestDiskUUID, Branch: strings.Repeat("x", 256)}),
		},
	}

	for _, tc := range invalidReqs {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			_, callErr := wrapped(context.Background(), tc.req)
			requireConnectErr(t, callErr, connect.CodeInvalidArgument, "")
		})
	}

	validReqs := []struct {
		name string
		req  connect.AnyRequest
	}{
		{
			name: "ListMounts optional empty branch",
			req:  connect.NewRequest(&storagev1.ListMountsRequest{DiskId: validTestDiskUUID}),
		},
		{
			name: "ListMounts explicit branch",
			req:  connect.NewRequest(&storagev1.ListMountsRequest{DiskId: validTestDiskUUID, Branch: "main"}),
		},
		{
			name: "EvictMounts optional empty branch",
			req:  connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: validTestDiskUUID}),
		},
		{
			name: "EvictMounts explicit branch",
			req:  connect.NewRequest(&storagev1.EvictMountsRequest{DiskId: validTestDiskUUID, Branch: "feat"}),
		},
		{
			name: "DiffCommits distinct commits",
			req:  connect.NewRequest(&storagev1.DiffCommitsRequest{DiskId: validTestDiskUUID, BaseCommitId: validTestCommitUUID1, SourceCommitId: validTestCommitUUID2}),
		},
		{
			name: "DiffWork valid branch",
			req:  connect.NewRequest(&storagev1.DiffWorkRequest{DiskId: validTestDiskUUID, Branch: "main"}),
		},
		{
			name: "ReadCommitNode valid",
			req:  connect.NewRequest(&storagev1.ReadCommitNodeRequest{DiskId: validTestDiskUUID, CommitId: validTestCommitUUID1, Ino: 2, Size: 64}),
		},
	}

	for _, tc := range validReqs {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			_, callErr := wrapped(context.Background(), tc.req)
			require.NoError(t, callErr)
		})
	}
}

func TestToConnectError_MapsAllEngineSentinels(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantCode   connect.Code
		wantReason string
	}{
		{name: "ErrQuotaShrinkBelowUsed", err: disk.ErrQuotaShrinkBelowUsed, wantCode: connect.CodeFailedPrecondition, wantReason: "EINVAL"},
		{name: "ErrStaleEpoch", err: disk.ErrStaleEpoch, wantCode: connect.CodeFailedPrecondition, wantReason: "EBUSY"},
		{name: "ErrDirtyWorkLayer", err: disk.ErrDirtyWorkLayer, wantCode: connect.CodeFailedPrecondition, wantReason: "EDIRTY"},
		{name: "ErrDefaultBranch", err: disk.ErrDefaultBranch, wantCode: connect.CodeFailedPrecondition, wantReason: "EPERM"},
		{name: "ErrCommitInUse", err: disk.ErrCommitInUse, wantCode: connect.CodeFailedPrecondition, wantReason: "EBUSY"},
		{name: "ErrAmbiguousLCA", err: disk.ErrAmbiguousLCA, wantCode: connect.CodeFailedPrecondition, wantReason: "EINVAL"},
		{name: "ErrDiskMounted", err: disk.ErrDiskMounted, wantCode: connect.CodeAborted, wantReason: "EBUSY"},
		{name: "ErrDiskInGC", err: disk.ErrDiskInGC, wantCode: connect.CodeAborted, wantReason: "EBUSY"},
		{name: "ErrDiskInSync", err: disk.ErrDiskInSync, wantCode: connect.CodeAborted, wantReason: "EBUSY"},
		{name: "disk.ErrNotFound", err: disk.ErrNotFound, wantCode: connect.CodeNotFound, wantReason: "ENOENT"},
		{name: "ErrNoData", err: disk.ErrNoData, wantCode: connect.CodeNotFound, wantReason: "ENODATA"},
		{name: "ErrExist", err: disk.ErrExist, wantCode: connect.CodeAlreadyExists, wantReason: "EEXIST"},
		{name: "ErrPerm", err: disk.ErrPerm, wantCode: connect.CodePermissionDenied, wantReason: "EPERM"},
		{name: "ErrNotDir", err: disk.ErrNotDir, wantCode: connect.CodeFailedPrecondition, wantReason: "ENOTDIR"},
		{name: "ErrIsDir", err: disk.ErrIsDir, wantCode: connect.CodeFailedPrecondition, wantReason: "EISDIR"},
		{name: "ErrNotEmpty", err: disk.ErrNotEmpty, wantCode: connect.CodeFailedPrecondition, wantReason: "ENOTEMPTY"},
		{name: "ErrNoSpace", err: disk.ErrNoSpace, wantCode: connect.CodeResourceExhausted, wantReason: "ENOSPC"},
		{name: "ErrInodeExhausted", err: disk.ErrInodeExhausted, wantCode: connect.CodeResourceExhausted, wantReason: "ENOSPC"},
		{name: "ErrTooManyLinks", err: disk.ErrTooManyLinks, wantCode: connect.CodeResourceExhausted, wantReason: "EMLINK"},
		{name: "ErrTooManyOpenDisks", err: disk.ErrTooManyOpenDisks, wantCode: connect.CodeResourceExhausted, wantReason: "EMFILE"},
		{name: "ErrFileTooLarge", err: disk.ErrFileTooLarge, wantCode: connect.CodeInvalidArgument, wantReason: "EFBIG"},
		{name: "ErrNameTooLong", err: disk.ErrNameTooLong, wantCode: connect.CodeInvalidArgument, wantReason: "ENAMETOOLONG"},
		{name: "ErrNotSupported", err: disk.ErrNotSupported, wantCode: connect.CodeUnimplemented, wantReason: "EOPNOTSUPP"},
		{name: "ErrInvalid", err: disk.ErrInvalid, wantCode: connect.CodeInvalidArgument, wantReason: "EINVAL"},
		{name: "ErrInvalidKey", err: disk.ErrInvalidKey, wantCode: connect.CodeInvalidArgument, wantReason: "EINVAL"},
		{name: "ErrInvalidValue", err: disk.ErrInvalidValue, wantCode: connect.CodeInvalidArgument, wantReason: "EINVAL"},
		{name: "ErrClosed", err: disk.ErrClosed, wantCode: connect.CodeInternal, wantReason: "EIO"},
		{name: "wrapped ErrStaleEpoch", err: fmt.Errorf("wrap: %w", disk.ErrStaleEpoch), wantCode: connect.CodeFailedPrecondition, wantReason: "EBUSY"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireConnectErr(t, ToConnectError(tc.err), tc.wantCode, tc.wantReason)
		})
	}

	t.Run("ErrMergeConflict includes ErrorInfo and MergeConflictReport with lca_commit_id", func(t *testing.T) {
		lcaUUID := uuid.MustParse(validTestCommitUUID1)
		conflictErr := &disk.ErrMergeConflict{
			Report: disk.MergeConflictReport{
				LCACommitID:    lcaUUID,
				TotalConflicts: 1,
				Conflicts: []disk.MergeConflict{
					{
						Path: []byte("a.txt"),
						Kind: disk.ConflictContent,
						Base: &disk.DiffNodeSummary{Ino: 2, Mode: 0o100644, Size: 5},
					},
				},
			},
		}
		cErr := ToConnectError(conflictErr)
		requireConnectErr(t, cErr, connect.CodeAborted, "ECONFLICT")

		var connectErr *connect.Error
		require.ErrorAs(t, cErr, &connectErr)
		var report *storagev1.MergeConflictReport
		for _, d := range connectErr.Details() {
			if val, vErr := d.Value(); vErr == nil {
				if r, ok := val.(*storagev1.MergeConflictReport); ok {
					report = r
				}
			}
		}
		require.NotNil(t, report)
		require.Equal(t, lcaUUID.String(), report.GetLcaCommitId())
		require.Equal(t, uint64(1), report.GetTotalConflicts())
		require.Len(t, report.GetConflicts(), 1)
		require.Equal(t, []byte("a.txt"), report.GetConflicts()[0].GetPath())
		require.Equal(t, storagev1.ConflictKind_CONFLICT_KIND_CONTENT, report.GetConflicts()[0].GetKind())
	})
}
