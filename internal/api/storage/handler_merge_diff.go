package storage

import (
	"context"

	"connectrpc.com/connect"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
)

func toProtoDiffNodeSummary(s *disk.DiffNodeSummary) *storagev1.DiffNodeSummary {
	if s == nil {
		return nil
	}
	return &storagev1.DiffNodeSummary{
		Ino:  s.Ino,
		Mode: s.Mode,
		Size: s.Size,
	}
}

func toProtoDiffKind(k disk.DiffKind) storagev1.DiffKind {
	switch k {
	case disk.DiffKindAdded:
		return storagev1.DiffKind_DIFF_KIND_ADDED
	case disk.DiffKindModified:
		return storagev1.DiffKind_DIFF_KIND_MODIFIED
	case disk.DiffKindDeleted:
		return storagev1.DiffKind_DIFF_KIND_DELETED
	default:
		return storagev1.DiffKind_DIFF_KIND_UNSPECIFIED
	}
}

func toProtoConflictKind(k disk.ConflictKind) storagev1.ConflictKind {
	switch k {
	case disk.ConflictAddAdd:
		return storagev1.ConflictKind_CONFLICT_KIND_ADD_ADD
	case disk.ConflictContent:
		return storagev1.ConflictKind_CONFLICT_KIND_CONTENT
	case disk.ConflictModifyDelete:
		return storagev1.ConflictKind_CONFLICT_KIND_MODIFY_DELETE
	case disk.ConflictDeleteModify:
		return storagev1.ConflictKind_CONFLICT_KIND_DELETE_MODIFY
	case disk.ConflictTreeDeleteModify:
		return storagev1.ConflictKind_CONFLICT_KIND_TREE_DELETE_MODIFY
	case disk.ConflictType:
		return storagev1.ConflictKind_CONFLICT_KIND_TYPE
	case disk.ConflictDirFile:
		return storagev1.ConflictKind_CONFLICT_KIND_DIR_FILE
	case disk.ConflictAttr:
		return storagev1.ConflictKind_CONFLICT_KIND_ATTR
	case disk.ConflictXattr:
		return storagev1.ConflictKind_CONFLICT_KIND_XATTR
	case disk.ConflictXattrQuota:
		return storagev1.ConflictKind_CONFLICT_KIND_XATTR_QUOTA
	case disk.ConflictSecurityAttr:
		return storagev1.ConflictKind_CONFLICT_KIND_SECURITY_ATTR
	case disk.ConflictHardlink:
		return storagev1.ConflictKind_CONFLICT_KIND_HARDLINK
	default:
		return storagev1.ConflictKind_CONFLICT_KIND_UNSPECIFIED
	}
}

func toEngineMergeStrategy(s storagev1.MergeStrategy) (disk.MergeStrategy, error) {
	switch s {
	case storagev1.MergeStrategy_MERGE_STRATEGY_UNSPECIFIED:
		return disk.MergeStrategyUnspecified, nil
	case storagev1.MergeStrategy_MERGE_STRATEGY_FAIL:
		return disk.MergeStrategyFail, nil
	case storagev1.MergeStrategy_MERGE_STRATEGY_OURS:
		return disk.MergeStrategyOurs, nil
	case storagev1.MergeStrategy_MERGE_STRATEGY_THEIRS:
		return disk.MergeStrategyTheirs, nil
	default:
		return disk.MergeStrategyUnspecified, disk.ErrInvalid
	}
}

func toProtoMergeConflictReport(report *disk.MergeConflictReport) *storagev1.MergeConflictReport {
	if report == nil {
		return nil
	}
	conflicts := make([]*storagev1.MergeConflict, 0, len(report.Conflicts))
	for _, c := range report.Conflicts {
		conflicts = append(conflicts, &storagev1.MergeConflict{
			Path:   append([]byte(nil), c.Path...),
			Kind:   toProtoConflictKind(c.Kind),
			Base:   toProtoDiffNodeSummary(c.Base),
			Target: toProtoDiffNodeSummary(c.Target),
			Source: toProtoDiffNodeSummary(c.Source),
		})
	}
	return &storagev1.MergeConflictReport{
		LcaCommitId:        formatOptionalUUID(report.LCACommitID),
		TotalConflicts:     report.TotalConflicts,
		Conflicts:          conflicts,
		ConflictsTruncated: report.ConflictsTruncated,
	}
}

func toProtoDiffResponse(res *disk.DiffResult) *storagev1.DiffResponse {
	entries := make([]*storagev1.DiffEntry, 0, len(res.Entries))
	for _, e := range res.Entries {
		entries = append(entries, &storagev1.DiffEntry{
			Path:     append([]byte(nil), e.Path...),
			Kind:     toProtoDiffKind(e.Kind),
			Conflict: toProtoConflictKind(e.Conflict),
			Base:     toProtoDiffNodeSummary(e.Base),
			Target:   toProtoDiffNodeSummary(e.Target),
			Source:   toProtoDiffNodeSummary(e.Source),
		})
	}
	return &storagev1.DiffResponse{
		BaseCommitId:   formatOptionalUUID(res.BaseCommitID),
		TargetCommitId: formatOptionalUUID(res.TargetCommitID),
		SourceCommitId: formatOptionalUUID(res.SourceCommitID),
		Summary: &storagev1.DiffSummary{
			Added:     res.Summary.Added,
			Modified:  res.Summary.Modified,
			Deleted:   res.Summary.Deleted,
			Conflicts: res.Summary.Conflicts,
		},
		Entries:       entries,
		NextPageToken: res.NextPageToken,
	}
}

func (s *Server) DiffBranches(ctx context.Context, req *connect.Request[storagev1.DiffBranchesRequest]) (*connect.Response[storagev1.DiffResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	var res *disk.DiffResult
	err = s.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		var dErr error
		res, dErr = ds.Diff(ctx, disk.DiffOptions{
			SourceBranch:  req.Msg.SourceBranch,
			TargetBranch:  req.Msg.TargetBranch,
			PathPrefix:    req.Msg.PathPrefix,
			ConflictsOnly: req.Msg.ConflictsOnly,
			PageSize:      req.Msg.PageSize,
			PageToken:     req.Msg.PageToken,
		})
		return dErr
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(toProtoDiffResponse(res)), nil
}

func (s *Server) DiffCommits(ctx context.Context, req *connect.Request[storagev1.DiffCommitsRequest]) (*connect.Response[storagev1.DiffResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	baseCommitID, err := parseRequiredUUID(req.Msg.BaseCommitId)
	if err != nil {
		return nil, toConnectError(err)
	}
	sourceCommitID, err := parseRequiredUUID(req.Msg.SourceCommitId)
	if err != nil {
		return nil, toConnectError(err)
	}
	var res *disk.DiffResult
	err = s.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		var dErr error
		res, dErr = ds.DiffCommits(ctx, disk.DiffCommitsOptions{
			BaseCommitID:   baseCommitID,
			SourceCommitID: sourceCommitID,
			PathPrefix:     req.Msg.PathPrefix,
			ConflictsOnly:  req.Msg.ConflictsOnly,
			PageSize:       req.Msg.PageSize,
			PageToken:      req.Msg.PageToken,
		})
		return dErr
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(toProtoDiffResponse(res)), nil
}

func (s *Server) DiffWork(ctx context.Context, req *connect.Request[storagev1.DiffWorkRequest]) (*connect.Response[storagev1.DiffResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	var res *disk.DiffResult
	err = s.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		var dErr error
		res, dErr = ds.DiffWork(ctx, req.Msg.Branch, disk.DiffWorkOptions{
			PathPrefix:    req.Msg.PathPrefix,
			ConflictsOnly: req.Msg.ConflictsOnly,
			PageSize:      req.Msg.PageSize,
			PageToken:     req.Msg.PageToken,
		})
		return dErr
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(toProtoDiffResponse(res)), nil
}

func (s *Server) ReadCommitNode(ctx context.Context, req *connect.Request[storagev1.ReadCommitNodeRequest]) (*connect.Response[storagev1.ReadCommitNodeResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	commitID, err := parseRequiredUUID(req.Msg.CommitId)
	if err != nil {
		return nil, toConnectError(err)
	}
	var res disk.CommitNodeResult
	err = s.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		var rErr error
		res, rErr = ds.ReadCommitNode(ctx, commitID, req.Msg.Ino, int64(req.Msg.Offset), int(req.Msg.Size))
		return rErr
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.ReadCommitNodeResponse{
		Mode:          res.Mode,
		FileSize:      res.FileSize,
		Data:          res.Data,
		Eof:           res.EOF,
		SymlinkTarget: res.SymlinkTarget,
	}), nil
}

func (s *Server) ReadBranchNode(ctx context.Context, req *connect.Request[storagev1.ReadBranchNodeRequest]) (*connect.Response[storagev1.ReadBranchNodeResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	var res disk.CommitNodeResult
	err = s.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		var rErr error
		res, rErr = ds.ReadBranchNode(ctx, req.Msg.Branch, req.Msg.Ino, int64(req.Msg.Offset), int(req.Msg.Size))
		return rErr
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.ReadBranchNodeResponse{
		Mode:          res.Mode,
		FileSize:      res.FileSize,
		Data:          res.Data,
		Eof:           res.EOF,
		SymlinkTarget: res.SymlinkTarget,
	}), nil
}

func (s *Server) MergeBranch(ctx context.Context, req *connect.Request[storagev1.MergeBranchRequest]) (*connect.Response[storagev1.MergeBranchResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	strategy, err := toEngineMergeStrategy(req.Msg.Strategy)
	if err != nil {
		return nil, toConnectError(err)
	}
	var pathStrategies map[string]disk.MergeStrategy
	if len(req.Msg.PathStrategies) > 0 {
		pathStrategies = make(map[string]disk.MergeStrategy, len(req.Msg.PathStrategies))
		for p, ps := range req.Msg.PathStrategies {
			mapped, mapErr := toEngineMergeStrategy(ps)
			if mapErr != nil {
				return nil, toConnectError(mapErr)
			}
			pathStrategies[p] = mapped
		}
	}

	res, err := s.node.MergeBranch(ctx, diskID, disk.MergeOptions{
		SourceBranch:   req.Msg.SourceBranch,
		TargetBranch:   req.Msg.TargetBranch,
		Strategy:       strategy,
		PathStrategies: pathStrategies,
		DryRun:         req.Msg.DryRun,
		NoFastForward:  req.Msg.NoFastForward,
		Message:        req.Msg.Message,
		StripPrivBits:  req.Msg.StripPrivBits,
	})
	if err != nil {
		return nil, toConnectError(err)
	}

	resp := &storagev1.MergeBranchResponse{
		LcaCommitId:   formatOptionalUUID(res.BaseCommitID),
		CommitId:      formatOptionalUUID(res.CommitID),
		FastForward:   res.FastForward,
		UpToDate:      res.UpToDate,
		WriterEpoch:   res.WriterEpoch,
		StrippedCount: res.StrippedCount,
	}
	if res.Branch != nil {
		resp.Branch = toProtoBranch(diskID, *res.Branch)
	}
	if res.Commit != nil {
		resp.Commit = toProtoCommit(diskID, *res.Commit)
	}
	return connect.NewResponse(resp), nil
}
