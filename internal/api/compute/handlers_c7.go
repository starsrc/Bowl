package compute

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/sandbox"
)

func parseSnapshotMemMode(raw string) (computestore.SnapshotMemMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return "", nil
	case string(computestore.SnapshotMemModeFull):
		return computestore.SnapshotMemModeFull, nil
	case string(computestore.SnapshotMemModeDiff):
		return computestore.SnapshotMemModeDiff, nil
	default:
		return "", fmt.Errorf("%w: unsupported mem_mode %q", sandbox.ErrInvalidRequest, raw)
	}
}

func parseMergeStrategy(raw string) (disk.MergeStrategy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return disk.MergeStrategyUnspecified, nil
	case "fail":
		return disk.MergeStrategyFail, nil
	case "ours":
		return disk.MergeStrategyOurs, nil
	case "theirs":
		return disk.MergeStrategyTheirs, nil
	default:
		return disk.MergeStrategyUnspecified, fmt.Errorf("%w: unsupported merge strategy %q", sandbox.ErrInvalidRequest, raw)
	}
}

func (s *Server) CheckpointSandbox(
	ctx context.Context,
	req *connect.Request[computev1.CheckpointSandboxRequest],
) (*connect.Response[computev1.CheckpointSandboxResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	memMode, err := parseSnapshotMemMode(req.Msg.GetMemMode())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	snap, err := backend.CheckpointSandbox(ctx, sandbox.CheckpointRequest{
		SandboxID: req.Msg.GetSandboxId(),
		Kind:      computestore.SnapshotKindCheckpoint,
		MemMode:   memMode,
		Message:   req.Msg.GetLabel(),
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.CheckpointSandboxResponse{
		Snapshot: toProtoSnapshot(snap),
	}), nil
}

func (s *Server) ListSnapshots(
	ctx context.Context,
	req *connect.Request[computev1.ListSnapshotsRequest],
) (*connect.Response[computev1.ListSnapshotsResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	snaps, err := backend.ListSnapshots(ctx, computestore.SnapshotFilter{
		SandboxID:        req.Msg.GetSandboxId(),
		ParentSnapshotID: req.Msg.GetParentSnapshotId(),
		State:            computestore.SnapshotState(strings.TrimSpace(req.Msg.GetState())),
		Kind:             computestore.SnapshotKind(strings.TrimSpace(req.Msg.GetKind())),
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	out := make([]*computev1.Snapshot, 0, len(snaps))
	for i := range snaps {
		out = append(out, toProtoSnapshot(snaps[i]))
	}
	return connect.NewResponse(&computev1.ListSnapshotsResponse{
		Snapshots: out,
	}), nil
}

func (s *Server) DeleteSnapshot(
	ctx context.Context,
	req *connect.Request[computev1.DeleteSnapshotRequest],
) (*connect.Response[computev1.DeleteSnapshotResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	if err := backend.DeleteSnapshot(ctx, req.Msg.GetSnapshotId()); err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.DeleteSnapshotResponse{}), nil
}

func (s *Server) ForkSandbox(
	ctx context.Context,
	req *connect.Request[computev1.ForkSandboxRequest],
) (*connect.Response[computev1.ForkSandboxResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	netMode, err := fromProtoNetworkMode(req.Msg.GetNetworkMode())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	egressPolicy, err := fromProtoEgressPolicy(req.Msg.GetEgressPolicy())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	if req.Msg.GetEgressPolicy() != nil && netMode == sandbox.NetworkModeNone {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("egress_policy is not allowed when network_mode is none"))
	}
	res, err := backend.ForkSandbox(ctx, sandbox.ForkSandboxRequest{
		SourceSandboxID:  req.Msg.GetSourceSandboxId(),
		FromSnapshotID:   req.Msg.GetFromSnapshotId(),
		Count:            int(req.Msg.GetCount()),
		Prefix:           req.Msg.GetPrefix(),
		TargetSandboxIDs: append([]string(nil), req.Msg.GetTargetSandboxIds()...),
		NetworkMode:      netMode,
		EgressPolicy:     egressPolicy,
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	sandboxes := make([]*computev1.Sandbox, 0, len(res.Sandboxes))
	for i := range res.Sandboxes {
		sandboxes = append(sandboxes, toProtoSandbox(res.Sandboxes[i]))
	}
	return connect.NewResponse(&computev1.ForkSandboxResponse{
		SnapshotId: res.SourceSnapshotID,
		Sandboxes:  sandboxes,
	}), nil
}

func (s *Server) RewindSandbox(
	ctx context.Context,
	req *connect.Request[computev1.RewindSandboxRequest],
) (*connect.Response[computev1.RewindSandboxResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	commitID, err := parseOptionalUUID(req.Msg.GetTargetWorkspaceCommitId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid target_workspace_commit_id"))
	}
	res, err := backend.RewindSandbox(ctx, sandbox.RewindSandboxRequest{
		SandboxID:               req.Msg.GetSandboxId(),
		TargetSnapshotID:        req.Msg.GetTargetSnapshotId(),
		TargetWorkspaceCommitID: commitID,
		Mode:                    req.Msg.GetMode(),
		AllowVMRestart:          req.Msg.GetAllowVmRestart(),
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.RewindSandboxResponse{
		ModeUsed:    res.ModeUsed,
		VmRestarted: res.VMRestarted,
		Sandbox:     toProtoSandbox(res.Sandbox),
	}), nil
}

func (s *Server) MergeSandbox(
	ctx context.Context,
	req *connect.Request[computev1.MergeSandboxRequest],
) (*connect.Response[computev1.MergeSandboxResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	strategy, err := parseMergeStrategy(req.Msg.GetStrategy())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	var resolve map[string]disk.MergeStrategy
	if rawResolve := req.Msg.GetResolve(); len(rawResolve) > 0 {
		resolve = make(map[string]disk.MergeStrategy, len(rawResolve))
		for path, rawStrategy := range rawResolve {
			pathStrategy, sErr := parseMergeStrategy(rawStrategy)
			if sErr != nil || pathStrategy == disk.MergeStrategyUnspecified {
				return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid resolve strategy %q for path %q", rawStrategy, path))
			}
			resolve[path] = pathStrategy
		}
	}
	var stripPrivBits *bool
	if req.Msg.StripPrivBits != nil {
		v := req.Msg.GetStripPrivBits()
		stripPrivBits = &v
	}
	res, err := backend.MergeSandbox(ctx, sandbox.MergeSandboxRequest{
		SourceSandboxID: req.Msg.GetSourceSandboxId(),
		TargetSandboxID: req.Msg.GetTargetSandboxId(),
		Strategy:        strategy,
		Resolve:         resolve,
		DryRun:          req.Msg.GetDryRun(),
		AutoSeal:        req.Msg.GetAutoSeal(),
		StripPrivBits:   stripPrivBits,
		Message:         req.Msg.GetMessage(),
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.MergeSandboxResponse{
		BaseCommitId:   formatOptionalUUID(res.BaseCommitID),
		TargetCommitId: formatOptionalUUID(res.TargetCommitID),
		SourceCommitId: formatOptionalUUID(res.SourceCommitID),
		CommitId:       formatOptionalUUID(res.CommitID),
		FastForward:    res.FastForward,
		UpToDate:       res.UpToDate,
		StrippedCount:  res.StrippedCount,
		Added:          res.Summary.Added,
		Modified:       res.Summary.Modified,
		Deleted:        res.Summary.Deleted,
		Conflicts:      res.Summary.Conflicts,
		TargetRebound:  res.TargetRebound,
	}), nil
}

func (s *Server) HibernateSandbox(
	ctx context.Context,
	req *connect.Request[computev1.HibernateSandboxRequest],
) (*connect.Response[computev1.HibernateSandboxResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	info, err := backend.HibernateSandbox(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	resp := &computev1.HibernateSandboxResponse{
		Sandbox: toProtoSandbox(info),
	}
	if info.HibernateSnapshotID != "" {
		snaps, listErr := backend.ListSnapshots(ctx, computestore.SnapshotFilter{
			SandboxID: info.SandboxID,
			Kind:      computestore.SnapshotKindHibernate,
		})
		if listErr == nil {
			for i := range snaps {
				if snaps[i].SnapshotID == info.HibernateSnapshotID {
					resp.Snapshot = toProtoSnapshot(snaps[i])
					break
				}
			}
		}
	}
	return connect.NewResponse(resp), nil
}

func (s *Server) WakeSandbox(
	ctx context.Context,
	req *connect.Request[computev1.WakeSandboxRequest],
) (*connect.Response[computev1.WakeSandboxResponse], error) {
	backend, err := s.requireSnapshotBackend()
	if err != nil {
		return nil, err
	}
	info, err := backend.WakeSandbox(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.WakeSandboxResponse{
		Sandbox: toProtoSandbox(info),
	}), nil
}
