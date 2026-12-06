package compute

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
)

func parseOptionalUUID(raw string) (uuid.UUID, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return uuid.Nil, nil
	}
	id, err := uuid.Parse(trimmed)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, errors.New("invalid uuid")
	}
	return id, nil
}

func formatOptionalUUID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

func toProtoSandboxState(state computestore.SandboxState) computev1.SandboxState {
	switch state {
	case computestore.StateSpawning:
		return computev1.SandboxState_SANDBOX_STATE_SPAWNING
	case computestore.StateRunning:
		return computev1.SandboxState_SANDBOX_STATE_RUNNING
	case computestore.StateStopping:
		return computev1.SandboxState_SANDBOX_STATE_STOPPING
	case computestore.StateHibernated:
		return computev1.SandboxState_SANDBOX_STATE_HIBERNATED
	case computestore.StateStopped:
		return computev1.SandboxState_SANDBOX_STATE_STOPPED
	case computestore.StateFailed:
		return computev1.SandboxState_SANDBOX_STATE_FAILED
	case computestore.StateOrphaned:
		return computev1.SandboxState_SANDBOX_STATE_ORPHANED
	default:
		return computev1.SandboxState_SANDBOX_STATE_UNSPECIFIED
	}
}

func toProtoSandbox(info sandbox.Info) *computev1.Sandbox {
	pb := &computev1.Sandbox{
		SandboxId:           info.SandboxID,
		SandboxInstanceUid:  formatOptionalUUID(info.SandboxInstanceUID),
		State:               toProtoSandboxState(info.State),
		RootfsDiskId:        formatOptionalUUID(info.RootFSDiskID),
		RootfsBranch:        info.RootFSBranch,
		OwnsRootfsDisk:      info.OwnsRootFSDisk,
		WorkspaceDiskId:     formatOptionalUUID(info.WorkspaceDiskID),
		WorkspaceBranch:     info.WorkspaceBranch,
		OwnsWorkspaceDisk:   info.OwnsWorkspaceDisk,
		JailerUid:           info.JailerUID,
		JailerGid:           info.JailerGID,
		VmPid:               int32(info.VMPID),
		LastError:           SanitizeText(info.LastError, nil, nil),
		HibernateSnapshotId: info.HibernateSnapshotID,
		SourceSnapshotId:    info.SourceSnapshotID,
		ParentSandboxId:     info.ParentSandboxID,
		Network:             toProtoNetworkStatus(info),
		SecretNames:         append([]string(nil), info.SecretNames...),
		MitmEnabled:         info.MITMEnabled,
		TraceEnabled:        info.TraceEnabled,
	}
	if info.UblkDevID != nil {
		v := *info.UblkDevID
		pb.UblkDevId = &v
	}
	if !info.CreatedAt.IsZero() {
		pb.CreatedAt = timestamppb.New(info.CreatedAt.UTC())
	}
	if !info.UpdatedAt.IsZero() {
		pb.UpdatedAt = timestamppb.New(info.UpdatedAt.UTC())
	}
	return pb
}

func toProtoSnapshot(info sandbox.SnapshotInfo) *computev1.Snapshot {
	pb := &computev1.Snapshot{
		SnapshotId:         info.SnapshotID,
		ParentSnapshotId:   info.ParentSnapshotID,
		SandboxId:          info.SandboxID,
		SandboxInstanceUid: formatOptionalUUID(info.SandboxInstanceUID),
		Kind:               string(info.Kind),
		MemMode:            string(info.MemMode),
		State:              string(info.State),
		RootfsDiskId:       formatOptionalUUID(info.RootFSDiskID),
		RootfsBranch:       info.RootFSBranch,
		RootfsCommitId:     formatOptionalUUID(info.RootFSCommitID),
		WorkspaceDiskId:    formatOptionalUUID(info.WorkspaceDiskID),
		WorkspaceBranch:    info.WorkspaceBranch,
		WorkspaceCommitId:  formatOptionalUUID(info.WorkspaceCommitID),
		MemSizeMib:         uint32(max(info.MemSizeMiB, 0)),
		Vcpus:              uint32(max(info.VCPUs, 0)),
		ChildRefCount:      info.ChildRefCount,
		LastError:          SanitizeText(info.LastError, nil, nil),
		NetworkMode:        toProtoNetworkMode(info.NetworkMode),
		EgressPolicy:       toProtoEgressPolicy(info.EgressPolicy),
	}
	if !info.CreatedAt.IsZero() {
		pb.CreatedAt = timestamppb.New(info.CreatedAt.UTC())
	}
	if !info.UpdatedAt.IsZero() {
		pb.UpdatedAt = timestamppb.New(info.UpdatedAt.UTC())
	}
	return pb
}

func toProtoProcess(p guestproto.ProcessInfo) *computev1.SandboxProcess {
	return &computev1.SandboxProcess{
		ProcId:     p.ProcID,
		Pid:        int32(p.PID),
		Command:    append([]string(nil), p.Command...),
		State:      p.State,
		ExitCode:   int32(p.ExitCode),
		Signal:     int32(p.Signal),
		IsPty:      p.IsPTY,
		Background: p.Background,
	}
}

func toProtoProcessExit(w guestproto.ProcWaitResponse) *computev1.ProcessExit {
	return &computev1.ProcessExit{
		ProcId:   w.ProcID,
		Pid:      int32(w.PID),
		ExitCode: int32(w.ExitCode),
		Signal:   int32(w.Signal),
		Exited:   w.Exited,
	}
}

func compareSandboxInfo(a, b sandbox.Info) int {
	if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
		return c
	}
	if c := a.UpdatedAt.Compare(b.UpdatedAt); c != 0 {
		return c
	}
	if c := cmp.Compare(a.SandboxID, b.SandboxID); c != 0 {
		return c
	}
	return bytes.Compare(a.SandboxInstanceUID[:], b.SandboxInstanceUID[:])
}

func filterActiveAndLatestSandboxes(all []sandbox.Info) []sandbox.Info {
	if len(all) == 0 {
		return nil
	}
	latestByID := make(map[string]sandbox.Info, len(all))
	selectedUIDs := make(map[uuid.UUID]struct{}, len(all))
	out := make([]sandbox.Info, 0, len(all))

	for i := range all {
		info := all[i]
		if prev, exists := latestByID[info.SandboxID]; !exists || compareSandboxInfo(info, prev) > 0 {
			latestByID[info.SandboxID] = info
		}
		if info.State.IsActive() {
			out = append(out, info)
			selectedUIDs[info.SandboxInstanceUID] = struct{}{}
		}
	}

	for id := range latestByID {
		latest := latestByID[id]
		if _, already := selectedUIDs[latest.SandboxInstanceUID]; already {
			continue
		}
		out = append(out, latest)
	}

	slices.SortFunc(out, compareSandboxInfo)
	return out
}

func (s *Server) CreateSandbox(
	ctx context.Context,
	req *connect.Request[computev1.CreateSandboxRequest],
) (*connect.Response[computev1.CreateSandboxResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	rootfsID, err := parseOptionalUUID(req.Msg.GetRootfsDiskId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid rootfs_disk_id"))
	}
	wsID, err := parseOptionalUUID(req.Msg.GetWorkspaceDiskId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid workspace_disk_id"))
	}
	netMode, err := fromProtoNetworkMode(req.Msg.GetNetworkMode())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	egressPolicy, err := fromProtoEgressPolicy(req.Msg.GetEgressPolicy())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	if req.Msg.GetEgressPolicy() != nil && netMode != sandbox.NetworkModeEgress {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("egress_policy is only allowed when network_mode is egress"))
	}

	hitlRules, err := fromProtoHITLRules(req.Msg.GetHitlRules())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}

	info, err := backend.CreateSandbox(ctx, sandbox.CreateSandboxRequest{
		SandboxID:           req.Msg.GetSandboxId(),
		RootFSDiskID:        rootfsID,
		RootFSBranch:        req.Msg.GetRootfsBranch(),
		RootFSBytes:         req.Msg.GetRootfsBytes(),
		RootFSMaxBytes:      req.Msg.GetRootfsMaxBytes(),
		WorkspaceDiskID:     wsID,
		WorkspaceBranch:     req.Msg.GetWorkspaceBranch(),
		WorkspaceMaxBytes:   req.Msg.GetWorkspaceMaxBytes(),
		WorkspaceReadOnly:   req.Msg.GetWorkspaceReadOnly(),
		WorkspaceMountPoint: req.Msg.GetWorkspaceMountPoint(),
		VCPUs:               int(req.Msg.GetVcpus()),
		MemSizeMiB:          int(req.Msg.GetMemSizeMib()),
		NetworkMode:         netMode,
		EgressPolicy:        egressPolicy,
		SecretNames:         append([]string(nil), req.Msg.GetSecretNames()...),
		HITLRules:           hitlRules,
		MITMEnabled:         req.Msg.GetMitmEnabled(),
		TraceEnabled:        req.Msg.GetTraceEnabled(),
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.CreateSandboxResponse{
		Sandbox: toProtoSandbox(info),
	}), nil
}

func (s *Server) GetSandbox(
	ctx context.Context,
	req *connect.Request[computev1.GetSandboxRequest],
) (*connect.Response[computev1.GetSandboxResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	info, err := backend.GetSandbox(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	pb := toProtoSandbox(info)
	if secBackend, ok := backend.(SecurityBackend); ok {
		if incidents, incErr := secBackend.ListCanaryIncidents(ctx, info.SandboxID); incErr == nil && len(incidents) > 0 {
			pb.CanaryIncidents = filterAndConvertCanaryIncidents(incidents, info.SandboxInstanceUID)
		}
	}
	return connect.NewResponse(&computev1.GetSandboxResponse{
		Sandbox: pb,
	}), nil
}

func (s *Server) ListSandboxes(
	ctx context.Context,
	req *connect.Request[computev1.ListSandboxesRequest],
) (*connect.Response[computev1.ListSandboxesResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	infos, err := backend.ListSandboxes(ctx)
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	if !req.Msg.GetIncludeAll() {
		infos = filterActiveAndLatestSandboxes(infos)
	}
	var incidentsBySandbox map[string][]sandbox.CanaryIncident
	if secBackend, ok := backend.(SecurityBackend); ok {
		if allIncidents, incErr := secBackend.ListCanaryIncidents(ctx, ""); incErr == nil && len(allIncidents) > 0 {
			incidentsBySandbox = make(map[string][]sandbox.CanaryIncident)
			for i := range allIncidents {
				inc := allIncidents[i]
				incidentsBySandbox[inc.SandboxID] = append(incidentsBySandbox[inc.SandboxID], inc)
			}
		}
	}
	out := make([]*computev1.Sandbox, 0, len(infos))
	for i := range infos {
		pb := toProtoSandbox(infos[i])
		if incs := incidentsBySandbox[infos[i].SandboxID]; len(incs) > 0 {
			pb.CanaryIncidents = filterAndConvertCanaryIncidents(incs, infos[i].SandboxInstanceUID)
		}
		out = append(out, pb)
	}
	return connect.NewResponse(&computev1.ListSandboxesResponse{
		Sandboxes: out,
	}), nil
}

func (s *Server) StopSandbox(
	ctx context.Context,
	req *connect.Request[computev1.StopSandboxRequest],
) (*connect.Response[computev1.StopSandboxResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	info, err := backend.StopSandbox(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.StopSandboxResponse{
		Sandbox: toProtoSandbox(info),
	}), nil
}

func (s *Server) DeleteSandbox(
	ctx context.Context,
	req *connect.Request[computev1.DeleteSandboxRequest],
) (*connect.Response[computev1.DeleteSandboxResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	if err := backend.DeleteSandbox(ctx, sandbox.DeleteSandboxRequest{
		SandboxID:        req.Msg.GetSandboxId(),
		ForceDeleteDisks: req.Msg.GetForceDeleteDisks(),
	}); err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.DeleteSandboxResponse{}), nil
}

func (s *Server) ListSandboxProcesses(
	ctx context.Context,
	req *connect.Request[computev1.ListSandboxProcessesRequest],
) (*connect.Response[computev1.ListSandboxProcessesResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	resp, err := backend.ProcList(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	procs := make([]*computev1.SandboxProcess, 0, len(resp.Processes))
	for _, p := range resp.Processes {
		procs = append(procs, toProtoProcess(p))
	}
	return connect.NewResponse(&computev1.ListSandboxProcessesResponse{
		Processes: procs,
	}), nil
}

func (s *Server) KillSandboxProcess(
	ctx context.Context,
	req *connect.Request[computev1.KillSandboxProcessRequest],
) (*connect.Response[computev1.KillSandboxProcessResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	if err := backend.ProcKill(ctx, req.Msg.GetSandboxId(), guestproto.ProcKillRequest{
		ProcID: req.Msg.GetProcId(),
		Signal: int(req.Msg.GetSignal()),
	}); err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.KillSandboxProcessResponse{}), nil
}

func (s *Server) WriteSandboxProcessStdin(
	ctx context.Context,
	req *connect.Request[computev1.WriteSandboxProcessStdinRequest],
) (*connect.Response[computev1.WriteSandboxProcessStdinResponse], error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	s.logger.Debug("write sandbox process stdin", "request", redactedStdinLog{
		sandboxID: req.Msg.GetSandboxId(),
		procID:    req.Msg.GetProcId(),
		dataBytes: len(req.Msg.GetData()),
		closeEOF:  req.Msg.GetCloseEof(),
	})
	if err := backend.ProcStdin(ctx, req.Msg.GetSandboxId(), sandbox.ProcStdinRequest{
		ProcID:   req.Msg.GetProcId(),
		Data:     req.Msg.GetData(),
		CloseEOF: req.Msg.GetCloseEof(),
	}); err != nil {
		return nil, toConnectError(err, nil, req.Msg.GetData())
	}
	return connect.NewResponse(&computev1.WriteSandboxProcessStdinResponse{}), nil
}
