package compute

import (
	"context"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/internal/sandbox"
)

const maxProtoPreviewPort = 65535

func fromProtoHITLRules(rules []*computev1.HITLRule) ([]sandbox.HITLRule, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	out := make([]sandbox.HITLRule, 0, len(rules))
	for _, r := range rules {
		if r == nil {
			continue
		}
		action := sandbox.HITLAction(strings.ToLower(strings.TrimSpace(r.GetAction())))
		switch action {
		case "", sandbox.HITLActionDeny, sandbox.HITLActionWait:
		default:
			return nil, fmt.Errorf("%w: unsupported hitl action %q", sandbox.ErrInvalidRequest, r.GetAction())
		}
		out = append(out, sandbox.HITLRule{
			DomainPatterns: append([]string(nil), r.GetDomainPatterns()...),
			Action:         action,
			Timeout:        time.Duration(r.GetTimeoutMs()) * time.Millisecond,
		})
	}
	return out, nil
}

func toProtoSecretInfo(info sandbox.SecretInfo) *computev1.SecretInfo {
	pb := &computev1.SecretInfo{
		Name:         info.Name,
		Placeholder:  info.Placeholder,
		AllowedHosts: append([]string(nil), info.AllowedHosts...),
		Format:       info.Format,
		IsCanary:     info.IsCanary,
	}
	if !info.CreatedAt.IsZero() {
		pb.CreatedAt = timestamppb.New(info.CreatedAt.UTC())
	}
	if !info.UpdatedAt.IsZero() {
		pb.UpdatedAt = timestamppb.New(info.UpdatedAt.UTC())
	}
	return pb
}

func toProtoCanaryIncident(inc sandbox.CanaryIncident) *computev1.CanaryIncident {
	pb := &computev1.CanaryIncident{
		IncidentId:         inc.IncidentID,
		SandboxId:          inc.SandboxID,
		SandboxInstanceUid: formatOptionalUUID(inc.SandboxInstanceUID),
		SecretName:         inc.SecretName,
		TargetHost:         inc.TargetHost,
		ForensicSnapshotId: inc.ForensicSnapshotID,
	}
	if !inc.DetectedAt.IsZero() {
		pb.DetectedAt = timestamppb.New(inc.DetectedAt.UTC())
	}
	return pb
}

func filterAndConvertCanaryIncidents(incidents []sandbox.CanaryIncident, instanceUID uuid.UUID) []*computev1.CanaryIncident {
	if len(incidents) == 0 {
		return nil
	}
	out := make([]*computev1.CanaryIncident, 0, len(incidents))
	for i := range incidents {
		inc := incidents[i]
		if instanceUID != uuid.Nil && inc.SandboxInstanceUID != uuid.Nil && inc.SandboxInstanceUID != instanceUID {
			continue
		}
		out = append(out, toProtoCanaryIncident(inc))
	}
	return out
}

func toProtoPendingApproval(appr sandbox.PendingApproval) *computev1.PendingApproval {
	pb := &computev1.PendingApproval{
		ApprovalId:         appr.ApprovalID,
		SandboxId:          appr.SandboxID,
		SandboxInstanceUid: formatOptionalUUID(appr.SandboxInstanceUID),
		TargetHost:         appr.TargetHost,
		Port:               uint32(appr.Port),
		Method:             appr.Method,
		Path:               appr.Path,
		Status:             string(appr.Status),
		Reason:             SanitizeText(appr.Reason, nil, nil),
	}
	if !appr.CreatedAt.IsZero() {
		pb.CreatedAt = timestamppb.New(appr.CreatedAt.UTC())
	}
	if !appr.ExpiresAt.IsZero() {
		pb.ExpiresAt = timestamppb.New(appr.ExpiresAt.UTC())
	}
	if !appr.ResolvedAt.IsZero() {
		pb.ResolvedAt = timestamppb.New(appr.ResolvedAt.UTC())
	}
	return pb
}

func fromProtoPreviewVisibility(vis computev1.PreviewVisibility) (sandbox.PreviewVisibility, error) {
	switch vis {
	case computev1.PreviewVisibility_PREVIEW_VISIBILITY_UNSPECIFIED:
		return "", nil
	case computev1.PreviewVisibility_PREVIEW_VISIBILITY_PRIVATE:
		return sandbox.PreviewVisibilityPrivate, nil
	case computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN:
		return sandbox.PreviewVisibilityToken, nil
	default:
		return "", fmt.Errorf("%w: unsupported preview visibility %v", sandbox.ErrInvalidRequest, vis)
	}
}

func toProtoPreviewVisibility(vis sandbox.PreviewVisibility) computev1.PreviewVisibility {
	switch vis {
	case sandbox.PreviewVisibilityPrivate:
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_PRIVATE
	case sandbox.PreviewVisibilityToken:
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN
	default:
		return computev1.PreviewVisibility_PREVIEW_VISIBILITY_UNSPECIFIED
	}
}

func toProtoPreviewRoute(route sandbox.PreviewRoute) *computev1.PreviewRoute {
	pb := &computev1.PreviewRoute{
		PreviewId:          route.PreviewID,
		SandboxId:          route.SandboxID,
		SandboxInstanceUid: formatOptionalUUID(route.SandboxInstanceUID),
		Port:               uint32(route.Port),
		Visibility:         toProtoPreviewVisibility(route.Visibility),
		Token:              route.Token,
		Url:                route.URL,
	}
	if !route.CreatedAt.IsZero() {
		pb.CreatedAt = timestamppb.New(route.CreatedAt.UTC())
	}
	return pb
}

func (s *Server) PutSecret(
	ctx context.Context,
	req *connect.Request[computev1.PutSecretRequest],
) (*connect.Response[computev1.PutSecretResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	secretEnv := secretValueEnv(req.Msg.GetValue())
	info, err := backend.PutSecret(ctx, sandbox.PutSecretRequest{
		Name:         req.Msg.GetName(),
		RealValue:    req.Msg.GetValue(),
		AllowedHosts: append([]string(nil), req.Msg.GetAllowedHosts()...),
		Format:       req.Msg.GetFormat(),
		IsCanary:     req.Msg.GetIsCanary(),
	})
	if err != nil {
		return nil, toConnectError(err, secretEnv, nil)
	}
	return connect.NewResponse(&computev1.PutSecretResponse{
		Secret: toProtoSecretInfo(info),
	}), nil
}

func (s *Server) ListSecrets(
	ctx context.Context,
	_ *connect.Request[computev1.ListSecretsRequest],
) (*connect.Response[computev1.ListSecretsResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	secrets, err := backend.ListSecrets(ctx)
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	out := make([]*computev1.SecretInfo, 0, len(secrets))
	for i := range secrets {
		out = append(out, toProtoSecretInfo(secrets[i]))
	}
	return connect.NewResponse(&computev1.ListSecretsResponse{
		Secrets: out,
	}), nil
}

func (s *Server) DeleteSecret(
	ctx context.Context,
	req *connect.Request[computev1.DeleteSecretRequest],
) (*connect.Response[computev1.DeleteSecretResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	if err := backend.DeleteSecret(ctx, req.Msg.GetName()); err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.DeleteSecretResponse{}), nil
}

func (s *Server) ListCanaryIncidents(
	ctx context.Context,
	req *connect.Request[computev1.ListCanaryIncidentsRequest],
) (*connect.Response[computev1.ListCanaryIncidentsResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	incidents, err := backend.ListCanaryIncidents(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	out := make([]*computev1.CanaryIncident, 0, len(incidents))
	for i := range incidents {
		out = append(out, toProtoCanaryIncident(incidents[i]))
	}
	return connect.NewResponse(&computev1.ListCanaryIncidentsResponse{
		Incidents: out,
	}), nil
}

func (s *Server) ListApprovals(
	ctx context.Context,
	req *connect.Request[computev1.ListApprovalsRequest],
) (*connect.Response[computev1.ListApprovalsResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	approvals, err := backend.ListApprovals(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	out := make([]*computev1.PendingApproval, 0, len(approvals))
	for i := range approvals {
		out = append(out, toProtoPendingApproval(approvals[i]))
	}
	return connect.NewResponse(&computev1.ListApprovalsResponse{
		Approvals: out,
	}), nil
}

func (s *Server) ResolveApproval(
	ctx context.Context,
	req *connect.Request[computev1.ResolveApprovalRequest],
) (*connect.Response[computev1.ResolveApprovalResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	appr, err := backend.ResolveApproval(ctx, req.Msg.GetApprovalId(), req.Msg.GetApproved(), req.Msg.GetReason())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.ResolveApprovalResponse{
		Approval: toProtoPendingApproval(appr),
	}), nil
}

func (s *Server) CreatePreview(
	ctx context.Context,
	req *connect.Request[computev1.CreatePreviewRequest],
) (*connect.Response[computev1.CreatePreviewResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	port := req.Msg.GetPort()
	if port == 0 || port > maxProtoPreviewPort {
		return nil, toConnectError(fmt.Errorf("%w: port must be in [1, %d]", sandbox.ErrInvalidRequest, maxProtoPreviewPort), nil, nil)
	}
	vis, err := fromProtoPreviewVisibility(req.Msg.GetVisibility())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	route, err := backend.CreatePreview(ctx, sandbox.CreatePreviewRequest{
		SandboxID:  req.Msg.GetSandboxId(),
		Port:       uint16(port),
		Visibility: vis,
	})
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.CreatePreviewResponse{
		Preview: toProtoPreviewRoute(route),
	}), nil
}

func (s *Server) ListPreviews(
	ctx context.Context,
	req *connect.Request[computev1.ListPreviewsRequest],
) (*connect.Response[computev1.ListPreviewsResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	routes, err := backend.ListPreviews(ctx, req.Msg.GetSandboxId())
	if err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	out := make([]*computev1.PreviewRoute, 0, len(routes))
	for i := range routes {
		out = append(out, toProtoPreviewRoute(routes[i]))
	}
	return connect.NewResponse(&computev1.ListPreviewsResponse{
		Previews: out,
	}), nil
}

func (s *Server) DeletePreview(
	ctx context.Context,
	req *connect.Request[computev1.DeletePreviewRequest],
) (*connect.Response[computev1.DeletePreviewResponse], error) {
	backend, err := s.requireSecurityBackend()
	if err != nil {
		return nil, err
	}
	if err := backend.DeletePreview(ctx, req.Msg.GetPreviewId()); err != nil {
		return nil, toConnectError(err, nil, nil)
	}
	return connect.NewResponse(&computev1.DeletePreviewResponse{}), nil
}
