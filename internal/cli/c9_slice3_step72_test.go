package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
)

type c9StubComputeService struct {
	*stubComputeService

	lastPutSecretReq     *computev1.PutSecretRequest
	lastDeleteSecretReq  *computev1.DeleteSecretRequest
	lastListCanaryReq    *computev1.ListCanaryIncidentsRequest
	lastListApprovalsReq *computev1.ListApprovalsRequest
	lastResolveReq       *computev1.ResolveApprovalRequest
	lastCreatePreviewReq *computev1.CreatePreviewRequest
	lastListPreviewsReq  *computev1.ListPreviewsRequest
	lastDeletePreviewReq *computev1.DeletePreviewRequest

	secrets   []*computev1.SecretInfo
	incidents []*computev1.CanaryIncident
	approvals []*computev1.PendingApproval
	previews  []*computev1.PreviewRoute
}

func newC9StubComputeService() *c9StubComputeService {
	now := timestamppb.New(time.Date(2026, 12, 6, 18, 0, 0, 0, time.UTC))
	sec := &computev1.SecretInfo{
		Name:         "OPENAI_API_KEY",
		Placeholder:  "sk-bowl-ghost-1234567890abcdef1234567890abcdef",
		AllowedHosts: []string{"api.openai.com"},
		Format:       "openai",
		IsCanary:     false,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	inc := &computev1.CanaryIncident{
		IncidentId:         "inc-cli-1",
		SandboxId:          "sb-1",
		SandboxInstanceUid: "11111111-1111-7111-8111-111111111111",
		SecretName:         "HONEYPOT",
		TargetHost:         "evil.example",
		ForensicSnapshotId: "snap-forensic-cli",
		DetectedAt:         now,
	}
	appr := &computev1.PendingApproval{
		ApprovalId:         "appr-cli-1",
		SandboxId:          "sb-1",
		SandboxInstanceUid: "11111111-1111-7111-8111-111111111111",
		TargetHost:         "api.stripe.com",
		Port:               443,
		Method:             "POST",
		Path:               "/v1/charges",
		Status:             "pending",
		CreatedAt:          now,
		ExpiresAt:          timestamppb.New(now.AsTime().Add(30 * time.Second)),
	}
	prev := &computev1.PreviewRoute{
		PreviewId:          "prev-cli-1",
		SandboxId:          "sb-1",
		SandboxInstanceUid: "11111111-1111-7111-8111-111111111111",
		Port:               3000,
		Visibility:         computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN,
		Token:              "preview-tok-abc",
		Url:                "https://3000-sb-1.preview.example.com",
		CreatedAt:          now,
	}
	return &c9StubComputeService{
		stubComputeService: newStubComputeService(),
		secrets:            []*computev1.SecretInfo{sec},
		incidents:          []*computev1.CanaryIncident{inc},
		approvals:          []*computev1.PendingApproval{appr},
		previews:           []*computev1.PreviewRoute{prev},
	}
}

func (s *c9StubComputeService) PutSecret(_ context.Context, req *connect.Request[computev1.PutSecretRequest]) (*connect.Response[computev1.PutSecretResponse], error) {
	s.mu.Lock()
	s.lastPutSecretReq = req.Msg
	s.mu.Unlock()
	format := req.Msg.GetFormat()
	if req.Msg.GetIsCanary() {
		format = "canary"
	}
	if format == "" {
		format = "generic"
	}
	return connect.NewResponse(&computev1.PutSecretResponse{
		Secret: &computev1.SecretInfo{
			Name:         req.Msg.GetName(),
			Placeholder:  "bowl_ghost_placeholder",
			AllowedHosts: append([]string(nil), req.Msg.GetAllowedHosts()...),
			Format:       format,
			IsCanary:     req.Msg.GetIsCanary() || format == "canary",
			CreatedAt:    timestamppb.Now(),
			UpdatedAt:    timestamppb.Now(),
		},
	}), nil
}

func (s *c9StubComputeService) ListSecrets(_ context.Context, _ *connect.Request[computev1.ListSecretsRequest]) (*connect.Response[computev1.ListSecretsResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return connect.NewResponse(&computev1.ListSecretsResponse{Secrets: s.secrets}), nil
}

func (s *c9StubComputeService) DeleteSecret(_ context.Context, req *connect.Request[computev1.DeleteSecretRequest]) (*connect.Response[computev1.DeleteSecretResponse], error) {
	s.mu.Lock()
	s.lastDeleteSecretReq = req.Msg
	s.mu.Unlock()
	return connect.NewResponse(&computev1.DeleteSecretResponse{}), nil
}

func (s *c9StubComputeService) ListCanaryIncidents(_ context.Context, req *connect.Request[computev1.ListCanaryIncidentsRequest]) (*connect.Response[computev1.ListCanaryIncidentsResponse], error) {
	s.mu.Lock()
	s.lastListCanaryReq = req.Msg
	incs := s.incidents
	s.mu.Unlock()
	return connect.NewResponse(&computev1.ListCanaryIncidentsResponse{Incidents: incs}), nil
}

func (s *c9StubComputeService) ListApprovals(_ context.Context, req *connect.Request[computev1.ListApprovalsRequest]) (*connect.Response[computev1.ListApprovalsResponse], error) {
	s.mu.Lock()
	s.lastListApprovalsReq = req.Msg
	apprs := s.approvals
	s.mu.Unlock()
	return connect.NewResponse(&computev1.ListApprovalsResponse{Approvals: apprs}), nil
}

func (s *c9StubComputeService) ResolveApproval(_ context.Context, req *connect.Request[computev1.ResolveApprovalRequest]) (*connect.Response[computev1.ResolveApprovalResponse], error) {
	s.mu.Lock()
	s.lastResolveReq = req.Msg
	s.mu.Unlock()
	status := "denied"
	if req.Msg.GetApproved() {
		status = "approved"
	}
	return connect.NewResponse(&computev1.ResolveApprovalResponse{
		Approval: &computev1.PendingApproval{
			ApprovalId: req.Msg.GetApprovalId(),
			SandboxId:  "sb-1",
			TargetHost: "api.stripe.com",
			Port:       443,
			Status:     status,
			Reason:     req.Msg.GetReason(),
			ResolvedAt: timestamppb.Now(),
		},
	}), nil
}

func (s *c9StubComputeService) CreatePreview(_ context.Context, req *connect.Request[computev1.CreatePreviewRequest]) (*connect.Response[computev1.CreatePreviewResponse], error) {
	s.mu.Lock()
	s.lastCreatePreviewReq = req.Msg
	prev := s.previews[0]
	s.mu.Unlock()
	vis := req.Msg.GetVisibility()
	if vis == computev1.PreviewVisibility_PREVIEW_VISIBILITY_UNSPECIFIED {
		vis = computev1.PreviewVisibility_PREVIEW_VISIBILITY_PRIVATE
	}
	tok := ""
	if vis == computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN {
		tok = prev.GetToken()
	}
	return connect.NewResponse(&computev1.CreatePreviewResponse{
		Preview: &computev1.PreviewRoute{
			PreviewId:          prev.GetPreviewId(),
			SandboxId:          req.Msg.GetSandboxId(),
			SandboxInstanceUid: prev.GetSandboxInstanceUid(),
			Port:               req.Msg.GetPort(),
			Visibility:         vis,
			Token:              tok,
			Url:                prev.GetUrl(),
			CreatedAt:          prev.GetCreatedAt(),
		},
	}), nil
}

func (s *c9StubComputeService) ListPreviews(_ context.Context, req *connect.Request[computev1.ListPreviewsRequest]) (*connect.Response[computev1.ListPreviewsResponse], error) {
	s.mu.Lock()
	s.lastListPreviewsReq = req.Msg
	prevs := s.previews
	s.mu.Unlock()
	return connect.NewResponse(&computev1.ListPreviewsResponse{Previews: prevs}), nil
}

func (s *c9StubComputeService) DeletePreview(_ context.Context, req *connect.Request[computev1.DeletePreviewRequest]) (*connect.Response[computev1.DeletePreviewResponse], error) {
	s.mu.Lock()
	s.lastDeletePreviewReq = req.Msg
	s.mu.Unlock()
	return connect.NewResponse(&computev1.DeletePreviewResponse{}), nil
}

func TestC9Step72_SandboxCreateCLI_GivenSecurityFlags_ThenParsesAndForwardsSecretsHITLMITMAndTrace(t *testing.T) {
	svc := newC9StubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{
		"--endpoint", endpoint,
		"sandbox", "create", "sb-c9",
		"--network", "egress",
		"--secret", "OPENAI_API_KEY",
		"--secret", "HONEYPOT",
		"--mitm",
		"--hitl-rule", "api.stripe.com,*.payments.example:wait:15s",
		"--hitl-rule", "admin.internal:deny",
		"--trace",
	}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.NotNil(t, svc.lastCreateReq)
	require.Equal(t, []string{"OPENAI_API_KEY", "HONEYPOT"}, svc.lastCreateReq.GetSecretNames())
	require.True(t, svc.lastCreateReq.GetMitmEnabled())
	require.True(t, svc.lastCreateReq.GetTraceEnabled())
	require.Len(t, svc.lastCreateReq.GetHitlRules(), 2)
	require.Equal(t, []string{"api.stripe.com", "*.payments.example"}, svc.lastCreateReq.GetHitlRules()[0].GetDomainPatterns())
	require.Equal(t, "wait", svc.lastCreateReq.GetHitlRules()[0].GetAction())
	require.Equal(t, uint32(15000), svc.lastCreateReq.GetHitlRules()[0].GetTimeoutMs())
	require.Equal(t, []string{"admin.internal"}, svc.lastCreateReq.GetHitlRules()[1].GetDomainPatterns())
	require.Equal(t, "deny", svc.lastCreateReq.GetHitlRules()[1].GetAction())

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{
		"--endpoint", endpoint,
		"sandbox", "create", "sb-bad-hitl",
		"--hitl-rule", "api.stripe.com:invalid-action",
	}, &stdout, &stderr)
	require.Equal(t, 2, code, "stderr=%s", stderr.String())
}

func TestC9Step72_SandboxSecretCLI_GivenSetLsAndRm_ThenHandlesVaultOperationsAndRedactsValues(t *testing.T) {
	svc := newC9StubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{
		"--endpoint", endpoint,
		"sandbox", "secret", "set", "OPENAI_API_KEY",
		"--value", "sk-real-secret-value-xyz",
		"--allow-host", "api.openai.com",
		"--format", "openai",
	}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.NotNil(t, svc.lastPutSecretReq)
	require.Equal(t, "OPENAI_API_KEY", svc.lastPutSecretReq.GetName())
	require.Equal(t, "sk-real-secret-value-xyz", svc.lastPutSecretReq.GetValue())
	require.Equal(t, []string{"api.openai.com"}, svc.lastPutSecretReq.GetAllowedHosts())
	require.Equal(t, "openai", svc.lastPutSecretReq.GetFormat())
	require.NotContains(t, stdout.String(), "sk-real-secret-value-xyz")
	require.Contains(t, stdout.String(), "bowl_ghost_placeholder")

	stdout.Reset()
	stderr.Reset()
	rt := defaultCLIRuntime()
	rt.diskStdin = strings.NewReader("ghp_from_stdin_secret\n")
	code = executeWithRuntime(
		rt,
		[]string{"--endpoint", endpoint, "sandbox", "secret", "set", "STDIN_SECRET", "--value-stdin", "--allow-host", "api.github.com", "--format", "github"},
		&stdout,
		&stderr,
	)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "ghp_from_stdin_secret", svc.lastPutSecretReq.GetValue())
	require.NotContains(t, stdout.String(), "ghp_from_stdin_secret")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "secret", "set", "CANARY_TOKEN", "--canary"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.True(t, svc.lastPutSecretReq.GetIsCanary())

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "secret", "ls"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	var listOut struct {
		Secrets []map[string]any `json:"secrets"`
	}
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &listOut))
	require.Len(t, listOut.Secrets, 1)
	require.Equal(t, "OPENAI_API_KEY", listOut.Secrets[0]["name"])
	_, hasValue := listOut.Secrets[0]["value"]
	require.False(t, hasValue)

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "secret", "rm", "OPENAI_API_KEY"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "OPENAI_API_KEY", svc.lastDeleteSecretReq.GetName())
}

func TestC9Step72_SandboxApprovalCanaryAndPreviewCLI_ThenHandlesAllSubcommandsAndJSON(t *testing.T) {
	svc := newC9StubComputeService()
	endpoint := startStubComputeH2CServer(t, svc)

	var stdout, stderr bytes.Buffer
	code := Execute([]string{"--endpoint", endpoint, "sandbox", "approval", "ls", "--sandbox", "sb-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "sb-1", svc.lastListApprovalsReq.GetSandboxId())
	require.Contains(t, stdout.String(), "appr-cli-1")
	require.Contains(t, stdout.String(), "api.stripe.com:443")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "approval", "approve", "appr-cli-1", "--reason", "looks good"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "appr-cli-1", svc.lastResolveReq.GetApprovalId())
	require.True(t, svc.lastResolveReq.GetApproved())
	require.Equal(t, "looks good", svc.lastResolveReq.GetReason())

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "approval", "deny", "appr-cli-1", "--reason", "suspicious"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.False(t, svc.lastResolveReq.GetApproved())
	require.Equal(t, "suspicious", svc.lastResolveReq.GetReason())

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "canary", "ls", "--sandbox", "sb-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "sb-1", svc.lastListCanaryReq.GetSandboxId())
	var canaryOut struct {
		Incidents []map[string]any `json:"incidents"`
	}
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &canaryOut))
	require.Len(t, canaryOut.Incidents, 1)
	require.Equal(t, "snap-forensic-cli", canaryOut.Incidents[0]["forensic_snapshot_id"])

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "--json", "sandbox", "preview", "create", "sb-1", "--port", "3000", "--visibility", "token"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "sb-1", svc.lastCreatePreviewReq.GetSandboxId())
	require.Equal(t, uint32(3000), svc.lastCreatePreviewReq.GetPort())
	require.Equal(t, computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN, svc.lastCreatePreviewReq.GetVisibility())
	var prevOut map[string]any
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &prevOut))
	require.Equal(t, "https://3000-sb-1.preview.example.com", prevOut["url"])
	require.Equal(t, "preview-tok-abc", prevOut["token"])

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "preview", "ls", "--sandbox", "sb-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "sb-1", svc.lastListPreviewsReq.GetSandboxId())
	require.Contains(t, stdout.String(), "prev-cli-1")

	stdout.Reset()
	stderr.Reset()
	code = Execute([]string{"--endpoint", endpoint, "sandbox", "preview", "rm", "prev-cli-1"}, &stdout, &stderr)
	require.Equal(t, 0, code, "stderr=%s", stderr.String())
	require.Equal(t, "prev-cli-1", svc.lastDeletePreviewReq.GetPreviewId())
}
