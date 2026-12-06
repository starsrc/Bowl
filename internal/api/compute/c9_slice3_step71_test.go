package compute

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/sandbox"
)

type c9FakeBackend struct {
	*c8FakeBackend

	c9Mu                 sync.Mutex
	lastPutSecretReq     sandbox.PutSecretRequest
	lastDeleteSecretName string
	lastCanarySandboxID  string
	lastApprovalFilter   string
	lastResolveID        string
	lastResolveApproved  bool
	lastResolveReason    string
	lastCreatePreviewReq sandbox.CreatePreviewRequest
	lastPreviewFilter    string
	lastDeletePreviewID  string

	putSecretResp    sandbox.SecretInfo
	putSecretErr     error
	listSecretsResp  []sandbox.SecretInfo
	listSecretsErr   error
	deleteSecretErr  error
	canaryResp       []sandbox.CanaryIncident
	canaryErr        error
	approvalsResp    []sandbox.PendingApproval
	approvalsErr     error
	resolveResp      sandbox.PendingApproval
	resolveErr       error
	createPreviewRes sandbox.PreviewRoute
	createPreviewErr error
	listPreviewsResp []sandbox.PreviewRoute
	listPreviewsErr  error
	deletePreviewErr error
}

func newC9FakeBackend() *c9FakeBackend {
	return &c9FakeBackend{c8FakeBackend: newC8FakeBackend()}
}

func (f *c9FakeBackend) PutSecret(_ context.Context, req sandbox.PutSecretRequest) (sandbox.SecretInfo, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastPutSecretReq = req
	if f.putSecretErr != nil {
		return sandbox.SecretInfo{}, f.putSecretErr
	}
	return f.putSecretResp, nil
}

func (f *c9FakeBackend) ListSecrets(_ context.Context) ([]sandbox.SecretInfo, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	if f.listSecretsErr != nil {
		return nil, f.listSecretsErr
	}
	return append([]sandbox.SecretInfo(nil), f.listSecretsResp...), nil
}

func (f *c9FakeBackend) DeleteSecret(_ context.Context, name string) error {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastDeleteSecretName = name
	return f.deleteSecretErr
}

func (f *c9FakeBackend) ListCanaryIncidents(_ context.Context, sandboxID string) ([]sandbox.CanaryIncident, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastCanarySandboxID = sandboxID
	if f.canaryErr != nil {
		return nil, f.canaryErr
	}
	return append([]sandbox.CanaryIncident(nil), f.canaryResp...), nil
}

func (f *c9FakeBackend) ListApprovals(_ context.Context, sandboxID string) ([]sandbox.PendingApproval, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastApprovalFilter = sandboxID
	if f.approvalsErr != nil {
		return nil, f.approvalsErr
	}
	return append([]sandbox.PendingApproval(nil), f.approvalsResp...), nil
}

func (f *c9FakeBackend) ResolveApproval(_ context.Context, approvalID string, approved bool, reason string) (sandbox.PendingApproval, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastResolveID = approvalID
	f.lastResolveApproved = approved
	f.lastResolveReason = reason
	if f.resolveErr != nil {
		return sandbox.PendingApproval{}, f.resolveErr
	}
	return f.resolveResp, nil
}

func (f *c9FakeBackend) CreatePreview(_ context.Context, req sandbox.CreatePreviewRequest) (sandbox.PreviewRoute, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastCreatePreviewReq = req
	if f.createPreviewErr != nil {
		return sandbox.PreviewRoute{}, f.createPreviewErr
	}
	return f.createPreviewRes, nil
}

func (f *c9FakeBackend) ListPreviews(_ context.Context, sandboxID string) ([]sandbox.PreviewRoute, error) {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastPreviewFilter = sandboxID
	if f.listPreviewsErr != nil {
		return nil, f.listPreviewsErr
	}
	return append([]sandbox.PreviewRoute(nil), f.listPreviewsResp...), nil
}

func (f *c9FakeBackend) DeletePreview(_ context.Context, previewID string) error {
	f.c9Mu.Lock()
	defer f.c9Mu.Unlock()
	f.lastDeletePreviewID = previewID
	return f.deletePreviewErr
}

func newC9TestClientWithLogger(t *testing.T, backend Backend, logger *slog.Logger) computev1connect.ComputeServiceClient {
	t.Helper()
	srv, err := New(Params{Backend: backend, Logger: logger})
	require.NoError(t, err)
	pattern, handler := srv.HTTPHandler()
	mux := http.NewServeMux()
	mux.Handle(pattern, handler)
	return computev1connect.NewComputeServiceClient(
		&http.Client{
			Transport: c8RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				resp := rec.Result()
				resp.Request = req
				return resp, nil
			}),
		},
		"http://compute.local",
	)
}

func TestC9Step71_API_GivenCreateAndGetSandboxWithSecurityFields_ThenMapsSecretsHITLMITMTraceAndCanaries(t *testing.T) {
	fb := newC9FakeBackend()
	now := time.Date(2026, 12, 6, 16, 0, 0, 0, time.UTC)
	uid := uuid.MustParse("22222222-3333-7444-8555-666666666666")
	fb.createResp = sandbox.Info{
		SandboxID:          "sb-c9-api",
		SandboxInstanceUID: uid,
		State:              computestore.StateRunning,
		NetworkMode:        sandbox.NetworkModeEgress,
		SecretNames:        []string{"OPENAI_API_KEY", "HONEYPOT_KEY"},
		MITMEnabled:        true,
		TraceEnabled:       true,
	}
	fb.getResp = fb.createResp
	fb.canaryResp = []sandbox.CanaryIncident{
		{
			IncidentID:         "inc-1",
			SandboxID:          "sb-c9-api",
			SandboxInstanceUID: uid,
			SecretName:         "HONEYPOT_KEY",
			TargetHost:         "evil.example",
			ForensicSnapshotID: "snap-forensic-1",
			DetectedAt:         now,
		},
	}

	client := newC9TestClientWithLogger(t, fb, nil)

	createResp, err := client.CreateSandbox(context.Background(), connect.NewRequest(&computev1.CreateSandboxRequest{
		SandboxId:    "sb-c9-api",
		NetworkMode:  computev1.NetworkMode_NETWORK_MODE_EGRESS,
		SecretNames:  []string{"OPENAI_API_KEY", "HONEYPOT_KEY"},
		MitmEnabled:  true,
		TraceEnabled: true,
		HitlRules: []*computev1.HITLRule{
			{
				DomainPatterns: []string{"api.stripe.com", "*.payments.example"},
				Action:         "wait",
				TimeoutMs:      15000,
			},
		},
	}))
	require.NoError(t, err)

	fb.c8Mu.Lock()
	gotCreate := fb.lastCreateReq
	fb.c8Mu.Unlock()
	require.Equal(t, []string{"OPENAI_API_KEY", "HONEYPOT_KEY"}, gotCreate.SecretNames)
	require.True(t, gotCreate.MITMEnabled)
	require.True(t, gotCreate.TraceEnabled)
	require.Len(t, gotCreate.HITLRules, 1)
	require.Equal(t, []string{"api.stripe.com", "*.payments.example"}, gotCreate.HITLRules[0].DomainPatterns)
	require.Equal(t, sandbox.HITLActionWait, gotCreate.HITLRules[0].Action)
	require.Equal(t, 15*time.Second, gotCreate.HITLRules[0].Timeout)

	sb := createResp.Msg.GetSandbox()
	require.Equal(t, []string{"OPENAI_API_KEY", "HONEYPOT_KEY"}, sb.GetSecretNames())
	require.True(t, sb.GetMitmEnabled())
	require.True(t, sb.GetTraceEnabled())

	getResp, err := client.GetSandbox(context.Background(), connect.NewRequest(&computev1.GetSandboxRequest{
		SandboxId: "sb-c9-api",
	}))
	require.NoError(t, err)
	incidents := getResp.Msg.GetSandbox().GetCanaryIncidents()
	require.Len(t, incidents, 1)
	require.Equal(t, "inc-1", incidents[0].GetIncidentId())
	require.Equal(t, "HONEYPOT_KEY", incidents[0].GetSecretName())
	require.Equal(t, "evil.example", incidents[0].GetTargetHost())
	require.Equal(t, "snap-forensic-1", incidents[0].GetForensicSnapshotId())
	require.Equal(t, now, incidents[0].GetDetectedAt().AsTime().UTC())
}

func TestC9Step71_API_GivenSecretVaultCanaryHITLAndPreviewRPCs_ThenMapsAllFields(t *testing.T) {
	fb := newC9FakeBackend()
	now := time.Date(2026, 12, 6, 16, 10, 0, 0, time.UTC)
	uid := uuid.MustParse("33333333-4444-7555-8666-777777777777")

	fb.putSecretResp = sandbox.SecretInfo{
		Name:         "OPENAI_API_KEY",
		Placeholder:  "sk-bowl-ghost-0123456789abcdef0123456789abcdef",
		AllowedHosts: []string{"api.openai.com"},
		Format:       "openai",
		IsCanary:     false,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	fb.listSecretsResp = []sandbox.SecretInfo{fb.putSecretResp}
	fb.canaryResp = []sandbox.CanaryIncident{
		{
			IncidentID:         "inc-2",
			SandboxID:          "sb-1",
			SandboxInstanceUID: uid,
			SecretName:         "CANARY_KEY",
			TargetHost:         "exfil.example",
			ForensicSnapshotID: "snap-f2",
			DetectedAt:         now,
		},
	}
	fb.approvalsResp = []sandbox.PendingApproval{
		{
			ApprovalID:         "appr-1",
			SandboxID:          "sb-1",
			SandboxInstanceUID: uid,
			TargetHost:         "api.stripe.com",
			Port:               443,
			Method:             "POST",
			Path:               "/v1/charges",
			Status:             sandbox.ApprovalStatusPending,
			CreatedAt:          now,
			ExpiresAt:          now.Add(30 * time.Second),
		},
	}
	fb.resolveResp = sandbox.PendingApproval{
		ApprovalID:         "appr-1",
		SandboxID:          "sb-1",
		SandboxInstanceUID: uid,
		TargetHost:         "api.stripe.com",
		Port:               443,
		Method:             "POST",
		Path:               "/v1/charges",
		Status:             sandbox.ApprovalStatusApproved,
		Reason:             "operator verified",
		CreatedAt:          now,
		ExpiresAt:          now.Add(30 * time.Second),
		ResolvedAt:         now.Add(5 * time.Second),
	}
	fb.createPreviewRes = sandbox.PreviewRoute{
		PreviewID:          "prev-1",
		SandboxID:          "sb-1",
		SandboxInstanceUID: uid,
		Port:               3000,
		Visibility:         sandbox.PreviewVisibilityToken,
		Token:              "preview-secret-token-xyz",
		URL:                "https://3000-sb-1.preview.example.com",
		CreatedAt:          now,
	}
	fb.listPreviewsResp = []sandbox.PreviewRoute{fb.createPreviewRes}

	client := newC9TestClientWithLogger(t, fb, nil)

	putResp, err := client.PutSecret(context.Background(), connect.NewRequest(&computev1.PutSecretRequest{
		Name:         "OPENAI_API_KEY",
		Value:        "sk-real-top-secret-value-9999",
		AllowedHosts: []string{"api.openai.com"},
		Format:       "openai",
	}))
	require.NoError(t, err)
	require.Equal(t, "OPENAI_API_KEY", putResp.Msg.GetSecret().GetName())
	require.Equal(t, "sk-bowl-ghost-0123456789abcdef0123456789abcdef", putResp.Msg.GetSecret().GetPlaceholder())
	require.Equal(t, "openai", putResp.Msg.GetSecret().GetFormat())
	require.Equal(t, []string{"api.openai.com"}, putResp.Msg.GetSecret().GetAllowedHosts())

	listSecResp, err := client.ListSecrets(context.Background(), connect.NewRequest(&computev1.ListSecretsRequest{}))
	require.NoError(t, err)
	require.Len(t, listSecResp.Msg.GetSecrets(), 1)
	require.Equal(t, "OPENAI_API_KEY", listSecResp.Msg.GetSecrets()[0].GetName())

	_, err = client.DeleteSecret(context.Background(), connect.NewRequest(&computev1.DeleteSecretRequest{Name: "OPENAI_API_KEY"}))
	require.NoError(t, err)
	require.Equal(t, "OPENAI_API_KEY", fb.lastDeleteSecretName)

	canResp, err := client.ListCanaryIncidents(context.Background(), connect.NewRequest(&computev1.ListCanaryIncidentsRequest{SandboxId: "sb-1"}))
	require.NoError(t, err)
	require.Len(t, canResp.Msg.GetIncidents(), 1)
	require.Equal(t, "inc-2", canResp.Msg.GetIncidents()[0].GetIncidentId())
	require.Equal(t, uid.String(), canResp.Msg.GetIncidents()[0].GetSandboxInstanceUid())

	apprResp, err := client.ListApprovals(context.Background(), connect.NewRequest(&computev1.ListApprovalsRequest{SandboxId: "sb-1"}))
	require.NoError(t, err)
	require.Len(t, apprResp.Msg.GetApprovals(), 1)
	require.Equal(t, "appr-1", apprResp.Msg.GetApprovals()[0].GetApprovalId())
	require.Equal(t, uint32(443), apprResp.Msg.GetApprovals()[0].GetPort())
	require.Equal(t, "POST", apprResp.Msg.GetApprovals()[0].GetMethod())
	require.Equal(t, "/v1/charges", apprResp.Msg.GetApprovals()[0].GetPath())
	require.Equal(t, "pending", apprResp.Msg.GetApprovals()[0].GetStatus())

	resResp, err := client.ResolveApproval(context.Background(), connect.NewRequest(&computev1.ResolveApprovalRequest{
		ApprovalId: "appr-1",
		Approved:   true,
		Reason:     "operator verified",
	}))
	require.NoError(t, err)
	require.Equal(t, "approved", resResp.Msg.GetApproval().GetStatus())
	require.Equal(t, "operator verified", resResp.Msg.GetApproval().GetReason())

	prevResp, err := client.CreatePreview(context.Background(), connect.NewRequest(&computev1.CreatePreviewRequest{
		SandboxId:  "sb-1",
		Port:       3000,
		Visibility: computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN,
	}))
	require.NoError(t, err)
	require.Equal(t, "prev-1", prevResp.Msg.GetPreview().GetPreviewId())
	require.Equal(t, uint32(3000), prevResp.Msg.GetPreview().GetPort())
	require.Equal(t, computev1.PreviewVisibility_PREVIEW_VISIBILITY_TOKEN, prevResp.Msg.GetPreview().GetVisibility())
	require.Equal(t, "preview-secret-token-xyz", prevResp.Msg.GetPreview().GetToken())
	require.Equal(t, "https://3000-sb-1.preview.example.com", prevResp.Msg.GetPreview().GetUrl())

	listPrevResp, err := client.ListPreviews(context.Background(), connect.NewRequest(&computev1.ListPreviewsRequest{SandboxId: "sb-1"}))
	require.NoError(t, err)
	require.Len(t, listPrevResp.Msg.GetPreviews(), 1)
	require.Equal(t, "prev-1", listPrevResp.Msg.GetPreviews()[0].GetPreviewId())

	_, err = client.DeletePreview(context.Background(), connect.NewRequest(&computev1.DeletePreviewRequest{PreviewId: "prev-1"}))
	require.NoError(t, err)
	require.Equal(t, "prev-1", fb.lastDeletePreviewID)
}

func TestC9Step71_API_GivenSecretAndPreviewErrors_ThenRedactsSecretValueAndPreviewTokensAndMapsExactCodes(t *testing.T) {
	t.Run("PutSecret value never echoed in validation or backend errors or logs", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		fb := newC9FakeBackend()
		secretVal := "sk-ultra=secret=9988776655"
		fb.putSecretErr = fmt.Errorf("%w: rejected raw value %s", sandbox.ErrInvalidRequest, secretVal)

		client := newC9TestClientWithLogger(t, fb, logger)

		_, err := client.PutSecret(context.Background(), connect.NewRequest(&computev1.PutSecretRequest{
			Name:  "MY_KEY",
			Value: secretVal,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
		require.NotContains(t, err.Error(), secretVal)
		require.Contains(t, err.Error(), "[REDACTED]")
		require.NotContains(t, logBuf.String(), secretVal)

		_, valErr := client.PutSecret(context.Background(), connect.NewRequest(&computev1.PutSecretRequest{
			Name:  "BAD=NAME",
			Value: secretVal,
		}))
		require.Error(t, valErr)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(valErr))
		require.NotContains(t, valErr.Error(), secretVal)
		require.NotContains(t, logBuf.String(), secretVal)
	})

	t.Run("Preview token redacted from errors and logs", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		fb := newC9FakeBackend()
		leakToken := "tok_preview_live_supersecret_123456"
		fb.createPreviewErr = fmt.Errorf("%w: failed url https://3000-sb-1.example.com?token=%s cookie bowl_preview_token=%s", sandbox.ErrPreviewDisabled, leakToken, leakToken)

		client := newC9TestClientWithLogger(t, fb, logger)
		_, err := client.CreatePreview(context.Background(), connect.NewRequest(&computev1.CreatePreviewRequest{
			SandboxId: "sb-1",
			Port:      3000,
		}))
		require.Error(t, err)
		require.Equal(t, connect.CodeFailedPrecondition, connect.CodeOf(err))
		require.NotContains(t, err.Error(), leakToken)
		require.NotContains(t, logBuf.String(), leakToken)
	})

	t.Run("Sentinel errors map to exact ConnectRPC status codes", func(t *testing.T) {
		cases := []struct {
			name     string
			err      error
			wantCode connect.Code
			call     func(computev1connect.ComputeServiceClient) error
		}{
			{
				name:     "ErrSecretNotFound -> NotFound",
				err:      sandbox.ErrSecretNotFound,
				wantCode: connect.CodeNotFound,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.DeleteSecret(context.Background(), connect.NewRequest(&computev1.DeleteSecretRequest{Name: "MISSING"}))
					return e
				},
			},
			{
				name:     "ErrSecretVaultUnavailable -> FailedPrecondition",
				err:      sandbox.ErrSecretVaultUnavailable,
				wantCode: connect.CodeFailedPrecondition,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.ListSecrets(context.Background(), connect.NewRequest(&computev1.ListSecretsRequest{}))
					return e
				},
			},
			{
				name:     "ErrApprovalNotFound -> NotFound",
				err:      sandbox.ErrApprovalNotFound,
				wantCode: connect.CodeNotFound,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.ResolveApproval(context.Background(), connect.NewRequest(&computev1.ResolveApprovalRequest{ApprovalId: "missing", Approved: true}))
					return e
				},
			},
			{
				name:     "ErrApprovalAlreadyResolved -> FailedPrecondition",
				err:      sandbox.ErrApprovalAlreadyResolved,
				wantCode: connect.CodeFailedPrecondition,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.ResolveApproval(context.Background(), connect.NewRequest(&computev1.ResolveApprovalRequest{ApprovalId: "done", Approved: true}))
					return e
				},
			},
			{
				name:     "ErrPreviewNotFound -> NotFound",
				err:      sandbox.ErrPreviewNotFound,
				wantCode: connect.CodeNotFound,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.DeletePreview(context.Background(), connect.NewRequest(&computev1.DeletePreviewRequest{PreviewId: "missing"}))
					return e
				},
			},
			{
				name:     "ErrPreviewDisabled -> FailedPrecondition",
				err:      sandbox.ErrPreviewDisabled,
				wantCode: connect.CodeFailedPrecondition,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.CreatePreview(context.Background(), connect.NewRequest(&computev1.CreatePreviewRequest{SandboxId: "sb-1", Port: 8080}))
					return e
				},
			},
			{
				name:     "ErrSandboxNotRunning -> FailedPrecondition",
				err:      sandbox.ErrSandboxNotRunning,
				wantCode: connect.CodeFailedPrecondition,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.CreatePreview(context.Background(), connect.NewRequest(&computev1.CreatePreviewRequest{SandboxId: "sb-1", Port: 8080}))
					return e
				},
			},
			{
				name:     "ErrInstanceUIDMismatch -> FailedPrecondition",
				err:      sandbox.ErrInstanceUIDMismatch,
				wantCode: connect.CodeFailedPrecondition,
				call: func(c computev1connect.ComputeServiceClient) error {
					_, e := c.CreatePreview(context.Background(), connect.NewRequest(&computev1.CreatePreviewRequest{SandboxId: "sb-1", Port: 8080}))
					return e
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				fb := newC9FakeBackend()
				fb.deleteSecretErr = tc.err
				fb.listSecretsErr = tc.err
				fb.resolveErr = tc.err
				fb.deletePreviewErr = tc.err
				fb.createPreviewErr = tc.err
				client := newC9TestClientWithLogger(t, fb, nil)
				err := tc.call(client)
				require.Error(t, err)
				require.Equal(t, tc.wantCode, connect.CodeOf(err))
			})
		}
	})

	t.Run("Non-SecurityBackend returns CodeUnimplemented", func(t *testing.T) {
		fb := newC8FakeBackend()
		client := newC9TestClientWithLogger(t, fb, nil)
		_, err := client.ListSecrets(context.Background(), connect.NewRequest(&computev1.ListSecretsRequest{}))
		require.Error(t, err)
		require.Equal(t, connect.CodeUnimplemented, connect.CodeOf(err))
	})
}
