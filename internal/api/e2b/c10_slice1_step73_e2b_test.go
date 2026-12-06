package e2b_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/api/e2b"
	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
)

type fakeBackend struct {
	mu          sync.Mutex
	nextSeq     int
	sandboxes   map[string]sandbox.Info
	createReqs  []sandbox.CreateSandboxRequest
	execReqs    []sandbox.ExecRequest
	execFn      func(ctx context.Context, sandboxID string, req sandbox.ExecRequest, stdout, stderr io.Writer) (guestproto.ProcWaitResponse, error)
	previews    map[string]sandbox.PreviewRoute
	previewDom  string
	now         func() time.Time
	defaultDisk uuid.UUID
	defaultBr   string
}

func newFakeBackend(now func() time.Time) *fakeBackend {
	return &fakeBackend{
		sandboxes:  make(map[string]sandbox.Info),
		previews:   make(map[string]sandbox.PreviewRoute),
		previewDom: "preview.example.com",
		now:        now,
		defaultBr:  "main",
	}
}

func (f *fakeBackend) CreateSandbox(_ context.Context, req sandbox.CreateSandboxRequest) (sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := strings.TrimSpace(req.SandboxID)
	if id == "" {
		return sandbox.Info{}, fmt.Errorf("%w: sandbox_id must not be empty", sandbox.ErrInvalidRequest)
	}
	f.nextSeq++
	now := f.now()
	netMode := req.NetworkMode
	if netMode == "" {
		netMode = sandbox.NetworkModeNone
	}
	diskID := req.WorkspaceDiskID
	if diskID == uuid.Nil {
		diskID = f.defaultDisk
	}
	branch := req.WorkspaceBranch
	if branch == "" {
		branch = f.defaultBr
	}
	info := sandbox.Info{
		SandboxID:          id,
		SandboxInstanceUID: uuid.Must(uuid.NewV7()),
		State:              computestore.StateRunning,
		WorkspaceDiskID:    diskID,
		WorkspaceBranch:    branch,
		NetworkMode:        netMode,
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	f.createReqs = append(f.createReqs, req)
	f.sandboxes[id] = info
	return info, nil
}

func (f *fakeBackend) GetSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.sandboxes[sandboxID]
	if !ok {
		return sandbox.Info{}, sandbox.ErrNotFound
	}
	return info, nil
}

func (f *fakeBackend) ListSandboxes(_ context.Context) ([]sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ids := make([]string, 0, len(f.sandboxes))
	for id := range f.sandboxes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]sandbox.Info, 0, len(ids))
	for _, id := range ids {
		out = append(out, f.sandboxes[id])
	}
	return out, nil
}

func (f *fakeBackend) DeleteSandbox(_ context.Context, req sandbox.DeleteSandboxRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sandboxes[req.SandboxID]; !ok {
		return sandbox.ErrNotFound
	}
	delete(f.sandboxes, req.SandboxID)
	return nil
}

func (f *fakeBackend) HibernateSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.sandboxes[sandboxID]
	if !ok {
		return sandbox.Info{}, sandbox.ErrNotFound
	}
	if info.State == computestore.StateHibernated {
		return sandbox.Info{}, sandbox.ErrHibernated
	}
	if info.State != computestore.StateRunning {
		return sandbox.Info{}, sandbox.ErrNotRunning
	}
	info.State = computestore.StateHibernated
	info.UpdatedAt = f.now()
	f.sandboxes[sandboxID] = info
	return info, nil
}

func (f *fakeBackend) WakeSandbox(_ context.Context, sandboxID string) (sandbox.Info, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.sandboxes[sandboxID]
	if !ok {
		return sandbox.Info{}, sandbox.ErrNotFound
	}
	info.State = computestore.StateRunning
	info.UpdatedAt = f.now()
	f.sandboxes[sandboxID] = info
	return info, nil
}

func (f *fakeBackend) Exec(ctx context.Context, sandboxID string, req sandbox.ExecRequest, stdout, stderr io.Writer) (guestproto.ProcWaitResponse, error) {
	f.mu.Lock()
	info, ok := f.sandboxes[sandboxID]
	fn := f.execFn
	if ok {
		f.execReqs = append(f.execReqs, req)
	}
	f.mu.Unlock()
	if !ok {
		return guestproto.ProcWaitResponse{}, sandbox.ErrNotFound
	}
	if info.State != computestore.StateRunning {
		return guestproto.ProcWaitResponse{}, sandbox.ErrNotRunning
	}
	if fn != nil {
		return fn(ctx, sandboxID, req, stdout, stderr)
	}
	_, _ = io.WriteString(stdout, "ok\n")
	return guestproto.ProcWaitResponse{ExitCode: 0, Exited: true}, nil
}

func (f *fakeBackend) CreatePreview(_ context.Context, req sandbox.CreatePreviewRequest) (sandbox.PreviewRoute, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.sandboxes[req.SandboxID]
	if !ok {
		return sandbox.PreviewRoute{}, sandbox.ErrNotFound
	}
	if f.previewDom == "" {
		return sandbox.PreviewRoute{}, sandbox.ErrPreviewDisabled
	}
	if info.State != computestore.StateRunning {
		return sandbox.PreviewRoute{}, sandbox.ErrNotRunning
	}
	vis := req.Visibility
	if vis == "" {
		vis = sandbox.PreviewVisibilityToken
	}
	tok := ""
	if vis == sandbox.PreviewVisibilityToken {
		tok = fmt.Sprintf("tok-%s-%d", req.SandboxID, req.Port)
	}
	route := sandbox.PreviewRoute{
		PreviewID:          fmt.Sprintf("prev-%s-%d", req.SandboxID, req.Port),
		SandboxID:          req.SandboxID,
		SandboxInstanceUID: info.SandboxInstanceUID,
		Port:               req.Port,
		Visibility:         vis,
		Token:              tok,
		URL:                fmt.Sprintf("https://%d-%s.%s", req.Port, req.SandboxID, f.previewDom),
		CreatedAt:          f.now(),
	}
	f.previews[fmt.Sprintf("%s:%d", req.SandboxID, req.Port)] = route
	return route, nil
}

func (f *fakeBackend) ResolvePreview(_ context.Context, sandboxID string, port uint16) (sandbox.PreviewRoute, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	route, ok := f.previews[fmt.Sprintf("%s:%d", sandboxID, port)]
	if !ok {
		return sandbox.PreviewRoute{}, sandbox.ErrPreviewNotFound
	}
	return route, nil
}

func (f *fakeBackend) snapshotCreateReqs() []sandbox.CreateSandboxRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sandbox.CreateSandboxRequest(nil), f.createReqs...)
}

func (f *fakeBackend) snapshotExecReqs() []sandbox.ExecRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sandbox.ExecRequest(nil), f.execReqs...)
}

func newTestAuthenticator(token string) *httpauth.Authenticator {
	auth := httpauth.NewAuthenticator(config.AuthConfig{TokenVal: token})
	return &auth
}

func TestC10Step73_Auth_GivenXAPIKeyBearerAndMTLS_ThenEnforcesFailClosed(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	backend := newFakeBackend(func() time.Time { return baseTime })

	t.Run("RejectsMissingWrongAndDuplicateCredentials", func(t *testing.T) {
		h, err := e2b.NewHandler(e2b.HandlerOptions{
			Backend:       backend,
			Authenticator: newTestAuthenticator("secret-e2b-key"),
			Now:           func() time.Time { return baseTime },
		})
		require.NoError(t, err)

		cases := []struct {
			name    string
			headers map[string][]string
		}{
			{
				name: "NoAuthHeader",
			},
			{
				name:    "WrongXAPIKey",
				headers: map[string][]string{"X-API-Key": {"wrong-key"}},
			},
			{
				name:    "WrongBearer",
				headers: map[string][]string{"Authorization": {"Bearer wrong-key"}},
			},
			{
				name:    "DuplicateXAPIKey",
				headers: map[string][]string{"X-API-Key": {"secret-e2b-key", "secret-e2b-key"}},
			},
			{
				name:    "WhitespaceXAPIKey",
				headers: map[string][]string{"X-API-Key": {" secret-e2b-key "}},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
				maps.Copy(req.Header, tc.headers)
				rec := httptest.NewRecorder()

				h.ServeHTTP(rec, req)

				require.Equal(t, http.StatusUnauthorized, rec.Code)
				var errResp e2b.ErrorResponse
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
				require.Equal(t, http.StatusUnauthorized, errResp.Code)
				require.Equal(t, "unauthorized", errResp.Message)
			})
		}
	})

	t.Run("AcceptsValidXAPIKeyAndValidBearer", func(t *testing.T) {
		h, err := e2b.NewHandler(e2b.HandlerOptions{
			Backend:       backend,
			Authenticator: newTestAuthenticator("secret-e2b-key"),
			Now:           func() time.Time { return baseTime },
		})
		require.NoError(t, err)

		reqKey := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
		reqKey.Header.Set("X-API-Key", "secret-e2b-key")
		recKey := httptest.NewRecorder()
		h.ServeHTTP(recKey, reqKey)
		require.Equal(t, http.StatusOK, recKey.Code)

		reqBearer := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
		reqBearer.Header.Set("Authorization", "Bearer secret-e2b-key")
		recBearer := httptest.NewRecorder()
		h.ServeHTTP(recBearer, reqBearer)
		require.Equal(t, http.StatusOK, recBearer.Code)
	})

	t.Run("FailsClosedWhenAuthenticatorNilOrDisabled", func(t *testing.T) {
		disabledAuth := httpauth.NewAuthenticator(config.AuthConfig{})
		for _, auth := range []*httpauth.Authenticator{nil, &disabledAuth} {
			h, err := e2b.NewHandler(e2b.HandlerOptions{
				Backend:       backend,
				Authenticator: auth,
				Now:           func() time.Time { return baseTime },
			})
			require.NoError(t, err)

			req := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
			req.Header.Set("X-API-Key", "anything")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			require.Equal(t, http.StatusUnauthorized, rec.Code)
			var errResp e2b.ErrorResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
			require.Equal(t, http.StatusUnauthorized, errResp.Code)
			require.Equal(t, "unauthorized", errResp.Message)
		}
	})

	t.Run("AcceptsMTLSWhenRequiredAndVerified", func(t *testing.T) {
		mtlsAuth := httpauth.NewAuthenticator(config.AuthConfig{
			TLSCertFileVal:     "/etc/bowl/server.crt",
			TLSKeyFileVal:      "/etc/bowl/server.key",
			TLSClientCAFileVal: "/etc/bowl/ca.pem",
		})
		h, err := e2b.NewHandler(e2b.HandlerOptions{
			Backend:       backend,
			Authenticator: &mtlsAuth,
			Now:           func() time.Time { return baseTime },
		})
		require.NoError(t, err)

		reqNoTLS := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
		recNoTLS := httptest.NewRecorder()
		h.ServeHTTP(recNoTLS, reqNoTLS)
		require.Equal(t, http.StatusUnauthorized, recNoTLS.Code)

		reqTLS := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
		reqTLS.TLS = &tls.ConnectionState{
			VerifiedChains: [][]*x509.Certificate{{&x509.Certificate{}}},
		}
		recTLS := httptest.NewRecorder()
		h.ServeHTTP(recTLS, reqTLS)
		require.Equal(t, http.StatusOK, recTLS.Code)
	})
}

func TestC10Step73_SandboxCRUD_GivenValidCreateListGetDelete_ThenMapsFieldsAndNetworkMode(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	backend := newFakeBackend(func() time.Time { return baseTime })
	h, err := e2b.NewHandler(e2b.HandlerOptions{
		Backend:       backend,
		Authenticator: newTestAuthenticator("crud-key"),
		Now:           func() time.Time { return baseTime },
	})
	require.NoError(t, err)

	allowInternet := true
	createBody, err := json.Marshal(e2b.CreateSandboxRequest{
		TemplateID:          "code-interpreter-v1",
		Timeout:             120,
		Metadata:            map[string]string{"team": "core"},
		EnvVars:             map[string]string{"FOO": "bar"},
		AllowInternetAccess: &allowInternet,
		Alias:               "python-env",
	})
	require.NoError(t, err)

	reqCreate := httptest.NewRequest(http.MethodPost, "/sandboxes", bytes.NewReader(createBody))
	reqCreate.Header.Set("X-API-Key", "crud-key")
	recCreate := httptest.NewRecorder()
	h.ServeHTTP(recCreate, reqCreate)

	require.Equal(t, http.StatusCreated, recCreate.Code)
	var created e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))
	require.True(t, strings.HasPrefix(created.SandboxID, "e2b-"))
	require.Equal(t, "code-interpreter-v1", created.TemplateID)
	require.NotEmpty(t, created.ClientID)
	require.Equal(t, "python-env", created.Alias)
	require.Equal(t, baseTime, created.StartedAt)
	require.Equal(t, baseTime.Add(120*time.Second), created.EndAt)
	require.Equal(t, map[string]string{"team": "core"}, created.Metadata)
	require.Equal(t, "running", created.State)

	reqs := backend.snapshotCreateReqs()
	require.Len(t, reqs, 1)
	require.Equal(t, sandbox.NetworkModeEgress, reqs[0].NetworkMode)

	denyInternet := false
	createBody2, err := json.Marshal(e2b.CreateSandboxRequest{
		TemplateID:          "base",
		AllowInternetAccess: &denyInternet,
	})
	require.NoError(t, err)
	reqCreate2 := httptest.NewRequest(http.MethodPost, "/sandboxes", bytes.NewReader(createBody2))
	reqCreate2.Header.Set("X-API-Key", "crud-key")
	recCreate2 := httptest.NewRecorder()
	h.ServeHTTP(recCreate2, reqCreate2)
	require.Equal(t, http.StatusCreated, recCreate2.Code)

	reqs = backend.snapshotCreateReqs()
	require.Len(t, reqs, 2)
	require.Equal(t, sandbox.NetworkModeNone, reqs[1].NetworkMode)

	reqList := httptest.NewRequest(http.MethodGet, "/sandboxes", http.NoBody)
	reqList.Header.Set("X-API-Key", "crud-key")
	recList := httptest.NewRecorder()
	h.ServeHTTP(recList, reqList)
	require.Equal(t, http.StatusOK, recList.Code)
	var listed []e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recList.Body.Bytes(), &listed))
	require.Len(t, listed, 2)
	listedIDs := []string{listed[0].SandboxID, listed[1].SandboxID}
	require.Contains(t, listedIDs, created.SandboxID)

	reqGet := httptest.NewRequest(http.MethodGet, "/sandboxes/"+created.SandboxID, http.NoBody)
	reqGet.Header.Set("X-API-Key", "crud-key")
	recGet := httptest.NewRecorder()
	h.ServeHTTP(recGet, reqGet)
	require.Equal(t, http.StatusOK, recGet.Code)
	var got e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recGet.Body.Bytes(), &got))
	require.Equal(t, created, got)

	reqDel := httptest.NewRequest(http.MethodDelete, "/sandboxes/"+created.SandboxID, http.NoBody)
	reqDel.Header.Set("X-API-Key", "crud-key")
	recDel := httptest.NewRecorder()
	h.ServeHTTP(recDel, reqDel)
	require.Equal(t, http.StatusNoContent, recDel.Code)

	reqGetMissing := httptest.NewRequest(http.MethodGet, "/sandboxes/"+created.SandboxID, http.NoBody)
	reqGetMissing.Header.Set("X-API-Key", "crud-key")
	recGetMissing := httptest.NewRecorder()
	h.ServeHTTP(recGetMissing, reqGetMissing)
	require.Equal(t, http.StatusNotFound, recGetMissing.Code)

	reqDelMissing := httptest.NewRequest(http.MethodDelete, "/sandboxes/"+created.SandboxID, http.NoBody)
	reqDelMissing.Header.Set("X-API-Key", "crud-key")
	recDelMissing := httptest.NewRecorder()
	h.ServeHTTP(recDelMissing, reqDelMissing)
	require.Equal(t, http.StatusNotFound, recDelMissing.Code)
}

func TestC10Step73_Lifecycle_GivenTimeoutCommandsPauseResumeAndDelete_ThenExecutesFullE2BFlow(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	backend := newFakeBackend(clock)
	backend.execFn = func(_ context.Context, _ string, _ sandbox.ExecRequest, stdout, stderr io.Writer) (guestproto.ProcWaitResponse, error) {
		_, _ = io.WriteString(stdout, "hello-stdout")
		_, _ = io.WriteString(stderr, "warn-stderr")
		return guestproto.ProcWaitResponse{ExitCode: 7, Exited: true}, nil
	}

	h, err := e2b.NewHandler(e2b.HandlerOptions{
		Backend:       backend,
		Authenticator: newTestAuthenticator("lifecycle-key"),
		Now:           clock,
	})
	require.NoError(t, err)

	doReq := func(method, target string, body any) *httptest.ResponseRecorder {
		var rdr io.Reader = http.NoBody
		if body != nil {
			raw, mErr := json.Marshal(body)
			require.NoError(t, mErr)
			rdr = bytes.NewReader(raw)
		}
		req := httptest.NewRequest(method, target, rdr)
		req.Header.Set("X-API-Key", "lifecycle-key")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	recCreate := doReq(http.MethodPost, "/sandboxes", e2b.CreateSandboxRequest{
		TemplateID: "py312",
		Timeout:    60,
		EnvVars:    map[string]string{"BASE": "1", "OVERRIDE": "old"},
	})
	require.Equal(t, http.StatusCreated, recCreate.Code)
	var created e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))
	require.True(t, strings.HasPrefix(created.SandboxID, "e2b-"))
	require.Equal(t, now.Add(60*time.Second), created.EndAt)
	sbID := created.SandboxID

	now = now.Add(30 * time.Second)
	recTimeout := doReq(http.MethodPost, "/sandboxes/"+sbID+"/timeout", e2b.SetTimeoutRequest{Timeout: 600})
	require.Equal(t, http.StatusNoContent, recTimeout.Code)

	recGetAfterTimeout := doReq(http.MethodGet, "/sandboxes/"+sbID, nil)
	require.Equal(t, http.StatusOK, recGetAfterTimeout.Code)
	var afterTimeout e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recGetAfterTimeout.Body.Bytes(), &afterTimeout))
	require.Equal(t, now.Add(600*time.Second), afterTimeout.EndAt)

	recBadTimeout := doReq(http.MethodPost, "/sandboxes/"+sbID+"/timeout", e2b.SetTimeoutRequest{Timeout: 0})
	require.Equal(t, http.StatusBadRequest, recBadTimeout.Code)

	recMissingTimeout := doReq(http.MethodPost, "/sandboxes/does-not-exist/timeout", e2b.SetTimeoutRequest{Timeout: 60})
	require.Equal(t, http.StatusNotFound, recMissingTimeout.Code)

	recCmd := doReq(http.MethodPost, "/sandboxes/"+sbID+"/commands", e2b.RunCommandRequest{
		Cmd:  "python3",
		Args: []string{"-c", "print(1)"},
		Envs: map[string]string{"OVERRIDE": "new", "EXTRA": "yes"},
		Cwd:  "/workspace",
	})
	require.Equal(t, http.StatusOK, recCmd.Code)
	var cmdResp e2b.RunCommandResponse
	require.NoError(t, json.Unmarshal(recCmd.Body.Bytes(), &cmdResp))
	require.Equal(t, 7, cmdResp.ExitCode)
	require.Equal(t, "hello-stdout", cmdResp.Stdout)
	require.Equal(t, "warn-stderr", cmdResp.Stderr)

	execReqs := backend.snapshotExecReqs()
	require.Len(t, execReqs, 1)
	require.Equal(t, []string{"python3", "-c", "print(1)"}, execReqs[0].Command)
	require.Equal(t, "/workspace", execReqs[0].WorkDir)
	require.Equal(t, []string{"BASE=1", "EXTRA=yes", "OVERRIDE=new"}, execReqs[0].Env)

	recEmptyCmd := doReq(http.MethodPost, "/sandboxes/"+sbID+"/commands", e2b.RunCommandRequest{Cmd: "   "})
	require.Equal(t, http.StatusBadRequest, recEmptyCmd.Code)

	recPause := doReq(http.MethodPost, "/sandboxes/"+sbID+"/pause", nil)
	require.Equal(t, http.StatusNoContent, recPause.Code)

	recGetPaused := doReq(http.MethodGet, "/sandboxes/"+sbID, nil)
	require.Equal(t, http.StatusOK, recGetPaused.Code)
	var paused e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recGetPaused.Body.Bytes(), &paused))
	require.Equal(t, "paused", paused.State)

	recPauseAgain := doReq(http.MethodPost, "/sandboxes/"+sbID+"/pause", nil)
	require.Equal(t, http.StatusConflict, recPauseAgain.Code)

	now = now.Add(10 * time.Second)
	recResume := doReq(http.MethodPost, "/sandboxes/"+sbID+"/resume", e2b.ResumeSandboxRequest{Timeout: 900})
	require.Equal(t, http.StatusOK, recResume.Code)
	var resumed e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recResume.Body.Bytes(), &resumed))
	require.Equal(t, sbID, resumed.SandboxID)
	require.Equal(t, "running", resumed.State)
	require.Equal(t, now.Add(900*time.Second), resumed.EndAt)

	recDel := doReq(http.MethodDelete, "/sandboxes/"+sbID, nil)
	require.Equal(t, http.StatusNoContent, recDel.Code)
}

func TestC10Step73_Preview_GivenSandboxAndPort_ThenCreatesOrResolvesPreviewAndValidatesErrors(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	backend := newFakeBackend(func() time.Time { return baseTime })
	h, err := e2b.NewHandler(e2b.HandlerOptions{
		Backend:       backend,
		Authenticator: newTestAuthenticator("preview-key"),
		Now:           func() time.Time { return baseTime },
	})
	require.NoError(t, err)

	reqCreate := httptest.NewRequest(http.MethodPost, "/sandboxes", http.NoBody)
	reqCreate.Header.Set("X-API-Key", "preview-key")
	recCreate := httptest.NewRecorder()
	h.ServeHTTP(recCreate, reqCreate)
	require.Equal(t, http.StatusCreated, recCreate.Code)
	var created e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))
	sbID := created.SandboxID

	reqPreview1 := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/previews/3000", http.NoBody)
	reqPreview1.Header.Set("X-API-Key", "preview-key")
	recPreview1 := httptest.NewRecorder()
	h.ServeHTTP(recPreview1, reqPreview1)
	require.Equal(t, http.StatusOK, recPreview1.Code)

	var p1 e2b.PreviewResponse
	require.NoError(t, json.Unmarshal(recPreview1.Body.Bytes(), &p1))
	require.Equal(t, "https://3000-"+sbID+".preview.example.com", p1.URL)
	require.Equal(t, uint16(3000), p1.Port)
	require.Equal(t, sbID, p1.SandboxID)
	require.Equal(t, "token", p1.Visibility)
	require.Equal(t, "tok-"+sbID+"-3000", p1.Token)

	reqPreview2 := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/previews/3000", http.NoBody)
	reqPreview2.Header.Set("X-API-Key", "preview-key")
	recPreview2 := httptest.NewRecorder()
	h.ServeHTTP(recPreview2, reqPreview2)
	require.Equal(t, http.StatusOK, recPreview2.Code)
	var p2 e2b.PreviewResponse
	require.NoError(t, json.Unmarshal(recPreview2.Body.Bytes(), &p2))
	require.Equal(t, p1, p2)

	for _, badPort := range []string{"0", "70000", "abc"} {
		reqBad := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/previews/"+badPort, http.NoBody)
		reqBad.Header.Set("X-API-Key", "preview-key")
		recBad := httptest.NewRecorder()
		h.ServeHTTP(recBad, reqBad)
		require.Equal(t, http.StatusBadRequest, recBad.Code)
	}

	reqMissing := httptest.NewRequest(http.MethodGet, "/sandboxes/missing/previews/3000", http.NoBody)
	reqMissing.Header.Set("X-API-Key", "preview-key")
	recMissing := httptest.NewRecorder()
	h.ServeHTTP(recMissing, reqMissing)
	require.Equal(t, http.StatusNotFound, recMissing.Code)

	backend.mu.Lock()
	backend.previewDom = ""
	backend.mu.Unlock()
	reqDisabled := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/previews/8080", http.NoBody)
	reqDisabled.Header.Set("X-API-Key", "preview-key")
	recDisabled := httptest.NewRecorder()
	h.ServeHTTP(recDisabled, reqDisabled)
	require.Equal(t, http.StatusServiceUnavailable, recDisabled.Code)
}

func TestC10Step73_ZeroVMFiles_GivenRealNodeStore_ThenReadsWritesRejectsTraversalSymlinksAndOversizedBody(t *testing.T) {
	ctx := context.Background()
	node, err := disk.OpenNode(disk.NodeOptions{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	dInfo, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:     "e2b-ws",
		MaxBytes: 64 << 20,
		Kind:     disk.KindWorkspace,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(dInfo.DiskID)

	err = node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		sub, mErr := ds.Mkdir(ctx, "main", disk.RootIno, "real-dir", disk.ModeDir|0o755, 0, 0)
		if mErr != nil {
			return mErr
		}
		f, cErr := ds.Create(ctx, "main", sub.Ino, "inside.txt", disk.ModeRegular|0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, "main", f.Ino, 0, []byte("inside-secret")); wErr != nil {
			return wErr
		}
		if _, sErr := ds.Symlink(ctx, "main", disk.RootIno, "escape-link", "/etc/passwd", 0, 0); sErr != nil {
			return sErr
		}
		if _, sErr := ds.Symlink(ctx, "main", disk.RootIno, "dir-link", "real-dir", 0, 0); sErr != nil {
			return sErr
		}
		return nil
	})
	require.NoError(t, err)

	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	backend := newFakeBackend(func() time.Time { return baseTime })
	backend.defaultDisk = diskID
	backend.defaultBr = "main"

	h, err := e2b.NewHandler(e2b.HandlerOptions{
		Backend:       backend,
		Workspace:     node,
		Authenticator: newTestAuthenticator("files-key"),
		MaxFileBytes:  64,
		Now:           func() time.Time { return baseTime },
	})
	require.NoError(t, err)

	reqCreate := httptest.NewRequest(http.MethodPost, "/sandboxes", http.NoBody)
	reqCreate.Header.Set("X-API-Key", "files-key")
	recCreate := httptest.NewRecorder()
	h.ServeHTTP(recCreate, reqCreate)
	require.Equal(t, http.StatusCreated, recCreate.Code)
	var created e2b.SandboxResponse
	require.NoError(t, json.Unmarshal(recCreate.Body.Bytes(), &created))
	sbID := created.SandboxID

	t.Run("CreateReadAndOverwriteTruncatesCleanly", func(t *testing.T) {
		reqPut := httptest.NewRequest(http.MethodPut, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape("/nested/dir/hello.txt"), bytes.NewReader([]byte("initial-longer-payload-12345")))
		reqPut.Header.Set("X-API-Key", "files-key")
		recPut := httptest.NewRecorder()
		h.ServeHTTP(recPut, reqPut)
		require.Equal(t, http.StatusOK, recPut.Code)
		var wr e2b.WriteFileResponse
		require.NoError(t, json.Unmarshal(recPut.Body.Bytes(), &wr))
		require.Equal(t, "/nested/dir/hello.txt", wr.Path)
		require.Equal(t, len("initial-longer-payload-12345"), wr.Size)

		reqGet := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape("/nested/dir/hello.txt"), http.NoBody)
		reqGet.Header.Set("X-API-Key", "files-key")
		recGet := httptest.NewRecorder()
		h.ServeHTTP(recGet, reqGet)
		require.Equal(t, http.StatusOK, recGet.Code)
		require.Equal(t, "initial-longer-payload-12345", recGet.Body.String())

		reqOverwrite := httptest.NewRequest(http.MethodPost, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape("nested/dir/hello.txt"), bytes.NewReader([]byte("short")))
		reqOverwrite.Header.Set("X-API-Key", "files-key")
		recOverwrite := httptest.NewRecorder()
		h.ServeHTTP(recOverwrite, reqOverwrite)
		require.Equal(t, http.StatusOK, recOverwrite.Code)

		reqGet2 := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape("/nested/dir/hello.txt"), http.NoBody)
		reqGet2.Header.Set("X-API-Key", "files-key")
		recGet2 := httptest.NewRecorder()
		h.ServeHTTP(recGet2, reqGet2)
		require.Equal(t, http.StatusOK, recGet2.Code)
		require.Equal(t, "short", recGet2.Body.String())
	})

	t.Run("MultipartFormUploadWritesFileContent", func(t *testing.T) {
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		part, pErr := mw.CreateFormFile("file", "multi.txt")
		require.NoError(t, pErr)
		_, pErr = io.WriteString(part, "mp-content")
		require.NoError(t, pErr)
		require.NoError(t, mw.Close())

		hLarge, hErr := e2b.NewHandler(e2b.HandlerOptions{
			Backend:       backend,
			Workspace:     node,
			Authenticator: newTestAuthenticator("files-key"),
			Now:           func() time.Time { return baseTime },
		})
		require.NoError(t, hErr)

		reqPost := httptest.NewRequest(http.MethodPost, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape("/multi.txt"), &body)
		reqPost.Header.Set("X-API-Key", "files-key")
		reqPost.Header.Set("Content-Type", mw.FormDataContentType())
		recPost := httptest.NewRecorder()
		hLarge.ServeHTTP(recPost, reqPost)
		require.Equal(t, http.StatusOK, recPost.Code)

		reqGet := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape("/multi.txt"), http.NoBody)
		reqGet.Header.Set("X-API-Key", "files-key")
		recGet := httptest.NewRecorder()
		hLarge.ServeHTTP(recGet, reqGet)
		require.Equal(t, http.StatusOK, recGet.Code)
		require.Equal(t, "mp-content", recGet.Body.String())
	})

	t.Run("RejectsPathTraversalAndMalformedPaths", func(t *testing.T) {
		badPaths := []string{
			"",
			"/",
			"..",
			"../etc/passwd",
			"/nested/../../etc/passwd",
			"nested/./hello.txt",
			"/nested/dir/",
			`foo\bar`,
			"foo\x00bar",
		}
		for _, bad := range badPaths {
			for _, method := range []string{http.MethodGet, http.MethodPut} {
				var rdr io.Reader = http.NoBody
				if method == http.MethodPut {
					rdr = bytes.NewReader([]byte("x"))
				}
				req := httptest.NewRequest(method, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape(bad), rdr)
				req.Header.Set("X-API-Key", "files-key")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				require.Equal(t, http.StatusBadRequest, rec.Code, "method=%s path=%q", method, bad)
			}
		}
	})

	t.Run("RejectsSymlinkEscapeWithNOFOLLOW", func(t *testing.T) {
		for _, symPath := range []string{"/escape-link", "/dir-link/inside.txt", "/dir-link/new-file.txt"} {
			reqGet := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape(symPath), http.NoBody)
			reqGet.Header.Set("X-API-Key", "files-key")
			recGet := httptest.NewRecorder()
			h.ServeHTTP(recGet, reqGet)
			require.Equal(t, http.StatusForbidden, recGet.Code, "GET %s", symPath)

			reqPut := httptest.NewRequest(http.MethodPut, "/sandboxes/"+sbID+"/files?path="+url.QueryEscape(symPath), bytes.NewReader([]byte("overwrite")))
			reqPut.Header.Set("X-API-Key", "files-key")
			recPut := httptest.NewRecorder()
			h.ServeHTTP(recPut, reqPut)
			require.Equal(t, http.StatusForbidden, recPut.Code, "PUT %s", symPath)
		}
	})

	t.Run("EnforcesMaxFileBodyCap", func(t *testing.T) {
		exact := bytes.Repeat([]byte("a"), 64)
		reqOK := httptest.NewRequest(http.MethodPut, "/sandboxes/"+sbID+"/files?path=/cap-ok.bin", bytes.NewReader(exact))
		reqOK.Header.Set("X-API-Key", "files-key")
		recOK := httptest.NewRecorder()
		h.ServeHTTP(recOK, reqOK)
		require.Equal(t, http.StatusOK, recOK.Code)

		tooBig := bytes.Repeat([]byte("b"), 65)
		reqBig := httptest.NewRequest(http.MethodPut, "/sandboxes/"+sbID+"/files?path=/cap-big.bin", bytes.NewReader(tooBig))
		reqBig.Header.Set("X-API-Key", "files-key")
		recBig := httptest.NewRecorder()
		h.ServeHTTP(recBig, reqBig)
		require.Equal(t, http.StatusRequestEntityTooLarge, recBig.Code)
	})

	t.Run("MissingFileAndMissingSandboxReturn404", func(t *testing.T) {
		reqNoFile := httptest.NewRequest(http.MethodGet, "/sandboxes/"+sbID+"/files?path=/does-not-exist.txt", http.NoBody)
		reqNoFile.Header.Set("X-API-Key", "files-key")
		recNoFile := httptest.NewRecorder()
		h.ServeHTTP(recNoFile, reqNoFile)
		require.Equal(t, http.StatusNotFound, recNoFile.Code)

		reqNoSB := httptest.NewRequest(http.MethodGet, "/sandboxes/missing/files?path=/a.txt", http.NoBody)
		reqNoSB.Header.Set("X-API-Key", "files-key")
		recNoSB := httptest.NewRecorder()
		h.ServeHTTP(recNoSB, reqNoSB)
		require.Equal(t, http.StatusNotFound, recNoSB.Code)
	})
}
