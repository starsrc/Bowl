package e2b_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/e2b"
)

type fakeSandbox struct {
	input    e2b.CreateSandboxInput
	output   e2b.CreateSandboxOutput
	running  bool
	volumeID string
}

type fakeBackend struct {
	mu             sync.Mutex
	nextID         int
	sandboxes      map[string]*fakeSandbox
	deletedVolumes []string
	destroyedIDs   []string
	createErr      error
	destroyErr     error
	deleteVolErr   error
	now            func() time.Time
}

func newFakeBackend(now func() time.Time) *fakeBackend {
	return &fakeBackend{
		sandboxes: make(map[string]*fakeSandbox),
		now:       now,
	}
}

func (b *fakeBackend) CreateSandbox(_ context.Context, in e2b.CreateSandboxInput) (e2b.CreateSandboxOutput, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.createErr != nil {
		return e2b.CreateSandboxOutput{}, b.createErr
	}
	b.nextID++
	id := fmt.Sprintf("sb-%03d", b.nextID)
	volID := fmt.Sprintf("vol-%03d", b.nextID)
	vcpu := in.VCPUCount
	if vcpu == 0 {
		vcpu = 2
	}
	mem := in.MemSizeMiB
	if mem == 0 {
		mem = 512
	}
	out := e2b.CreateSandboxOutput{
		SandboxID:  id,
		VolumeID:   volID,
		VCPUCount:  vcpu,
		MemSizeMiB: mem,
		StartedAt:  b.now().UTC(),
	}
	b.sandboxes[id] = &fakeSandbox{
		input:    in,
		output:   out,
		running:  true,
		volumeID: volID,
	}
	return out, nil
}

func (b *fakeBackend) DestroySandbox(_ context.Context, sandboxID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.destroyErr != nil {
		return b.destroyErr
	}
	sb, ok := b.sandboxes[sandboxID]
	if !ok {
		return e2b.ErrNotFound
	}
	sb.running = false
	b.destroyedIDs = append(b.destroyedIDs, sandboxID)
	return nil
}

func (b *fakeBackend) DeleteVolume(_ context.Context, volumeID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.deleteVolErr != nil {
		return b.deleteVolErr
	}
	b.deletedVolumes = append(b.deletedVolumes, volumeID)
	return nil
}

func (b *fakeBackend) IsRunning(_ context.Context, sandboxID string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sb, ok := b.sandboxes[sandboxID]
	if !ok {
		return false, nil
	}
	return sb.running, nil
}

func (b *fakeBackend) setRunning(sandboxID string, running bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sb, ok := b.sandboxes[sandboxID]; ok {
		sb.running = running
	}
}

func (b *fakeBackend) getInput(sandboxID string) e2b.CreateSandboxInput {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sandboxes[sandboxID].input
}

func (b *fakeBackend) snapshotCleanup() (destroyed []string, deletedVols []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.destroyedIDs), slices.Clone(b.deletedVolumes)
}

type fakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type testEnv struct {
	clock   *fakeClock
	backend *fakeBackend
	store   *e2b.MemoryStore
	svc     *e2b.Service
	handler http.Handler
	apiKey  string
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	backend := newFakeBackend(clock.Now)
	store := e2b.NewMemoryStore()
	cfg := config.E2BConfig{
		Enabled:           true,
		APIKeys:           []string{"secret-key-1", "secret-key-2"},
		DefaultTemplate:   "base",
		Templates:         map[string]string{"base": "ghcr.io/bowl/base:latest", "python": "python:3.12-slim"},
		DefaultTimeoutSec: 300,
		MaxTimeoutSec:     3600,
		EnvdVersion:       "0.5.7",
	}
	svc, err := e2b.NewService(e2b.ServiceOptions{
		Config:        cfg,
		SandboxDomain: "sandbox.example.com",
		Backend:       backend,
		Store:         store,
		Now:           clock.Now,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return &testEnv{
		clock:   clock,
		backend: backend,
		store:   store,
		svc:     svc,
		handler: e2b.NewHTTPHandler(svc),
		apiKey:  "secret-key-1",
	}
}

func (e *testEnv) doRequest(t *testing.T, method, path string, body any, apiKey string) *httptest.ResponseRecorder {
	t.Helper()
	var r io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			r = bytes.NewBufferString(v)
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			r = bytes.NewReader(raw)
		}
	}
	req := httptest.NewRequest(method, path, r)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func TestAuthMiddleware(t *testing.T) {
	env := newTestEnv(t)

	rec := env.doRequest(t, http.MethodGet, "/templates", nil, "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing key status = %d, want 401", rec.Code)
	}
	var errResp e2b.APIError
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode 401 body: %v", err)
	}
	if errResp.Code != 401 || errResp.Message != "invalid api key" {
		t.Fatalf("unexpected 401 body: %+v", errResp)
	}

	rec = env.doRequest(t, http.MethodGet, "/templates", nil, "wrong-key")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong key status = %d, want 401", rec.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/templates", nil)
	req.Header.Set("X-API-KEY", "secret-key-2")
	rec = httptest.NewRecorder()
	env.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid second key status = %d, want 200", rec.Code)
	}
}

func TestCreateV1V2TemplateResolutionAndTokens(t *testing.T) {
	env := newTestEnv(t)

	rec := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{
		"metadata": map[string]string{"env": "prod"},
		"envVars":  map[string]string{"B": "2", "A": "1"},
		"cpuCount": 4,
		"memoryMB": 1024,
	}, env.apiKey)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /v2/sandboxes status = %d, body=%s", rec.Code, rec.Body.String())
	}

	var resp1 e2b.SandboxConnectResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if resp1.TemplateID != "base" || resp1.Alias != "base" || resp1.ClientID != "bowl" || resp1.EnvdVersion != "0.5.7" {
		t.Fatalf("unexpected create response: %+v", resp1)
	}
	if resp1.Domain != "sandbox.example.com" || resp1.CPUCount != 4 || resp1.MemoryMB != 1024 {
		t.Fatalf("unexpected domain/resources: %+v", resp1)
	}
	if len(resp1.EnvdAccessToken) != 64 {
		t.Fatalf("expected 64-char hex envdAccessToken, got len=%d", len(resp1.EnvdAccessToken))
	}
	if resp1.TrafficAccessToken != "" {
		t.Fatalf("expected empty trafficAccessToken when allowPublicTraffic=true, got %q", resp1.TrafficAccessToken)
	}

	in1 := env.backend.getInput(resp1.SandboxID)
	if in1.ImageRef != "ghcr.io/bowl/base:latest" || !in1.AllowInternetAccess || !in1.AllowAllPorts || !in1.AllowPublicTraffic {
		t.Fatalf("unexpected backend input: %+v", in1)
	}
	if !slices.Equal(in1.Env, []string{"A=1", "B=2"}) {
		t.Fatalf("unexpected sorted env slice: %v", in1.Env)
	}

	rec2 := env.doRequest(t, http.MethodPost, "/sandboxes", map[string]any{
		"templateID":            "alpine:3.20",
		"timeout":               999999,
		"allow_internet_access": false,
		"network": map[string]any{
			"allowPublicTraffic": false,
		},
	}, env.apiKey)
	if rec2.Code != http.StatusCreated {
		t.Fatalf("POST /sandboxes status = %d, body=%s", rec2.Code, rec2.Body.String())
	}
	var resp2 e2b.SandboxConnectResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode v1 create response: %v", err)
	}
	if resp2.TemplateID != "alpine:3.20" || resp2.Alias != "" {
		t.Fatalf("expected OCI fallback with empty alias, got %+v", resp2)
	}
	if len(resp2.TrafficAccessToken) != 64 {
		t.Fatalf("expected 64-char trafficAccessToken when allowPublicTraffic=false, got len=%d", len(resp2.TrafficAccessToken))
	}
	in2 := env.backend.getInput(resp2.SandboxID)
	if in2.ImageRef != "alpine:3.20" || in2.AllowInternetAccess || in2.AllowPublicTraffic || in2.TrafficAccessToken != resp2.TrafficAccessToken {
		t.Fatalf("unexpected v1 backend input: %+v", in2)
	}

	stored2, err := env.store.Get(context.Background(), resp2.SandboxID)
	if err != nil {
		t.Fatalf("store.Get: %v", err)
	}
	wantExpiry := env.clock.Now().Add(3600 * time.Second)
	if !stored2.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("expected timeout clamped to MaxTimeoutSec (%s), got %s", wantExpiry, stored2.ExpiresAt)
	}

	recBad := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{"timeout": -10}, env.apiKey)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("negative timeout status = %d, want 400", recBad.Code)
	}
}

func TestListFiltersPaginationAndNullFields(t *testing.T) {
	env := newTestEnv(t)

	ids := make([]string, 0, 3)
	specs := []map[string]any{
		{"templateID": "base", "metadata": map[string]string{"env": "prod", "team": "a"}},
		{"templateID": "python", "metadata": map[string]string{"env": "prod", "team": "b"}},
		{"templateID": "custom/img:1", "metadata": map[string]string{"env": "dev", "team": "a"}},
	}
	for _, spec := range specs {
		env.clock.Advance(10 * time.Second)
		rec := env.doRequest(t, http.MethodPost, "/v2/sandboxes", spec, env.apiKey)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create failed: %d %s", rec.Code, rec.Body.String())
		}
		var cr e2b.SandboxConnectResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &cr)
		ids = append(ids, cr.SandboxID)
	}

	recAll := env.doRequest(t, http.MethodGet, "/v2/sandboxes", nil, env.apiKey)
	if recAll.Code != http.StatusOK {
		t.Fatalf("GET /v2/sandboxes status = %d", recAll.Code)
	}
	if recAll.Header().Get("X-Total-Running") != "3" {
		t.Fatalf("X-Total-Running = %q, want 3", recAll.Header().Get("X-Total-Running"))
	}
	var rawItems []map[string]any
	if err := json.Unmarshal(recAll.Body.Bytes(), &rawItems); err != nil {
		t.Fatalf("unmarshal raw list: %v", err)
	}
	if len(rawItems) != 3 {
		t.Fatalf("expected 3 items, got %d", len(rawItems))
	}
	if v, ok := rawItems[0]["pausedRetentionSeconds"]; !ok || v != nil {
		t.Fatalf("expected pausedRetentionSeconds=null, got ok=%v val=%v", ok, v)
	}
	if v, ok := rawItems[0]["expiresAt"]; !ok || v != nil {
		t.Fatalf("expected expiresAt=null, got ok=%v val=%v", ok, v)
	}

	metaQuery := url.QueryEscape("env=prod&team=b")
	recMeta := env.doRequest(t, http.MethodGet, "/v2/sandboxes?metadata="+metaQuery, nil, env.apiKey)
	var metaItems []e2b.ListedSandbox
	_ = json.Unmarshal(recMeta.Body.Bytes(), &metaItems)
	if len(metaItems) != 1 || metaItems[0].SandboxID != ids[1] {
		t.Fatalf("metadata filter mismatch: %+v", metaItems)
	}

	recTpl := env.doRequest(t, http.MethodGet, "/sandboxes?template=python", nil, env.apiKey)
	var tplItems []e2b.ListedSandbox
	_ = json.Unmarshal(recTpl.Body.Bytes(), &tplItems)
	if len(tplItems) != 1 || tplItems[0].SandboxID != ids[1] {
		t.Fatalf("template filter mismatch: %+v", tplItems)
	}

	recPaused := env.doRequest(t, http.MethodGet, "/v2/sandboxes?state=paused", nil, env.apiKey)
	var pausedItems []e2b.ListedSandbox
	_ = json.Unmarshal(recPaused.Body.Bytes(), &pausedItems)
	if len(pausedItems) != 0 || recPaused.Header().Get("X-Total-Running") != "3" {
		t.Fatalf("state=paused mismatch: items=%+v header=%q", pausedItems, recPaused.Header().Get("X-Total-Running"))
	}

	recBoth := env.doRequest(t, http.MethodGet, "/v2/sandboxes?state=paused,running", nil, env.apiKey)
	var bothItems []e2b.ListedSandbox
	_ = json.Unmarshal(recBoth.Body.Bytes(), &bothItems)
	if len(bothItems) != 3 {
		t.Fatalf("state=paused,running expected 3, got %d", len(bothItems))
	}

	page1 := env.doRequest(t, http.MethodGet, "/v2/sandboxes?limit=2&order=desc", nil, env.apiKey)
	var p1Items []e2b.ListedSandbox
	_ = json.Unmarshal(page1.Body.Bytes(), &p1Items)
	nextToken := page1.Header().Get("X-Next-Token")
	if len(p1Items) != 2 || nextToken == "" || p1Items[0].SandboxID != ids[2] || p1Items[1].SandboxID != ids[1] {
		t.Fatalf("page1 mismatch: items=%+v nextToken=%q", p1Items, nextToken)
	}

	page2 := env.doRequest(t, http.MethodGet, "/v2/sandboxes?limit=2&order=desc&nextToken="+url.QueryEscape(nextToken), nil, env.apiKey)
	var p2Items []e2b.ListedSandbox
	_ = json.Unmarshal(page2.Body.Bytes(), &p2Items)
	if len(p2Items) != 1 || p2Items[0].SandboxID != ids[0] || page2.Header().Get("X-Next-Token") != "" {
		t.Fatalf("page2 mismatch: items=%+v nextToken=%q", p2Items, page2.Header().Get("X-Next-Token"))
	}

	badToken := env.doRequest(t, http.MethodGet, "/v2/sandboxes?nextToken=not-valid!!!", nil, env.apiKey)
	if badToken.Code != http.StatusBadRequest {
		t.Fatalf("invalid nextToken status = %d, want 400", badToken.Code)
	}
}

func TestGetConnectTimeoutPauseAndDelete(t *testing.T) {
	env := newTestEnv(t)

	recCreate := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{"templateID": "base", "timeout": 120}, env.apiKey)
	var created e2b.SandboxConnectResponse
	_ = json.Unmarshal(recCreate.Body.Bytes(), &created)

	recGet := env.doRequest(t, http.MethodGet, "/sandboxes/"+created.SandboxID, nil, env.apiKey)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET sandbox status = %d, body=%s", recGet.Code, recGet.Body.String())
	}
	var detail e2b.SandboxDetail
	_ = json.Unmarshal(recGet.Body.Bytes(), &detail)
	if detail.SandboxID != created.SandboxID || detail.EnvdAccessToken != created.EnvdAccessToken || detail.Domain != "sandbox.example.com" || detail.State != "running" {
		t.Fatalf("unexpected sandbox detail: %+v", detail)
	}

	env.clock.Advance(60 * time.Second)
	recTimeout := env.doRequest(t, http.MethodPost, "/sandboxes/"+created.SandboxID+"/timeout", map[string]any{"timeout": 500}, env.apiKey)
	if recTimeout.Code != http.StatusNoContent {
		t.Fatalf("POST timeout status = %d, want 204", recTimeout.Code)
	}
	stored, _ := env.store.Get(context.Background(), created.SandboxID)
	wantExp := env.clock.Now().Add(500 * time.Second)
	if !stored.ExpiresAt.Equal(wantExp) {
		t.Fatalf("timeout expiry = %s, want %s", stored.ExpiresAt, wantExp)
	}

	env.clock.Advance(30 * time.Second)
	recConnectV2 := env.doRequest(t, http.MethodPost, "/v2/sandboxes/"+created.SandboxID+"/connect", nil, env.apiKey)
	if recConnectV2.Code != http.StatusOK {
		t.Fatalf("POST /v2/sandboxes/{id}/connect status = %d, body=%s", recConnectV2.Code, recConnectV2.Body.String())
	}
	var connResp e2b.SandboxConnectResponse
	_ = json.Unmarshal(recConnectV2.Body.Bytes(), &connResp)
	if connResp.SandboxID != created.SandboxID || connResp.EnvdAccessToken != created.EnvdAccessToken || connResp.ClientID != "bowl" {
		t.Fatalf("unexpected connect response: %+v", connResp)
	}
	storedAfterConnect, _ := env.store.Get(context.Background(), created.SandboxID)
	wantDefaultExp := env.clock.Now().Add(300 * time.Second)
	if !storedAfterConnect.ExpiresAt.Equal(wantDefaultExp) {
		t.Fatalf("connect default expiry = %s, want %s", storedAfterConnect.ExpiresAt, wantDefaultExp)
	}

	recConnectV1 := env.doRequest(t, http.MethodPost, "/sandboxes/"+created.SandboxID+"/connect", map[string]any{"timeout": 900}, env.apiKey)
	if recConnectV1.Code != http.StatusOK {
		t.Fatalf("POST /sandboxes/{id}/connect status = %d", recConnectV1.Code)
	}

	recPause := env.doRequest(t, http.MethodPost, "/sandboxes/"+created.SandboxID+"/pause", nil, env.apiKey)
	if recPause.Code != http.StatusNotImplemented {
		t.Fatalf("POST pause status = %d, want 501", recPause.Code)
	}
	var pauseErr e2b.APIError
	_ = json.Unmarshal(recPause.Body.Bytes(), &pauseErr)
	if pauseErr.Code != 501 || pauseErr.Message != "sandbox pause/resume is not supported" {
		t.Fatalf("unexpected pause error body: %+v", pauseErr)
	}

	recDel := env.doRequest(t, http.MethodDelete, "/sandboxes/"+created.SandboxID, nil, env.apiKey)
	if recDel.Code != http.StatusNoContent {
		t.Fatalf("DELETE status = %d, want 204", recDel.Code)
	}
	destroyed, deletedVols := env.backend.snapshotCleanup()
	if !slices.Equal(destroyed, []string{created.SandboxID}) || !slices.Equal(deletedVols, []string{"vol-001"}) {
		t.Fatalf("expected sandbox + ephemeral volume cleanup, got destroyed=%v vols=%v", destroyed, deletedVols)
	}

	if rec404 := env.doRequest(t, http.MethodGet, "/sandboxes/"+created.SandboxID, nil, env.apiKey); rec404.Code != http.StatusNotFound {
		t.Fatalf("GET after delete = %d, want 404", rec404.Code)
	}
	if rec404 := env.doRequest(t, http.MethodDelete, "/sandboxes/"+created.SandboxID, nil, env.apiKey); rec404.Code != http.StatusNotFound {
		t.Fatalf("DELETE after delete = %d, want 404", rec404.Code)
	}
	if rec404 := env.doRequest(t, http.MethodPost, "/sandboxes/"+created.SandboxID+"/timeout", map[string]any{"timeout": 100}, env.apiKey); rec404.Code != http.StatusNotFound {
		t.Fatalf("timeout after delete = %d, want 404", rec404.Code)
	}
	if rec404 := env.doRequest(t, http.MethodPost, "/v2/sandboxes/"+created.SandboxID+"/connect", nil, env.apiKey); rec404.Code != http.StatusNotFound {
		t.Fatalf("connect after delete = %d, want 404", rec404.Code)
	}
}

func TestConnectReturns404WhenBackendStopped(t *testing.T) {
	env := newTestEnv(t)
	recCreate := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{"templateID": "base"}, env.apiKey)
	var created e2b.SandboxConnectResponse
	_ = json.Unmarshal(recCreate.Body.Bytes(), &created)

	env.backend.setRunning(created.SandboxID, false)

	if rec := env.doRequest(t, http.MethodPost, "/v2/sandboxes/"+created.SandboxID+"/connect", nil, env.apiKey); rec.Code != http.StatusNotFound {
		t.Fatalf("connect on stopped sandbox = %d, want 404", rec.Code)
	}
	if rec := env.doRequest(t, http.MethodGet, "/sandboxes/"+created.SandboxID, nil, env.apiKey); rec.Code != http.StatusNotFound {
		t.Fatalf("get on stopped sandbox = %d, want 404", rec.Code)
	}
}

func TestListTemplates(t *testing.T) {
	env := newTestEnv(t)
	rec := env.doRequest(t, http.MethodGet, "/templates", nil, env.apiKey)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /templates status = %d", rec.Code)
	}
	var templates []e2b.TemplateInfo
	if err := json.Unmarshal(rec.Body.Bytes(), &templates); err != nil {
		t.Fatalf("unmarshal templates: %v", err)
	}
	if len(templates) != 2 {
		t.Fatalf("expected 2 templates, got %d", len(templates))
	}
	if templates[0].TemplateID != "base" || !templates[0].IsDefault || templates[0].Description != "ghcr.io/bowl/base:latest" || templates[0].EnvdVersion != "0.5.7" {
		t.Fatalf("unexpected template[0]: %+v", templates[0])
	}
	if templates[1].TemplateID != "python" || templates[1].IsDefault || templates[1].Description != "python:3.12-slim" {
		t.Fatalf("unexpected template[1]: %+v", templates[1])
	}
}

func TestReaperExpiresSandboxesAndCleansEphemeralVolumes(t *testing.T) {
	env := newTestEnv(t)

	rec1 := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{"templateID": "base", "timeout": 10}, env.apiKey)
	var sb1 e2b.SandboxConnectResponse
	_ = json.Unmarshal(rec1.Body.Bytes(), &sb1)

	rec2 := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{"templateID": "python", "timeout": 600}, env.apiKey)
	var sb2 e2b.SandboxConnectResponse
	_ = json.Unmarshal(rec2.Body.Bytes(), &sb2)

	reaper := e2b.NewReaper(env.svc, 10*time.Millisecond, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reaper.Start(ctx)
	reaper.Start(ctx)
	defer reaper.Stop()

	env.clock.Advance(15 * time.Second)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := env.store.Get(context.Background(), sb1.SandboxID)
		if errors.Is(err, e2b.ErrNotFound) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := env.store.Get(context.Background(), sb1.SandboxID); !errors.Is(err, e2b.ErrNotFound) {
		t.Fatalf("expected sb1 to be reaped, store.Get err = %v", err)
	}
	if _, err := env.store.Get(context.Background(), sb2.SandboxID); err != nil {
		t.Fatalf("expected sb2 to stay alive, store.Get err = %v", err)
	}

	destroyed, deletedVols := env.backend.snapshotCleanup()
	if !slices.Equal(destroyed, []string{sb1.SandboxID}) || !slices.Equal(deletedVols, []string{"vol-001"}) {
		t.Fatalf("unexpected reaper cleanup: destroyed=%v vols=%v", destroyed, deletedVols)
	}

	reaper.Stop()
	reaper.Stop()
}

type failingStore struct {
	e2b.MemoryStore
	upsertErr error
}

func (f *failingStore) Upsert(_ context.Context, _ e2b.SandboxRecord) error {
	return f.upsertErr
}

func TestCreateRollsBackOnStoreFailure(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	backend := newFakeBackend(clock.Now)
	store := &failingStore{upsertErr: errors.New("db write failed")}
	svc, err := e2b.NewService(e2b.ServiceOptions{
		Config: config.E2BConfig{
			Enabled:           true,
			APIKeys:           []string{"k"},
			DefaultTemplate:   "base",
			DefaultTimeoutSec: 300,
			MaxTimeoutSec:     3600,
			EnvdVersion:       "0.5.7",
		},
		Backend: backend,
		Store:   store,
		Now:     clock.Now,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	if _, err := svc.Create(context.Background(), e2b.CreateSandboxRequest{}); err == nil {
		t.Fatalf("expected error from failing store")
	}
	destroyed, deletedVols := backend.snapshotCleanup()
	if !slices.Equal(destroyed, []string{"sb-001"}) || !slices.Equal(deletedVols, []string{"vol-001"}) {
		t.Fatalf("expected rollback cleanup on store failure, got destroyed=%v vols=%v", destroyed, deletedVols)
	}
}

func TestConcurrentRequestsRaceFree(t *testing.T) {
	env := newTestEnv(t)
	reaper := e2b.NewReaper(env.svc, 15*time.Millisecond, nil)
	reaper.Start(context.Background())
	defer reaper.Stop()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec := env.doRequest(t, http.MethodPost, "/v2/sandboxes", map[string]any{
				"templateID": "base",
				"metadata":   map[string]string{"worker": strconv.Itoa(idx)},
			}, env.apiKey)
			if rec.Code != http.StatusCreated {
				t.Errorf("worker %d create status=%d", idx, rec.Code)
				return
			}
			var cr e2b.SandboxConnectResponse
			_ = json.Unmarshal(rec.Body.Bytes(), &cr)
			_ = env.doRequest(t, http.MethodGet, "/v2/sandboxes", nil, env.apiKey)
			_ = env.doRequest(t, http.MethodGet, "/sandboxes/"+cr.SandboxID, nil, env.apiKey)
			_ = env.doRequest(t, http.MethodPost, "/sandboxes/"+cr.SandboxID+"/timeout", map[string]any{"timeout": 200}, env.apiKey)
			_ = env.doRequest(t, http.MethodPost, "/v2/sandboxes/"+cr.SandboxID+"/connect", nil, env.apiKey)
			_ = env.doRequest(t, http.MethodDelete, "/sandboxes/"+cr.SandboxID, nil, env.apiKey)
		}(i)
	}
	wg.Wait()
}

func TestPGStoreConstructorValidation(t *testing.T) {
	if _, err := e2b.NewPGStore(nil); !errors.Is(err, e2b.ErrInvalidInput) {
		t.Fatalf("NewPGStore(nil) = %v, want ErrInvalidInput", err)
	}
	if _, err := e2b.NewPGStoreWithQueries(nil); !errors.Is(err, e2b.ErrInvalidInput) {
		t.Fatalf("NewPGStoreWithQueries(nil) = %v, want ErrInvalidInput", err)
	}
}
