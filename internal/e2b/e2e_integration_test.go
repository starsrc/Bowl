package e2b_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/e2b"
	"github.com/starsrc/bowl/internal/sandbox/envd"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
)

type e2eSandboxInstance struct {
	id         string
	workDir    string
	envdSrv    *envd.Server
	httpSrv    *http.Server
	ln         net.Listener
	running    bool
	allowAll   bool
	customPort uint16
}

type e2eBackend struct {
	t          *testing.T
	routeStore ingress.RouteStore
	seq        atomic.Int64

	mu        sync.RWMutex
	sandboxes map[string]*e2eSandboxInstance
}

func newE2EBackend(t *testing.T, routeStore ingress.RouteStore) *e2eBackend {
	return &e2eBackend{
		t:          t,
		routeStore: routeStore,
		sandboxes:  make(map[string]*e2eSandboxInstance),
	}
}

func (b *e2eBackend) CreateSandbox(ctx context.Context, in e2b.CreateSandboxInput) (e2b.CreateSandboxOutput, error) {
	n := b.seq.Add(1)
	id := fmt.Sprintf("e2b-sb-%d", n)
	workDir := b.t.TempDir()

	envdSrv := envd.NewServer(envd.Options{
		DefaultWorkDir:    workDir,
		BaseEnv:           in.Env,
		KeepaliveInterval: 2 * time.Second,
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = envdSrv.Close()
		return e2b.CreateSandboxOutput{}, err
	}
	httpSrv := &http.Server{
		Handler:           envdSrv,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = httpSrv.Serve(ln)
	}()

	route := ingress.Route{
		SandboxID:          id,
		AllowAllPorts:      in.AllowAllPorts,
		EnvdAccessToken:    in.EnvdAccessToken,
		TrafficAccessToken: in.TrafficAccessToken,
		AllowPublicTraffic: in.AllowPublicTraffic,
		E2B:                true,
	}
	if err := b.routeStore.Register(route); err != nil {
		_ = httpSrv.Close()
		_ = envdSrv.Close()
		return e2b.CreateSandboxOutput{}, err
	}

	inst := &e2eSandboxInstance{
		id:       id,
		workDir:  workDir,
		envdSrv:  envdSrv,
		httpSrv:  httpSrv,
		ln:       ln,
		running:  true,
		allowAll: in.AllowAllPorts,
	}
	b.mu.Lock()
	b.sandboxes[id] = inst
	b.mu.Unlock()

	vcpu := in.VCPUCount
	if vcpu == 0 {
		vcpu = 2
	}
	mem := in.MemSizeMiB
	if mem == 0 {
		mem = 512
	}
	return e2b.CreateSandboxOutput{
		SandboxID:  id,
		VolumeID:   "vol-" + id,
		VCPUCount:  vcpu,
		MemSizeMiB: mem,
		StartedAt:  time.Now().UTC(),
	}, nil
}

func (b *e2eBackend) DestroySandbox(ctx context.Context, sandboxID string) error {
	b.mu.Lock()
	inst, ok := b.sandboxes[sandboxID]
	if ok {
		inst.running = false
	}
	b.mu.Unlock()
	if !ok {
		return e2b.ErrNotFound
	}
	b.routeStore.Unregister(sandboxID)
	_ = inst.envdSrv.Close()
	_ = inst.httpSrv.Close()
	return nil
}

func (b *e2eBackend) DeleteVolume(ctx context.Context, volumeID string) error {
	return nil
}

func (b *e2eBackend) IsRunning(ctx context.Context, sandboxID string) (bool, error) {
	b.mu.RLock()
	inst, ok := b.sandboxes[sandboxID]
	running := ok && inst.running
	b.mu.RUnlock()
	if !ok {
		return false, e2b.ErrNotFound
	}
	return running, nil
}

func (b *e2eBackend) DialEnvd(ctx context.Context, sandboxID string) (net.Conn, error) {
	b.mu.RLock()
	inst, ok := b.sandboxes[sandboxID]
	var addr string
	if ok && inst.running {
		addr = inst.ln.Addr().String()
	}
	b.mu.RUnlock()
	if addr == "" {
		return nil, e2b.ErrNotFound
	}
	var d net.Dialer
	return d.DialContext(ctx, "tcp", addr)
}

func (b *e2eBackend) workDirOf(sandboxID string) string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if inst, ok := b.sandboxes[sandboxID]; ok {
		return inst.workDir
	}
	return ""
}

func (b *e2eBackend) closeAll() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, inst := range b.sandboxes {
		b.routeStore.Unregister(id)
		inst.running = false
		_ = inst.envdSrv.Close()
		_ = inst.httpSrv.Close()
	}
}

func signE2BFile(token, path, operation, username, expStr string) string {
	raw := fmt.Sprintf("%s:%s:%s:%s", path, operation, username, token)
	if expStr != "" {
		raw += ":" + expStr
	}
	sum := sha256.Sum256([]byte(raw))
	return "v1_" + base64.RawStdEncoding.EncodeToString(sum[:])
}

func encodeConnectStreamFrame(flags byte, payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = flags
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

type connectFrame struct {
	flags   byte
	payload []byte
}

func readAllConnectFrames(r io.Reader) ([]connectFrame, error) {
	var frames []connectFrame
	for {
		var hdr [5]byte
		_, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) {
			return frames, nil
		}
		if err != nil {
			return frames, err
		}
		n := binary.BigEndian.Uint32(hdr[1:5])
		body := make([]byte, n)
		if n > 0 {
			if _, err := io.ReadFull(r, body); err != nil {
				return frames, err
			}
		}
		frames = append(frames, connectFrame{flags: hdr[0], payload: body})
	}
}

func TestE2BFullWireFlowEndToEnd(t *testing.T) {
	const (
		apiKey        = "e2b_test_secret_key"
		sandboxDomain = "e2b.bowl.local"
	)

	routeStore := ingress.NewMemoryRouteStore()
	backend := newE2EBackend(t, routeStore)
	t.Cleanup(backend.closeAll)

	memStore := e2b.NewMemoryStore()
	svc, err := e2b.NewService(e2b.ServiceOptions{
		Config: config.E2BConfig{
			Enabled:           true,
			APIKeys:           []string{apiKey},
			DefaultTemplate:   "base",
			Templates:         map[string]string{"base": "alpine:latest"},
			DefaultTimeoutSec: 300,
			MaxTimeoutSec:     3600,
			EnvdVersion:       "0.5.7",
		},
		SandboxDomain: sandboxDomain,
		Backend:       backend,
		Store:         memStore,
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	controlSrv := httptest.NewServer(e2b.NewHTTPHandler(svc))
	t.Cleanup(controlSrv.Close)

	ingressProxy, err := ingress.NewProxy(ingress.ServerOptions{
		SandboxDomain:     sandboxDomain,
		Store:             routeStore,
		Dialer:            ingress.GuestDialerFunc(func(context.Context, string, uint16) (net.Conn, error) { return nil, errors.New("not open") }),
		EnvdDialer:        backend.DialEnvd,
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("ingress.NewProxy: %v", err)
	}
	t.Cleanup(ingressProxy.Close)

	ingressSrv := httptest.NewServer(ingressProxy)
	t.Cleanup(ingressSrv.Close)

	httpCli := &http.Client{Timeout: 10 * time.Second}

	doControl := func(method, path string, body any) *http.Response {
		t.Helper()
		var r io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal control body: %v", err)
			}
			r = bytes.NewReader(raw)
		}
		req, err := http.NewRequest(method, controlSrv.URL+path, r)
		if err != nil {
			t.Fatalf("new control req: %v", err)
		}
		req.Header.Set("X-API-Key", apiKey)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := httpCli.Do(req)
		if err != nil {
			t.Fatalf("control %s %s: %v", method, path, err)
		}
		return resp
	}

	doIngressSubdomain := func(method, sandboxID string, port uint16, path string, body io.Reader, headers map[string]string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, ingressSrv.URL+path, body)
		if err != nil {
			t.Fatalf("new ingress subdomain req: %v", err)
		}
		req.Host = fmt.Sprintf("%d-%s.%s", port, sandboxID, sandboxDomain)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := httpCli.Do(req)
		if err != nil {
			t.Fatalf("ingress subdomain %s %s: %v", method, path, err)
		}
		return resp
	}

	doIngressHeaders := func(method, sandboxID string, port uint16, path string, body io.Reader, headers map[string]string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, ingressSrv.URL+path, body)
		if err != nil {
			t.Fatalf("new ingress header req: %v", err)
		}
		req.Header.Set(ingress.HeaderE2BSandboxID, sandboxID)
		req.Header.Set(ingress.HeaderE2BSandboxPort, strconv.Itoa(int(port)))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := httpCli.Do(req)
		if err != nil {
			t.Fatalf("ingress header %s %s: %v", method, path, err)
		}
		return resp
	}

	createResp := doControl(http.MethodPost, "/v2/sandboxes", map[string]any{
		"templateID": "base",
		"timeout":    120,
		"metadata":   map[string]string{"env": "e2e"},
		"envVars":    map[string]string{"E2B_GREETING": "hello-from-bowl"},
	})
	defer createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(createResp.Body)
		t.Fatalf("POST /v2/sandboxes status = %d, want 201, body=%s", createResp.StatusCode, b)
	}
	var created e2b.SandboxConnectResponse
	if err := json.NewDecoder(createResp.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.SandboxID == "" || created.EnvdVersion != "0.5.7" || created.EnvdAccessToken == "" {
		t.Fatalf("unexpected create response: %+v", created)
	}
	sbID := created.SandboxID
	token := created.EnvdAccessToken
	sbWorkDir := backend.workDirOf(sbID)

	healthResp := doIngressSubdomain(http.MethodGet, sbID, ingress.EnvdExternalPort, "/health", nil, nil)
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusNoContent {
		t.Fatalf("GET /health (subdomain, no auth) status = %d, want 204", healthResp.StatusCode)
	}

	healthHdrResp := doIngressHeaders(http.MethodGet, sbID, ingress.EnvdExternalPort, "/health", nil, nil)
	_ = healthHdrResp.Body.Close()
	if healthHdrResp.StatusCode != http.StatusNoContent {
		t.Fatalf("GET /health (header mode, no auth) status = %d, want 204", healthHdrResp.StatusCode)
	}

	unauthResp := doIngressSubdomain(http.MethodGet, sbID, ingress.EnvdExternalPort, "/envs", nil, nil)
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /envs without token status = %d, want 401", unauthResp.StatusCode)
	}

	multipartPath := filepath.Join(sbWorkDir, "uploads", "multi.txt")
	var mpBuf bytes.Buffer
	mpWriter := multipart.NewWriter(&mpBuf)
	fw, err := mpWriter.CreateFormFile("file", multipartPath)
	if err != nil {
		t.Fatalf("CreateFormFile: %v", err)
	}
	if _, err := fw.Write([]byte("multipart-body")); err != nil {
		t.Fatalf("write multipart: %v", err)
	}
	if err := mpWriter.Close(); err != nil {
		t.Fatalf("close multipart: %v", err)
	}
	mpResp := doIngressSubdomain(http.MethodPost, sbID, ingress.EnvdExternalPort, "/files", &mpBuf, map[string]string{
		ingress.HeaderE2BAccessToken: token,
		"Content-Type":               mpWriter.FormDataContentType(),
	})
	mpRespBody, _ := io.ReadAll(mpResp.Body)
	_ = mpResp.Body.Close()
	if mpResp.StatusCode != http.StatusOK || !strings.Contains(string(mpRespBody), "multi.txt") {
		t.Fatalf("POST /files multipart status=%d body=%s", mpResp.StatusCode, mpRespBody)
	}

	getMPResp := doIngressSubdomain(http.MethodGet, sbID, ingress.EnvdExternalPort, "/files?path="+url.QueryEscape(multipartPath), nil, map[string]string{
		ingress.HeaderE2BAccessToken: token,
	})
	getMPBody, _ := io.ReadAll(getMPResp.Body)
	_ = getMPResp.Body.Close()
	if getMPResp.StatusCode != http.StatusOK || string(getMPBody) != "multipart-body" {
		t.Fatalf("GET /files (X-Access-Token) status=%d body=%q", getMPResp.StatusCode, getMPBody)
	}

	octetPath := filepath.Join(sbWorkDir, "uploads", "octet.bin")
	octetResp := doIngressHeaders(http.MethodPost, sbID, ingress.EnvdExternalPort, "/files?path="+url.QueryEscape(octetPath), bytes.NewBufferString("octet-payload"), map[string]string{
		ingress.HeaderE2BAccessToken: token,
		"Content-Type":               "application/octet-stream",
	})
	_ = octetResp.Body.Close()
	if octetResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /files octet-stream (header mode) status=%d, want 200", octetResp.StatusCode)
	}

	expStr := strconv.FormatInt(time.Now().Add(5*time.Minute).Unix(), 10)
	sig := signE2BFile(token, octetPath, "read", "", expStr)
	signedQuery := url.Values{
		"path":                 {octetPath},
		"signature":            {sig},
		"signature_expiration": {expStr},
	}.Encode()
	signedGetResp := doIngressHeaders(http.MethodGet, sbID, ingress.EnvdExternalPort, "/files?"+signedQuery, nil, nil)
	signedBody, _ := io.ReadAll(signedGetResp.Body)
	_ = signedGetResp.Body.Close()
	if signedGetResp.StatusCode != http.StatusOK || string(signedBody) != "octet-payload" {
		t.Fatalf("GET /files (signed URL, header mode) status=%d body=%q", signedGetResp.StatusCode, signedBody)
	}

	fsDir := filepath.Join(sbWorkDir, "workspace", "sub")
	fsCall := func(methodName string, payload map[string]any, useHeaders bool) (int, []byte) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal %s: %v", methodName, err)
		}
		hdrs := map[string]string{
			ingress.HeaderE2BAccessToken: token,
			"Content-Type":               "application/json",
		}
		var resp *http.Response
		if useHeaders {
			resp = doIngressHeaders(http.MethodPost, sbID, ingress.EnvdExternalPort, "/filesystem.Filesystem/"+methodName, bytes.NewReader(raw), hdrs)
		} else {
			resp = doIngressSubdomain(http.MethodPost, sbID, ingress.EnvdExternalPort, "/filesystem.Filesystem/"+methodName, bytes.NewReader(raw), hdrs)
		}
		data, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, data
	}

	status, body := fsCall("MakeDir", map[string]any{"path": fsDir}, false)
	if status != http.StatusOK || !strings.Contains(string(body), `"FILE_TYPE_DIRECTORY"`) {
		t.Fatalf("MakeDir status=%d body=%s", status, body)
	}

	status, body = fsCall("Stat", map[string]any{"path": fsDir}, true)
	if status != http.StatusOK || !strings.Contains(string(body), `"sub"`) {
		t.Fatalf("Stat status=%d body=%s", status, body)
	}

	movedPath := filepath.Join(fsDir, "moved.txt")
	status, body = fsCall("Move", map[string]any{"source": multipartPath, "destination": movedPath}, false)
	if status != http.StatusOK || !strings.Contains(string(body), `"moved.txt"`) {
		t.Fatalf("Move status=%d body=%s", status, body)
	}

	status, body = fsCall("ListDir", map[string]any{"path": fsDir, "depth": 1}, true)
	if status != http.StatusOK || !strings.Contains(string(body), `"moved.txt"`) {
		t.Fatalf("ListDir status=%d body=%s", status, body)
	}

	status, body = fsCall("Remove", map[string]any{"path": movedPath}, false)
	if status != http.StatusOK {
		t.Fatalf("Remove status=%d body=%s", status, body)
	}
	if _, err := os.Stat(movedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %s removed, stat err=%v", movedPath, err)
	}

	startPayload, err := json.Marshal(map[string]any{
		"process": map[string]any{
			"cmd":  "/bin/sh",
			"args": []string{"-c", `printf "%s" "$E2B_GREETING"`},
		},
	})
	if err != nil {
		t.Fatalf("marshal Start: %v", err)
	}
	startFrame := encodeConnectStreamFrame(0x00, startPayload)
	procResp := doIngressSubdomain(http.MethodPost, sbID, ingress.EnvdExternalPort, "/process.Process/Start", bytes.NewReader(startFrame), map[string]string{
		ingress.HeaderE2BAccessToken: token,
		"Content-Type":               "application/connect+json",
	})
	frames, err := readAllConnectFrames(procResp.Body)
	_ = procResp.Body.Close()
	if err != nil {
		t.Fatalf("readAllConnectFrames: %v", err)
	}
	if procResp.StatusCode != http.StatusOK {
		t.Fatalf("Process/Start status=%d, want 200", procResp.StatusCode)
	}

	var (
		gotStartPID uint32
		stdoutBuf   bytes.Buffer
		gotEnd      bool
		gotExitCode int32 = -1
		gotEndFrame bool
	)
	for _, f := range frames {
		if f.flags == 0x02 {
			gotEndFrame = true
			continue
		}
		if f.flags != 0x00 {
			t.Fatalf("unexpected connect frame flags: 0x%02x", f.flags)
		}
		var env struct {
			Event struct {
				Start *struct {
					PID uint32 `json:"pid"`
				} `json:"start"`
				Data *struct {
					Stdout []byte `json:"stdout"`
				} `json:"data"`
				End *struct {
					ExitCode int32 `json:"exitCode"`
					Exited   bool  `json:"exited"`
				} `json:"end"`
			} `json:"event"`
		}
		if err := json.Unmarshal(f.payload, &env); err != nil {
			t.Fatalf("unmarshal process event %q: %v", f.payload, err)
		}
		if env.Event.Start != nil {
			gotStartPID = env.Event.Start.PID
		}
		if env.Event.Data != nil && len(env.Event.Data.Stdout) > 0 {
			stdoutBuf.Write(env.Event.Data.Stdout)
		}
		if env.Event.End != nil {
			gotEnd = env.Event.End.Exited
			gotExitCode = env.Event.End.ExitCode
		}
	}
	if gotStartPID == 0 {
		t.Fatalf("expected non-zero start pid in Process/Start stream")
	}
	if stdoutBuf.String() != "hello-from-bowl" {
		t.Fatalf("Process/Start stdout = %q, want %q", stdoutBuf.String(), "hello-from-bowl")
	}
	if !gotEnd || gotExitCode != 0 || !gotEndFrame {
		t.Fatalf("expected clean Process/Start end: exited=%v exitCode=%d endFrame=%v", gotEnd, gotExitCode, gotEndFrame)
	}

	timeoutResp := doControl(http.MethodPost, "/sandboxes/"+sbID+"/timeout", map[string]any{"timeout": 600})
	_ = timeoutResp.Body.Close()
	if timeoutResp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST /sandboxes/{id}/timeout status = %d, want 204", timeoutResp.StatusCode)
	}

	listResp := doControl(http.MethodGet, "/v2/sandboxes", nil)
	var listed []e2b.ListedSandbox
	if err := json.NewDecoder(listResp.Body).Decode(&listed); err != nil {
		_ = listResp.Body.Close()
		t.Fatalf("decode GET /v2/sandboxes: %v", err)
	}
	_ = listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || len(listed) != 1 || listed[0].SandboxID != sbID || listResp.Header.Get("X-Total-Running") != "1" {
		t.Fatalf("unexpected GET /v2/sandboxes: status=%d total=%q items=%+v", listResp.StatusCode, listResp.Header.Get("X-Total-Running"), listed)
	}

	pauseResp := doControl(http.MethodPost, "/sandboxes/"+sbID+"/pause", nil)
	_ = pauseResp.Body.Close()
	if pauseResp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("POST /sandboxes/{id}/pause status = %d, want 501", pauseResp.StatusCode)
	}

	delResp := doControl(http.MethodDelete, "/sandboxes/"+sbID, nil)
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /sandboxes/{id} status = %d, want 204", delResp.StatusCode)
	}

	afterDelResp := doIngressSubdomain(http.MethodGet, sbID, ingress.EnvdExternalPort, "/health", nil, nil)
	afterDelBody, _ := io.ReadAll(afterDelResp.Body)
	_ = afterDelResp.Body.Close()
	if afterDelResp.StatusCode != http.StatusBadGateway || !strings.Contains(string(afterDelBody), "was not found") {
		t.Fatalf("GET /health after delete status=%d body=%q, want 502 containing 'was not found'", afterDelResp.StatusCode, afterDelBody)
	}

	afterDelHdrResp := doIngressHeaders(http.MethodGet, sbID, ingress.EnvdExternalPort, "/health", nil, nil)
	afterDelHdrBody, _ := io.ReadAll(afterDelHdrResp.Body)
	_ = afterDelHdrResp.Body.Close()
	if afterDelHdrResp.StatusCode != http.StatusBadGateway || !strings.Contains(string(afterDelHdrBody), "was not found") {
		t.Fatalf("GET /health (header mode) after delete status=%d body=%q, want 502 containing 'was not found'", afterDelHdrResp.StatusCode, afterDelHdrBody)
	}
}
