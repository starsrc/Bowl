package ingress

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func signE2BFile(token, path, op, username, exp string) string {
	raw := path + ":" + op + ":" + username + ":" + token
	if exp != "" {
		raw += ":" + exp
	}
	sum := sha256.Sum256([]byte(raw))
	return "v1_" + base64.RawStdEncoding.EncodeToString(sum[:])
}

func decodeE2BError(t *testing.T, body []byte) e2bErrorResponse {
	t.Helper()
	var resp e2bErrorResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("unmarshal e2b error %q: %v", string(body), err)
	}
	return resp
}

func TestE2BHeaderAndSubdomainEnvdRoutingAndAuth(t *testing.T) {
	var envdHits atomic.Int32
	envdAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		envdHits.Add(1)
		if r.Method == http.MethodGet && r.URL.Path == "/health" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("X-Envd-Path", r.URL.Path)
		w.Header().Set("X-Envd-Auth", r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("envd:" + r.Method + ":" + r.URL.Path))
	}))

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:          "sb-e2b-1",
		E2B:                true,
		AllowAllPorts:      true,
		AllowPublicTraffic: true,
		EnvdAccessToken:    "envd-secret-token",
	}); err != nil {
		t.Fatalf("Register e2b route: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer:        newStaticDialer(map[string]string{}),
		EnvdDialer: func(ctx context.Context, sandboxID string) (net.Conn, error) {
			if sandboxID != "sb-e2b-1" {
				return nil, fmt.Errorf("unknown envd sandbox %s", sandboxID)
			}
			var d net.Dialer
			return d.DialContext(ctx, "tcp", envdAddr)
		},
		AllowInsecureHTTP: true,
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	req := httptest.NewRequest(http.MethodGet, "http://49983-sb-e2b-1."+testSandboxDomain+"/health", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("subdomain GET /health status = %d, want 204", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/health", nil)
	req.Header.Set("e2b-sandbox-id", "SB-E2B-1")
	req.Header.Set("e2b-sandbox-port", "49983")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("header GET /health status = %d, want 204", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://49983-sb-e2b-1."+testSandboxDomain+"/health", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /health without token status = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/process.Process/Start", strings.NewReader("{}"))
	req.Header.Set(HeaderE2BSandboxID, "sb-e2b-1")
	req.Header.Set(HeaderE2BSandboxPort, "49983")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing X-Access-Token status = %d, want 401", rec.Code)
	}
	errBody := decodeE2BError(t, rec.Body.Bytes())
	if errBody.Code != 401 || errBody.Message != "unauthorized" {
		t.Fatalf("401 body = %+v, want code=401 message=unauthorized", errBody)
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/process.Process/Start", strings.NewReader("{}"))
	req.Header.Set(HeaderE2BSandboxID, "sb-e2b-1")
	req.Header.Set(HeaderE2BSandboxPort, "49983")
	req.Header.Set(HeaderE2BAccessToken, "wrong-token")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("invalid X-Access-Token status = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/process.Process/Start", strings.NewReader("{}"))
	req.Header.Set(HeaderE2BSandboxID, "sb-e2b-1")
	req.Header.Set(HeaderE2BSandboxPort, "49983")
	req.Header.Add(HeaderE2BAccessToken, "envd-secret-token")
	req.Header.Add(HeaderE2BAccessToken, "envd-secret-token")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("duplicate X-Access-Token status = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/process.Process/Start", strings.NewReader("{}"))
	req.Header.Set(HeaderE2BSandboxID, "sb-e2b-1")
	req.Header.Set(HeaderE2BSandboxPort, "49983")
	req.Header.Set(HeaderE2BAccessToken, "envd-secret-token")
	req.Header.Set("Authorization", "Basic dXNlcjo=")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "envd:POST:/process.Process/Start" {
		t.Fatalf("valid header envd request got %d %q", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Envd-Auth") != "Basic dXNlcjo=" {
		t.Fatalf("Authorization header not preserved: %q", rec.Header().Get("X-Envd-Auth"))
	}

	req = httptest.NewRequest(http.MethodGet, "http://49983-sb-e2b-1."+testSandboxDomain+"/envs", nil)
	req.Header.Set(HeaderE2BAccessToken, "envd-secret-token")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "envd:GET:/envs" {
		t.Fatalf("valid subdomain envd request got %d %q", rec.Code, rec.Body.String())
	}

	if envdHits.Load() != 4 {
		t.Fatalf("envdHits = %d, want 4", envdHits.Load())
	}
}

func TestE2BFileSignatureAuth(t *testing.T) {
	envdAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("file-ok:" + r.Method + ":" + r.URL.Query().Get("path")))
	}))

	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	token := "file-sig-secret"
	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:       "sb-sig",
		E2B:             true,
		EnvdAccessToken: token,
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer:        newStaticDialer(map[string]string{}),
		EnvdDialer: func(ctx context.Context, sandboxID string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", envdAddr)
		},
		AllowInsecureHTTP: true,
		Now:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	futureExp := strconv.FormatInt(now.Add(5*time.Minute).Unix(), 10)
	pastExp := strconv.FormatInt(now.Add(-time.Second).Unix(), 10)
	boundaryExp := strconv.FormatInt(now.Unix(), 10)
	filePath := "/home/user/hello world.txt"

	makeFileReq := func(method, reqPath, pathParam, user, sig, exp string) *httptest.ResponseRecorder {
		q := url.Values{}
		if pathParam != "" {
			q.Set("path", pathParam)
		}
		if user != "" {
			q.Set("username", user)
		}
		if sig != "" {
			q.Set("signature", sig)
		}
		if exp != "" {
			q.Set("signature_expiration", exp)
		}
		req := httptest.NewRequest(method, "http://49983-sb-sig."+testSandboxDomain+reqPath+"?"+q.Encode(), nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		return rec
	}

	readSigNoExp := signE2BFile(token, filePath, "read", "user", "")
	if rec := makeFileReq(http.MethodGet, "/files", filePath, "user", readSigNoExp, ""); rec.Code != http.StatusOK {
		t.Fatalf("GET /files valid sig without exp got %d %s", rec.Code, rec.Body.String())
	}

	readSigExp := signE2BFile(token, filePath, "read", "user", futureExp)
	if rec := makeFileReq(http.MethodGet, "/files", filePath, "user", readSigExp, futureExp); rec.Code != http.StatusOK {
		t.Fatalf("GET /files valid sig with exp got %d %s", rec.Code, rec.Body.String())
	}

	writeSigExp := signE2BFile(token, filePath, "write", "user", futureExp)
	if rec := makeFileReq(http.MethodPost, "/files", filePath, "user", writeSigExp, futureExp); rec.Code != http.StatusOK {
		t.Fatalf("POST /files valid sig with exp got %d %s", rec.Code, rec.Body.String())
	}

	expiredSig := signE2BFile(token, filePath, "read", "user", pastExp)
	if rec := makeFileReq(http.MethodGet, "/files", filePath, "user", expiredSig, pastExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired sig status = %d, want 401", rec.Code)
	}

	boundarySig := signE2BFile(token, filePath, "read", "user", boundaryExp)
	if rec := makeFileReq(http.MethodGet, "/files", filePath, "user", boundarySig, boundaryExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("boundary expired sig status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodPost, "/files", filePath, "user", readSigExp, futureExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST with read sig status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodGet, "/files", filePath, "user", writeSigExp, futureExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET with write sig status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodGet, "/files", "/other/path", "user", readSigExp, futureExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong path sig status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodGet, "/files", filePath, "root", readSigExp, futureExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong username sig status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodGet, "/files", filePath, "user", "v2_bad", futureExp); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong sig version status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodGet, "/envs", filePath, "user", readSigNoExp, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("non-/files path with file sig status = %d, want 401", rec.Code)
	}

	if rec := makeFileReq(http.MethodDelete, "/files", filePath, "user", readSigNoExp, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("DELETE /files with sig status = %d, want 401", rec.Code)
	}
}

func TestE2BEnvdStreamingNoTimeoutAndImmediateFlush(t *testing.T) {
	chunk1Received := make(chan struct{})
	envdAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		if r.URL.Path == "/slow-headers" {
			time.Sleep(250 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("slow-headers-ok"))
			return
		}
		w.Header().Set("Content-Type", "application/connect+json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("chunk1\n"))
		flusher.Flush()
		select {
		case <-chunk1Received:
		case <-time.After(3 * time.Second):
			return
		}
		_, _ = w.Write([]byte("chunk2\n"))
		flusher.Flush()
	}))

	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:       "sb-stream",
		E2B:             true,
		EnvdAccessToken: "stream-tok",
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer:        newStaticDialer(map[string]string{}),
		EnvdDialer: func(ctx context.Context, sandboxID string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", envdAddr)
		},
		AllowInsecureHTTP:     true,
		ResponseHeaderTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	srv := httptest.NewServer(proxy)
	t.Cleanup(srv.Close)

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/process.Process/Start", nil)
	if err != nil {
		t.Fatalf("new req: %v", err)
	}
	req.Header.Set(HeaderE2BSandboxID, "sb-stream")
	req.Header.Set(HeaderE2BSandboxPort, "49983")
	req.Header.Set(HeaderE2BAccessToken, "stream-tok")

	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("stream request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", resp.StatusCode)
	}

	br := bufio.NewReader(resp.Body)
	line1, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read chunk1: %v", err)
	}
	if line1 != "chunk1\n" {
		t.Fatalf("chunk1 = %q, want chunk1\\n", line1)
	}

	close(chunk1Received)

	line2, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read chunk2: %v", err)
	}
	if line2 != "chunk2\n" {
		t.Fatalf("chunk2 = %q, want chunk2\\n", line2)
	}

	slowReq, err := http.NewRequest(http.MethodGet, srv.URL+"/slow-headers", nil)
	if err != nil {
		t.Fatalf("new slow req: %v", err)
	}
	slowReq.Header.Set(HeaderE2BSandboxID, "sb-stream")
	slowReq.Header.Set(HeaderE2BSandboxPort, "49983")
	slowReq.Header.Set(HeaderE2BAccessToken, "stream-tok")
	slowResp, err := srv.Client().Do(slowReq)
	if err != nil {
		t.Fatalf("slow envd request failed: %v", err)
	}
	body, _ := io.ReadAll(slowResp.Body)
	slowResp.Body.Close()
	if slowResp.StatusCode != http.StatusOK || string(body) != "slow-headers-ok" {
		t.Fatalf("slow envd headers got %d %q, want 200 slow-headers-ok", slowResp.StatusCode, string(body))
	}
}

func TestE2BAllowAllPortsReservedBlockingAndTrafficAuth(t *testing.T) {
	var seenTrafficHeader atomic.Value
	guestAddr, _ := startMockGuestHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenTrafficHeader.Store(r.Header.Get(HeaderE2BTrafficAccessToken))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("user-port-ok"))
	}))

	store := NewMemoryRouteStore()
	for _, reserved := range []uint16{5200, 5201, 5202} {
		if err := store.Register(Route{
			SandboxID:    "sb-bad-port",
			ExposedPorts: map[uint16]struct{}{reserved: {}},
			Public:       true,
		}); !errors.Is(err, ErrForbiddenPort) {
			t.Fatalf("Register reserved port %d got %v, want ErrForbiddenPort", reserved, err)
		}
	}

	if err := store.Register(Route{
		SandboxID:          "sb-priv",
		E2B:                true,
		AllowAllPorts:      true,
		AllowPublicTraffic: false,
		TrafficAccessToken: "traffic-secret",
	}); err != nil {
		t.Fatalf("Register sb-priv: %v", err)
	}
	if err := store.Register(Route{
		SandboxID:          "sb-pub",
		E2B:                true,
		AllowAllPorts:      true,
		AllowPublicTraffic: true,
	}); err != nil {
		t.Fatalf("Register sb-pub: %v", err)
	}

	bowlSecret := testSecret(0x44)
	if err := store.Register(Route{
		SandboxID:     "sb-bowl-priv",
		AllowAllPorts: true,
		Public:        false,
		AuthSecret:    bowlSecret,
	}); err != nil {
		t.Fatalf("Register sb-bowl-priv: %v", err)
	}

	var dialedPorts []uint16
	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer: GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
			dialedPorts = append(dialedPorts, guestPort)
			var d net.Dialer
			return d.DialContext(ctx, "tcp", guestAddr)
		}),
		EnvdDialer: func(ctx context.Context, sandboxID string) (net.Conn, error) {
			return nil, errors.New("envd should not be dialed for private bowl route")
		},
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	for _, reserved := range []uint16{5200, 5201, 5202} {
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("http://%d-sb-pub.%s/", reserved, testSandboxDomain), nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("subdomain reserved port %d status = %d, want 403", reserved, rec.Code)
		}

		req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/", nil)
		req.Header.Set(HeaderE2BSandboxID, "sb-pub")
		req.Header.Set(HeaderE2BSandboxPort, strconv.Itoa(int(reserved)))
		rec = httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("header reserved port %d status = %d, want 403", reserved, rec.Code)
		}
	}

	for _, port := range []uint16{3000, 8888, 65535} {
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("http://%d-sb-pub.%s/", port, testSandboxDomain), nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.String() != "user-port-ok" {
			t.Fatalf("public E2B port %d got %d %q", port, rec.Code, rec.Body.String())
		}
	}
	if len(dialedPorts) != 3 || dialedPorts[0] != 3000 || dialedPorts[1] != 8888 || dialedPorts[2] != 65535 {
		t.Fatalf("dialedPorts = %v, want [3000 8888 65535]", dialedPorts)
	}

	req := httptest.NewRequest(http.MethodGet, "http://3000-sb-priv."+testSandboxDomain+"/app", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("private E2B user port without token status = %d, want 401", rec.Code)
	}
	errBody := decodeE2BError(t, rec.Body.Bytes())
	if errBody.Code != 401 || errBody.Message != "unauthorized" {
		t.Fatalf("401 body = %+v, want code=401 message=unauthorized", errBody)
	}

	req = httptest.NewRequest(http.MethodGet, "http://3000-sb-priv."+testSandboxDomain+"/app", nil)
	req.Header.Set(HeaderE2BTrafficAccessToken, "wrong-traffic-secret")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("private E2B user port wrong token status = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://3000-sb-priv."+testSandboxDomain+"/app", nil)
	req.Header.Set("e2b-traffic-access-token", "traffic-secret")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "user-port-ok" {
		t.Fatalf("private E2B user port valid token got %d %q", rec.Code, rec.Body.String())
	}
	if got := seenTrafficHeader.Load().(string); got != "" {
		t.Fatalf("E2B-Traffic-Access-Token leaked to guest: %q", got)
	}

	req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/app", nil)
	req.Header.Set(HeaderE2BSandboxID, "sb-priv")
	req.Header.Set(HeaderE2BSandboxPort, "3000")
	req.Header.Set(HeaderE2BTrafficAccessToken, "traffic-secret")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("header routing private E2B user port status = %d, want 200", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://49983-sb-bowl-priv."+testSandboxDomain+"/health", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("private non-E2B Bowl route on port 49983 status = %d, want 401", rec.Code)
	}
}

func TestE2B502ErrorResponsesAndHeaderValidation(t *testing.T) {
	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID:          "sb-closed",
		E2B:                true,
		AllowAllPorts:      true,
		AllowPublicTraffic: true,
	}); err != nil {
		t.Fatalf("Register sb-closed: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer: GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
			return nil, errors.New("connect: connection refused")
		}),
		EnvdDialer: func(ctx context.Context, sandboxID string) (net.Conn, error) {
			return nil, errors.New("vsock refused")
		},
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/health", nil)
	req.Header.Set(HeaderE2BSandboxID, "sb-missing")
	req.Header.Set(HeaderE2BSandboxPort, "49983")
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("header missing sandbox status = %d, want 502", rec.Code)
	}
	errResp := decodeE2BError(t, rec.Body.Bytes())
	if errResp.Code != 502 || errResp.Message != "The sandbox sb-missing was not found" {
		t.Fatalf("header missing sandbox body = %+v", errResp)
	}

	req = httptest.NewRequest(http.MethodGet, "http://49983-sb-missing."+testSandboxDomain+"/health", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("subdomain 49983 missing sandbox status = %d, want 502", rec.Code)
	}
	errResp = decodeE2BError(t, rec.Body.Bytes())
	if errResp.Code != 502 || errResp.Message != "The sandbox sb-missing was not found" {
		t.Fatalf("subdomain 49983 missing sandbox body = %+v", errResp)
	}

	req = httptest.NewRequest(http.MethodGet, "http://8000-sb-missing."+testSandboxDomain+"/", nil)
	req.Header.Set(HeaderE2BSandboxID, "sb-missing")
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("subdomain with E2b-Sandbox-Id missing sandbox status = %d, want 502", rec.Code)
	}
	errResp = decodeE2BError(t, rec.Body.Bytes())
	if errResp.Code != 502 || errResp.Message != "The sandbox sb-missing was not found" {
		t.Fatalf("subdomain with E2b-Sandbox-Id missing sandbox body = %+v", errResp)
	}

	req = httptest.NewRequest(http.MethodGet, "http://8000-sb-missing."+testSandboxDomain+"/", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("non-E2B missing sandbox status = %d, want 404", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "http://3000-sb-closed."+testSandboxDomain+"/", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("E2B closed guest port status = %d, want 502", rec.Code)
	}
	errResp = decodeE2BError(t, rec.Body.Bytes())
	if errResp.Code != 502 || errResp.Message != "The port 3000 is not open" {
		t.Fatalf("E2B closed guest port body = %+v", errResp)
	}

	req = httptest.NewRequest(http.MethodGet, "http://49983-sb-closed."+testSandboxDomain+"/health", nil)
	rec = httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("E2B envd dial error status = %d, want 502", rec.Code)
	}
	errResp = decodeE2BError(t, rec.Body.Bytes())
	if errResp.Code != 502 || errResp.Message != "The port 49983 is not open" {
		t.Fatalf("E2B envd dial error body = %+v", errResp)
	}

	invalidHeaders := []struct {
		id   string
		port string
	}{
		{"", "8080"},
		{"sb-closed", ""},
		{"bad.id", "8080"},
		{"../evil", "8080"},
		{"sb-closed", "0"},
		{"sb-closed", "08080"},
		{"sb-closed", "65536"},
		{"sb-closed", "abc"},
	}
	for _, tc := range invalidHeaders {
		req = httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/", nil)
		if tc.id != "" {
			req.Header.Set(HeaderE2BSandboxID, tc.id)
		}
		if tc.port != "" {
			req.Header.Set(HeaderE2BSandboxPort, tc.port)
		}
		rec = httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("invalid header (%q, %q) status = %d, want 404", tc.id, tc.port, rec.Code)
		}
	}

	noEnvdProxy, err := NewProxy(ServerOptions{
		SandboxDomain:     testSandboxDomain,
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{}),
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy noEnvd: %v", err)
	}
	t.Cleanup(noEnvdProxy.Close)

	req = httptest.NewRequest(http.MethodGet, "http://49983-sb-closed."+testSandboxDomain+"/health", nil)
	rec = httptest.NewRecorder()
	noEnvdProxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("nil EnvdDialer status = %d, want 502", rec.Code)
	}
	errResp = decodeE2BError(t, rec.Body.Bytes())
	if errResp.Code != 502 || errResp.Message != "The port 49983 is not open" {
		t.Fatalf("nil EnvdDialer body = %+v", errResp)
	}
}

func TestNonE2BPublicRouteDoesNotHijackEnvdOrAcceptHeaders(t *testing.T) {
	guestApp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("guest-app-49983"))
	}))
	defer guestApp.Close()

	var (
		envdCalls  atomic.Int32
		guestCalls atomic.Int32
	)
	store := NewMemoryRouteStore()
	if err := store.Register(Route{
		SandboxID: "sb-bowl-pub",
		Public:    true,
		ExposedPorts: map[uint16]struct{}{
			8080:             {},
			EnvdExternalPort: {},
		},
	}); err != nil {
		t.Fatalf("Register sb-bowl-pub: %v", err)
	}
	if err := store.Register(Route{
		SandboxID:  "sb-bowl-priv",
		Public:     false,
		AuthSecret: testSecret(3),
		ExposedPorts: map[uint16]struct{}{
			8080:             {},
			EnvdExternalPort: {},
		},
	}); err != nil {
		t.Fatalf("Register sb-bowl-priv: %v", err)
	}

	proxy, err := NewProxy(ServerOptions{
		SandboxDomain: testSandboxDomain,
		Store:         store,
		Dialer: GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
			guestCalls.Add(1)
			var d net.Dialer
			return d.DialContext(ctx, "tcp", guestApp.Listener.Addr().String())
		}),
		EnvdDialer: func(ctx context.Context, sandboxID string) (net.Conn, error) {
			envdCalls.Add(1)
			return nil, errors.New("envd must not be dialed for non-E2B route")
		},
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewProxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	req := httptest.NewRequest(http.MethodGet, "http://49983-sb-bowl-pub."+testSandboxDomain+"/health", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "guest-app-49983" {
		t.Fatalf("non-E2B public route port 49983 got %d %q, want 200 guest-app-49983", rec.Code, rec.Body.String())
	}
	if envdCalls.Load() != 0 || guestCalls.Load() != 1 {
		t.Fatalf("expected envdCalls=0 guestCalls=1, got envd=%d guest=%d", envdCalls.Load(), guestCalls.Load())
	}

	for _, tc := range []struct {
		id   string
		port string
	}{
		{"sb-bowl-pub", "8080"},
		{"sb-bowl-pub", "49983"},
		{"sb-bowl-priv", "8080"},
		{"sb-bowl-priv", "49983"},
	} {
		hdrReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/health", nil)
		hdrReq.Header.Set(HeaderE2BSandboxID, tc.id)
		hdrReq.Header.Set(HeaderE2BSandboxPort, tc.port)
		hdrRec := httptest.NewRecorder()
		proxy.ServeHTTP(hdrRec, hdrReq)
		if hdrRec.Code != http.StatusNotFound {
			t.Fatalf("E2B headers for non-E2B route (%s:%s) status = %d, want 404", tc.id, tc.port, hdrRec.Code)
		}
	}
	if envdCalls.Load() != 0 || guestCalls.Load() != 1 {
		t.Fatalf("header requests must not dial non-E2B route: envd=%d guest=%d", envdCalls.Load(), guestCalls.Load())
	}
}
