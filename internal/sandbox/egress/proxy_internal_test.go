package egress

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type internalStaticResolver struct {
	records map[string][]netip.Addr
}

func (r *internalStaticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	ips, ok := r.records[NormalizeHost(host)]
	if !ok {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	return ips, nil
}

func TestLivePolicyAndSecretRevocation(t *testing.T) {
	t.Parallel()

	const (
		placeholder = "BOWL_LIVE_REVOKE_KEY"
		realSecret  = "sk-live-revoke-secret-value"
	)

	var gotAuth atomic.Pointer[string]
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		gotAuth.Store(&auth)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)

	u, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream url: %v", err)
	}
	_, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("atoi port: %v", err)
	}

	roots := x509.NewCertPool()
	roots.AddCert(upstream.Certificate())

	resolver := &internalStaticResolver{
		records: map[string][]netip.Addr{
			"api.example.com": {netip.MustParseAddr("127.0.0.1")},
		},
	}

	initialPolicy, err := CompilePolicy(Policy{
		DefaultAction:   ActionDeny,
		AllowDomains:    []string{"api.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}

	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID: "sb-live-revoke",
		Policy:    initialPolicy,
		Secrets: []runtimeSecret{
			{
				ID:           "sec-live",
				Placeholder:  placeholder,
				Value:        realSecret,
				AllowedHosts: []string{"api.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
		Resolver: resolver,
		Audit:    NewMemoryAuditSink(),
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})
	if err != nil {
		t.Fatalf("newSandboxProxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })

	rawConn, err := net.DialTimeout("tcp", proxy.addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	t.Cleanup(func() { _ = rawConn.Close() })

	if _, err := io.WriteString(rawConn, "CONNECT api.example.com:"+portStr+" HTTP/1.1\r\nHost: api.example.com:"+portStr+"\r\n\r\n"); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	br := bufio.NewReader(rawConn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT failed: resp=%+v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(proxy.caCertPEM()) {
		t.Fatalf("append CA PEM failed")
	}
	tlsConn := tls.Client(rawConn, &tls.Config{
		RootCAs:    caPool,
		ServerName: "api.example.com",
	})
	if err := tlsConn.Handshake(); err != nil {
		t.Fatalf("client TLS handshake: %v", err)
	}
	t.Cleanup(func() { _ = tlsConn.Close() })

	if _, err := io.WriteString(tlsConn, "GET /step1 HTTP/1.1\r\nHost: api.example.com:"+portStr+"\r\nAuthorization: Bearer "+placeholder+"\r\n\r\n"); err != nil {
		t.Fatalf("write first MITM request: %v", err)
	}
	r1, err := http.ReadResponse(bufio.NewReader(tlsConn), &http.Request{Method: http.MethodGet})
	if err != nil || r1.StatusCode != http.StatusOK {
		t.Fatalf("first MITM request failed: resp=%+v err=%v", r1, err)
	}
	if _, err := io.ReadAll(r1.Body); err != nil {
		t.Fatalf("read first MITM body: %v", err)
	}
	_ = r1.Body.Close()
	if p := gotAuth.Load(); p == nil || *p != "Bearer "+realSecret {
		t.Errorf("injected Authorization = %v, want %q", p, "Bearer "+realSecret)
	}

	proxy.updateSnapshot(defaultDenyPolicy, nil, true)

	if err := tlsConn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	buf := make([]byte, 16)
	_, err = tlsConn.Read(buf)
	if err == nil {
		t.Fatalf("expected active tunnel to be closed immediately on revocation")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("active tunnel timed out instead of closing on revocation: %v", err)
	}

	rawConn2, err := net.DialTimeout("tcp", proxy.addr(), 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 2: %v", err)
	}
	t.Cleanup(func() { _ = rawConn2.Close() })
	if _, err := io.WriteString(rawConn2, "CONNECT api.example.com:"+portStr+" HTTP/1.1\r\nHost: api.example.com:"+portStr+"\r\n\r\n"); err != nil {
		t.Fatalf("write second CONNECT: %v", err)
	}
	resp2, err := http.ReadResponse(bufio.NewReader(rawConn2), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read second CONNECT response: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden {
		t.Errorf("post-revocation CONNECT status = %d, want 403", resp2.StatusCode)
	}
}

func TestProxyMaxConcurrentTunnelsLimit(t *testing.T) {
	t.Parallel()

	pol, err := CompilePolicy(Policy{
		DefaultAction:   ActionAllow,
		AllowedPorts:    []int{443},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}
	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID:            "sb-limit",
		Policy:               pol,
		MaxConcurrentTunnels: 2,
		ConnectPeekTimeout:   10 * time.Second,
	})
	if err != nil {
		t.Fatalf("newSandboxProxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })

	openHeldTunnel := func(t *testing.T) {
		t.Helper()
		c, err := net.DialTimeout("tcp", proxy.addr(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if _, err := io.WriteString(c, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"); err != nil {
			t.Fatalf("write held CONNECT: %v", err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: http.MethodConnect})
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT held tunnel failed: resp=%+v err=%v", resp, err)
		}
		_ = resp.Body.Close()
	}

	openHeldTunnel(t)
	openHeldTunnel(t)

	c3, err := net.DialTimeout("tcp", proxy.addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy 3: %v", err)
	}
	t.Cleanup(func() { _ = c3.Close() })
	if _, err := io.WriteString(c3, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"); err != nil {
		t.Fatalf("write 3rd CONNECT: %v", err)
	}
	resp3, err := http.ReadResponse(bufio.NewReader(c3), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read 3rd CONNECT response: %v", err)
	}
	_ = resp3.Body.Close()
	if resp3.StatusCode != http.StatusTooManyRequests {
		t.Errorf("3rd concurrent CONNECT status = %d, want 429", resp3.StatusCode)
	}
}

func TestHandleHTTPHostMismatchAndCopyResponseHeaders(t *testing.T) {
	t.Parallel()

	pol, err := CompilePolicy(Policy{
		DefaultAction:   ActionAllow,
		AllowedPorts:    []int{80},
		AllowPrivateIPs: true,
	})
	if err != nil {
		t.Fatalf("CompilePolicy: %v", err)
	}
	audit := NewMemoryAuditSink()
	proxy, err := newSandboxProxy(proxyConfig{
		SandboxID: "sb-host-check",
		Policy:    pol,
		Audit:     audit,
	})
	if err != nil {
		t.Fatalf("newSandboxProxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })

	req := httptest.NewRequest(http.MethodGet, "http://allowed.example.com/path", nil)
	req.Host = "evil.example.com"
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("ServeHTTP host mismatch status = %d, want 400", rec.Code)
	}
	events := audit.List(AuditFilter{Limit: 100})
	if len(events) != 1 || events[0].Reason != "host_mismatch" {
		t.Errorf("audit events = %+v, want 1 host_mismatch event", events)
	}

	src := http.Header{
		"Content-Type":      {"application/json"},
		"Connection":        {"X-Custom-Hop", "Keep-Alive, X-Second-Hop"},
		"X-Custom-Hop":      {"secret-hop"},
		"X-Second-Hop":      {"second-hop"},
		"Keep-Alive":        {"timeout=5"},
		"Transfer-Encoding": {"chunked"},
		"Upgrade":           {"websocket"},
		"X-Safe":            {"ok"},
	}
	dst := make(http.Header)
	copyResponseHeaders(dst, src)
	if dst.Get("Content-Type") != "application/json" || dst.Get("X-Safe") != "ok" {
		t.Errorf("end-to-end headers missing: %+v", dst)
	}
	for _, stripped := range []string{"Connection", "X-Custom-Hop", "X-Second-Hop", "Keep-Alive", "Transfer-Encoding", "Upgrade"} {
		if dst.Get(stripped) != "" {
			t.Errorf("hop-by-hop response header %q was not stripped: %+v", stripped, dst)
		}
	}

	reqHdr := src.Clone()
	stripHopByHopHeaders(reqHdr)
	if reqHdr.Get("X-Safe") != "ok" {
		t.Errorf("end-to-end request header missing after strip: %+v", reqHdr)
	}
	for _, stripped := range []string{"Connection", "X-Custom-Hop", "X-Second-Hop", "Keep-Alive", "Transfer-Encoding", "Upgrade"} {
		if reqHdr.Get(stripped) != "" {
			t.Errorf("hop-by-hop request header %q was not stripped: %+v", stripped, reqHdr)
		}
	}
}
