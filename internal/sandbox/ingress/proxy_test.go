package ingress_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/ingress"
)

func makeWildcardTLSConfig(t *testing.T, dnsNames ...string) (*tls.Config, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: dnsNames[0]},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("x509.CreateCertificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("x509.ParseCertificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	tlsCert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
	return &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	}, pool
}

func TestProxy_SubdomainRoutingAndSNI(t *testing.T) {
	t.Parallel()

	guestAddr := startGuestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Seen-Host", r.Host)
		w.Header().Set("X-Seen-XFF", r.Header.Get("X-Forwarded-For"))
		w.Header().Set("X-Seen-XFH", r.Header.Get("X-Forwarded-Host"))
		w.Header().Set("X-Seen-XFP", r.Header.Get("X-Forwarded-Proto"))
		_, _ = w.Write([]byte("hello-guest"))
	}))

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		Public:       true,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:  store,
		Dialer: newStaticDialer(map[string]string{"sb1:8000": guestAddr}),
	})

	t.Run("plaintext_rejected", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/", nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("plaintext status = %d, want %d", rec.Code, http.StatusForbidden)
		}
	})

	tlsCfg, pool := makeWildcardTLSConfig(t, "*."+testSandboxDomain, testSandboxDomain)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", tlsCfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	srv := ingress.NewHTTPServer("", proxy, tlsCfg)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})

	doTLS := func(t *testing.T, sni, host, path string, headers http.Header) *http.Response {
		t.Helper()
		tr := &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				ServerName: sni,
			},
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "tcp", ln.Addr().String())
			},
		}
		t.Cleanup(tr.CloseIdleConnections)
		client := &http.Client{Transport: tr}
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+host+path, nil)
		if err != nil {
			t.Fatalf("http.NewRequestWithContext: %v", err)
		}
		r.Host = host
		for k, vs := range headers {
			for _, v := range vs {
				r.Header.Add(k, v)
			}
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Fatalf("client.Do(sni=%q, host=%q): %v", sni, host, err)
		}
		return resp
	}

	t.Run("valid_tls_and_forwarded_headers", func(t *testing.T) {
		spoof := http.Header{
			"X-Forwarded-For":   {"1.2.3.4, 5.6.7.8"},
			"X-Forwarded-Host":  {"evil.example.com"},
			"X-Forwarded-Proto": {"http"},
		}
		wantHost := "8000-sb1." + testSandboxDomain
		resp := doTLS(t, wantHost, wantHost, "/ok", spoof)
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("io.ReadAll: %v", err)
		}
		if resp.StatusCode != http.StatusOK || string(body) != "hello-guest" {
			t.Errorf("valid TLS response = (%d, %q), want (%d, %q)", resp.StatusCode, body, http.StatusOK, "hello-guest")
		}
		if got := resp.Header.Get("X-Seen-Host"); got != wantHost {
			t.Errorf("X-Seen-Host = %q, want %q", got, wantHost)
		}
		if got := resp.Header.Get("X-Seen-XFF"); got != "127.0.0.1" {
			t.Errorf("X-Seen-XFF = %q, want %q", got, "127.0.0.1")
		}
		if got := resp.Header.Get("X-Seen-XFH"); got != wantHost {
			t.Errorf("X-Seen-XFH = %q, want %q", got, wantHost)
		}
		if got := resp.Header.Get("X-Seen-XFP"); got != "https" {
			t.Errorf("X-Seen-XFP = %q, want %q", got, "https")
		}
	})

	statusCases := []struct {
		name     string
		sni      string
		host     string
		path     string
		wantCode int
	}{
		{"sni_mismatch", "8000-sb1." + testSandboxDomain, "8000-sb2." + testSandboxDomain, "/", http.StatusMisdirectedRequest},
		{"forbidden_port", "5200-sb1." + testSandboxDomain, "5200-sb1." + testSandboxDomain, "/", http.StatusForbidden},
		{"unexposed_port", "9000-sb1." + testSandboxDomain, "9000-sb1." + testSandboxDomain, "/", http.StatusNotFound},
		{"apex_path_routing", testSandboxDomain, testSandboxDomain, "/8000/sb1", http.StatusNotFound},
	}
	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			resp := doTLS(t, tc.sni, tc.host, tc.path, nil)
			resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Errorf("status = %d, want %d", resp.StatusCode, tc.wantCode)
			}
		})
	}

	t.Run("empty_sni", func(t *testing.T) {
		noSNIReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "https://8000-sb1."+testSandboxDomain+"/", nil)
		noSNIReq.TLS = &tls.ConnectionState{ServerName: ""}
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, noSNIReq)
		if rec.Code != http.StatusMisdirectedRequest {
			t.Errorf("empty SNI status = %d, want %d", rec.Code, http.StatusMisdirectedRequest)
		}
	})
}

func TestProxy_MaxConns(t *testing.T) {
	t.Parallel()

	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }

	guestAddr := startGuestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		<-release
		_, _ = w.Write([]byte("done"))
	}))

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		Public:       true,
		MaxConns:     2,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb1:8000": guestAddr}),
		AllowInsecureHTTP: true,
	})

	var wg sync.WaitGroup
	defer func() {
		releaseAll()
		wg.Wait()
	}()

	codes := make([]int, 2)
	for i := range 2 {
		wg.Go(func() {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/slow", nil)
			rec := httptest.NewRecorder()
			proxy.ServeHTTP(rec, req)
			codes[i] = rec.Code
		})
	}
	<-started
	<-started

	req3 := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/slow", nil)
	rec3 := httptest.NewRecorder()
	proxy.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusTooManyRequests {
		t.Errorf("3rd concurrent request status = %d, want %d", rec3.Code, http.StatusTooManyRequests)
	}

	releaseAll()
	wg.Wait()
	for i, code := range codes {
		if code != http.StatusOK {
			t.Errorf("in-flight request %d status = %d, want %d", i, code, http.StatusOK)
		}
	}
}

func TestProxy_BandwidthLimit(t *testing.T) {
	t.Parallel()

	const payloadSize = 16 * 1024
	guestAddr := startGuestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("A"), payloadSize))
	}))

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:      "sb-bw",
		ExposedPorts:   map[uint16]struct{}{8000: {}},
		Public:         true,
		MaxBytesPerSec: 8 * 1024,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb-bw:8000": guestAddr}),
		AllowInsecureHTTP: true,
	})

	start := time.Now()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb-bw."+testSandboxDomain+"/bulk", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK || rec.Body.Len() != payloadSize {
		t.Errorf("bandwidth response = (%d, len=%d), want (%d, len=%d)", rec.Code, rec.Body.Len(), http.StatusOK, payloadSize)
	}
	if elapsed < 500*time.Millisecond {
		t.Errorf("bandwidth transfer elapsed = %v, want >= 500ms", elapsed)
	}
}

func TestProxy_UpstreamTimeoutsAndHeaderLimits(t *testing.T) {
	t.Parallel()

	startRawServer := func(t *testing.T, handle func(net.Conn)) string {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen: %v", err)
		}
		var wg sync.WaitGroup
		t.Cleanup(func() {
			_ = ln.Close()
			wg.Wait()
		})
		wg.Go(func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				wg.Go(func() {
					defer c.Close()
					stop := context.AfterFunc(t.Context(), func() { _ = c.Close() })
					defer stop()
					handle(c)
				})
			}
		})
		return ln.Addr().String()
	}

	slowAddr := startRawServer(t, func(conn net.Conn) {
		buf := make([]byte, 512)
		_, _ = conn.Read(buf)
		<-t.Context().Done()
	})

	bigHdrAddr := startRawServer(t, func(conn net.Conn) {
		buf := make([]byte, 512)
		_, _ = conn.Read(buf)
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nX-Big: "+strings.Repeat("B", 8192)+"\r\nContent-Length: 2\r\n\r\nok")
	})

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8001: {}, 8002: {}},
		Public:       true,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store: store,
		Dialer: newStaticDialer(map[string]string{
			"sb1:8001": slowAddr,
			"sb1:8002": bigHdrAddr,
		}),
		AllowInsecureHTTP:      true,
		ResponseHeaderTimeout:  150 * time.Millisecond,
		MaxResponseHeaderBytes: 4 << 10,
	})

	t.Run("slow_response_header", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8001-sb1."+testSandboxDomain+"/", nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusGatewayTimeout {
			t.Errorf("slow header status = %d, want %d", rec.Code, http.StatusGatewayTimeout)
		}
	})

	t.Run("oversized_response_header", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8002-sb1."+testSandboxDomain+"/", nil)
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadGateway {
			t.Errorf("oversized response header status = %d, want %d", rec.Code, http.StatusBadGateway)
		}
	})
}

func TestNewHTTPServer_Defaults(t *testing.T) {
	t.Parallel()

	srv := ingress.NewHTTPServer(":443", http.NotFoundHandler(), &tls.Config{})
	if srv.ReadHeaderTimeout != 5*time.Second {
		t.Errorf("ReadHeaderTimeout = %v, want %v", srv.ReadHeaderTimeout, 5*time.Second)
	}
	if srv.IdleTimeout != 60*time.Second {
		t.Errorf("IdleTimeout = %v, want %v", srv.IdleTimeout, 60*time.Second)
	}
	if srv.MaxHeaderBytes != 64<<10 {
		t.Errorf("MaxHeaderBytes = %d, want %d", srv.MaxHeaderBytes, 64<<10)
	}
	if srv.TLSConfig == nil || srv.TLSConfig.MinVersion != tls.VersionTLS12 {
		var got uint16
		if srv.TLSConfig != nil {
			got = srv.TLSConfig.MinVersion
		}
		t.Errorf("TLSConfig.MinVersion = %#x, want %#x", got, uint16(tls.VersionTLS12))
	}
}
