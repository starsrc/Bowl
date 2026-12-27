package egress_test

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestProxyHTTPAndHTTPSPassthroughAndMITMSecretInjection(t *testing.T) {
	t.Parallel()

	const (
		realSecret  = "sk-live-super-secret-value-9999"
		placeholder = "BOWL_SECRET_API_KEY"
	)

	var httpHits atomic.Int64
	httpUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpHits.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 200 OK\r\n" +
			"Content-Length: 7\r\n" +
			"X-Upstream: plain-http\r\n" +
			"Connection: X-Custom-Hop, Keep-Alive\r\n" +
			"X-Custom-Hop: must-be-stripped\r\n" +
			"Keep-Alive: timeout=5\r\n\r\n" +
			"http-ok")
		_ = rw.Flush()
	}))
	t.Cleanup(httpUpstream.Close)

	var httpsSecretGotAuth atomic.Pointer[string]
	var httpsSecretGotUA atomic.Pointer[string]
	httpsSecretUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		ua := r.Header.Get("User-Agent")
		httpsSecretGotAuth.Store(&auth)
		httpsSecretGotUA.Store(&ua)
		w.Header().Set("X-Upstream", "https-secret")
		_, _ = w.Write([]byte("mitm-ok"))
	}))
	t.Cleanup(httpsSecretUpstream.Close)

	httpsPassthroughUpstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("passthrough-ok:" + r.Header.Get("X-Test")))
	}))
	t.Cleanup(httpsPassthroughUpstream.Close)

	httpPort := serverPort(t, httpUpstream.URL)
	httpsSecretPort := serverPort(t, httpsSecretUpstream.URL)
	httpsPassPort := serverPort(t, httpsPassthroughUpstream.URL)

	resolver := newFakeResolver(map[string][]string{
		"secret.example.com": {"127.0.0.1"},
		"plain.example.com":  {"127.0.0.1"},
		"denied.example.com": {"127.0.0.1"},
	})

	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(httpsSecretUpstream.Certificate())
	upstreamRoots.AddCert(httpsPassthroughUpstream.Certificate())

	auditSink := egress.NewMemoryAuditSink()
	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: auditSink,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    upstreamRoots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})

	inlinePol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"secret.example.com", "plain.example.com"},
		DenyDomains:     []string{"denied.example.com"},
		AllowedPorts:    []int{httpPort, httpsSecretPort, httpsPassPort},
		AllowPrivateIPs: true,
	}

	ctx := t.Context()
	att, err := mgr.Attach(ctx, egress.AttachOptions{
		SandboxID:    "sb-proxy-test",
		InlinePolicy: &inlinePol,
		InlineSecrets: []egress.InlineSecret{
			{
				ID:           "sec-api",
				Name:         "api-key",
				Placeholder:  placeholder,
				Value:        realSecret,
				AllowedHosts: []string{"secret.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if len(att.CACertPEM) == 0 || att.Env["HTTPS_PROXY"] != att.ProxyURL {
		t.Fatalf("unexpected attachment: %+v", att)
	}

	proxyURL, err := url.Parse(att.ProxyURL)
	if err != nil {
		t.Fatalf("parse ProxyURL: %v", err)
	}

	plainClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
		},
	}
	t.Cleanup(plainClient.CloseIdleConnections)

	reqPlainCanary := newRequest(t, http.MethodGet, "http://secret.example.com:"+strconv.Itoa(httpPort)+"/v1/data", nil)
	reqPlainCanary.Header.Set("Authorization", "Bearer "+placeholder)
	resp, err := plainClient.Do(reqPlainCanary)
	if err != nil {
		t.Fatalf("HTTP canary request failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read canary body: %v", err)
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("HTTP placeholder canary status = %d, want 403 (body=%q)", resp.StatusCode, string(body))
	}
	if hits := httpHits.Load(); hits != 0 {
		t.Errorf("plaintext canary dialed upstream %d times, want 0", hits)
	}

	reqPlainOK := newRequest(t, http.MethodGet, "http://plain.example.com:"+strconv.Itoa(httpPort)+"/no-secret?q=1", nil)
	resp, err = plainClient.Do(reqPlainOK)
	if err != nil {
		t.Fatalf("HTTP plain request failed: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read plain body: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "http-ok" {
		t.Errorf("HTTP plain response = (%d, %q), want (200, http-ok)", resp.StatusCode, string(body))
	}
	if got := resp.Header.Get("Keep-Alive"); got != "" {
		t.Errorf("hop-by-hop Keep-Alive leaked = %q, want empty", got)
	}
	if got := resp.Header.Get("X-Custom-Hop"); got != "" {
		t.Errorf("hop-by-hop X-Custom-Hop leaked = %q, want empty", got)
	}

	reqDeniedHTTP := newRequest(t, http.MethodGet, "http://denied.example.com:"+strconv.Itoa(httpPort)+"/blocked", nil)
	resp, err = plainClient.Do(reqDeniedHTTP)
	if err != nil {
		t.Fatalf("HTTP denied request failed: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read denied body: %v", err)
	}
	if resp.StatusCode != http.StatusForbidden || strings.TrimSpace(string(body)) != "egress policy denied" {
		t.Errorf("denied host response = (%d, %q), want (403, egress policy denied)", resp.StatusCode, string(body))
	}

	passthroughPool := x509.NewCertPool()
	passthroughPool.AddCert(httpsPassthroughUpstream.Certificate())
	passthroughClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig:   &tls.Config{RootCAs: passthroughPool},
		},
	}
	t.Cleanup(passthroughClient.CloseIdleConnections)

	reqPass := newRequest(t, http.MethodGet, "https://plain.example.com:"+strconv.Itoa(httpsPassPort)+"/tunnel", nil)
	reqPass.Header.Set("X-Test", "hello")
	resp, err = passthroughClient.Do(reqPass)
	if err != nil {
		t.Fatalf("HTTPS passthrough failed: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	peerCert := resp.TLS.PeerCertificates[0]
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read passthrough body: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "passthrough-ok:hello" {
		t.Errorf("HTTPS passthrough response = (%d, %q), want (200, passthrough-ok:hello)", resp.StatusCode, string(body))
	}
	if !bytes.Equal(peerCert.Raw, httpsPassthroughUpstream.Certificate().Raw) {
		t.Errorf("expected direct upstream certificate on non-secret CONNECT passthrough")
	}

	mitmPool := x509.NewCertPool()
	if !mitmPool.AppendCertsFromPEM(att.CACertPEM) {
		t.Fatalf("append ephemeral CA PEM failed")
	}
	mitmClient := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:    mitmPool,
				NextProtos: []string{"h2", "http/1.1"},
			},
		},
	}
	t.Cleanup(mitmClient.CloseIdleConnections)

	reqMITM := newRequest(t, http.MethodPost, "https://secret.example.com:"+strconv.Itoa(httpsSecretPort)+"/v1/chat?api_key="+realSecret, strings.NewReader(`{"hi":true}`))
	reqMITM.Header.Set("Authorization", "Bearer "+placeholder)
	reqMITM.Header.Set("User-Agent", "agent-"+placeholder)
	resp, err = mitmClient.Do(reqMITM)
	if err != nil {
		t.Fatalf("HTTPS MITM request failed: %v", err)
	}
	body, err = io.ReadAll(resp.Body)
	negotiatedProto := resp.TLS.NegotiatedProtocol
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read MITM body: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "mitm-ok" {
		t.Errorf("HTTPS MITM response = (%d, %q), want (200, mitm-ok)", resp.StatusCode, string(body))
	}
	if negotiatedProto != "http/1.1" {
		t.Errorf("MITM ALPN negotiated = %q, want http/1.1", negotiatedProto)
	}
	if p := httpsSecretGotAuth.Load(); p == nil || *p != "Bearer "+realSecret {
		t.Errorf("HTTPS MITM Authorization = %v, want %q", p, "Bearer "+realSecret)
	}
	if p := httpsSecretGotUA.Load(); p == nil || *p != "agent-"+placeholder {
		t.Errorf("HTTPS MITM User-Agent = %v, want %q", p, "agent-"+placeholder)
	}

	if err := mgr.Detach(ctx, "sb-proxy-test"); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	if err := mgr.Detach(ctx, "sb-proxy-test"); !errors.Is(err, egress.ErrNotAttached) {
		t.Errorf("second Detach = %v, want ErrNotAttached", err)
	}

	events, err := mgr.ListAuditEvents(ctx, egress.AuditFilter{SandboxID: "sb-proxy-test"})
	if err != nil {
		t.Fatalf("ListAuditEvents: %v", err)
	}

	var sawMITM, sawConnect, sawDeny, sawPlainCanary bool
	for _, ev := range events {
		if strings.Contains(ev.Path, realSecret) || strings.Contains(ev.Reason, realSecret) || strings.Contains(ev.Path, "?") {
			t.Errorf("audit event leaked secret or query string: %+v", ev)
		}
		if ev.Protocol == "https_mitm" && ev.SecretInjected && slices.Equal(ev.SecretIDs, []egress.SecretID{"sec-api"}) && ev.Path == "/v1/chat" {
			sawMITM = true
		}
		if ev.Protocol == "connect" && !ev.SecretInjected && ev.Host == "plain.example.com" && ev.Decision == egress.ActionAllow {
			sawConnect = true
		}
		if ev.Decision == egress.ActionDeny && ev.Host == "denied.example.com" {
			sawDeny = true
		}
		if ev.Decision == egress.ActionDeny && ev.Reason == "placeholder_over_plaintext_http" {
			sawPlainCanary = true
		}
	}
	if !sawMITM || !sawConnect || !sawDeny || !sawPlainCanary {
		t.Errorf("missing expected audit events: mitm=%v connect=%v deny=%v plainCanary=%v; events=%+v",
			sawMITM, sawConnect, sawDeny, sawPlainCanary, events)
	}
}

func TestPlaintextHTTPBlocksHostConfusionAndCanary(t *testing.T) {
	t.Parallel()

	var hits atomic.Int64
	var lastHost atomic.Pointer[string]
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		h := r.Host
		lastHost.Store(&h)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)
	port := serverPort(t, upstream.URL)
	portStr := strconv.Itoa(port)

	resolver := newFakeResolver(map[string][]string{
		"allowed.example.com": {"127.0.0.1"},
	})
	audit := egress.NewMemoryAuditSink()
	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: audit,
	})

	pol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"allowed.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	}
	att, err := mgr.Attach(t.Context(), egress.AttachOptions{
		SandboxID:    "sb-http-hardening",
		InlinePolicy: &pol,
		InlineSecrets: []egress.InlineSecret{
			{
				ID:           "sec-1",
				Name:         "s1",
				Placeholder:  "BOWL_CANARY_TOKEN_1",
				Value:        "super-secret-value-1",
				AllowedHosts: []string{"allowed.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}

	sendRaw := func(rawReq string) *http.Response {
		t.Helper()
		conn, err := net.DialTimeout("tcp", att.ProxyAddr, 3*time.Second)
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatalf("SetDeadline: %v", err)
		}
		if _, err := io.WriteString(conn, rawReq); err != nil {
			t.Fatalf("write raw request: %v", err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		_ = resp.Body.Close()
		return resp
	}

	respCanary := sendRaw("GET http://allowed.example.com:" + portStr + "/leak HTTP/1.1\r\nHost: allowed.example.com:" + portStr + "\r\nX-Exfil: BOWL_CANARY_TOKEN_1\r\nConnection: close\r\n\r\n")
	if respCanary.StatusCode != http.StatusForbidden {
		t.Errorf("plaintext custom header canary status = %d, want 403", respCanary.StatusCode)
	}
	if got := hits.Load(); got != 0 {
		t.Errorf("canary request reached upstream %d times, want 0", got)
	}

	_ = sendRaw("GET http://allowed.example.com:" + portStr + "/test HTTP/1.1\r\nHost: evil.example.com:" + portStr + "\r\nConnection: close\r\n\r\n")
	if p := lastHost.Load(); p != nil && strings.Contains(*p, "evil.example.com") {
		t.Errorf("forged Host header leaked to upstream: %q", *p)
	}
}

func TestMITMRejectsHostAndSNIMismatchAndCrossHostCanary(t *testing.T) {
	t.Parallel()

	var upstreamHits atomic.Int64
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		_, _ = w.Write([]byte("should-not-reach"))
	}))
	t.Cleanup(upstream.Close)
	port := serverPort(t, upstream.URL)
	portStr := strconv.Itoa(port)

	roots := x509.NewCertPool()
	roots.AddCert(upstream.Certificate())

	resolver := newFakeResolver(map[string][]string{
		"secret.example.com": {"127.0.0.1"},
	})
	audit := egress.NewMemoryAuditSink()
	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: audit,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    roots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})

	pol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"secret.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	}
	ctx := t.Context()
	att, err := mgr.Attach(ctx, egress.AttachOptions{
		SandboxID:    "sb-mitm-sec",
		InlinePolicy: &pol,
		InlineSecrets: []egress.InlineSecret{
			{
				ID:           "sec-a",
				Name:         "a",
				Placeholder:  "BOWL_SECRET_A_TOKEN",
				Value:        "real-secret-a",
				AllowedHosts: []string{"secret.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
			{
				ID:           "sec-b",
				Name:         "b",
				Placeholder:  "BOWL_SECRET_B_TOKEN",
				Value:        "real-secret-b",
				AllowedHosts: []string{"other.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(att.CACertPEM) {
		t.Fatalf("append CA PEM failed")
	}
	target := "secret.example.com:" + portStr

	c1 := dialConnect(t, att.ProxyAddr, target)
	tls1 := tls.Client(c1, &tls.Config{RootCAs: caPool, ServerName: "evil.example.com"})
	if err := tls1.Handshake(); err == nil {
		t.Errorf("expected TLS handshake to fail on SNI mismatch")
	}

	c2 := dialConnect(t, att.ProxyAddr, target)
	tls2 := tls.Client(c2, &tls.Config{RootCAs: caPool, ServerName: "secret.example.com"})
	if err := tls2.Handshake(); err != nil {
		t.Fatalf("TLS handshake 2: %v", err)
	}
	if _, err := io.WriteString(tls2, "GET /front HTTP/1.1\r\nHost: evil.example.com:"+portStr+"\r\nAuthorization: Bearer BOWL_SECRET_A_TOKEN\r\n\r\n"); err != nil {
		t.Fatalf("write host mismatch request: %v", err)
	}
	inner2, err := http.ReadResponse(bufio.NewReader(tls2), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read 421 response: %v", err)
	}
	_ = inner2.Body.Close()
	if inner2.StatusCode != http.StatusMisdirectedRequest {
		t.Errorf("MITM Host mismatch status = %d, want 421", inner2.StatusCode)
	}

	c3 := dialConnect(t, att.ProxyAddr, target)
	tls3 := tls.Client(c3, &tls.Config{RootCAs: caPool, ServerName: "secret.example.com"})
	if err := tls3.Handshake(); err != nil {
		t.Fatalf("TLS handshake 3: %v", err)
	}
	if _, err := io.WriteString(tls3, "GET /exfil HTTP/1.1\r\nHost: "+target+"\r\nAuthorization: Bearer BOWL_SECRET_B_TOKEN\r\n\r\n"); err != nil {
		t.Fatalf("write cross-host canary request: %v", err)
	}
	inner3, err := http.ReadResponse(bufio.NewReader(tls3), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read 403 canary response: %v", err)
	}
	_ = inner3.Body.Close()
	if inner3.StatusCode != http.StatusForbidden {
		t.Errorf("cross-host placeholder canary status = %d, want 403", inner3.StatusCode)
	}

	if hits := upstreamHits.Load(); hits != 0 {
		t.Errorf("upstream received %d rejected MITM requests, want 0", hits)
	}

	if err := mgr.Detach(ctx, "sb-mitm-sec"); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	events := audit.List(egress.AuditFilter{Limit: 100})
	var sawSNI, sawHost, sawCanary bool
	for _, ev := range events {
		switch ev.Reason {
		case "client_tls_sni_mismatch":
			sawSNI = true
		case "mitm_host_mismatch":
			sawHost = true
		case "placeholder_host_mismatch":
			sawCanary = true
		}
	}
	if !sawSNI || !sawHost || !sawCanary {
		t.Errorf("missing MITM security audit reasons: sni=%v host=%v canary=%v; events=%+v",
			sawSNI, sawHost, sawCanary, events)
	}
}

func TestConnectPassthroughRejectsNonTLSAndSNIMismatch(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	portStr := strconv.Itoa(port)
	upstreamAccepted := startAcceptLoop(t, ln)

	resolver := newFakeResolver(map[string][]string{
		"plain.example.com": {"127.0.0.1"},
	})
	audit := egress.NewMemoryAuditSink()
	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		AuditSink: audit,
	})

	pol := egress.Policy{
		DefaultAction:   egress.ActionDeny,
		AllowDomains:    []string{"plain.example.com"},
		AllowedPorts:    []int{port},
		AllowPrivateIPs: true,
	}
	ctx := t.Context()
	att, err := mgr.Attach(ctx, egress.AttachOptions{
		SandboxID:    "sb-connect-peek",
		InlinePolicy: &pol,
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	target := "plain.example.com:" + portStr

	c1 := dialConnect(t, att.ProxyAddr, target)
	if _, err := io.WriteString(c1, "SSH-2.0-OpenSSH_9.0\r\n"); err != nil {
		t.Fatalf("write non-TLS banner: %v", err)
	}
	if err := c1.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	buf := make([]byte, 16)
	_, err = c1.Read(buf)
	if err == nil {
		t.Errorf("expected non-TLS CONNECT tunnel to be closed by proxy")
	} else if isTimeoutError(err) {
		t.Errorf("non-TLS CONNECT read timed out instead of closing: %v", err)
	}

	c2 := dialConnect(t, att.ProxyAddr, target)
	if err := c2.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	tls2 := tls.Client(c2, &tls.Config{ServerName: "evil.example.com", InsecureSkipVerify: true})
	err = tls2.Handshake()
	if err == nil {
		t.Errorf("expected mismatched-SNI CONNECT tunnel to fail")
	} else if isTimeoutError(err) {
		t.Errorf("mismatched-SNI handshake timed out instead of closing: %v", err)
	}

	if err := mgr.Detach(ctx, "sb-connect-peek"); err != nil {
		t.Fatalf("Detach: %v", err)
	}

	if got := upstreamAccepted.Load(); got != 0 {
		t.Errorf("non-TLS / SNI-mismatch CONNECT dialed upstream %d times, want 0", got)
	}

	events := audit.List(egress.AuditFilter{Limit: 100})
	var sawNonTLS, sawSNI bool
	for _, ev := range events {
		if ev.Reason == "connect_non_tls" && ev.Decision == egress.ActionDeny {
			sawNonTLS = true
		}
		if ev.Reason == "connect_sni_mismatch" && ev.Decision == egress.ActionDeny {
			sawSNI = true
		}
	}
	if !sawNonTLS || !sawSNI {
		t.Errorf("missing passthrough peek audit events: nonTLS=%v sni=%v; events=%+v", sawNonTLS, sawSNI, events)
	}
}

func TestProxySSRFBlocked(t *testing.T) {
	t.Parallel()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("should-never-reach"))
	}))
	t.Cleanup(upstream.Close)
	port := serverPort(t, upstream.URL)

	resolver := newFakeResolver(map[string][]string{
		"rebind.example.com": {"127.0.0.1"},
	})
	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator: egress.NewLoopbackIsolator(),
		Resolver: resolver,
	})

	pol := egress.Policy{
		DefaultAction: egress.ActionAllow,
		AllowedPorts:  []int{port},
	}
	ctx := t.Context()
	att, err := mgr.Attach(ctx, egress.AttachOptions{
		SandboxID:    "sb-ssrf",
		InlinePolicy: &pol,
	})
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	proxyURL, err := url.Parse(att.ProxyURL)
	if err != nil {
		t.Fatalf("parse ProxyURL: %v", err)
	}
	client := &http.Client{
		Transport: &http.Transport{
			Proxy:             http.ProxyURL(proxyURL),
			DisableKeepAlives: true,
		},
	}
	t.Cleanup(client.CloseIdleConnections)

	resp, err := client.Do(newRequest(t, http.MethodGet, "http://rebind.example.com:"+strconv.Itoa(port)+"/secret-meta", nil))
	if err != nil {
		t.Fatalf("GET via proxy: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read SSRF body: %v", err)
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("SSRF status = %d, want 403", resp.StatusCode)
	}
	if strings.TrimSpace(string(body)) != "egress policy denied" {
		t.Errorf("SSRF body = %q, want %q", strings.TrimSpace(string(body)), "egress policy denied")
	}

	if err := mgr.Detach(ctx, "sb-ssrf"); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	events, err := mgr.ListAuditEvents(ctx, egress.AuditFilter{
		SandboxID: "sb-ssrf",
		Decision:  egress.ActionDeny,
	})
	if err != nil {
		t.Fatalf("ListAuditEvents: %v", err)
	}
	if len(events) != 1 || events[0].Reason != "private_ip_denied" {
		t.Errorf("SSRF audit events = %+v, want 1 private_ip_denied event", events)
	}
}
