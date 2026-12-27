package ingress_test

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/ingress"
)

func testSecret(seed byte) []byte {
	b := make([]byte, ingress.MinAuthSecretBytes)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return b
}

func mustSignToken(t *testing.T, secret []byte, sandboxID string, expiry time.Time) string {
	t.Helper()
	tok, err := ingress.SignToken(secret, sandboxID, expiry)
	if err != nil {
		t.Fatalf("SignToken(%q): %v", sandboxID, err)
	}
	return tok
}

func TestProxy_PrivateAuthAndCredentialStripping(t *testing.T) {
	t.Parallel()

	var seenTokenHeader atomic.Pointer[string]
	var seenCookieHeader atomic.Pointer[string]

	guestAddr := startGuestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok := r.Header.Get(ingress.HeaderIngressToken)
		cookie := r.Header.Get("Cookie")
		seenTokenHeader.Store(&tok)
		seenCookieHeader.Store(&cookie)
		_, _ = w.Write([]byte("ok:" + r.URL.Path))
	}))

	secret1 := testSecret(0x11)
	secret2 := testSecret(0x22)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		AuthSecret:   secret1,
	})
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb2",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		AuthSecret:   secret2,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb1:8000": guestAddr}),
		AllowInsecureHTTP: true,
		Now:               func() time.Time { return now },
	})

	validTok := mustSignToken(t, secret1, "sb1", now.Add(10*time.Minute))
	expiredTok := mustSignToken(t, secret1, "sb1", now.Add(-time.Second))
	tamperedTok := validTok[:len(validTok)-1] + "0"
	if tamperedTok == validTok {
		tamperedTok = validTok[:len(validTok)-1] + "1"
	}
	crossTokSecret := mustSignToken(t, secret2, "sb2", now.Add(10*time.Minute))
	crossTokSandbox := mustSignToken(t, secret1, "sb2", now.Add(10*time.Minute))

	authCookie := &http.Cookie{Name: ingress.CookieIngressAuth, Value: validTok}

	rejectCases := []struct {
		name    string
		prepare func(r *http.Request)
	}{
		{"missing_credentials", func(r *http.Request) {}},
		{"expired_token", func(r *http.Request) { r.Header.Set(ingress.HeaderIngressToken, expiredTok) }},
		{"tampered_token", func(r *http.Request) { r.Header.Set(ingress.HeaderIngressToken, tamperedTok) }},
		{"cross_sandbox_secret", func(r *http.Request) { r.Header.Set(ingress.HeaderIngressToken, crossTokSecret) }},
		{"cross_sandbox_id", func(r *http.Request) { r.Header.Set(ingress.HeaderIngressToken, crossTokSandbox) }},
		{"duplicate_header", func(r *http.Request) {
			r.Header.Add(ingress.HeaderIngressToken, validTok)
			r.Header.Add(ingress.HeaderIngressToken, validTok)
		}},
		{"duplicate_cookie", func(r *http.Request) {
			r.AddCookie(authCookie)
			r.AddCookie(authCookie)
		}},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/secret", nil)
			tc.prepare(req)
			rec := httptest.NewRecorder()
			proxy.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
			}
		})
	}

	t.Run("header_auth_strips_credentials", func(t *testing.T) {
		seenTokenHeader.Store(nil)
		seenCookieHeader.Store(nil)

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/api", nil)
		req.Header.Set(ingress.HeaderIngressToken, validTok)
		req.Header.Add("Cookie", "session=guest123==; "+ingress.CookieIngressAuth+"="+validTok+"; theme=dark")
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || rec.Body.String() != "ok:/api" {
			t.Errorf("response = (%d, %q), want (%d, %q)", rec.Code, rec.Body.String(), http.StatusOK, "ok:/api")
		}
		gotTok := seenTokenHeader.Load()
		if gotTok == nil {
			t.Fatalf("guest handler was not reached")
		}
		if *gotTok != "" {
			t.Errorf("guest received %s = %q, want %q", ingress.HeaderIngressToken, *gotTok, "")
		}
		gotCookie := seenCookieHeader.Load()
		if gotCookie == nil {
			t.Fatalf("guest handler did not record Cookie")
		}
		if want := "session=guest123==; theme=dark"; *gotCookie != want {
			t.Errorf("guest received Cookie = %q, want %q", *gotCookie, want)
		}
	})

	t.Run("cookie_auth_strips_ingress_cookie", func(t *testing.T) {
		seenCookieHeader.Store(nil)

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/dashboard", nil)
		req.AddCookie(authCookie)
		req.AddCookie(&http.Cookie{Name: "app_sid", Value: "xyz"})
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK || rec.Body.String() != "ok:/dashboard" {
			t.Errorf("response = (%d, %q), want (%d, %q)", rec.Code, rec.Body.String(), http.StatusOK, "ok:/dashboard")
		}
		gotCookie := seenCookieHeader.Load()
		if gotCookie == nil {
			t.Fatalf("guest handler was not reached")
		}
		if want := "app_sid=xyz"; *gotCookie != want {
			t.Errorf("guest received Cookie = %q, want %q", *gotCookie, want)
		}
	})
}

func TestProxy_AuthExchange(t *testing.T) {
	t.Parallel()

	secret := testSecret(0x11)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8000: {}},
		AuthSecret:   secret,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:             store,
		Dialer:            newStaticDialer(nil),
		AllowInsecureHTTP: true,
		Now:               func() time.Time { return now },
	})

	exchangeTok := mustSignToken(t, secret, "sb1", now.Add(5*time.Minute))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/_bowl/auth?token="+url.QueryEscape(exchangeTok)+"&next=/app/home?x=1", nil)
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)

	if rec.Code != http.StatusSeeOther {
		t.Errorf("GET /_bowl/auth status = %d, want %d", rec.Code, http.StatusSeeOther)
	}
	if loc := rec.Header().Get("Location"); loc != "/app/home?x=1" {
		t.Errorf("GET /_bowl/auth Location = %q, want %q", loc, "/app/home?x=1")
	}

	cookies := rec.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("Set-Cookie count = %d, want 1", len(cookies))
	}
	authCookie := cookies[0]
	if authCookie.Name != ingress.CookieIngressAuth {
		t.Errorf("cookie.Name = %q, want %q", authCookie.Name, ingress.CookieIngressAuth)
	}
	if !authCookie.HttpOnly {
		t.Errorf("cookie.HttpOnly = false, want true")
	}
	if !authCookie.Secure {
		t.Errorf("cookie.Secure = false, want true")
	}
	if authCookie.SameSite != http.SameSiteLaxMode {
		t.Errorf("cookie.SameSite = %v, want %v", authCookie.SameSite, http.SameSiteLaxMode)
	}
	if authCookie.Path != "/" {
		t.Errorf("cookie.Path = %q, want %q", authCookie.Path, "/")
	}
	if authCookie.MaxAge <= 0 {
		t.Errorf("cookie.MaxAge = %d, want > 0", authCookie.MaxAge)
	}

	t.Run("replay_rejected", func(t *testing.T) {
		replayCases := []struct {
			name string
			tok  string
		}{
			{"exact", exchangeTok},
			{"uppercase", strings.ToUpper(exchangeTok)},
		}
		for _, tc := range replayCases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8000-sb1."+testSandboxDomain+"/_bowl/auth?token="+url.QueryEscape(tc.tok), nil)
				rec := httptest.NewRecorder()
				proxy.ServeHTTP(rec, req)
				if rec.Code != http.StatusUnauthorized {
					t.Errorf("replayed /_bowl/auth status = %d, want %d", rec.Code, http.StatusUnauthorized)
				}
			})
		}
	})

	t.Run("open_redirect_neutralized", func(t *testing.T) {
		payloads := []struct {
			name string
			next string
		}{
			{"protocol_relative", "//evil.com"},
			{"absolute_https", "https://evil.com/phish"},
			{"backslash_prefix", "/\\evil.com"},
			{"auth_loop", "/_bowl/auth?token=loop"},
			{"javascript_scheme", "javascript:alert(1)"},
		}
		for i, tc := range payloads {
			t.Run(tc.name, func(t *testing.T) {
				tok := mustSignToken(t, secret, "sb1", now.Add(time.Duration(6+i)*time.Minute))
				form := url.Values{"token": {tok}, "next": {tc.next}}.Encode()
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://8000-sb1."+testSandboxDomain+"/_bowl/auth", strings.NewReader(form))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				rec := httptest.NewRecorder()
				proxy.ServeHTTP(rec, req)
				if rec.Code != http.StatusSeeOther {
					t.Errorf("POST /_bowl/auth status = %d, want %d", rec.Code, http.StatusSeeOther)
				}
				if loc := rec.Header().Get("Location"); loc != "/" {
					t.Errorf("Location for next=%q = %q, want %q", tc.next, loc, "/")
				}
			})
		}
	})
}

func TestProxy_WebSocketCSWSH(t *testing.T) {
	t.Parallel()

	var seenUpgradeReq atomic.Pointer[http.Header]
	guestLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen ws guest: %v", err)
	}
	var guestWG sync.WaitGroup
	t.Cleanup(func() {
		_ = guestLn.Close()
		guestWG.Wait()
	})

	guestWG.Go(func() {
		for {
			conn, err := guestLn.Accept()
			if err != nil {
				return
			}
			guestWG.Go(func() {
				defer conn.Close()
				stop := context.AfterFunc(t.Context(), func() { _ = conn.Close() })
				defer stop()

				br := bufio.NewReader(conn)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				hdrs := req.Header.Clone()
				seenUpgradeReq.Store(&hdrs)
				_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
				buf := make([]byte, 64)
				n, err := br.Read(buf)
				if err == nil && n > 0 {
					_, _ = conn.Write([]byte("echo:" + string(buf[:n])))
				}
			})
		}
	})

	secret := testSecret(0x33)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	store := ingress.NewMemoryRouteStore()
	mustRegister(t, store, ingress.Route{
		SandboxID:    "sb1",
		ExposedPorts: map[uint16]struct{}{8080: {}},
		AuthSecret:   secret,
	})

	proxy := newTestProxy(t, ingress.ProxyOptions{
		Store:             store,
		Dialer:            newStaticDialer(map[string]string{"sb1:8080": guestLn.Addr().String()}),
		AllowInsecureHTTP: true,
		Now:               func() time.Time { return now },
	})

	tok := mustSignToken(t, secret, "sb1", now.Add(5*time.Minute))

	t.Run("bad_origins_rejected", func(t *testing.T) {
		badOrigins := []struct {
			name   string
			origin string
		}{
			{"empty", ""},
			{"different_site", "https://evil.com"},
			{"http_scheme", "http://8080-sb1.sandbox.example.com"},
			{"different_sandbox", "https://8080-sb2.sandbox.example.com"},
			{"suffix_spoof", "https://8080-sb1.sandbox.example.com.evil.com"},
		}
		for _, tc := range badOrigins {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://8080-sb1."+testSandboxDomain+"/ws", nil)
				req.Header.Set("Connection", "keep-alive, Upgrade")
				req.Header.Set("Upgrade", "websocket")
				if tc.origin != "" {
					req.Header.Set("Origin", tc.origin)
				}
				req.AddCookie(&http.Cookie{Name: ingress.CookieIngressAuth, Value: tok})
				rec := httptest.NewRecorder()
				proxy.ServeHTTP(rec, req)
				if rec.Code != http.StatusForbidden {
					t.Errorf("WS with Origin=%q status = %d, want %d", tc.origin, rec.Code, http.StatusForbidden)
				}
			})
		}
	})

	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen proxy: %v", err)
	}
	srv := ingress.NewHTTPServer("", proxy, nil)
	go func() { _ = srv.Serve(srvLn) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = srvLn.Close()
	})

	doRawWS := func(t *testing.T, extraHeaders string) (string, string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", srvLn.Addr().String())
		if err != nil {
			t.Fatalf("dial proxy: %v", err)
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatalf("SetDeadline: %v", err)
		}

		rawReq := "GET /ws HTTP/1.1\r\n" +
			"Host: 8080-sb1." + testSandboxDomain + "\r\n" +
			"Connection: Upgrade\r\n" +
			"Upgrade: websocket\r\n" +
			extraHeaders +
			"\r\n"
		if _, err := io.WriteString(conn, rawReq); err != nil {
			t.Fatalf("write upgrade req: %v", err)
		}
		br := bufio.NewReader(conn)
		statusLine, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read status line: %v", err)
		}
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("read headers: %v", err)
			}
			if line == "\r\n" {
				break
			}
		}
		if !strings.HasPrefix(statusLine, "HTTP/1.1 101 ") {
			return statusLine, ""
		}
		if _, err := io.WriteString(conn, "ping"); err != nil {
			t.Fatalf("write payload: %v", err)
		}
		reply := make([]byte, 16)
		n, err := br.Read(reply)
		if err != nil {
			t.Fatalf("read echo: %v", err)
		}
		return statusLine, string(reply[:n])
	}

	t.Run("valid_cookie_upgrade", func(t *testing.T) {
		seenUpgradeReq.Store(nil)
		status, echoed := doRawWS(t, "Origin: https://8080-sb1."+testSandboxDomain+"\r\nCookie: guest=1; "+ingress.CookieIngressAuth+"="+tok+"\r\n")
		if !strings.HasPrefix(status, "HTTP/1.1 101 ") {
			t.Errorf("status = %q, want prefix %q", status, "HTTP/1.1 101 ")
		}
		if echoed != "echo:ping" {
			t.Errorf("echoed = %q, want %q", echoed, "echo:ping")
		}
		hdrs := seenUpgradeReq.Load()
		if hdrs == nil {
			t.Fatalf("guest WS server did not capture request headers")
		}
		if got := hdrs.Get("Cookie"); got != "guest=1" {
			t.Errorf("WS upgrade Cookie = %q, want %q", got, "guest=1")
		}
	})

	t.Run("api_header_upgrade_without_origin", func(t *testing.T) {
		seenUpgradeReq.Store(nil)
		status, echoed := doRawWS(t, ingress.HeaderIngressToken+": "+tok+"\r\n")
		if !strings.HasPrefix(status, "HTTP/1.1 101 ") {
			t.Errorf("status = %q, want prefix %q", status, "HTTP/1.1 101 ")
		}
		if echoed != "echo:ping" {
			t.Errorf("echoed = %q, want %q", echoed, "echo:ping")
		}
		hdrs := seenUpgradeReq.Load()
		if hdrs == nil {
			t.Fatalf("guest WS server did not capture request headers")
		}
		if got := hdrs.Get(ingress.HeaderIngressToken); got != "" {
			t.Errorf("WS upgrade %s = %q, want %q", ingress.HeaderIngressToken, got, "")
		}
	})
}
