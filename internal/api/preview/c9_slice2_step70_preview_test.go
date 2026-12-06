package preview_test

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/api/preview"
	"github.com/starsrc/bowl/internal/config"
)

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }

type pipeListener struct {
	conns     chan net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		conns:  make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *pipeListener) Addr() net.Addr {
	return pipeAddr("guest-vsock-pipe")
}

func (l *pipeListener) Dial(ctx context.Context) (net.Conn, error) {
	clientConn, serverConn := net.Pipe()
	select {
	case l.conns <- serverConn:
		return clientConn, nil
	case <-l.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

func startPipeHTTPServer(t *testing.T, handler http.Handler) *pipeListener {
	t.Helper()
	ln := newPipeListener()
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
		<-done
	})
	return ln
}

type routeKey struct {
	sandboxID string
	port      uint16
}

type fakeBackend struct {
	mu           sync.Mutex
	routes       map[routeKey]preview.Route
	resolveErr   error
	dialErr      error
	dialFn       func(ctx context.Context, instanceUID uuid.UUID, port uint16) (net.Conn, error)
	dialCalls    int
	lastDialUID  uuid.UUID
	lastDialPort uint16
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		routes: make(map[routeKey]preview.Route),
	}
}

func (b *fakeBackend) PutRoute(r preview.Route) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.routes[routeKey{sandboxID: r.SandboxID, port: r.Port}] = r
}

func (b *fakeBackend) ResolvePreview(_ context.Context, sandboxID string, port uint16) (preview.Route, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.resolveErr != nil {
		return preview.Route{}, b.resolveErr
	}
	r, ok := b.routes[routeKey{sandboxID: sandboxID, port: port}]
	if !ok {
		return preview.Route{}, preview.ErrPreviewNotFound
	}
	return r, nil
}

func (b *fakeBackend) DialPreviewByInstanceUID(ctx context.Context, instanceUID uuid.UUID, port uint16) (net.Conn, error) {
	b.mu.Lock()
	b.dialCalls++
	b.lastDialUID = instanceUID
	b.lastDialPort = port
	dialErr := b.dialErr
	dialFn := b.dialFn
	b.mu.Unlock()

	if dialErr != nil {
		return nil, dialErr
	}
	if dialFn == nil {
		return nil, errors.New("no dialer configured")
	}
	return dialFn(ctx, instanceUID, port)
}

func (b *fakeBackend) DialCalls() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.dialCalls
}

type capturedGuestRequest struct {
	Method          string   `json:"method"`
	Path            string   `json:"path"`
	RawQuery        string   `json:"raw_query"`
	Host            string   `json:"host"`
	Authorization   []string `json:"authorization"`
	PreviewTokenHdr []string `json:"preview_token_hdr"`
	ExpectedUIDHdr  []string `json:"expected_uid_hdr"`
	Cookies         []string `json:"cookies"`
	CustomHeader    string   `json:"custom_header"`
}

func echoGuestHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured := capturedGuestRequest{
			Method:          r.Method,
			Path:            r.URL.Path,
			RawQuery:        r.URL.RawQuery,
			Host:            r.Host,
			Authorization:   r.Header.Values("Authorization"),
			PreviewTokenHdr: r.Header.Values(preview.HeaderPreviewToken),
			ExpectedUIDHdr:  r.Header.Values(preview.HeaderExpectedInstanceUID),
			Cookies:         r.Header.Values("Cookie"),
			CustomHeader:    r.Header.Get("X-App-Custom"),
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(captured)
	})
}

func TestC9Step70_ValidatePreviewDomain_GivenInvalidOrSharedETLD_ThenRejectsWithErrInvalidDomain(t *testing.T) {
	t.Parallel()

	invalidCases := []struct {
		name               string
		previewDomain      string
		controlPlaneDomain string
	}{
		{name: "EmptyPreviewDomain", previewDomain: ""},
		{name: "WhitespacePreviewDomain", previewDomain: "   "},
		{name: "IPv4Literal", previewDomain: "127.0.0.1"},
		{name: "IPv6Literal", previewDomain: "::1"},
		{name: "BracketedIPv6Literal", previewDomain: "[::1]"},
		{name: "Localhost", previewDomain: "localhost"},
		{name: "LocalhostSubdomain", previewDomain: "preview.localhost"},
		{name: "WildcardDomain", previewDomain: "*.preview.example.com"},
		{name: "URLScheme", previewDomain: "https://preview.example.com"},
		{name: "DomainWithPort", previewDomain: "preview.example.com:8443"},
		{name: "BareTLD", previewDomain: "com"},
		{name: "BarePublicSuffix", previewDomain: "co.uk"},
		{name: "UnmanagedPrivateTLD", previewDomain: "preview.local"},
		{name: "SameETLDAsControlPlaneSubdomain", previewDomain: "preview.example.com", controlPlaneDomain: "api.example.com"},
		{name: "SameETLDAsControlPlaneApex", previewDomain: "preview.example.com", controlPlaneDomain: "example.com"},
		{name: "SameETLDAsControlPlaneURLWithPort", previewDomain: "preview.example.com", controlPlaneDomain: "https://control.example.com:8443"},
		{name: "SameETLDMultiLabelPSL", previewDomain: "preview.bowl.co.uk", controlPlaneDomain: "api.bowl.co.uk"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := preview.ValidatePreviewDomain(tc.previewDomain, tc.controlPlaneDomain)
			require.ErrorIs(t, err, preview.ErrInvalidDomain)
		})
	}

	validCases := []struct {
		name               string
		previewDomain      string
		controlPlaneDomain string
	}{
		{name: "IndependentDomainNoControlPlane", previewDomain: "preview.bowl-apps.net"},
		{name: "IndependentDomainUppercaseNormalized", previewDomain: "PREVIEW.Bowl-Apps.COM", controlPlaneDomain: "api.bowl-control.io"},
		{name: "IndependentDomainWithControlPlaneIP", previewDomain: "preview.bowl-apps.net", controlPlaneDomain: "127.0.0.1:8080"},
		{name: "IndependentMultiLabelPSL", previewDomain: "preview.bowl-apps.co.uk", controlPlaneDomain: "api.bowl-control.co.uk"},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.NoError(t, preview.ValidatePreviewDomain(tc.previewDomain, tc.controlPlaneDomain))
		})
	}
}

func TestC9Step70_ParsePreviewHost_GivenHostAndDomain_ThenExtractsPortAndSandboxID(t *testing.T) {
	t.Parallel()

	const domain = "preview.bowl-apps.net"

	validCases := []struct {
		name      string
		host      string
		wantPort  uint16
		wantSbxID string
	}{
		{name: "BasicHost", host: "8080-sbx-alpha.preview.bowl-apps.net", wantPort: 8080, wantSbxID: "sbx-alpha"},
		{name: "HostWithListenPort", host: "3000-sbx-123.preview.bowl-apps.net:9002", wantPort: 3000, wantSbxID: "sbx-123"},
		{name: "UppercaseNormalized", host: "80-SBX-WEB-1.PREVIEW.BOWL-APPS.NET:443", wantPort: 80, wantSbxID: "sbx-web-1"},
		{name: "MinPort", host: "1-a.preview.bowl-apps.net", wantPort: 1, wantSbxID: "a"},
		{name: "MaxPort", host: "65535-sbx0.preview.bowl-apps.net", wantPort: 65535, wantSbxID: "sbx0"},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			port, sbxID, ok := preview.ParsePreviewHost(tc.host, domain)
			require.True(t, ok)
			require.Equal(t, tc.wantPort, port)
			require.Equal(t, tc.wantSbxID, sbxID)
		})
	}

	invalidCases := []struct {
		name string
		host string
	}{
		{name: "EmptyHost", host: ""},
		{name: "BareDomain", host: "preview.bowl-apps.net"},
		{name: "WrongDomain", host: "8080-sbx1.other-domain.net"},
		{name: "NestedSubdomain", host: "extra.8080-sbx1.preview.bowl-apps.net"},
		{name: "MissingDash", host: "8080.preview.bowl-apps.net"},
		{name: "PortZero", host: "0-sbx1.preview.bowl-apps.net"},
		{name: "PortLeadingZero", host: "080-sbx1.preview.bowl-apps.net"},
		{name: "PortOverflow", host: "65536-sbx1.preview.bowl-apps.net"},
		{name: "NonNumericPort", host: "http-sbx1.preview.bowl-apps.net"},
		{name: "EmptySandboxID", host: "8080-.preview.bowl-apps.net"},
		{name: "LeadingDashSandboxID", host: "8080--sbx1.preview.bowl-apps.net"},
		{name: "TrailingDashSandboxID", host: "8080-sbx1-.preview.bowl-apps.net"},
		{name: "InvalidListenPort", host: "8080-sbx1.preview.bowl-apps.net:abc"},
		{name: "ZeroListenPort", host: "8080-sbx1.preview.bowl-apps.net:0"},
		{name: "InvalidCharsInSandboxID", host: "8080-sbx_1.preview.bowl-apps.net"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			port, sbxID, ok := preview.ParsePreviewHost(tc.host, domain)
			require.False(t, ok)
			require.Zero(t, port)
			require.Empty(t, sbxID)
		})
	}
}

func TestC9Step70_NewHandler_GivenInvalidOptions_ThenFailsClosed(t *testing.T) {
	t.Parallel()

	_, err := preview.NewHandler(preview.HandlerOptions{
		PreviewDomain: "localhost",
		Backend:       newFakeBackend(),
	})
	require.ErrorIs(t, err, preview.ErrInvalidDomain)

	_, err = preview.NewHandler(preview.HandlerOptions{
		PreviewDomain:      "preview.example.com",
		ControlPlaneDomain: "api.example.com",
		Backend:            newFakeBackend(),
	})
	require.ErrorIs(t, err, preview.ErrInvalidDomain)

	_, err = preview.NewHandler(preview.HandlerOptions{
		PreviewDomain: "preview.bowl-apps.net",
		Backend:       nil,
	})
	require.Error(t, err)
}

func TestC9Step70_PrivateVisibility_GivenAuthenticatorAndCredentials_ThenEnforcesAuthAndStripsSecrets(t *testing.T) {
	t.Parallel()

	const (
		domain     = "preview.bowl-apps.net"
		hostBearer = "bowl-host-secret-token"
	)

	uid, err := uuid.NewV7()
	require.NoError(t, err)

	ln := startPipeHTTPServer(t, echoGuestHandler())
	backend := newFakeBackend()
	backend.PutRoute(preview.Route{
		PreviewID:          "prev-1",
		SandboxID:          "sbx-priv",
		SandboxInstanceUID: uid,
		Port:               8080,
		Visibility:         preview.VisibilityPrivate,
	})
	backend.dialFn = func(ctx context.Context, gotUID uuid.UUID, gotPort uint16) (net.Conn, error) {
		require.Equal(t, uid, gotUID)
		require.Equal(t, uint16(8080), gotPort)
		return ln.Dial(ctx)
	}

	t.Run("NilAuthenticatorFailsClosed", func(t *testing.T) {
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
			Authenticator: nil,
		})
		require.NoError(t, newErr)

		req := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net/app", http.NoBody)
		req.Header.Set("Authorization", "Bearer "+hostBearer)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("DisabledAuthenticatorFailsClosed", func(t *testing.T) {
		disabledAuth := httpauth.NewAuthenticator(config.AuthConfig{})
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
			Authenticator: &disabledAuth,
		})
		require.NoError(t, newErr)

		req := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net/app", http.NoBody)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("BearerAuthEnforcedAndAllCredentialCarriersStrippedBeforeGuest", func(t *testing.T) {
		auth := httpauth.NewAuthenticator(config.AuthConfig{TokenVal: hostBearer})
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
			Authenticator: &auth,
		})
		require.NoError(t, newErr)

		unauthReq := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net/app", http.NoBody)
		unauthRec := httptest.NewRecorder()
		h.ServeHTTP(unauthRec, unauthReq)
		require.Equal(t, http.StatusUnauthorized, unauthRec.Code)

		wrongReq := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net/app", http.NoBody)
		wrongReq.Header.Set("Authorization", "Bearer wrong-token")
		wrongRec := httptest.NewRecorder()
		h.ServeHTTP(wrongRec, wrongReq)
		require.Equal(t, http.StatusUnauthorized, wrongRec.Code)

		okReq := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net:9002/app/items?keep=1&token=leaked-query-secret&other=2", http.NoBody)
		okReq.Header.Set("Authorization", "Bearer "+hostBearer)
		okReq.Header.Set(preview.HeaderPreviewToken, "leaked-header-secret")
		okReq.Header.Set("Cookie", "session=keep-me; bowl_preview_token=leaked-cookie-secret; theme=dark")
		okReq.Header.Set("X-App-Custom", "visible-to-guest")
		okRec := httptest.NewRecorder()
		h.ServeHTTP(okRec, okReq)

		require.Equal(t, http.StatusOK, okRec.Code)
		require.Equal(t, uid.String(), okRec.Header().Get(preview.HeaderSandboxInstanceUID))

		body, readErr := io.ReadAll(okRec.Body)
		require.NoError(t, readErr)
		var captured capturedGuestRequest
		require.NoError(t, json.Unmarshal(body, &captured))

		require.Equal(t, "/app/items", captured.Path)
		require.Equal(t, "keep=1&other=2", captured.RawQuery)
		require.Empty(t, captured.Authorization)
		require.Empty(t, captured.PreviewTokenHdr)
		require.Equal(t, []string{"session=keep-me; theme=dark"}, captured.Cookies)
		require.Equal(t, "visible-to-guest", captured.CustomHeader)
		require.NotContains(t, string(body), hostBearer)
		require.NotContains(t, string(body), "leaked-header-secret")
		require.NotContains(t, string(body), "leaked-cookie-secret")
		require.NotContains(t, string(body), "leaked-query-secret")
	})

	t.Run("MTLSRequiredEnforcedViaContext", func(t *testing.T) {
		auth := httpauth.NewAuthenticator(config.AuthConfig{
			TLSCertFileVal:     "/unused/server.crt",
			TLSKeyFileVal:      "/unused/server.key",
			TLSClientCAFileVal: "/unused/ca.crt",
		})
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
			Authenticator: &auth,
		})
		require.NoError(t, newErr)

		noMTLSReq := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net/mtls", http.NoBody)
		noMTLSRec := httptest.NewRecorder()
		h.ServeHTTP(noMTLSRec, noMTLSReq)
		require.Equal(t, http.StatusUnauthorized, noMTLSRec.Code)

		mtlsReq := httptest.NewRequest(http.MethodGet, "http://8080-sbx-priv.preview.bowl-apps.net/mtls", http.NoBody)
		mtlsReq = mtlsReq.WithContext(httpauth.WithMTLSVerified(mtlsReq.Context(), true))
		mtlsRec := httptest.NewRecorder()
		h.ServeHTTP(mtlsRec, mtlsReq)
		require.Equal(t, http.StatusOK, mtlsRec.Code)
	})
}

func TestC9Step70_TokenVisibility_GivenTokenCarriers_ThenAuthenticatesConstantTimeAndStripsFromGuest(t *testing.T) {
	t.Parallel()

	const (
		domain       = "preview.bowl-apps.net"
		previewToken = "tok_9f8e7d6c5b4a3210"
	)

	uid, err := uuid.NewV7()
	require.NoError(t, err)

	ln := startPipeHTTPServer(t, echoGuestHandler())
	backend := newFakeBackend()
	backend.PutRoute(preview.Route{
		PreviewID:          "prev-tok",
		SandboxID:          "sbx-tok",
		SandboxInstanceUID: uid,
		Port:               3000,
		Visibility:         preview.VisibilityToken,
		Token:              previewToken,
	})
	backend.PutRoute(preview.Route{
		PreviewID:          "prev-empty-tok",
		SandboxID:          "sbx-empty-tok",
		SandboxInstanceUID: uid,
		Port:               3001,
		Visibility:         preview.VisibilityToken,
		Token:              "",
	})
	backend.PutRoute(preview.Route{
		PreviewID:          "prev-unknown-vis",
		SandboxID:          "sbx-unknown-vis",
		SandboxInstanceUID: uid,
		Port:               3002,
		Visibility:         preview.Visibility("public"),
		Token:              previewToken,
	})
	backend.dialFn = func(ctx context.Context, _ uuid.UUID, _ uint16) (net.Conn, error) {
		return ln.Dial(ctx)
	}

	h, err := preview.NewHandler(preview.HandlerOptions{
		PreviewDomain: domain,
		Backend:       backend,
		Authenticator: nil,
	})
	require.NoError(t, err)

	acceptedCases := []struct {
		name      string
		targetURL string
		mutate    func(r *http.Request)
		wantQuery string
		wantCook  []string
	}{
		{
			name:      "HeaderToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello?x=1",
			mutate: func(r *http.Request) {
				r.Header.Set(preview.HeaderPreviewToken, previewToken)
			},
			wantQuery: "x=1",
		},
		{
			name:      "BearerAuthorizationToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer "+previewToken)
			},
		},
		{
			name:      "CookieTokenPreservesOtherCookies",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Add("Cookie", "sid=alpha")
				r.Header.Add("Cookie", "bowl_preview_token="+previewToken+"; prefs=compact")
			},
			wantCook: []string{"sid=alpha; prefs=compact"},
		},
		{
			name:      "QueryParamTokenPreservesOtherParams",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello?page=2&token=" + previewToken + "&sort=asc",
			mutate:    func(_ *http.Request) {},
			wantQuery: "page=2&sort=asc",
		},
	}

	for _, tc := range acceptedCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.targetURL, http.NoBody)
			tc.mutate(req)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			body, readErr := io.ReadAll(rec.Body)
			require.NoError(t, readErr)
			require.NotContains(t, string(body), previewToken)

			var captured capturedGuestRequest
			require.NoError(t, json.Unmarshal(body, &captured))
			require.Equal(t, tc.wantQuery, captured.RawQuery)
			require.Empty(t, captured.Authorization)
			require.Empty(t, captured.PreviewTokenHdr)
			if len(tc.wantCook) == 0 {
				require.Empty(t, captured.Cookies)
			} else {
				require.Equal(t, tc.wantCook, captured.Cookies)
			}
		})
	}

	rejectedCases := []struct {
		name      string
		targetURL string
		mutate    func(r *http.Request)
	}{
		{
			name:      "MissingToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate:    func(_ *http.Request) {},
		},
		{
			name:      "WrongHeaderToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Set(preview.HeaderPreviewToken, "wrong")
			},
		},
		{
			name:      "WrongBearerToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer wrong")
			},
		},
		{
			name:      "WrongCookieToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Set("Cookie", "bowl_preview_token=wrong")
			},
		},
		{
			name:      "WrongQueryToken",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello?token=wrong",
			mutate:    func(_ *http.Request) {},
		},
		{
			name:      "DuplicateHeaderTokens",
			targetURL: "http://3000-sbx-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Add(preview.HeaderPreviewToken, previewToken)
				r.Header.Add(preview.HeaderPreviewToken, "other")
			},
		},
		{
			name:      "EmptyRouteTokenFailsClosed",
			targetURL: "http://3001-sbx-empty-tok.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Set(preview.HeaderPreviewToken, "")
			},
		},
		{
			name:      "UnknownVisibilityFailsClosed",
			targetURL: "http://3002-sbx-unknown-vis.preview.bowl-apps.net/hello",
			mutate: func(r *http.Request) {
				r.Header.Set(preview.HeaderPreviewToken, previewToken)
			},
		},
	}

	for _, tc := range rejectedCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.targetURL, http.NoBody)
			tc.mutate(req)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			require.Equal(t, http.StatusUnauthorized, rec.Code)
		})
	}
}

func TestC9Step70_InstanceUIDAndStoppedSandbox_GivenMismatchOrNotRunning_ThenFailsClosed(t *testing.T) {
	t.Parallel()

	const (
		domain = "preview.bowl-apps.net"
		tok    = "tok_uid_check_1234"
	)

	liveUID, err := uuid.NewV7()
	require.NoError(t, err)
	otherUID, err := uuid.NewV7()
	require.NoError(t, err)

	t.Run("NilRouteInstanceUIDReturns409WithoutDialing", func(t *testing.T) {
		t.Parallel()
		backend := newFakeBackend()
		backend.PutRoute(preview.Route{
			PreviewID:          "prev-nil",
			SandboxID:          "sbx-nil",
			SandboxInstanceUID: uuid.Nil,
			Port:               8080,
			Visibility:         preview.VisibilityToken,
			Token:              tok,
		})
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
		})
		require.NoError(t, newErr)

		req := httptest.NewRequest(http.MethodGet, "http://8080-sbx-nil.preview.bowl-apps.net/", http.NoBody)
		req.Header.Set(preview.HeaderPreviewToken, tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusConflict, rec.Code)
		require.Zero(t, backend.DialCalls())
	})

	t.Run("ExpectedInstanceUIDHeaderMatchPassesAndStripsHeader", func(t *testing.T) {
		t.Parallel()
		ln := startPipeHTTPServer(t, echoGuestHandler())
		backend := newFakeBackend()
		backend.PutRoute(preview.Route{
			PreviewID:          "prev-live",
			SandboxID:          "sbx-live",
			SandboxInstanceUID: liveUID,
			Port:               8080,
			Visibility:         preview.VisibilityToken,
			Token:              tok,
		})
		backend.dialFn = func(ctx context.Context, _ uuid.UUID, _ uint16) (net.Conn, error) {
			return ln.Dial(ctx)
		}
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
		})
		require.NoError(t, newErr)

		req := httptest.NewRequest(http.MethodGet, "http://8080-sbx-live.preview.bowl-apps.net/ping", http.NoBody)
		req.Header.Set(preview.HeaderPreviewToken, tok)
		req.Header.Set(preview.HeaderExpectedInstanceUID, liveUID.String())
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, 1, backend.DialCalls())
		require.Equal(t, liveUID.String(), rec.Header().Get(preview.HeaderSandboxInstanceUID))

		var captured capturedGuestRequest
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &captured))
		require.Empty(t, captured.ExpectedUIDHdr)
	})

	t.Run("ExpectedInstanceUIDHeaderMismatchOrMalformedReturns409WithoutDialing", func(t *testing.T) {
		t.Parallel()
		backend := newFakeBackend()
		backend.PutRoute(preview.Route{
			PreviewID:          "prev-live",
			SandboxID:          "sbx-live",
			SandboxInstanceUID: liveUID,
			Port:               8080,
			Visibility:         preview.VisibilityToken,
			Token:              tok,
		})
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
		})
		require.NoError(t, newErr)

		badHeaders := [][]string{
			{otherUID.String()},
			{uuid.Nil.String()},
			{"not-a-uuid"},
			{""},
			{liveUID.String(), otherUID.String()},
		}
		for _, hdrs := range badHeaders {
			req := httptest.NewRequest(http.MethodGet, "http://8080-sbx-live.preview.bowl-apps.net/ping", http.NoBody)
			req.Header.Set(preview.HeaderPreviewToken, tok)
			for _, v := range hdrs {
				req.Header.Add(preview.HeaderExpectedInstanceUID, v)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			require.Equal(t, http.StatusConflict, rec.Code)
		}
		require.Zero(t, backend.DialCalls())
	})

	t.Run("StoppedSandboxReturns503AndStaleDialUIDReturns409", func(t *testing.T) {
		t.Parallel()
		backend := newFakeBackend()
		backend.PutRoute(preview.Route{
			PreviewID:          "prev-stopped",
			SandboxID:          "sbx-stopped",
			SandboxInstanceUID: liveUID,
			Port:               8080,
			Visibility:         preview.VisibilityToken,
			Token:              tok,
		})
		h, newErr := preview.NewHandler(preview.HandlerOptions{
			PreviewDomain: domain,
			Backend:       backend,
		})
		require.NoError(t, newErr)

		backend.dialErr = preview.ErrSandboxNotRunning
		reqStopped := httptest.NewRequest(http.MethodGet, "http://8080-sbx-stopped.preview.bowl-apps.net/", http.NoBody)
		reqStopped.Header.Set(preview.HeaderPreviewToken, tok)
		recStopped := httptest.NewRecorder()
		h.ServeHTTP(recStopped, reqStopped)
		require.Equal(t, http.StatusServiceUnavailable, recStopped.Code)

		backend.dialErr = preview.ErrInstanceUIDMismatch
		reqStale := httptest.NewRequest(http.MethodGet, "http://8080-sbx-stopped.preview.bowl-apps.net/", http.NoBody)
		reqStale.Header.Set(preview.HeaderPreviewToken, tok)
		recStale := httptest.NewRecorder()
		h.ServeHTTP(recStale, reqStale)
		require.Equal(t, http.StatusConflict, recStale.Code)

		reqNotFound := httptest.NewRequest(http.MethodGet, "http://8080-sbx-missing.preview.bowl-apps.net/", http.NoBody)
		reqNotFound.Header.Set(preview.HeaderPreviewToken, tok)
		recNotFound := httptest.NewRecorder()
		h.ServeHTTP(recNotFound, reqNotFound)
		require.Equal(t, http.StatusNotFound, recNotFound.Code)

		reqBadHost := httptest.NewRequest(http.MethodGet, "http://badhost.example.org/", http.NoBody)
		recBadHost := httptest.NewRecorder()
		h.ServeHTTP(recBadHost, reqBadHost)
		require.Equal(t, http.StatusBadRequest, recBadHost.Code)
	})
}

func computeWebSocketAccept(key string) string {
	sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func TestC9Step70_WebSocketUpgrade_GivenOriginAndCredentials_ThenEnforcesOriginStripsSecretsAndEchoesOverPipe(t *testing.T) {
	t.Parallel()

	const (
		domain = "preview.bowl-apps.net"
		tok    = "tok_ws_secret_42"
		wsKey  = "dGhlIHNhbXBsZSBub25jZQ=="
	)

	uid, err := uuid.NewV7()
	require.NoError(t, err)

	var (
		capturedMu sync.Mutex
		captured   capturedGuestRequest
	)

	guestWSHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedMu.Lock()
		captured = capturedGuestRequest{
			Method:          r.Method,
			Path:            r.URL.Path,
			RawQuery:        r.URL.RawQuery,
			Host:            r.Host,
			Authorization:   r.Header.Values("Authorization"),
			PreviewTokenHdr: r.Header.Values(preview.HeaderPreviewToken),
			Cookies:         r.Header.Values("Cookie"),
		}
		capturedMu.Unlock()

		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "expected websocket upgrade", http.StatusBadRequest)
			return
		}
		conn, rw, hijackErr := http.NewResponseController(w).Hijack()
		if hijackErr != nil {
			http.Error(w, hijackErr.Error(), http.StatusInternalServerError)
			return
		}
		defer func() { _ = conn.Close() }()

		accept := computeWebSocketAccept(r.Header.Get("Sec-WebSocket-Key"))
		_, _ = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)
		_ = rw.Flush()

		line, readErr := rw.ReadString('\n')
		if readErr != nil {
			return
		}
		_, _ = rw.WriteString("echo:" + line)
		_ = rw.Flush()
	})

	guestLN := startPipeHTTPServer(t, guestWSHandler)
	backend := newFakeBackend()
	backend.PutRoute(preview.Route{
		PreviewID:          "prev-ws",
		SandboxID:          "sbx-ws",
		SandboxInstanceUID: uid,
		Port:               8080,
		Visibility:         preview.VisibilityToken,
		Token:              tok,
	})
	backend.dialFn = func(ctx context.Context, _ uuid.UUID, _ uint16) (net.Conn, error) {
		return guestLN.Dial(ctx)
	}

	h, err := preview.NewHandler(preview.HandlerOptions{
		PreviewDomain: domain,
		Backend:       backend,
	})
	require.NoError(t, err)

	frontendLN := startPipeHTTPServer(t, h)

	doRawUpgrade := func(t *testing.T, host, path string, extraHeaders []string) (*http.Response, net.Conn, *bufio.Reader) {
		t.Helper()
		conn, dialErr := frontendLN.Dial(context.Background())
		require.NoError(t, dialErr)
		t.Cleanup(func() { _ = conn.Close() })

		var b strings.Builder
		fmt.Fprintf(&b, "GET %s HTTP/1.1\r\n", path)
		fmt.Fprintf(&b, "Host: %s\r\n", host)
		b.WriteString("Connection: Upgrade\r\n")
		b.WriteString("Upgrade: websocket\r\n")
		b.WriteString("Sec-WebSocket-Version: 13\r\n")
		fmt.Fprintf(&b, "Sec-WebSocket-Key: %s\r\n", wsKey)
		for _, hdr := range extraHeaders {
			b.WriteString(hdr)
			b.WriteString("\r\n")
		}
		b.WriteString("\r\n")

		_, writeErr := io.WriteString(conn, b.String())
		require.NoError(t, writeErr)

		br := bufio.NewReader(conn)
		resp, respErr := http.ReadResponse(br, nil)
		require.NoError(t, respErr)
		return resp, conn, br
	}

	t.Run("CrossOriginWebSocketRejectedWith403WithoutDialing", func(t *testing.T) {
		badOrigins := []struct {
			name    string
			host    string
			origins []string
		}{
			{
				name:    "EvilExternalOrigin",
				host:    "8080-sbx-ws.preview.bowl-apps.net",
				origins: []string{"Origin: https://evil.example.com"},
			},
			{
				name:    "OtherSandboxSamePreviewDomain",
				host:    "8080-sbx-ws.preview.bowl-apps.net",
				origins: []string{"Origin: https://8080-sbx-other.preview.bowl-apps.net"},
			},
			{
				name:    "DifferentPreviewPort",
				host:    "8080-sbx-ws.preview.bowl-apps.net",
				origins: []string{"Origin: https://9000-sbx-ws.preview.bowl-apps.net"},
			},
			{
				name:    "MismatchedListenPort",
				host:    "8080-sbx-ws.preview.bowl-apps.net:9002",
				origins: []string{"Origin: http://8080-sbx-ws.preview.bowl-apps.net:9999"},
			},
			{
				name:    "NullOrigin",
				host:    "8080-sbx-ws.preview.bowl-apps.net",
				origins: []string{"Origin: null"},
			},
			{
				name:    "DuplicateOriginHeaders",
				host:    "8080-sbx-ws.preview.bowl-apps.net",
				origins: []string{"Origin: https://8080-sbx-ws.preview.bowl-apps.net", "Origin: https://evil.example.com"},
			},
		}

		for _, tc := range badOrigins {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "http://"+tc.host+"/ws", http.NoBody)
				req.Header.Set("Connection", "Upgrade")
				req.Header.Set("Upgrade", "websocket")
				req.Header.Set(preview.HeaderPreviewToken, tok)
				for _, hLine := range tc.origins {
					_, val, _ := strings.Cut(hLine, ": ")
					req.Header.Add("Origin", val)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				require.Equal(t, http.StatusForbidden, rec.Code)
			})
		}
		require.Zero(t, backend.DialCalls())
	})

	t.Run("SameOriginAndEmptyOriginUpgradeBidirectionallyAndStripCredentials", func(t *testing.T) {
		okCases := []struct {
			name    string
			host    string
			headers []string
		}{
			{
				name: "SameOriginHTTPS",
				host: "8080-sbx-ws.preview.bowl-apps.net",
				headers: []string{
					"Origin: https://8080-sbx-ws.preview.bowl-apps.net",
					"Cookie: app=1; bowl_preview_token=" + tok,
					"Authorization: Bearer " + tok,
					preview.HeaderPreviewToken + ": " + tok,
				},
			},
			{
				name: "SameOriginExplicitPort",
				host: "8080-sbx-ws.preview.bowl-apps.net:9002",
				headers: []string{
					"Origin: http://8080-sbx-ws.preview.bowl-apps.net:9002",
					"Cookie: app=1; bowl_preview_token=" + tok,
				},
			},
			{
				name: "EmptyOriginAllowed",
				host: "8080-sbx-ws.preview.bowl-apps.net",
				headers: []string{
					"Cookie: app=1; bowl_preview_token=" + tok,
				},
			},
		}

		for _, tc := range okCases {
			t.Run(tc.name, func(t *testing.T) {
				resp, conn, br := doRawUpgrade(t, tc.host, "/ws?keep=1&token="+tok, tc.headers)
				defer func() { _ = resp.Body.Close() }()

				require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
				require.Equal(t, "websocket", strings.ToLower(resp.Header.Get("Upgrade")))
				require.Equal(t, computeWebSocketAccept(wsKey), resp.Header.Get("Sec-WebSocket-Accept"))
				require.Equal(t, uid.String(), resp.Header.Get(preview.HeaderSandboxInstanceUID))

				_, writeErr := io.WriteString(conn, "ping-over-vsock\n")
				require.NoError(t, writeErr)

				reply, readErr := br.ReadString('\n')
				require.NoError(t, readErr)
				require.Equal(t, "echo:ping-over-vsock\n", reply)

				capturedMu.Lock()
				got := captured
				capturedMu.Unlock()
				require.Equal(t, "/ws", got.Path)
				require.Equal(t, "keep=1", got.RawQuery)
				require.Empty(t, got.Authorization)
				require.Empty(t, got.PreviewTokenHdr)
				require.Equal(t, []string{"app=1"}, got.Cookies)
			})
		}
	})
}
