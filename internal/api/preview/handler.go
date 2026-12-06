package preview

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/api/httpauth"
)

type dialTarget struct {
	instanceUID uuid.UUID
	port        uint16
}

type dialTargetContextKey struct{}

type handler struct {
	previewDomain string
	backend       Backend
	authenticator *httpauth.Authenticator
	logger        *slog.Logger
	proxy         *httputil.ReverseProxy
}

func NewHandler(opts HandlerOptions) (http.Handler, error) {
	if err := ValidatePreviewDomain(opts.PreviewDomain, opts.ControlPlaneDomain); err != nil {
		return nil, err
	}
	if opts.Backend == nil {
		return nil, errors.New("preview backend must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	h := &handler{
		previewDomain: strings.ToLower(strings.TrimSpace(opts.PreviewDomain)),
		backend:       opts.Backend,
		authenticator: opts.Authenticator,
		logger:        logger,
	}

	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			target, ok := ctx.Value(dialTargetContextKey{}).(dialTarget)
			if !ok {
				return nil, ErrPreviewNotFound
			}
			return h.backend.DialPreviewByInstanceUID(ctx, target.instanceUID, target.port)
		},
	}

	h.proxy = &httputil.ReverseProxy{
		Transport:     transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			target, _ := pr.In.Context().Value(dialTargetContextKey{}).(dialTarget)
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = fmt.Sprintf("%s:%d", target.instanceUID.String(), target.port)
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
			stripCredentials(pr.Out)
		},
		ModifyResponse: func(resp *http.Response) error {
			if target, ok := resp.Request.Context().Value(dialTargetContextKey{}).(dialTarget); ok && target.instanceUID != uuid.Nil {
				resp.Header.Set(HeaderSandboxInstanceUID, target.instanceUID.String())
			}
			return nil
		},
		ErrorHandler: h.handleProxyError,
	}

	return h, nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	port, sandboxID, ok := ParsePreviewHost(r.Host, h.previewDomain)
	if !ok {
		http.Error(w, "invalid preview host", http.StatusBadRequest)
		return
	}

	route, err := h.backend.ResolvePreview(r.Context(), sandboxID, port)
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	if err := h.authenticateRequest(r, route); err != nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="bowl-preview"`)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	if err := validateWebSocketOrigin(r); err != nil {
		http.Error(w, "forbidden websocket origin", http.StatusForbidden)
		return
	}

	if err := verifyRouteInstanceUID(r, route, sandboxID, port); err != nil {
		h.writeBackendError(w, err)
		return
	}

	ctx := context.WithValue(r.Context(), dialTargetContextKey{}, dialTarget{
		instanceUID: route.SandboxInstanceUID,
		port:        port,
	})
	h.proxy.ServeHTTP(w, r.WithContext(ctx))
}

func verifyRouteInstanceUID(r *http.Request, route Route, sandboxID string, port uint16) error {
	if route.SandboxInstanceUID == uuid.Nil {
		return fmt.Errorf("%w: route has nil sandbox_instance_uid", ErrInstanceUIDMismatch)
	}
	if route.Port != 0 && route.Port != port {
		return fmt.Errorf("%w: route port %d does not match request port %d", ErrInstanceUIDMismatch, route.Port, port)
	}
	if route.SandboxID != "" && !strings.EqualFold(route.SandboxID, sandboxID) {
		return fmt.Errorf("%w: route sandbox_id %q does not match request %q", ErrInstanceUIDMismatch, route.SandboxID, sandboxID)
	}
	if expectedVals := r.Header.Values(HeaderExpectedInstanceUID); len(expectedVals) > 0 {
		if len(expectedVals) != 1 {
			return fmt.Errorf("%w: duplicate expected instance uid headers", ErrInstanceUIDMismatch)
		}
		expectedUID, err := uuid.Parse(strings.TrimSpace(expectedVals[0]))
		if err != nil || expectedUID == uuid.Nil || expectedUID != route.SandboxInstanceUID {
			return fmt.Errorf("%w: expected instance uid mismatch", ErrInstanceUIDMismatch)
		}
	}
	return nil
}

func (h *handler) authenticateRequest(r *http.Request, route Route) error {
	visibility := route.Visibility
	if visibility == "" {
		visibility = VisibilityPrivate
	}
	switch visibility {
	case VisibilityPrivate:
		if h.authenticator == nil || !h.authenticator.Enabled() {
			return errors.New("private preview authenticator is not configured")
		}
		ctx := r.Context()
		if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && !httpauth.IsMTLSVerified(ctx) {
			ctx = httpauth.WithMTLSVerified(ctx, true)
		}
		return h.authenticator.Authenticate(ctx, r.Header)
	case VisibilityToken:
		if route.Token == "" {
			return errors.New("preview route token is empty")
		}
		provided, ok := extractPreviewToken(r)
		if !ok || !httpauth.ConstantTimeEqual(provided, route.Token) {
			return errors.New("missing or invalid preview token")
		}
		return nil
	default:
		return fmt.Errorf("unsupported preview visibility %q", visibility)
	}
}

func extractPreviewToken(r *http.Request) (string, bool) {
	if vals := r.Header.Values(HeaderPreviewToken); len(vals) > 0 {
		if len(vals) != 1 || vals[0] == "" || strings.TrimSpace(vals[0]) != vals[0] {
			return "", false
		}
		return vals[0], true
	}
	if len(r.Header.Values("Authorization")) > 0 {
		return httpauth.ExtractBearerToken(r.Header)
	}
	if r.URL != nil && r.URL.RawQuery != "" {
		q := r.URL.Query()
		if vals := q[QueryPreviewToken]; len(vals) > 0 {
			if len(vals) != 1 || vals[0] == "" {
				return "", false
			}
			return vals[0], true
		}
	}
	var cookieToken string
	cookieCount := 0
	for _, c := range r.Cookies() {
		if strings.EqualFold(c.Name, CookiePreviewToken) {
			cookieToken = c.Value
			cookieCount++
		}
	}
	if cookieCount == 1 && cookieToken != "" {
		return cookieToken, true
	}
	return "", false
}

func (h *handler) handleProxyError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
		return
	}
	h.writeBackendError(w, err)
}

func (h *handler) writeBackendError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrPreviewNotFound):
		http.Error(w, "preview route not found", http.StatusNotFound)
	case errors.Is(err, ErrSandboxNotRunning):
		http.Error(w, "sandbox is not running", http.StatusServiceUnavailable)
	case errors.Is(err, ErrInstanceUIDMismatch):
		http.Error(w, "sandbox instance uid mismatch", http.StatusConflict)
	default:
		h.logger.Debug("preview proxy backend error", "err", err)
		http.Error(w, "bad gateway", http.StatusBadGateway)
	}
}

func stripCredentials(out *http.Request) {
	out.Header.Del("Authorization")
	out.Header.Del(HeaderPreviewToken)
	out.Header.Del(HeaderExpectedInstanceUID)
	stripPreviewTokenCookie(out.Header)
	stripPreviewTokenQuery(out.URL)
}

func stripPreviewTokenCookie(headers http.Header) {
	cookieHeaders := headers.Values("Cookie")
	if len(cookieHeaders) == 0 {
		return
	}
	var kept []string
	for _, raw := range cookieHeaders {
		for part := range strings.SplitSeq(raw, ";") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			name, _, hasEq := strings.Cut(trimmed, "=")
			if hasEq && strings.EqualFold(strings.TrimSpace(name), CookiePreviewToken) {
				continue
			}
			if !hasEq && strings.EqualFold(trimmed, CookiePreviewToken) {
				continue
			}
			kept = append(kept, trimmed)
		}
	}
	headers.Del("Cookie")
	if len(kept) > 0 {
		headers.Set("Cookie", strings.Join(kept, "; "))
	}
}

func stripPreviewTokenQuery(u *url.URL) {
	if u == nil || u.RawQuery == "" {
		return
	}
	q, err := url.ParseQuery(u.RawQuery)
	if !q.Has(QueryPreviewToken) && err == nil {
		return
	}
	q.Del(QueryPreviewToken)
	u.RawQuery = q.Encode()
}

func validateWebSocketOrigin(r *http.Request) error {
	if !isWebSocketUpgrade(r) {
		return nil
	}
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return nil
	}
	if len(origins) > 1 {
		return errors.New("multiple Origin headers")
	}
	origin := strings.TrimSpace(origins[0])
	if origin == "" {
		return nil
	}
	if !originMatchesHost(origin, r.Host) {
		return fmt.Errorf("websocket origin %q does not match host %q", origin, r.Host)
	}
	return nil
}

func isWebSocketUpgrade(r *http.Request) bool {
	return headerContainsToken(r.Header, "Upgrade", "websocket")
}

func headerContainsToken(headers http.Header, key, token string) bool {
	for _, raw := range headers.Values(key) {
		for part := range strings.SplitSeq(raw, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func originMatchesHost(origin, reqHost string) bool {
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return false
	}

	reqHostname := strings.TrimSpace(reqHost)
	reqPort := ""
	if strings.Contains(reqHostname, ":") {
		h, p, splitErr := net.SplitHostPort(reqHostname)
		if splitErr != nil {
			return false
		}
		reqHostname = h
		reqPort = p
	}
	reqHostname = strings.ToLower(reqHostname)
	originHostname := strings.ToLower(u.Hostname())
	if originHostname == "" || originHostname != reqHostname {
		return false
	}

	defaultPort := "80"
	if scheme == "https" {
		defaultPort = "443"
	}
	originPort := u.Port()
	if reqPort != "" {
		effectiveOriginPort := originPort
		if effectiveOriginPort == "" {
			effectiveOriginPort = defaultPort
		}
		return effectiveOriginPort == reqPort
	}
	return originPort == "" || originPort == defaultPort
}
