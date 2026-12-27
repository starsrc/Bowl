package ingress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"sync"
	"time"
)

const (
	DefaultResponseHeaderTimeout  = 15 * time.Second
	DefaultIdleConnTimeout        = 60 * time.Second
	DefaultMaxResponseHeaderBytes = int64(64 << 10)

	DefaultReadHeaderTimeout    = 5 * time.Second
	DefaultServerIdleTimeout    = 60 * time.Second
	DefaultServerMaxHeaderBytes = 64 << 10
)

type GuestDialer interface {
	DialIngress(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error)
}

type GuestDialerFunc func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error)

func (f GuestDialerFunc) DialIngress(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
	return f(ctx, sandboxID, guestPort)
}

type ProxyOptions struct {
	SandboxDomain          string
	Store                  RouteStore
	Dialer                 GuestDialer
	AllowInsecureHTTP      bool
	ResponseHeaderTimeout  time.Duration
	IdleConnTimeout        time.Duration
	MaxResponseHeaderBytes int64
	Now                    func() time.Time
	Logger                 *slog.Logger
}

type Proxy struct {
	parser                 *SubdomainParser
	store                  RouteStore
	dialer                 GuestDialer
	requireTLS             bool
	responseHeaderTimeout  time.Duration
	idleConnTimeout        time.Duration
	maxResponseHeaderBytes int64
	now                    func() time.Time
	logger                 *slog.Logger
	stats                  proxyStats
	replays                replayCache

	mu    sync.Mutex
	pools map[string]*sandboxPool
}

func NewProxy(opts ProxyOptions) (*Proxy, error) {
	if opts.Dialer == nil {
		return nil, fmt.Errorf("%w: dialer is required", ErrInvalidInput)
	}
	parser, err := NewSubdomainParser(opts.SandboxDomain)
	if err != nil {
		return nil, err
	}
	store := opts.Store
	if store == nil {
		store = NewMemoryRouteStore()
	}

	respHeaderTimeout := opts.ResponseHeaderTimeout
	if respHeaderTimeout <= 0 {
		respHeaderTimeout = DefaultResponseHeaderTimeout
	}
	idleConnTimeout := opts.IdleConnTimeout
	if idleConnTimeout <= 0 {
		idleConnTimeout = DefaultIdleConnTimeout
	}
	maxRespHeaderBytes := opts.MaxResponseHeaderBytes
	if maxRespHeaderBytes <= 0 {
		maxRespHeaderBytes = DefaultMaxResponseHeaderBytes
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	p := &Proxy{
		parser:                 parser,
		store:                  store,
		dialer:                 opts.Dialer,
		requireTLS:             !opts.AllowInsecureHTTP,
		responseHeaderTimeout:  respHeaderTimeout,
		idleConnTimeout:        idleConnTimeout,
		maxResponseHeaderBytes: maxRespHeaderBytes,
		now:                    now,
		logger:                 logger,
		pools:                  make(map[string]*sandboxPool),
	}

	if registrar, ok := store.(evictHookRegistrar); ok {
		registrar.addEvictHook(p.evictPool)
	}

	return p, nil
}

func (p *Proxy) Stats() Stats {
	return p.stats.snapshot()
}

func (p *Proxy) Close() {
	p.mu.Lock()
	pools := p.pools
	p.pools = make(map[string]*sandboxPool)
	p.mu.Unlock()

	for _, pool := range pools {
		pool.closeIdle()
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	mw := &metricsResponseWriter{w: w}
	defer func() {
		p.stats.recordResponse(mw.status, mw.bytes)
	}()
	p.handleRequest(mw, r)
}

func (p *Proxy) handleRequest(w http.ResponseWriter, r *http.Request) {
	if p.requireTLS && r.TLS == nil {
		http.Error(w, "TLS required", http.StatusForbidden)
		return
	}

	if r.TLS != nil {
		sni := NormalizeHost(r.TLS.ServerName)
		normHost := NormalizeHost(r.Host)
		if sni == "" || normHost == "" || sni != normHost {
			http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
			return
		}
	}

	target, err := p.parser.Parse(r.Host)
	if err != nil {
		if errors.Is(err, ErrForbiddenPort) {
			http.Error(w, "forbidden port", http.StatusForbidden)
			return
		}
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	route, ok := p.store.Lookup(target.SandboxID)
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	if !isPortAllowed(route, target.Port) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	if !route.Public && r.URL.Path == AuthExchangePath {
		p.handleAuthExchange(w, r, route)
		return
	}

	method, err := authenticateRequest(r, route, p.now())
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	if !isAllowedUpgradeOrigin(r, method, target.NormalizedHost) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	pool := p.getOrCreatePool(route)
	if pool == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	select {
	case pool.sem <- struct{}{}:
		defer func() { <-pool.sem }()
	default:
		http.Error(w, "too many requests", http.StatusTooManyRequests)
		return
	}

	rp := &httputil.ReverseProxy{
		Transport: pool.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = fmt.Sprintf("127.0.0.1:%d", target.Port)
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
			stripIngressCredentials(pr.Out.Header)
		},
		ErrorHandler: p.handleProxyError,
	}
	rp.ServeHTTP(w, r)
}

func (p *Proxy) handleProxyError(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	status := http.StatusBadGateway
	msg := "bad gateway"
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		status = http.StatusGatewayTimeout
		msg = "gateway timeout"
	}
	p.stats.recordUpstreamError()
	p.logger.Warn("ingress.proxy_error",
		"host", r.Host,
		"method", r.Method,
		"path", r.URL.Path,
		"status", status,
		"error", err,
	)
	http.Error(w, msg, status)
}

func NewHTTPServer(addr string, handler http.Handler, tlsConfig *tls.Config) *http.Server {
	var clonedTLS *tls.Config
	if tlsConfig != nil {
		clonedTLS = tlsConfig.Clone()
		if clonedTLS.MinVersion == 0 {
			clonedTLS.MinVersion = tls.VersionTLS12
		}
	}
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		TLSConfig:         clonedTLS,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		IdleTimeout:       DefaultServerIdleTimeout,
		MaxHeaderBytes:    DefaultServerMaxHeaderBytes,
	}
}
