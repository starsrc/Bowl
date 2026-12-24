package ingress

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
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

type ServerOptions struct {
	SandboxDomain string

	Store RouteStore

	Dialer GuestDialer

	EnvdDialer func(ctx context.Context, sandboxID string) (net.Conn, error)

	AllowInsecureHTTP bool

	ResponseHeaderTimeout  time.Duration
	IdleConnTimeout        time.Duration
	MaxResponseHeaderBytes int64

	Now    func() time.Time
	Logger *slog.Logger
}

type Proxy struct {
	parser                 *SubdomainParser
	store                  RouteStore
	dialer                 GuestDialer
	envdDialer             func(ctx context.Context, sandboxID string) (net.Conn, error)
	requireTLS             bool
	responseHeaderTimeout  time.Duration
	idleConnTimeout        time.Duration
	maxResponseHeaderBytes int64
	nowFn                  func() time.Time
	logger                 *slog.Logger
	stats                  proxyStats

	replays *replayCache

	mu    sync.Mutex
	pools map[string]*sandboxPool
}

var _ StatsProvider = (*Proxy)(nil)

type sandboxPool struct {
	sandboxID      string
	maxConns       int
	maxBytesPerSec int64
	sem            chan struct{}
	readBucket     *tokenBucket
	writeBucket    *tokenBucket
	transport      *http.Transport
	envdTransport  *http.Transport
}

func NewProxy(opts ServerOptions) (*Proxy, error) {
	if opts.Dialer == nil {
		return nil, fmt.Errorf("%w: dialer is required", ErrInvalidInput)
	}
	var parser *SubdomainParser
	if strings.TrimSpace(opts.SandboxDomain) != "" || opts.EnvdDialer == nil {
		var err error
		parser, err = NewSubdomainParser(opts.SandboxDomain)
		if err != nil {
			return nil, err
		}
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
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	p := &Proxy{
		parser:                 parser,
		store:                  store,
		dialer:                 opts.Dialer,
		envdDialer:             opts.EnvdDialer,
		requireTLS:             !opts.AllowInsecureHTTP,
		responseHeaderTimeout:  respHeaderTimeout,
		idleConnTimeout:        idleConnTimeout,
		maxResponseHeaderBytes: maxRespHeaderBytes,
		nowFn:                  nowFn,
		logger:                 logger,
		replays:                newReplayCache(),
		pools:                  make(map[string]*sandboxPool),
	}

	if hooker, ok := store.(unregisterHooker); ok {
		hooker.addEvictHook(p.evictPool)
	}

	return p, nil
}

func (p *Proxy) Store() RouteStore {
	return p.store
}

func (p *Proxy) Stats() Stats {
	return p.stats.snapshot()
}

func (p *Proxy) UnregisterSandbox(sandboxID string) {
	p.store.Unregister(sandboxID)
	p.evictPool(sandboxID)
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

func (p *Proxy) evictPool(sandboxID string) {
	p.mu.Lock()
	pool, ok := p.pools[sandboxID]
	if ok {
		delete(p.pools, sandboxID)
	}
	p.mu.Unlock()

	if ok && pool != nil {
		pool.closeIdle()
	}
}

func (sp *sandboxPool) closeIdle() {
	if sp.transport != nil {
		sp.transport.CloseIdleConnections()
	}
	if sp.envdTransport != nil {
		sp.envdTransport.CloseIdleConnections()
	}
}

func (p *Proxy) getOrCreatePool(route Route) *sandboxPool {
	maxConns := route.MaxConns
	if maxConns <= 0 {
		maxConns = DefaultMaxConns
	}

	p.mu.Lock()
	if existing, ok := p.pools[route.SandboxID]; ok {
		if existing.maxConns == maxConns && existing.maxBytesPerSec == route.MaxBytesPerSec {
			p.mu.Unlock()
			return existing
		}
		delete(p.pools, route.SandboxID)
		p.mu.Unlock()
		existing.closeIdle()
		p.mu.Lock()

		if raced, ok := p.pools[route.SandboxID]; ok && raced.maxConns == maxConns && raced.maxBytesPerSec == route.MaxBytesPerSec {
			p.mu.Unlock()
			return raced
		}
	}

	if _, ok := p.store.Lookup(route.SandboxID); !ok {
		p.mu.Unlock()
		return nil
	}

	var readBucket, writeBucket *tokenBucket
	if route.MaxBytesPerSec > 0 {
		readBucket = newTokenBucket(route.MaxBytesPerSec)
		writeBucket = newTokenBucket(route.MaxBytesPerSec)
	}

	sandboxID := route.SandboxID
	tr := &http.Transport{
		ForceAttemptHTTP2:      false,
		MaxResponseHeaderBytes: p.maxResponseHeaderBytes,
		ResponseHeaderTimeout:  p.responseHeaderTimeout,
		IdleConnTimeout:        p.idleConnTimeout,
		MaxConnsPerHost:        maxConns,
		MaxIdleConnsPerHost:    maxConns,
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			_, portStr, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, fmt.Errorf("invalid dial address: %w", err)
			}
			portNum, err := strconv.ParseUint(portStr, 10, 16)
			if err != nil || portNum == 0 || isReservedPort(uint16(portNum)) {
				return nil, ErrForbiddenPort
			}
			conn, err := p.dialer.DialIngress(ctx, sandboxID, uint16(portNum))
			if err != nil {
				return nil, err
			}
			if readBucket != nil && writeBucket != nil {
				return newRateLimitedConn(conn, readBucket, writeBucket), nil
			}
			return conn, nil
		},
	}

	var envdTr *http.Transport
	if p.envdDialer != nil {
		envdDialer := p.envdDialer
		envdTr = &http.Transport{
			ForceAttemptHTTP2:      false,
			MaxResponseHeaderBytes: p.maxResponseHeaderBytes,
			ResponseHeaderTimeout:  0,
			IdleConnTimeout:        p.idleConnTimeout,
			MaxConnsPerHost:        maxConns,
			MaxIdleConnsPerHost:    maxConns,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return envdDialer(ctx, sandboxID)
			},
		}
	}

	pool := &sandboxPool{
		sandboxID:      sandboxID,
		maxConns:       maxConns,
		maxBytesPerSec: route.MaxBytesPerSec,
		sem:            make(chan struct{}, maxConns),
		readBucket:     readBucket,
		writeBucket:    writeBucket,
		transport:      tr,
		envdTransport:  envdTr,
	}
	p.pools[sandboxID] = pool
	p.mu.Unlock()
	return pool
}

type metricsResponseWriter struct {
	w           http.ResponseWriter
	status      int
	wroteHeader bool
	bytes       int64
}

func (mw *metricsResponseWriter) Header() http.Header {
	return mw.w.Header()
}

func (mw *metricsResponseWriter) WriteHeader(code int) {
	if !mw.wroteHeader && (code < 100 || code >= 200 || code == http.StatusSwitchingProtocols) {
		mw.status = code
		mw.wroteHeader = true
	}
	mw.w.WriteHeader(code)
}

func (mw *metricsResponseWriter) Write(p []byte) (int, error) {
	if !mw.wroteHeader {
		mw.status = http.StatusOK
		mw.wroteHeader = true
	}
	n, err := mw.w.Write(p)
	mw.bytes += int64(n)
	return n, err
}

func (mw *metricsResponseWriter) Flush() {
	if f, ok := mw.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (mw *metricsResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := mw.w.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return h.Hijack()
}

func (mw *metricsResponseWriter) Unwrap() http.ResponseWriter {
	return mw.w
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	mw := &metricsResponseWriter{w: w}
	defer func() {
		if mw.bytes > 0 {
			p.stats.bytesOut.Add(mw.bytes)
		}
		status := mw.status
		switch {
		case status >= 200 && status < 300:
			p.stats.requests2xx.Add(1)
		case status >= 300 && status < 400:
			p.stats.requests3xx.Add(1)
		case status >= 400 && status < 500:
			p.stats.requests4xx.Add(1)
		case status >= 500:
			p.stats.requests5xx.Add(1)
		}
	}()
	p.serveHTTP(mw, r)
}

func (p *Proxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if p.requireTLS && r.TLS == nil {
		http.Error(w, "TLS required", http.StatusForbidden)
		return
	}

	normHost := NormalizeHost(r.Host)
	if r.TLS != nil {
		sni := NormalizeHost(r.TLS.ServerName)
		if sni == "" || normHost == "" || sni != normHost {
			http.Error(w, "misdirected request", http.StatusMisdirectedRequest)
			return
		}
	}

	var (
		target ParsedTarget
		err    error = ErrInvalidHost
	)
	if p.parser != nil {
		target, err = p.parser.Parse(r.Host)
	}
	if err != nil {
		if errors.Is(err, ErrForbiddenPort) {
			http.Error(w, "forbidden port", http.StatusForbidden)
			return
		}
		target, err = ParseHeaderTarget(r.Header, normHost)
		if err != nil {
			if errors.Is(err, ErrForbiddenPort) {
				http.Error(w, "forbidden port", http.StatusForbidden)
				return
			}
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
	}

	e2bReq := isE2BRequest(r, target)

	route, ok := p.store.Lookup(target.SandboxID)
	if !ok {
		if e2bReq {
			writeE2BError(w, http.StatusBadGateway, fmt.Sprintf("The sandbox %s was not found", target.SandboxID))
			return
		}
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	if isEnvdIntercept(route, target, p.envdDialer != nil) {
		if !authenticateEnvdRequest(r, route, p.nowFn()) {
			writeE2BError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		p.serveEnvd(w, r, route)
		return
	}

	if !isPortAllowed(route, target.Port) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	if route.E2B {
		if !authenticateE2BTrafficRequest(r, route) {
			writeE2BError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
	} else {
		if !route.Public && r.URL.Path == AuthExchangePath {
			p.handleAuthExchange(w, r, route)
			return
		}

		method, err := authenticateRequest(r, route, p.nowFn())
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		if method == authCookie && isWebSocketOrUpgrade(r) {
			expectedOrigin := expectedHTTPSOrigin(r.Host, target.NormalizedHost)
			if r.Header.Get("Origin") != expectedOrigin {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
		}
	}

	pool := p.getOrCreatePool(route)
	if pool == nil {
		if route.E2B || e2bReq {
			writeE2BError(w, http.StatusBadGateway, fmt.Sprintf("The sandbox %s was not found", target.SandboxID))
			return
		}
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

	targetPort := target.Port
	e2bMode := route.E2B
	rp := &httputil.ReverseProxy{
		Transport: pool.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = fmt.Sprintf("127.0.0.1:%d", targetPort)
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
			stripIngressCredentials(pr.Out.Header)
			if e2bMode {
				pr.Out.Header.Del(HeaderE2BTrafficAccessToken)
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			p.handleProxyError(w, r, err, e2bMode, targetPort)
		},
	}
	rp.ServeHTTP(w, r)
}

func isE2BRequest(r *http.Request, target ParsedTarget) bool {
	if target.Port == EnvdExternalPort || target.FromHeaders {
		return true
	}
	return strings.TrimSpace(r.Header.Get(HeaderE2BSandboxID)) != ""
}

func isEnvdIntercept(route Route, target ParsedTarget, hasEnvdDialer bool) bool {
	if target.Port != EnvdExternalPort {
		return false
	}
	if route.E2B || route.EnvdAccessToken != "" {
		return true
	}
	return route.Public && hasEnvdDialer && isPortAllowed(route, target.Port)
}

func (p *Proxy) serveEnvd(w http.ResponseWriter, r *http.Request, route Route) {
	pool := p.getOrCreatePool(route)
	if pool == nil {
		writeE2BError(w, http.StatusBadGateway, fmt.Sprintf("The sandbox %s was not found", route.SandboxID))
		return
	}
	if pool.envdTransport == nil {
		writeE2BError(w, http.StatusBadGateway, fmt.Sprintf("The port %d is not open", EnvdExternalPort))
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
		Transport:     pool.envdTransport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = fmt.Sprintf("127.0.0.1:%d", EnvdExternalPort)
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
			stripIngressCredentials(pr.Out.Header)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			p.handleProxyError(w, r, err, true, EnvdExternalPort)
		},
	}
	rp.ServeHTTP(w, r)
}

func (p *Proxy) handleAuthExchange(w http.ResponseWriter, r *http.Request, route Route) {
	var token, next string
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query()
		token = strings.TrimSpace(q.Get("token"))
		next = q.Get("next")
	case http.MethodPost:
		r.Body = http.MaxBytesReader(w, r.Body, maxAuthFormBytes)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		token = strings.TrimSpace(r.PostFormValue("token"))
		if token == "" {
			token = strings.TrimSpace(r.URL.Query().Get("token"))
		}
		if token == "" {
			token = strings.TrimSpace(r.Header.Get(HeaderIngressToken))
		}
		next = r.PostFormValue("next")
		if next == "" {
			next = r.URL.Query().Get("next")
		}
	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	now := p.nowFn()
	exp, err := VerifyToken(route.AuthSecret, route.SandboxID, token, now)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !p.replays.consume(token, exp, now) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	maxAge := int(exp.Sub(now).Seconds())
	if maxAge < 1 {
		maxAge = 1
	}

	http.SetCookie(w, &http.Cookie{
		Name:     CookieIngressAuth,
		Value:    token,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteLaxMode,
	})
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	http.Redirect(w, r, sanitizeNextPath(next), http.StatusSeeOther)
}

type e2bErrorResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func writeE2BError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e2bErrorResponse{
		Code:    status,
		Message: msg,
	})
}

func (p *Proxy) handleProxyError(w http.ResponseWriter, r *http.Request, err error, e2bMode bool, targetPort uint16) {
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
	p.stats.upstreamErrors.Add(1)
	if _, wrapped := w.(*metricsResponseWriter); !wrapped {
		p.stats.requests5xx.Add(1)
	}
	if p.logger != nil {
		p.logger.Warn("ingress.proxy_error",
			"host", r.Host,
			"method", r.Method,
			"path", r.URL.Path,
			"status", status,
			"error", err,
		)
	}
	if e2bMode {
		if status == http.StatusBadGateway {
			writeE2BError(w, http.StatusBadGateway, fmt.Sprintf("The port %d is not open", targetPort))
			return
		}
		writeE2BError(w, status, msg)
		return
	}
	http.Error(w, msg, status)
}

func NewHTTPServer(addr string, handler http.Handler, tlsCfg *tls.Config) *http.Server {
	var clonedTLS *tls.Config
	if tlsCfg != nil {
		clonedTLS = tlsCfg.Clone()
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

type tokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newTokenBucket(bytesPerSec int64) *tokenBucket {
	rate := float64(bytesPerSec)
	burst := rate
	if burst > 64<<10 {
		burst = 64 << 10
	}
	if burst < 1 {
		burst = 1
	}
	return &tokenBucket{
		rate:   rate,
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (tb *tokenBucket) maxChunk() int {
	n := int(tb.burst)
	if n < 1 {
		return 1
	}
	return n
}

func (tb *tokenBucket) take(n int) time.Duration {
	if n <= 0 {
		return 0
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	if elapsed := now.Sub(tb.last).Seconds(); elapsed > 0 {
		tb.tokens += elapsed * tb.rate
		if tb.tokens > tb.burst {
			tb.tokens = tb.burst
		}
		tb.last = now
	}
	tb.tokens -= float64(n)
	if tb.tokens >= 0 {
		return 0
	}
	waitSec := (-tb.tokens) / tb.rate
	return time.Duration(waitSec * float64(time.Second))
}

type rateLimitedConn struct {
	net.Conn
	readBucket  *tokenBucket
	writeBucket *tokenBucket
	closeOnce   sync.Once
	closed      chan struct{}
}

func newRateLimitedConn(conn net.Conn, readBucket, writeBucket *tokenBucket) *rateLimitedConn {
	return &rateLimitedConn{
		Conn:        conn,
		readBucket:  readBucket,
		writeBucket: writeBucket,
		closed:      make(chan struct{}),
	}
}

func (c *rateLimitedConn) wait(d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-c.closed:
		return net.ErrClosed
	}
}

func (c *rateLimitedConn) Read(p []byte) (int, error) {
	limit := c.readBucket.maxChunk()
	if len(p) > limit {
		p = p[:limit]
	}
	n, err := c.Conn.Read(p)
	if n > 0 {
		if werr := c.wait(c.readBucket.take(n)); werr != nil {
			return n, werr
		}
	}
	return n, err
}

func (c *rateLimitedConn) Write(p []byte) (int, error) {
	maxChunk := c.writeBucket.maxChunk()
	total := 0
	for len(p) > 0 {
		chunk := p
		if len(chunk) > maxChunk {
			chunk = p[:maxChunk]
		}
		if err := c.wait(c.writeBucket.take(len(chunk))); err != nil {
			return total, err
		}
		n, err := c.Conn.Write(chunk)
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

func (c *rateLimitedConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	return c.Conn.Close()
}
