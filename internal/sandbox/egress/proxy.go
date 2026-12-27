package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxHeaderBytes       = 64 << 10
	defaultServerIdleTimeout    = 60 * time.Second
	defaultMaxConcurrentTunnels = 128
	defaultTLSHandshakeTimeout  = 10 * time.Second
	defaultConnectPeekTimeout   = 5 * time.Second
	defaultConnectPeekMaxBytes  = 16 << 10
	defaultTunnelIdleTimeout    = 5 * time.Minute
	defaultMaxTunnelLifetime    = 1 * time.Hour
	defaultAuditRecordTimeout   = 5 * time.Second
	proxyShutdownTimeout        = 3 * time.Second
)

type proxyConfig struct {
	SandboxID            string
	PolicyID             PolicyID
	Policy               *CompiledPolicy
	Secrets              []runtimeSecret
	ListenAddr           string
	Resolver             HostResolver
	DialTimeout          time.Duration
	Dialer               *SafeDialer
	Audit                AuditSink
	UpstreamTLSConfig    *tls.Config
	Logger               *slog.Logger
	Stats                *managerStats
	MaxConcurrentTunnels int
	ConnectPeekTimeout   time.Duration
}

type sandboxProxy struct {
	sandboxID         string
	policyID          PolicyID
	resolver          HostResolver
	dialTimeout       time.Duration
	ca                *ephemeralCA
	audit             AuditSink
	upstreamTLSConfig *tls.Config
	logger            *slog.Logger
	stats             *managerStats

	snapshot atomic.Pointer[runtimeSnapshot]

	tunnelSem          chan struct{}
	connectPeekTimeout time.Duration

	baseCtx     context.Context
	cancelBase  context.CancelFunc
	listener    net.Listener
	server      *http.Server
	closeMu     sync.Mutex
	closed      bool
	activeConns map[net.Conn]struct{}
	wg          sync.WaitGroup
}

func newSandboxProxy(cfg proxyConfig) (*sandboxProxy, error) {
	if cfg.Policy == nil {
		return nil, fmt.Errorf("%w: compiled policy is required", ErrInvalidInput)
	}
	dialer := cfg.Dialer
	if dialer == nil {
		dialer = NewSafeDialer(cfg.Policy, cfg.Resolver, cfg.DialTimeout)
	}
	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}

	var ca *ephemeralCA
	if len(cfg.Secrets) > 0 {
		var err error
		ca, err = newEphemeralCA()
		if err != nil {
			return nil, err
		}
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("egress: listen proxy on %s: %w", listenAddr, err)
	}

	maxTunnels := cfg.MaxConcurrentTunnels
	if maxTunnels <= 0 {
		maxTunnels = defaultMaxConcurrentTunnels
	}
	peekTimeout := cfg.ConnectPeekTimeout
	if peekTimeout <= 0 {
		peekTimeout = defaultConnectPeekTimeout
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	baseCtx, cancelBase := context.WithCancel(context.Background())

	p := &sandboxProxy{
		sandboxID:          cfg.SandboxID,
		policyID:           cfg.PolicyID,
		resolver:           cfg.Resolver,
		dialTimeout:        cfg.DialTimeout,
		ca:                 ca,
		audit:              cfg.Audit,
		upstreamTLSConfig:  cfg.UpstreamTLSConfig,
		logger:             logger,
		stats:              cfg.Stats,
		tunnelSem:          make(chan struct{}, maxTunnels),
		connectPeekTimeout: peekTimeout,
		baseCtx:            baseCtx,
		cancelBase:         cancelBase,
		listener:           ln,
		activeConns:        make(map[net.Conn]struct{}),
	}
	p.snapshot.Store(buildRuntimeSnapshot(cfg.Policy, dialer, cfg.Secrets))
	p.server = &http.Server{
		Handler:           p,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		MaxHeaderBytes:    defaultMaxHeaderBytes,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       defaultServerIdleTimeout,
	}

	p.wg.Go(func() {
		if err := p.server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			p.logger.Warn("egress.proxy_serve_failed", "sandbox_id", p.sandboxID, "error", err)
		}
	})

	return p, nil
}

func (p *sandboxProxy) currentSnapshot() *runtimeSnapshot {
	return p.snapshot.Load()
}

func (p *sandboxProxy) hasSecretID(id SecretID) bool {
	return p.currentSnapshot().hasSecretID(id)
}

func (p *sandboxProxy) updateSnapshot(policy *CompiledPolicy, secrets []runtimeSecret, closeTunnels bool) {
	dialer := NewSafeDialer(policy, p.resolver, p.dialTimeout)
	p.snapshot.Store(buildRuntimeSnapshot(policy, dialer, secrets))
	if closeTunnels {
		p.closeActiveTunnels()
	}
}

func (p *sandboxProxy) closeActiveTunnels() {
	p.closeMu.Lock()
	conns := make([]net.Conn, 0, len(p.activeConns))
	for c := range p.activeConns {
		conns = append(conns, c)
	}
	p.closeMu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *sandboxProxy) acquireTunnelSlot() bool {
	select {
	case p.tunnelSem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (p *sandboxProxy) releaseTunnelSlot() {
	<-p.tunnelSem
}

func (p *sandboxProxy) beginTunnel(c net.Conn) bool {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return false
	}
	p.activeConns[c] = struct{}{}
	p.wg.Add(1)
	return true
}

func (p *sandboxProxy) trackConn(c net.Conn) bool {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	if p.closed {
		return false
	}
	p.activeConns[c] = struct{}{}
	return true
}

func (p *sandboxProxy) untrackConn(c net.Conn) {
	if c == nil {
		return
	}
	p.closeMu.Lock()
	delete(p.activeConns, c)
	p.closeMu.Unlock()
}

func (p *sandboxProxy) endTunnel(c net.Conn) {
	p.untrackConn(c)
	p.wg.Done()
}

func (p *sandboxProxy) addr() string {
	return p.listener.Addr().String()
}

func (p *sandboxProxy) port() (uint16, error) {
	tcpAddr, ok := p.listener.Addr().(*net.TCPAddr)
	if !ok || tcpAddr.Port <= 0 || tcpAddr.Port > 65535 {
		return 0, fmt.Errorf("egress: invalid listener address %s", p.listener.Addr().String())
	}
	return uint16(tcpAddr.Port), nil
}

func (p *sandboxProxy) url() string {
	return "http://" + p.addr()
}

func (p *sandboxProxy) caCertPEM() []byte {
	if p.ca == nil {
		return nil
	}
	return p.ca.certPEM()
}

func (p *sandboxProxy) Close() error {
	p.closeMu.Lock()
	if p.closed {
		p.closeMu.Unlock()
		return nil
	}
	p.closed = true
	conns := make([]net.Conn, 0, len(p.activeConns))
	for c := range p.activeConns {
		conns = append(conns, c)
	}
	clear(p.activeConns)
	p.closeMu.Unlock()

	p.cancelBase()
	for _, c := range conns {
		_ = c.Close()
	}

	ctx, cancel := context.WithTimeout(context.Background(), proxyShutdownTimeout)
	defer cancel()
	err := p.server.Shutdown(ctx)
	if err != nil {
		_ = p.server.Close()
	}
	p.wg.Wait()
	return err
}

func (p *sandboxProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r)
		return
	}
	p.handleHTTP(w, r)
}

func (p *sandboxProxy) newAuditEvent(start time.Time, protocol, method, host string, port int) AuditEvent {
	return AuditEvent{
		SandboxID:  p.sandboxID,
		PolicyID:   p.policyID,
		Protocol:   protocol,
		Method:     method,
		Host:       NormalizeHost(host),
		Port:       port,
		DurationMs: time.Since(start).Milliseconds(),
		CreatedAt:  start.UTC(),
	}
}

func (p *sandboxProxy) dialPolicyHost(
	ctx context.Context,
	snap *runtimeSnapshot,
	protocol, host string,
	port int,
) (conn net.Conn, resolvedIP netip.Addr, reason string, status int, decision Action, err error) {
	conn, resolvedIP, reason, err = snap.dialer.DialProtocolHostPort(ctx, protocol, "tcp", host, port)
	if err == nil {
		return conn, resolvedIP, reason, http.StatusOK, ActionAllow, nil
	}
	if isPolicyDenyError(err) {
		return nil, resolvedIP, reason, http.StatusForbidden, ActionDeny, err
	}
	return nil, resolvedIP, reason, http.StatusBadGateway, ActionAllow, err
}

func (p *sandboxProxy) recordAudit(ctx context.Context, snap *runtimeSnapshot, ev AuditEvent) {
	p.stats.recordRequest(ev.Decision, ev.BytesSent, ev.BytesReceived)
	if p.audit == nil {
		return
	}
	var secretVals []string
	if snap != nil {
		secretVals = snap.secretValues
	}
	redacted := RedactAuditEvent(ev, secretVals)
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultAuditRecordTimeout)
	defer cancel()
	start := time.Now()
	err := p.audit.Record(auditCtx, redacted)
	p.stats.recordAudit(time.Since(start), err)
	if err != nil && p.logger != nil {
		p.logger.Warn("egress.audit_record_failed", "sandbox_id", p.sandboxID, "error", err)
	}
}
