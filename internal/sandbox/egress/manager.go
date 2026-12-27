package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var defaultDenyPolicy = mustCompileDefaultPolicy()

func mustCompileDefaultPolicy() *CompiledPolicy {
	compiled, err := CompilePolicy(DefaultPolicy())
	if err != nil {
		panic(fmt.Sprintf("egress: compile default policy: %v", err))
	}
	return compiled
}

type AttachOptions struct {
	SandboxID     string
	PolicyID      PolicyID
	InlinePolicy  *Policy
	InlineSecrets []InlineSecret
}

type Attachment struct {
	PolicyID      PolicyID
	ProxyAddr     string
	ProxyURL      string
	TapDeviceName string
	HostIP        string
	GuestIP       string
	SubnetCIDR    string
	GuestMAC      string
	CACertPEM     []byte
	Env           map[string]string
}

type ManagerOptions struct {
	DB                *pgxpool.Pool
	MasterKey         []byte
	Isolator          NetIsolator
	Resolver          HostResolver
	AuditSink         AuditSink
	DialTimeout       time.Duration
	UpstreamTLSConfig *tls.Config
	Logger            *slog.Logger
}

type attachedSandbox struct {
	proxy         *sandboxProxy
	policyID      PolicyID
	inlineSecrets []runtimeSecret
}

type Manager struct {
	store             *pgStore
	isolator          NetIsolator
	resolver          HostResolver
	auditSink         AuditSink
	memAudit          *MemoryAuditSink
	dialTimeout       time.Duration
	upstreamTLSConfig *tls.Config
	logger            *slog.Logger
	stats             managerStats

	mu        sync.Mutex
	closed    bool
	attached  map[string]*attachedSandbox
	attaching map[string]struct{}
	inflight  sync.WaitGroup
}

func NewManager(ctx context.Context, opts ManagerOptions) (*Manager, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.Isolator == nil {
		return nil, fmt.Errorf("%w: isolator is required", ErrInvalidInput)
	}
	var store *pgStore
	if opts.DB != nil {
		var err error
		store, err = newPGStore(ctx, storeOptions{
			DB:        opts.DB,
			MasterKey: opts.MasterKey,
		})
		if err != nil {
			return nil, err
		}
	}

	var memAudit *MemoryAuditSink
	auditSink := opts.AuditSink
	if auditSink == nil {
		if store != nil {
			auditSink = store
		} else {
			memAudit = NewMemoryAuditSink()
			auditSink = memAudit
		}
	} else if ms, ok := auditSink.(*MemoryAuditSink); ok {
		memAudit = ms
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	var upstreamTLS *tls.Config
	if opts.UpstreamTLSConfig != nil {
		upstreamTLS = opts.UpstreamTLSConfig.Clone()
	}

	return &Manager{
		store:             store,
		isolator:          opts.Isolator,
		resolver:          opts.Resolver,
		auditSink:         auditSink,
		memAudit:          memAudit,
		dialTimeout:       opts.DialTimeout,
		upstreamTLSConfig: upstreamTLS,
		logger:            logger,
		attached:          make(map[string]*attachedSandbox),
		attaching:         make(map[string]struct{}),
	}, nil
}

func (m *Manager) Stats() Stats {
	return m.stats.snapshot()
}

func (m *Manager) Attach(ctx context.Context, opts AttachOptions) (Attachment, error) {
	if ctx == nil {
		return Attachment{}, ErrNilContext
	}
	if opts.SandboxID == "" {
		return Attachment{}, fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	if opts.PolicyID != "" && opts.InlinePolicy != nil {
		return Attachment{}, fmt.Errorf("%w: specify either PolicyID or InlinePolicy, not both", ErrInvalidInput)
	}

	pol, dbSecrets, inlineSecrets, err := m.resolveAttachPolicy(ctx, opts)
	if err != nil {
		return Attachment{}, err
	}
	secrets := slices.Concat(dbSecrets, inlineSecrets)
	compiled, err := CompilePolicy(pol)
	if err != nil {
		return Attachment{}, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Attachment{}, ErrClosed
	}
	if _, exists := m.attached[opts.SandboxID]; exists {
		m.mu.Unlock()
		return Attachment{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, opts.SandboxID)
	}
	if _, pending := m.attaching[opts.SandboxID]; pending {
		m.mu.Unlock()
		return Attachment{}, fmt.Errorf("%w: %s", ErrAlreadyAttached, opts.SandboxID)
	}
	m.attaching[opts.SandboxID] = struct{}{}
	m.inflight.Add(1)
	m.mu.Unlock()

	var (
		setupDone bool
		proxy     *sandboxProxy
		committed bool
	)
	defer func() {
		if !committed {
			if proxy != nil {
				_ = proxy.Close()
			}
			if setupDone {
				_ = m.isolator.Teardown(context.Background(), opts.SandboxID)
			}
			m.mu.Lock()
			delete(m.attaching, opts.SandboxID)
			m.mu.Unlock()
		}
		m.inflight.Done()
	}()

	alloc, err := m.isolator.Setup(ctx, opts.SandboxID)
	if err != nil {
		return Attachment{}, err
	}
	setupDone = true

	proxy, err = newSandboxProxy(proxyConfig{
		SandboxID:         opts.SandboxID,
		PolicyID:          pol.ID,
		Policy:            compiled,
		Secrets:           secrets,
		ListenAddr:        net.JoinHostPort(alloc.HostIP, "0"),
		Resolver:          m.resolver,
		DialTimeout:       m.dialTimeout,
		Audit:             m.auditSink,
		UpstreamTLSConfig: m.upstreamTLSConfig,
		Logger:            m.logger,
		Stats:             &m.stats,
	})
	if err != nil {
		return Attachment{}, err
	}

	proxyPort, err := proxy.port()
	if err != nil {
		return Attachment{}, err
	}
	if err := m.isolator.Activate(ctx, opts.SandboxID, proxyPort); err != nil {
		return Attachment{}, err
	}

	proxyURL := proxy.url()
	att := Attachment{
		PolicyID:      pol.ID,
		ProxyAddr:     proxy.addr(),
		ProxyURL:      proxyURL,
		TapDeviceName: alloc.DeviceName,
		HostIP:        alloc.HostIP,
		GuestIP:       alloc.GuestIP,
		SubnetCIDR:    alloc.SubnetCIDR,
		GuestMAC:      alloc.GuestMAC,
		CACertPEM:     proxy.caCertPEM(),
		Env: map[string]string{
			"HTTP_PROXY":  proxyURL,
			"HTTPS_PROXY": proxyURL,
			"http_proxy":  proxyURL,
			"https_proxy": proxyURL,
			"NO_PROXY":    "localhost,127.0.0.1",
			"no_proxy":    "localhost,127.0.0.1",
		},
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Attachment{}, ErrClosed
	}
	delete(m.attaching, opts.SandboxID)
	m.attached[opts.SandboxID] = &attachedSandbox{
		proxy:         proxy,
		policyID:      opts.PolicyID,
		inlineSecrets: inlineSecrets,
	}
	committed = true
	m.mu.Unlock()

	return att, nil
}

func (m *Manager) Detach(ctx context.Context, sandboxID string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if sandboxID == "" {
		return fmt.Errorf("%w: sandbox id must not be empty", ErrInvalidInput)
	}
	m.mu.Lock()
	entry, ok := m.attached[sandboxID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrNotAttached, sandboxID)
	}
	delete(m.attached, sandboxID)
	m.inflight.Add(1)
	m.mu.Unlock()
	defer m.inflight.Done()

	return errors.Join(entry.proxy.Close(), m.isolator.Teardown(ctx, sandboxID))
}

func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	entries := m.attached
	m.attached = nil
	m.mu.Unlock()

	var errs []error
	for id, entry := range entries {
		errs = append(errs, entry.proxy.Close(), m.isolator.Teardown(context.Background(), id))
	}
	m.inflight.Wait()
	errs = append(errs, m.isolator.Close())
	return errors.Join(errs...)
}

func (m *Manager) resolveAttachPolicy(ctx context.Context, opts AttachOptions) (Policy, []runtimeSecret, []runtimeSecret, error) {
	var pol Policy
	var dbSecrets []runtimeSecret

	switch {
	case opts.PolicyID != "":
		if m.store == nil {
			return Policy{}, nil, nil, fmt.Errorf("%w: persistent store not configured for PolicyID", ErrInvalidInput)
		}
		var err error
		pol, dbSecrets, err = m.store.resolvePolicyAndSecrets(ctx, opts.PolicyID)
		if err != nil {
			return Policy{}, nil, nil, err
		}
	case opts.InlinePolicy != nil:
		pol = *opts.InlinePolicy
	default:
		pol = DefaultPolicy()
	}

	var inlineSecrets []runtimeSecret
	for _, s := range opts.InlineSecrets {
		if s.Value == "" {
			return Policy{}, nil, nil, fmt.Errorf("%w: inline secret value must not be empty", ErrInvalidInput)
		}
		hosts, headers, err := validateSecretFields(s.Placeholder, s.AllowedHosts, s.HeaderNames)
		if err != nil {
			return Policy{}, nil, nil, err
		}
		id := s.ID
		if id == "" {
			id = SecretID("inline-" + s.Name)
		}
		inlineSecrets = append(inlineSecrets, runtimeSecret{
			ID:           id,
			Placeholder:  s.Placeholder,
			Value:        s.Value,
			AllowedHosts: hosts,
			HeaderNames:  headers,
		})
	}
	return pol, dbSecrets, inlineSecrets, nil
}

func (m *Manager) attachedMatching(pred func(*attachedSandbox) bool) []*attachedSandbox {
	m.mu.Lock()
	defer m.mu.Unlock()
	var list []*attachedSandbox
	for _, entry := range m.attached {
		if pred(entry) {
			list = append(list, entry)
		}
	}
	return list
}

func (m *Manager) refreshPolicySandboxes(ctx context.Context, policyID PolicyID, closeTunnels bool) {
	if m.store == nil {
		return
	}
	targets := m.attachedMatching(func(e *attachedSandbox) bool {
		return e.policyID == policyID
	})
	if len(targets) == 0 {
		return
	}
	pol, dbSecrets, err := m.store.resolvePolicyAndSecrets(ctx, policyID)
	if err != nil {
		m.logger.Warn("egress.policy_refresh_failed", "policy_id", string(policyID), "error", err)
		m.failClosedSandboxes(targets)
		return
	}
	compiled, err := CompilePolicy(pol)
	if err != nil {
		m.logger.Warn("egress.policy_compile_failed", "policy_id", string(policyID), "error", err)
		m.failClosedSandboxes(targets)
		return
	}
	for _, entry := range targets {
		entry.proxy.updateSnapshot(compiled, slices.Concat(dbSecrets, entry.inlineSecrets), closeTunnels)
	}
}

func (m *Manager) failClosedSandboxes(targets []*attachedSandbox) {
	for _, entry := range targets {
		entry.proxy.updateSnapshot(defaultDenyPolicy, nil, true)
	}
}

func (m *Manager) refreshSandboxesForSecret(ctx context.Context, secretID SecretID, affected []*attachedSandbox) {
	if m.store == nil {
		return
	}
	candidates := affected
	if candidates == nil {
		candidates = m.attachedMatching(func(e *attachedSandbox) bool {
			return e.policyID != ""
		})
	}
	if len(candidates) == 0 {
		return
	}

	byPolicy := make(map[PolicyID][]*attachedSandbox)
	for _, entry := range candidates {
		byPolicy[entry.policyID] = append(byPolicy[entry.policyID], entry)
	}

	for policyID, entries := range byPolicy {
		pol, dbSecrets, err := m.store.resolvePolicyAndSecrets(ctx, policyID)
		if err != nil {
			m.logger.Warn("egress.secret_refresh_failed", "policy_id", string(policyID), "secret_id", string(secretID), "error", err)
			m.failClosedSandboxes(entries)
			continue
		}
		compiled, err := CompilePolicy(pol)
		if err != nil {
			m.logger.Warn("egress.secret_policy_compile_failed", "policy_id", string(policyID), "secret_id", string(secretID), "error", err)
			m.failClosedSandboxes(entries)
			continue
		}
		hasInPolicy := slices.ContainsFunc(dbSecrets, func(s runtimeSecret) bool {
			return s.ID == secretID
		})
		for _, entry := range entries {
			if affected == nil && !hasInPolicy && !entry.proxy.hasSecretID(secretID) {
				continue
			}
			entry.proxy.updateSnapshot(compiled, slices.Concat(dbSecrets, entry.inlineSecrets), true)
		}
	}
}
