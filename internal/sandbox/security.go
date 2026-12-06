package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/computestore"
)

type HITLAction string

const (
	HITLActionDeny HITLAction = computestore.HITLActionDeny
	HITLActionWait HITLAction = computestore.HITLActionWait

	DefaultHITLTimeout = 30 * time.Second
)

type HITLRule struct {
	DomainPatterns []string
	Action         HITLAction
	Timeout        time.Duration
}

type PutSecretRequest struct {
	Name         string
	RealValue    string
	AllowedHosts []string
	Format       string
	IsCanary     bool
}

type SecretInfo struct {
	Name         string
	Placeholder  string
	AllowedHosts []string
	Format       string
	IsCanary     bool
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type BoundSecret struct {
	Name         string
	Placeholder  string
	RealValue    []byte
	AllowedHosts []string
	IsCanary     bool
}

func (s *BoundSecret) Zeroize() {
	if s == nil {
		return
	}
	clear(s.RealValue)
	s.RealValue = nil
}

type SecretVault interface {
	PutSecret(ctx context.Context, req PutSecretRequest) (SecretInfo, error)
	ListSecrets(ctx context.Context) ([]SecretInfo, error)
	DeleteSecret(ctx context.Context, name string) error
	ResolveSecrets(ctx context.Context, names []string) ([]BoundSecret, error)
}

type SecurityConfig struct {
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	Secrets            []BoundSecret
	HITLRules          []HITLRule
	MITMEnabled        bool
}

type SecurityController interface {
	ConfigureSandboxSecurity(ctx context.Context, cfg SecurityConfig) error
}

type CanaryLeakEvent struct {
	SandboxInstanceUID uuid.UUID
	Generation         uint64
	SecretName         string
	TargetHost         string
	Timestamp          time.Time
}

type CanaryIncident struct {
	IncidentID         string
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	SecretName         string
	TargetHost         string
	ForensicSnapshotID string
	DetectedAt         time.Time
}

func hitlRulesFromRecords(recs []computestore.HITLRuleRecord) []HITLRule {
	if len(recs) == 0 {
		return nil
	}
	out := make([]HITLRule, len(recs))
	for i := range recs {
		out[i] = HITLRule{
			DomainPatterns: append([]string(nil), recs[i].DomainPatterns...),
			Action:         HITLAction(recs[i].Action),
			Timeout:        time.Duration(recs[i].TimeoutMillis) * time.Millisecond,
		}
	}
	return out
}

func hitlRulesToRecords(rules []HITLRule) []computestore.HITLRuleRecord {
	if len(rules) == 0 {
		return nil
	}
	out := make([]computestore.HITLRuleRecord, len(rules))
	for i := range rules {
		out[i] = computestore.HITLRuleRecord{
			DomainPatterns: append([]string(nil), rules[i].DomainPatterns...),
			Action:         string(rules[i].Action),
			TimeoutMillis:  rules[i].Timeout.Milliseconds(),
		}
	}
	return out
}

func cloneHITLRules(rules []HITLRule) []HITLRule {
	if len(rules) == 0 {
		return nil
	}
	out := make([]HITLRule, len(rules))
	for i := range rules {
		out[i] = HITLRule{
			DomainPatterns: append([]string(nil), rules[i].DomainPatterns...),
			Action:         rules[i].Action,
			Timeout:        rules[i].Timeout,
		}
	}
	return out
}

func cloneBoundSecrets(in []BoundSecret) []BoundSecret {
	if len(in) == 0 {
		return nil
	}
	out := make([]BoundSecret, len(in))
	for i := range in {
		out[i] = BoundSecret{
			Name:         in[i].Name,
			Placeholder:  in[i].Placeholder,
			RealValue:    append([]byte(nil), in[i].RealValue...),
			AllowedHosts: append([]string(nil), in[i].AllowedHosts...),
			IsCanary:     in[i].IsCanary,
		}
	}
	return out
}

func zeroizeBoundSecrets(in []BoundSecret) {
	for i := range in {
		in[i].Zeroize()
	}
}

func normalizeSecretNames(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		name := strings.TrimSpace(raw)
		if name == "" || strings.ContainsAny(name, "=\x00") {
			return nil, fmt.Errorf("%w: invalid secret name %q", ErrInvalidRequest, raw)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out, nil
}

func normalizeHITLRules(in []HITLRule) ([]HITLRule, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]HITLRule, 0, len(in))
	for i := range in {
		action := HITLAction(strings.ToLower(strings.TrimSpace(string(in[i].Action))))
		switch action {
		case "", HITLActionDeny, HITLActionWait:
		default:
			return nil, fmt.Errorf("%w: invalid hitl action %q", ErrInvalidRequest, in[i].Action)
		}
		if in[i].Timeout < 0 {
			return nil, fmt.Errorf("%w: hitl timeout must be non-negative", ErrInvalidRequest)
		}
		patterns := make([]string, 0, len(in[i].DomainPatterns))
		for _, p := range in[i].DomainPatterns {
			trimmed := strings.ToLower(strings.TrimSpace(p))
			if trimmed != "" {
				patterns = append(patterns, trimmed)
			}
		}
		out = append(out, HITLRule{
			DomainPatterns: patterns,
			Action:         action,
			Timeout:        in[i].Timeout,
		})
	}
	return out, nil
}

func (m *Manager) resolveGhostSecrets(ctx context.Context, names []string) ([]BoundSecret, []string, error) {
	if len(names) == 0 {
		return nil, nil, nil
	}
	if m.opts.SecretVault == nil {
		return nil, nil, ErrSecretVaultUnavailable
	}
	bound, err := m.opts.SecretVault.ResolveSecrets(ctx, names)
	if err != nil {
		return nil, nil, err
	}
	byName := make(map[string]BoundSecret, len(bound))
	for i := range bound {
		byName[bound[i].Name] = bound[i]
	}
	ordered := make([]BoundSecret, 0, len(names))
	secretEnv := make([]string, 0, len(names))
	for _, name := range names {
		sec, ok := byName[name]
		if !ok {
			zeroizeBoundSecrets(bound)
			return nil, nil, fmt.Errorf("%w: %s", ErrSecretNotFound, name)
		}
		placeholder := strings.TrimSpace(sec.Placeholder)
		if placeholder == "" {
			zeroizeBoundSecrets(bound)
			return nil, nil, fmt.Errorf("%w: secret %s has empty placeholder", ErrInvalidRequest, name)
		}
		sec.Placeholder = placeholder
		ordered = append(ordered, sec)
		secretEnv = append(secretEnv, name+"="+placeholder)
	}
	return ordered, secretEnv, nil
}

func mergeSandboxEnv(secretEnv, reqEnv []string) []string {
	if len(secretEnv) == 0 {
		return reqEnv
	}
	secretKeys := make(map[string]struct{}, len(secretEnv))
	for _, entry := range secretEnv {
		if k, _, ok := strings.Cut(entry, "="); ok {
			secretKeys[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(reqEnv)+len(secretEnv))
	for _, entry := range reqEnv {
		if k, _, ok := strings.Cut(entry, "="); ok {
			if _, reserved := secretKeys[k]; reserved {
				continue
			}
		}
		out = append(out, entry)
	}
	out = append(out, secretEnv...)
	return out
}

func canaryIncidentFromRecord(rec computestore.CanaryIncidentRecord) CanaryIncident {
	return CanaryIncident{
		IncidentID:         rec.IncidentID,
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		SecretName:         rec.SecretName,
		TargetHost:         rec.TargetHost,
		ForensicSnapshotID: rec.ForensicSnapshotID,
		DetectedAt:         rec.DetectedAt,
	}
}

func (m *Manager) PutSecret(ctx context.Context, req PutSecretRequest) (SecretInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.opts.SecretVault == nil {
		return SecretInfo{}, ErrSecretVaultUnavailable
	}
	return m.opts.SecretVault.PutSecret(ctx, req)
}

func (m *Manager) ListSecrets(ctx context.Context) ([]SecretInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.opts.SecretVault == nil {
		return nil, ErrSecretVaultUnavailable
	}
	return m.opts.SecretVault.ListSecrets(ctx)
}

func (m *Manager) DeleteSecret(ctx context.Context, name string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.opts.SecretVault == nil {
		return ErrSecretVaultUnavailable
	}
	return m.opts.SecretVault.DeleteSecret(ctx, name)
}

func (m *Manager) HandleCanaryLeak(ctx context.Context, evt CanaryLeakEvent) (CanaryIncident, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CanaryIncident{}, err
	}
	if evt.SandboxInstanceUID == uuid.Nil {
		return CanaryIncident{}, fmt.Errorf("%w: sandbox_instance_uid must not be nil", ErrInvalidRequest)
	}
	secretName := strings.TrimSpace(evt.SecretName)
	if secretName == "" {
		return CanaryIncident{}, fmt.Errorf("%w: secret_name must not be empty", ErrInvalidRequest)
	}

	rec, err := m.opts.ComputeStore.Get(ctx, evt.SandboxInstanceUID)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return CanaryIncident{}, ErrNotFound
		}
		return CanaryIncident{}, err
	}

	detectedAt := evt.Timestamp.UTC()
	if evt.Timestamp.IsZero() {
		detectedAt = m.now().UTC()
	}

	saved, err := m.opts.ComputeStore.PutCanaryIncident(ctx, computestore.CanaryIncidentRecord{
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: evt.SandboxInstanceUID,
		SecretName:         secretName,
		TargetHost:         strings.TrimSpace(evt.TargetHost),
		DetectedAt:         detectedAt,
	})
	if err != nil {
		return CanaryIncident{}, err
	}

	m.scheduleForensicCheckpoint(rec.SandboxID, evt.SandboxInstanceUID, secretName, saved.IncidentID)
	return canaryIncidentFromRecord(saved), nil
}

func (m *Manager) scheduleForensicCheckpoint(sandboxID string, instanceUID uuid.UUID, secretName, incidentID string) {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return
	}

	m.forensicMu.Lock()
	if ids, inFlight := m.forensicInFlight[instanceUID]; inFlight {
		m.forensicInFlight[instanceUID] = append(ids, incidentID)
		m.forensicMu.Unlock()
		return
	}
	m.forensicInFlight[instanceUID] = []string{incidentID}
	m.forensicWg.Add(1)
	m.forensicMu.Unlock()

	go m.runForensicCheckpoint(sandboxID, instanceUID, secretName)
}

func (m *Manager) runForensicCheckpoint(sandboxID string, instanceUID uuid.UUID, secretName string) {
	defer m.forensicWg.Done()

	timeout := max(m.opts.GuestReadyTimeout*2, 30*time.Second)
	ckptCtx, cancel := context.WithTimeout(context.Background(), timeout)
	doneMonitor := make(chan struct{})
	go func() {
		select {
		case <-m.closedCh:
			cancel()
		case <-doneMonitor:
		}
	}()
	defer func() {
		close(doneMonitor)
		cancel()
	}()

	var (
		snap    SnapshotInfo
		ckptErr error
	)
	m.mu.Lock()
	inst := m.active[sandboxID]
	matches := inst != nil && inst.instanceUID == instanceUID && !m.closed
	m.mu.Unlock()

	if matches {
		snap, ckptErr = m.CheckpointSandbox(ckptCtx, CheckpointRequest{
			SandboxID: sandboxID,
			Kind:      computestore.SnapshotKindCheckpoint,
			Message:   "canary_leak:" + secretName,
		})
		if ckptErr != nil {
			m.logger.Warn("forensic canary checkpoint failed",
				"sandbox_id", sandboxID,
				"instance_uid", instanceUID.String(),
				"secret_name", secretName,
				"error", ckptErr,
			)
		}
	}

	m.forensicMu.Lock()
	incidentIDs := m.forensicInFlight[instanceUID]
	delete(m.forensicInFlight, instanceUID)
	m.forensicMu.Unlock()

	if !matches || ckptErr != nil || snap.SnapshotID == "" {
		return
	}

	if upErr := m.opts.ComputeStore.UpdateCanaryIncidentsSnapshot(context.Background(), incidentIDs, snap.SnapshotID); upErr != nil {
		m.logger.Warn("update canary incidents forensic snapshot failed",
			"incident_count", len(incidentIDs),
			"snapshot_id", snap.SnapshotID,
			"error", upErr,
		)
	}
}

func (m *Manager) ListCanaryIncidents(ctx context.Context, sandboxID string) ([]CanaryIncident, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	recs, err := m.opts.ComputeStore.ListCanaryIncidents(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	out := make([]CanaryIncident, 0, len(recs))
	for i := range recs {
		out = append(out, canaryIncidentFromRecord(recs[i]))
	}
	return out, nil
}
