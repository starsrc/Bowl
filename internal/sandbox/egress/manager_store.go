package egress

import (
	"context"
	"fmt"
)

func (m *Manager) requireStore() (*pgStore, error) {
	if m.store == nil {
		return nil, fmt.Errorf("%w: persistent store not configured", ErrInvalidInput)
	}
	return m.store, nil
}

func (m *Manager) CreatePolicy(ctx context.Context, opts CreatePolicyOptions) (Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return Policy{}, err
	}
	return s.createPolicy(ctx, opts)
}

func (m *Manager) GetPolicy(ctx context.Context, id PolicyID) (Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return Policy{}, err
	}
	return s.getPolicy(ctx, id)
}

func (m *Manager) ListPolicies(ctx context.Context) ([]Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return nil, err
	}
	return s.listPolicies(ctx)
}

func (m *Manager) UpdatePolicy(ctx context.Context, id PolicyID, opts UpdatePolicyOptions) (Policy, error) {
	s, err := m.requireStore()
	if err != nil {
		return Policy{}, err
	}
	pol, err := s.updatePolicy(ctx, id, opts)
	if err != nil {
		return Policy{}, err
	}
	m.refreshPolicySandboxes(ctx, id, true)
	return pol, nil
}

func (m *Manager) DeletePolicy(ctx context.Context, id PolicyID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	if err := s.deletePolicy(ctx, id); err != nil {
		return err
	}
	m.failClosedSandboxes(m.attachedMatching(func(e *attachedSandbox) bool {
		return e.policyID == id
	}))
	return nil
}

func (m *Manager) BindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	if err := s.bindSecret(ctx, policyID, secretID); err != nil {
		return err
	}
	m.refreshPolicySandboxes(ctx, policyID, false)
	return nil
}

func (m *Manager) UnbindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	if err := s.unbindSecret(ctx, policyID, secretID); err != nil {
		return err
	}
	m.refreshPolicySandboxes(ctx, policyID, true)
	return nil
}

func (m *Manager) CreateSecret(ctx context.Context, opts CreateSecretOptions) (Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return Secret{}, err
	}
	return s.createSecret(ctx, opts)
}

func (m *Manager) GetSecret(ctx context.Context, id SecretID) (Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return Secret{}, err
	}
	return s.getSecret(ctx, id)
}

func (m *Manager) ListSecrets(ctx context.Context) ([]Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return nil, err
	}
	return s.listSecrets(ctx)
}

func (m *Manager) UpdateSecret(ctx context.Context, id SecretID, opts UpdateSecretOptions) (Secret, error) {
	s, err := m.requireStore()
	if err != nil {
		return Secret{}, err
	}
	sec, err := s.updateSecret(ctx, id, opts)
	if err != nil {
		return Secret{}, err
	}
	m.refreshSandboxesForSecret(ctx, id, nil)
	return sec, nil
}

func (m *Manager) DeleteSecret(ctx context.Context, id SecretID) error {
	s, err := m.requireStore()
	if err != nil {
		return err
	}
	affected := m.attachedMatching(func(e *attachedSandbox) bool {
		return e.policyID != "" && e.proxy.hasSecretID(id)
	})
	if err := s.deleteSecret(ctx, id); err != nil {
		return err
	}
	if len(affected) > 0 {
		m.refreshSandboxesForSecret(ctx, id, affected)
	}
	return nil
}

func (m *Manager) ListAuditEvents(ctx context.Context, filter AuditFilter) ([]AuditEvent, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if m.store != nil {
		return m.store.listAuditEvents(ctx, filter)
	}
	if m.memAudit != nil {
		return m.memAudit.List(filter), nil
	}
	return []AuditEvent{}, nil
}
