package egress

import (
	"context"
	"fmt"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

func (s *pgStore) createPolicy(ctx context.Context, opts CreatePolicyOptions) (Policy, error) {
	if ctx == nil {
		return Policy{}, ErrNilContext
	}
	id := opts.ID
	if id == "" {
		generated, err := GeneratePolicyID()
		if err != nil {
			return Policy{}, err
		}
		id = generated
	} else if err := ValidatePolicyID(id); err != nil {
		return Policy{}, err
	}

	defaultAction, err := validatePolicyFields(
		opts.DefaultAction,
		opts.AllowDomains,
		opts.DenyDomains,
		opts.AllowCIDRs,
		opts.DenyCIDRs,
		opts.AllowedPorts,
		opts.AllowPrivateIPs,
	)
	if err != nil {
		return Policy{}, err
	}
	for _, sid := range opts.SecretIDs {
		if err := ValidateSecretID(sid); err != nil {
			return Policy{}, err
		}
	}

	now := time.Now().UTC().UnixNano()
	var created Policy
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.InsertPolicy(ctx, sqlcgen.InsertPolicyParams{
			ID:             string(id),
			Name:           opts.Name,
			DefaultAction:  string(defaultAction),
			AllowDomains:   nonNilStrings(opts.AllowDomains),
			DenyDomains:    nonNilStrings(opts.DenyDomains),
			AllowCIDRs:     nonNilStrings(opts.AllowCIDRs),
			DenyCIDRs:      nonNilStrings(opts.DenyCIDRs),
			AllowedPorts:   intsToInt32s(opts.AllowedPorts),
			DenyPrivateIPs: !opts.AllowPrivateIPs,
			CreatedAtNs:    now,
			UpdatedAtNs:    now,
		})
		if err != nil {
			if isUniqueViolation(err) {
				return fmt.Errorf("%w: policy %s", ErrAlreadyExists, id)
			}
			return fmt.Errorf("egress: insert policy %s: %w", id, err)
		}
		for _, sid := range opts.SecretIDs {
			if err := q.BindPolicySecret(ctx, sqlcgen.BindPolicySecretParams{
				PolicyID:    string(id),
				SecretID:    string(sid),
				CreatedAtNs: now,
			}); err != nil {
				if isForeignKeyViolation(err) {
					return fmt.Errorf("%w: secret %s", ErrNotFound, sid)
				}
				return fmt.Errorf("egress: bind secret %s to policy %s: %w", sid, id, err)
			}
		}
		secretIDs, err := q.ListPolicySecretIDs(ctx, string(id))
		if err != nil {
			return fmt.Errorf("egress: list policy %s secrets: %w", id, err)
		}
		created = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	return created, nil
}

func (s *pgStore) getPolicy(ctx context.Context, id PolicyID) (Policy, error) {
	if ctx == nil {
		return Policy{}, ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return Policy{}, err
	}
	var result Policy
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetPolicy(ctx, string(id))
		if err != nil {
			return mapPGNotFound("get policy", err)
		}
		secretIDs, err := q.ListPolicySecretIDs(ctx, string(id))
		if err != nil {
			return fmt.Errorf("egress: list policy %s secrets: %w", id, err)
		}
		result = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	return result, nil
}

func (s *pgStore) listPolicies(ctx context.Context) ([]Policy, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	var out []Policy
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rows, err := q.ListPolicies(ctx)
		if err != nil {
			return fmt.Errorf("egress: list policies: %w", err)
		}
		bindings, err := q.ListAllPolicySecretIDs(ctx)
		if err != nil {
			return fmt.Errorf("egress: list policy secret bindings: %w", err)
		}
		secretsByPolicy := make(map[string][]string, len(rows))
		for _, b := range bindings {
			secretsByPolicy[b.PolicyID] = append(secretsByPolicy[b.PolicyID], b.SecretID)
		}
		out = make([]Policy, len(rows))
		for i, row := range rows {
			out[i] = policyRowToPolicy(row, secretsByPolicy[row.ID])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *pgStore) updatePolicy(ctx context.Context, id PolicyID, opts UpdatePolicyOptions) (Policy, error) {
	if ctx == nil {
		return Policy{}, ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return Policy{}, err
	}
	defaultAction, err := validatePolicyFields(
		opts.DefaultAction,
		opts.AllowDomains,
		opts.DenyDomains,
		opts.AllowCIDRs,
		opts.DenyCIDRs,
		opts.AllowedPorts,
		opts.AllowPrivateIPs,
	)
	if err != nil {
		return Policy{}, err
	}

	now := time.Now().UTC().UnixNano()
	var updated Policy
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.UpdatePolicy(ctx, sqlcgen.UpdatePolicyParams{
			ID:             string(id),
			Name:           opts.Name,
			DefaultAction:  string(defaultAction),
			AllowDomains:   nonNilStrings(opts.AllowDomains),
			DenyDomains:    nonNilStrings(opts.DenyDomains),
			AllowCIDRs:     nonNilStrings(opts.AllowCIDRs),
			DenyCIDRs:      nonNilStrings(opts.DenyCIDRs),
			AllowedPorts:   intsToInt32s(opts.AllowedPorts),
			DenyPrivateIPs: !opts.AllowPrivateIPs,
			UpdatedAtNs:    now,
		})
		if err != nil {
			return mapPGNotFound("update policy", err)
		}
		secretIDs, err := q.ListPolicySecretIDs(ctx, string(id))
		if err != nil {
			return fmt.Errorf("egress: list policy %s secrets: %w", id, err)
		}
		updated = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, err
	}
	return updated, nil
}

func (s *pgStore) deletePolicy(ctx context.Context, id PolicyID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return err
	}
	n, err := s.queries.DeletePolicy(ctx, string(id))
	if err != nil {
		return fmt.Errorf("egress: delete policy %s: %w", id, err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *pgStore) bindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidatePolicyID(policyID); err != nil {
		return err
	}
	if err := ValidateSecretID(secretID); err != nil {
		return err
	}
	err := s.queries.BindPolicySecret(ctx, sqlcgen.BindPolicySecretParams{
		PolicyID:    string(policyID),
		SecretID:    string(secretID),
		CreatedAtNs: time.Now().UTC().UnixNano(),
	})
	if err != nil {
		if isForeignKeyViolation(err) {
			return ErrNotFound
		}
		return fmt.Errorf("egress: bind secret %s to policy %s: %w", secretID, policyID, err)
	}
	return nil
}

func (s *pgStore) unbindSecret(ctx context.Context, policyID PolicyID, secretID SecretID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidatePolicyID(policyID); err != nil {
		return err
	}
	if err := ValidateSecretID(secretID); err != nil {
		return err
	}
	n, err := s.queries.UnbindPolicySecret(ctx, sqlcgen.UnbindPolicySecretParams{
		PolicyID: string(policyID),
		SecretID: string(secretID),
	})
	if err != nil {
		return fmt.Errorf("egress: unbind secret %s from policy %s: %w", secretID, policyID, err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *pgStore) resolvePolicyAndSecrets(ctx context.Context, id PolicyID) (Policy, []runtimeSecret, error) {
	if ctx == nil {
		return Policy{}, nil, ErrNilContext
	}
	if err := ValidatePolicyID(id); err != nil {
		return Policy{}, nil, err
	}
	var pol Policy
	var secrets []runtimeSecret
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetPolicy(ctx, string(id))
		if err != nil {
			return mapPGNotFound("get policy", err)
		}
		secretRows, err := q.ListPolicySecrets(ctx, string(id))
		if err != nil {
			return fmt.Errorf("egress: list policy %s secrets: %w", id, err)
		}
		secretIDs := make([]string, len(secretRows))
		secrets = make([]runtimeSecret, len(secretRows))
		for i, sr := range secretRows {
			secretIDs[i] = sr.ID
			plaintext, err := s.decryptSecret(SecretID(sr.ID), sr.Nonce, sr.Ciphertext)
			if err != nil {
				return err
			}
			secrets[i] = runtimeSecret{
				ID:           SecretID(sr.ID),
				Placeholder:  sr.Placeholder,
				Value:        plaintext,
				AllowedHosts: cloneStrings(sr.AllowedHosts),
				HeaderNames:  cloneStrings(sr.HeaderNames),
			}
		}
		pol = policyRowToPolicy(row, secretIDs)
		return nil
	})
	if err != nil {
		return Policy{}, nil, err
	}
	return pol, secrets, nil
}

func validatePolicyFields(
	defaultAction Action,
	allowDomains, denyDomains, allowCIDRs, denyCIDRs []string,
	allowedPorts []int,
	allowPrivateIPs bool,
) (Action, error) {
	if defaultAction == "" {
		defaultAction = ActionDeny
	}
	err := ValidatePolicy(Policy{
		DefaultAction:   defaultAction,
		AllowDomains:    allowDomains,
		DenyDomains:     denyDomains,
		AllowCIDRs:      allowCIDRs,
		DenyCIDRs:       denyCIDRs,
		AllowedPorts:    allowedPorts,
		AllowPrivateIPs: allowPrivateIPs,
	})
	if err != nil {
		return "", err
	}
	return defaultAction, nil
}

func policyRowToPolicy(row sqlcgen.EgressPolicy, secretIDs []string) Policy {
	return Policy{
		ID:              PolicyID(row.ID),
		Name:            row.Name,
		DefaultAction:   Action(row.DefaultAction),
		AllowDomains:    cloneStrings(row.AllowDomains),
		DenyDomains:     cloneStrings(row.DenyDomains),
		AllowCIDRs:      cloneStrings(row.AllowCIDRs),
		DenyCIDRs:       cloneStrings(row.DenyCIDRs),
		AllowedPorts:    int32sToInts(row.AllowedPorts),
		AllowPrivateIPs: !row.DenyPrivateIPs,
		SecretIDs:       stringsToSecretIDs(secretIDs),
		CreatedAt:       time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt:       time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}
