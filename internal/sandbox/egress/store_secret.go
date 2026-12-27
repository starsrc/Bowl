package egress

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/textproto"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

const minSecretPlaceholderLen = 8

func (s *pgStore) createSecret(ctx context.Context, opts CreateSecretOptions) (Secret, error) {
	if ctx == nil {
		return Secret{}, ErrNilContext
	}
	id := opts.ID
	if id == "" {
		generated, err := GenerateSecretID()
		if err != nil {
			return Secret{}, err
		}
		id = generated
	} else if err := ValidateSecretID(id); err != nil {
		return Secret{}, err
	}

	if opts.Value == "" {
		return Secret{}, fmt.Errorf("%w: secret value must not be empty", ErrInvalidInput)
	}
	allowedHosts, headerNames, err := validateSecretFields(opts.Placeholder, opts.AllowedHosts, opts.HeaderNames)
	if err != nil {
		return Secret{}, err
	}

	nonce, ciphertext, err := s.encryptSecret(id, opts.Value)
	if err != nil {
		return Secret{}, err
	}

	now := time.Now().UTC().UnixNano()
	row, err := s.queries.InsertSecret(ctx, sqlcgen.InsertSecretParams{
		ID:           string(id),
		Name:         opts.Name,
		Placeholder:  opts.Placeholder,
		Ciphertext:   ciphertext,
		Nonce:        nonce,
		AllowedHosts: allowedHosts,
		HeaderNames:  headerNames,
		CreatedAtNs:  now,
		UpdatedAtNs:  now,
	})
	if err != nil {
		if isUniqueViolation(err) {
			return Secret{}, fmt.Errorf("%w: secret %s", ErrAlreadyExists, id)
		}
		return Secret{}, fmt.Errorf("egress: insert secret %s: %w", id, err)
	}
	return secretRowToSecret(row), nil
}

func (s *pgStore) getSecret(ctx context.Context, id SecretID) (Secret, error) {
	if ctx == nil {
		return Secret{}, ErrNilContext
	}
	if err := ValidateSecretID(id); err != nil {
		return Secret{}, err
	}
	row, err := s.queries.GetSecret(ctx, string(id))
	if err != nil {
		return Secret{}, mapPGNotFound("get secret", err)
	}
	return secretRowToSecret(row), nil
}

func (s *pgStore) listSecrets(ctx context.Context) ([]Secret, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	rows, err := s.queries.ListSecrets(ctx)
	if err != nil {
		return nil, fmt.Errorf("egress: list secrets: %w", err)
	}
	out := make([]Secret, len(rows))
	for i, row := range rows {
		out[i] = secretRowToSecret(row)
	}
	return out, nil
}

func (s *pgStore) updateSecret(ctx context.Context, id SecretID, opts UpdateSecretOptions) (Secret, error) {
	if ctx == nil {
		return Secret{}, ErrNilContext
	}
	if err := ValidateSecretID(id); err != nil {
		return Secret{}, err
	}
	allowedHosts, headerNames, err := validateSecretFields(opts.Placeholder, opts.AllowedHosts, opts.HeaderNames)
	if err != nil {
		return Secret{}, err
	}
	if opts.Value != nil && *opts.Value == "" {
		return Secret{}, fmt.Errorf("%w: secret value must not be empty", ErrInvalidInput)
	}

	var nonce, ciphertext []byte
	if opts.Value != nil {
		nonce, ciphertext, err = s.encryptSecret(id, *opts.Value)
		if err != nil {
			return Secret{}, err
		}
	}

	row, err := s.queries.UpdateSecret(ctx, sqlcgen.UpdateSecretParams{
		ID:           string(id),
		Name:         opts.Name,
		Placeholder:  opts.Placeholder,
		Ciphertext:   ciphertext,
		Nonce:        nonce,
		AllowedHosts: allowedHosts,
		HeaderNames:  headerNames,
		UpdatedAtNs:  time.Now().UTC().UnixNano(),
	})
	if err != nil {
		return Secret{}, mapPGNotFound("update secret", err)
	}
	return secretRowToSecret(row), nil
}

func (s *pgStore) deleteSecret(ctx context.Context, id SecretID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateSecretID(id); err != nil {
		return err
	}
	n, err := s.queries.DeleteSecret(ctx, string(id))
	if err != nil {
		return fmt.Errorf("egress: delete secret %s: %w", id, err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *pgStore) encryptSecret(id SecretID, plaintext string) (nonce, ciphertext []byte, err error) {
	nonce = make([]byte, s.gcm.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return nil, nil, fmt.Errorf("egress: generate nonce: %w", err)
	}
	ciphertext = s.gcm.Seal(nil, nonce, []byte(plaintext), []byte(id))
	return nonce, ciphertext, nil
}

func (s *pgStore) decryptSecret(id SecretID, nonce, ciphertext []byte) (string, error) {
	if len(nonce) != s.gcm.NonceSize() {
		return "", fmt.Errorf("%w: invalid nonce length", ErrDecryptFailed)
	}
	plaintext, err := s.gcm.Open(nil, nonce, ciphertext, []byte(id))
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrDecryptFailed, err)
	}
	return string(plaintext), nil
}

func validateSecretFields(placeholder string, allowedHosts, headerNames []string) (hosts, headers []string, err error) {
	trimmedPlaceholder := strings.TrimSpace(placeholder)
	if trimmedPlaceholder == "" {
		return nil, nil, fmt.Errorf("%w: placeholder must not be empty", ErrInvalidInput)
	}
	if len(trimmedPlaceholder) < minSecretPlaceholderLen {
		return nil, nil, fmt.Errorf("%w: placeholder must be at least %d characters", ErrInvalidInput, minSecretPlaceholderLen)
	}
	if len(allowedHosts) == 0 {
		return nil, nil, fmt.Errorf("%w: allowed_hosts must not be empty", ErrInvalidInput)
	}
	hosts, err = normalizeDomainPatterns(allowedHosts)
	if err != nil {
		return nil, nil, err
	}
	if len(headerNames) == 0 {
		return nil, nil, fmt.Errorf("%w: header_names must not be empty", ErrInvalidInput)
	}
	headers = make([]string, 0, len(headerNames))
	for _, raw := range headerNames {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return nil, nil, fmt.Errorf("%w: header name must not be empty", ErrInvalidInput)
		}
		headers = append(headers, textproto.CanonicalMIMEHeaderKey(trimmed))
	}
	return hosts, headers, nil
}

func secretRowToSecret(row sqlcgen.EgressSecret) Secret {
	return Secret{
		ID:           SecretID(row.ID),
		Name:         row.Name,
		Placeholder:  row.Placeholder,
		AllowedHosts: cloneStrings(row.AllowedHosts),
		HeaderNames:  cloneStrings(row.HeaderNames),
		CreatedAt:    time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt:    time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}
