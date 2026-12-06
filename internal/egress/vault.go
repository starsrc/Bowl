package egress

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

type GhostFormat string

const (
	GhostFormatGeneric GhostFormat = "generic"
	GhostFormatOpenAI  GhostFormat = "openai"
	GhostFormatGitHub  GhostFormat = "github"
	GhostFormatAWS     GhostFormat = "aws"
	GhostFormatCanary  GhostFormat = "canary"
)

var (
	ErrSecretNotFound = errors.New("egress: secret not found")
	vaultFileMagic    = []byte("BOWLVLT1")
)

const (
	vaultNonceSize = 12
	alnumLower     = "abcdefghijklmnopqrstuvwxyz0123456789"
	alnumUpper     = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	alnumMixed     = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

type SecretVaultOptions struct {
	Path           string
	MasterKey      string
	MasterKeyFile  string
	MasterKeyBytes []byte
	Now            func() time.Time
}

type SecretRecord struct {
	Name         string      `json:"name"`
	Placeholder  string      `json:"placeholder"`
	RealValue    string      `json:"real_value,omitempty"`
	AllowedHosts []string    `json:"allowed_hosts,omitempty"`
	Format       GhostFormat `json:"format"`
	IsCanary     bool        `json:"is_canary,omitempty"`
	CreatedAt    time.Time   `json:"created_at"`
	UpdatedAt    time.Time   `json:"updated_at"`
}

type SecretSummary struct {
	Name         string      `json:"name"`
	Placeholder  string      `json:"placeholder"`
	AllowedHosts []string    `json:"allowed_hosts,omitempty"`
	Format       GhostFormat `json:"format"`
	IsCanary     bool        `json:"is_canary,omitempty"`
	CreatedAt    time.Time   `json:"created_at"`
	UpdatedAt    time.Time   `json:"updated_at"`
}

type vaultDiskState struct {
	Version int            `json:"version"`
	Records []SecretRecord `json:"records"`
}

type SecretVault struct {
	mu      sync.Mutex
	path    string
	key     []byte
	nowFn   func() time.Time
	records map[string]*SecretRecord
}

func GenerateGhostPlaceholder(format GhostFormat) (string, error) {
	switch format {
	case "", GhostFormatGeneric:
		tok, err := randomAlphabet(32, alnumLower)
		if err != nil {
			return "", err
		}
		return "bowl_ghost_" + tok, nil
	case GhostFormatOpenAI:
		tok, err := randomAlphabet(32, alnumLower)
		if err != nil {
			return "", err
		}
		return "sk-bowl-ghost-" + tok, nil
	case GhostFormatGitHub:
		tok, err := randomAlphabet(27, alnumMixed)
		if err != nil {
			return "", err
		}
		return "ghp_bowlghost" + tok, nil
	case GhostFormatAWS:
		tok, err := randomAlphabet(16, alnumUpper)
		if err != nil {
			return "", err
		}
		return "AKIA" + tok, nil
	case GhostFormatCanary:
		return GenerateCanaryToken()
	default:
		return "", fmt.Errorf("%w: unknown ghost credential format %q", ErrInvalidConfig, format)
	}
}

func GenerateCanaryToken() (string, error) {
	tok, err := randomAlphabet(32, alnumLower)
	if err != nil {
		return "", err
	}
	return "bowl_canary_" + tok, nil
}

func randomAlphabet(length int, alphabet string) (string, error) {
	raw := make([]byte, length)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate random token: %w", err)
	}
	out := make([]byte, length)
	n := byte(len(alphabet))
	for i, b := range raw {
		out[i] = alphabet[b%n]
	}
	return string(out), nil
}

func DeriveVaultKey(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: vault master key is empty", ErrInvalidConfig)
	}
	if len(trimmed) == 64 {
		if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == 32 {
			return decoded, nil
		}
	}
	if decoded, err := base64.StdEncoding.DecodeString(trimmed); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	sum := sha256.Sum256([]byte(trimmed))
	key := make([]byte, 32)
	copy(key, sum[:])
	return key, nil
}

func resolveVaultMasterKey(opts SecretVaultOptions) ([]byte, error) {
	if len(opts.MasterKeyBytes) > 0 {
		if len(opts.MasterKeyBytes) != 32 {
			return nil, fmt.Errorf("%w: vault master key bytes must be 32 bytes", ErrInvalidConfig)
		}
		key := make([]byte, 32)
		copy(key, opts.MasterKeyBytes)
		return key, nil
	}
	if strings.TrimSpace(opts.MasterKey) != "" {
		return DeriveVaultKey(opts.MasterKey)
	}
	if keyPath := strings.TrimSpace(opts.MasterKeyFile); keyPath != "" {
		raw, err := os.ReadFile(keyPath)
		if err != nil {
			return nil, fmt.Errorf("read vault master key file: %w", err)
		}
		defer clear(raw)
		return DeriveVaultKey(string(raw))
	}
	if strings.TrimSpace(opts.Path) == "" {
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, fmt.Errorf("generate ephemeral vault key: %w", err)
		}
		return key, nil
	}
	return nil, fmt.Errorf("%w: vault master key is required for persistent vault", ErrInvalidConfig)
}

func NewSecretVault(opts SecretVaultOptions) (*SecretVault, error) {
	key, err := resolveVaultMasterKey(opts)
	if err != nil {
		return nil, err
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	v := &SecretVault{
		path:    strings.TrimSpace(opts.Path),
		key:     key,
		nowFn:   nowFn,
		records: make(map[string]*SecretRecord),
	}
	if v.path != "" {
		if err := v.loadFromDisk(); err != nil {
			clear(v.key)
			return nil, err
		}
	}
	return v, nil
}

func (v *SecretVault) Put(name, realValue string, allowedHosts []string, format GhostFormat) (SecretRecord, error) {
	normName := strings.TrimSpace(name)
	if normName == "" {
		return SecretRecord{}, fmt.Errorf("%w: secret name is required", ErrInvalidConfig)
	}
	if format == "" {
		format = GhostFormatGeneric
	}
	isCanary := format == GhostFormatCanary
	if !isCanary && realValue == "" {
		return SecretRecord{}, fmt.Errorf("%w: secret real value is required", ErrInvalidConfig)
	}
	normHosts, err := normalizeAndValidateHostPatterns(allowedHosts)
	if err != nil {
		return SecretRecord{}, err
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	now := v.nowFn().UTC()
	existing := v.records[normName]
	var placeholder string
	var createdAt time.Time
	if existing != nil && existing.Format == format && existing.Placeholder != "" {
		placeholder = existing.Placeholder
		createdAt = existing.CreatedAt
	} else {
		placeholder, err = GenerateGhostPlaceholder(format)
		if err != nil {
			return SecretRecord{}, err
		}
		createdAt = now
	}

	rec := &SecretRecord{
		Name:         normName,
		Placeholder:  placeholder,
		RealValue:    realValue,
		AllowedHosts: normHosts,
		Format:       format,
		IsCanary:     isCanary,
		CreatedAt:    createdAt,
		UpdatedAt:    now,
	}
	prev := v.records[normName]
	v.records[normName] = rec
	if err := v.persistLocked(); err != nil {
		if prev != nil {
			v.records[normName] = prev
		} else {
			delete(v.records, normName)
		}
		return SecretRecord{}, err
	}
	return cloneSecretRecord(rec), nil
}

func (v *SecretVault) PutCanary(name string, allowedHosts []string) (SecretRecord, error) {
	return v.Put(name, "", allowedHosts, GhostFormatCanary)
}

func (v *SecretVault) Get(name string) (SecretRecord, bool) {
	normName := strings.TrimSpace(name)
	if normName == "" {
		return SecretRecord{}, false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	rec, ok := v.records[normName]
	if !ok {
		return SecretRecord{}, false
	}
	return cloneSecretRecord(rec), true
}

func (v *SecretVault) List() []SecretSummary {
	v.mu.Lock()
	defer v.mu.Unlock()

	names := make([]string, 0, len(v.records))
	for name := range v.records {
		names = append(names, name)
	}
	slices.Sort(names)

	out := make([]SecretSummary, 0, len(names))
	for _, name := range names {
		rec := v.records[name]
		out = append(out, SecretSummary{
			Name:         rec.Name,
			Placeholder:  rec.Placeholder,
			AllowedHosts: slices.Clone(rec.AllowedHosts),
			Format:       rec.Format,
			IsCanary:     rec.IsCanary,
			CreatedAt:    rec.CreatedAt,
			UpdatedAt:    rec.UpdatedAt,
		})
	}
	return out
}

func (v *SecretVault) Delete(name string) error {
	normName := strings.TrimSpace(name)
	if normName == "" {
		return ErrSecretNotFound
	}
	v.mu.Lock()
	defer v.mu.Unlock()

	prev, ok := v.records[normName]
	if !ok {
		return ErrSecretNotFound
	}
	delete(v.records, normName)
	if err := v.persistLocked(); err != nil {
		v.records[normName] = prev
		return err
	}
	prev.RealValue = ""
	return nil
}

func (v *SecretVault) SlotBindingsFor(names []string) ([]SlotSecretBinding, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	out := make([]SlotSecretBinding, 0, len(names))
	for _, rawName := range names {
		name := strings.TrimSpace(rawName)
		rec, ok := v.records[name]
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrSecretNotFound, name)
		}
		var realBytes []byte
		if rec.RealValue != "" {
			realBytes = []byte(rec.RealValue)
		}
		out = append(out, SlotSecretBinding{
			Name:         rec.Name,
			Placeholder:  rec.Placeholder,
			RealValue:    realBytes,
			AllowedHosts: slices.Clone(rec.AllowedHosts),
			IsCanary:     rec.IsCanary,
		})
	}
	return out, nil
}

func (v *SecretVault) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	clear(v.key)
	for k, rec := range v.records {
		rec.RealValue = ""
		delete(v.records, k)
	}
	return nil
}

func (v *SecretVault) loadFromDisk() error {
	raw, err := os.ReadFile(v.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read vault file: %w", err)
	}
	minLen := len(vaultFileMagic) + vaultNonceSize + 16
	if len(raw) < minLen || !bytes.Equal(raw[:len(vaultFileMagic)], vaultFileMagic) {
		return fmt.Errorf("%w: invalid vault file header", ErrInvalidConfig)
	}
	block, err := aes.NewCipher(v.key)
	if err != nil {
		return fmt.Errorf("init vault cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("init vault gcm: %w", err)
	}
	nonceStart := len(vaultFileMagic)
	nonceEnd := nonceStart + vaultNonceSize
	plaintext, err := gcm.Open(nil, raw[nonceStart:nonceEnd], raw[nonceEnd:], vaultFileMagic)
	if err != nil {
		return fmt.Errorf("decrypt vault file: %w", err)
	}
	defer clear(plaintext)

	var state vaultDiskState
	if err := json.Unmarshal(plaintext, &state); err != nil {
		return fmt.Errorf("decode vault state: %w", err)
	}
	for i := range state.Records {
		rec := state.Records[i]
		v.records[rec.Name] = &rec
	}
	return nil
}

func (v *SecretVault) persistLocked() error {
	if v.path == "" {
		return nil
	}
	names := make([]string, 0, len(v.records))
	for name := range v.records {
		names = append(names, name)
	}
	slices.Sort(names)

	state := vaultDiskState{
		Version: ProtocolVersion,
		Records: make([]SecretRecord, 0, len(names)),
	}
	for _, name := range names {
		state.Records = append(state.Records, cloneSecretRecord(v.records[name]))
	}
	plaintext, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode vault state: %w", err)
	}
	defer clear(plaintext)

	block, err := aes.NewCipher(v.key)
	if err != nil {
		return fmt.Errorf("init vault cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("init vault gcm: %w", err)
	}
	nonce := make([]byte, vaultNonceSize)
	if _, randErr := rand.Read(nonce); randErr != nil {
		return fmt.Errorf("generate vault nonce: %w", randErr)
	}
	ciphertext := gcm.Seal(nil, nonce, plaintext, vaultFileMagic)

	out := make([]byte, 0, len(vaultFileMagic)+len(nonce)+len(ciphertext))
	out = append(out, vaultFileMagic...)
	out = append(out, nonce...)
	out = append(out, ciphertext...)

	dir := filepath.Dir(v.path)
	if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
		return fmt.Errorf("create vault directory: %w", mkErr)
	}
	tmp, err := os.CreateTemp(dir, ".bowl-vault-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp vault file: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod temp vault file: %w", err)
	}
	if _, err := tmp.Write(out); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp vault file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync temp vault file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp vault file: %w", err)
	}
	if err := os.Rename(tmpPath, v.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename vault file: %w", err)
	}
	return nil
}

func cloneSecretRecord(src *SecretRecord) SecretRecord {
	return SecretRecord{
		Name:         src.Name,
		Placeholder:  src.Placeholder,
		RealValue:    src.RealValue,
		AllowedHosts: slices.Clone(src.AllowedHosts),
		Format:       src.Format,
		IsCanary:     src.IsCanary,
		CreatedAt:    src.CreatedAt,
		UpdatedAt:    src.UpdatedAt,
	}
}

func normalizeAndValidateHostPatterns(patterns []string) ([]string, error) {
	if len(patterns) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		if _, err := parseDomainPattern(raw); err != nil {
			return nil, fmt.Errorf("%w: allowed host pattern %q: %w", ErrInvalidConfig, raw, err)
		}
		out = append(out, normalizeDomain(raw))
	}
	return out, nil
}
