package wschan

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const tokenVersion byte = 1

type Grant struct {
	DiskID     uuid.UUID
	Branch     string
	ReadOnly   bool
	AllowForce bool
	ExpiresAt  time.Time
}

type MountRequest struct {
	DiskID   uuid.UUID
	Branch   string
	ReadOnly bool
	Force    bool
	Token    string
}

type EffectiveMount struct {
	DiskID   uuid.UUID
	Branch   string
	ReadOnly bool
	Force    bool
}

type Authenticator interface {
	Authenticate(ctx context.Context, token string) (Grant, error)
}

func normalizeGrant(g Grant) (Grant, error) {
	if g.DiskID == uuid.Nil {
		return Grant{}, ErrAuthFailed
	}
	if strings.TrimSpace(g.Branch) == "" {
		g.Branch = fsmodel.DefaultBranchName
	}
	return g, nil
}

func encodeGrantPayload(g Grant, nonce [8]byte) []byte {
	branchBytes := []byte(g.Branch)
	buf := make([]byte, 1+16+1+8+8+2+len(branchBytes))
	off := 0
	buf[off] = tokenVersion
	off++
	copy(buf[off:off+16], g.DiskID[:])
	off += 16
	var flags byte
	if g.ReadOnly {
		flags |= 1 << 0
	}
	if g.AllowForce {
		flags |= 1 << 1
	}
	buf[off] = flags
	off++
	var expNano int64
	if !g.ExpiresAt.IsZero() {
		expNano = g.ExpiresAt.UTC().UnixNano()
	}
	binary.BigEndian.PutUint64(buf[off:off+8], uint64(expNano))
	off += 8
	copy(buf[off:off+8], nonce[:])
	off += 8
	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(branchBytes)))
	off += 2
	copy(buf[off:], branchBytes)
	return buf
}

func decodeGrantPayload(raw []byte) (Grant, error) {
	const headerLen = 1 + 16 + 1 + 8 + 8 + 2
	if len(raw) < headerLen || raw[0] != tokenVersion {
		return Grant{}, ErrAuthFailed
	}
	var diskID uuid.UUID
	copy(diskID[:], raw[1:17])
	flags := raw[17]
	if flags&^byte(0x03) != 0 {
		return Grant{}, ErrAuthFailed
	}
	expNano := int64(binary.BigEndian.Uint64(raw[18:26]))
	branchLen := int(binary.BigEndian.Uint16(raw[34:36]))
	if headerLen+branchLen != len(raw) {
		return Grant{}, ErrAuthFailed
	}
	var expiresAt time.Time
	if expNano > 0 {
		expiresAt = time.Unix(0, expNano).UTC()
	}
	return normalizeGrant(Grant{
		DiskID:     diskID,
		Branch:     string(raw[headerLen:]),
		ReadOnly:   flags&(1<<0) != 0,
		AllowForce: flags&(1<<1) != 0,
		ExpiresAt:  expiresAt,
	})
}

func signPayload(secret, payload []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(payload)
	return mac.Sum(nil)
}

func IssueToken(secret []byte, grant Grant) (string, error) {
	if len(secret) == 0 {
		return "", ErrAuthFailed
	}
	norm, err := normalizeGrant(grant)
	if err != nil {
		return "", err
	}
	if len(norm.Branch) > 0xffff {
		return "", ErrAuthFailed
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	payload := encodeGrantPayload(norm, nonce)
	sig := signPayload(secret, payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func VerifyToken(secret []byte, token string, now time.Time) (Grant, error) {
	if len(secret) == 0 || strings.TrimSpace(token) == "" {
		return Grant{}, ErrAuthFailed
	}
	payloadPart, sigPart, ok := strings.Cut(token, ".")
	if !ok || payloadPart == "" || sigPart == "" || strings.Contains(sigPart, ".") {
		return Grant{}, ErrAuthFailed
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadPart)
	if err != nil {
		return Grant{}, ErrAuthFailed
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigPart)
	if err != nil {
		return Grant{}, ErrAuthFailed
	}
	wantSig := signPayload(secret, payload)
	if !hmac.Equal(gotSig, wantSig) {
		return Grant{}, ErrAuthFailed
	}
	grant, err := decodeGrantPayload(payload)
	if err != nil {
		return Grant{}, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if !grant.ExpiresAt.IsZero() && now.After(grant.ExpiresAt) {
		return Grant{}, ErrAuthExpired
	}
	return grant, nil
}

type HMACAuthenticator struct {
	secret []byte
	now    func() time.Time
}

func NewHMACAuthenticator(secret []byte, now func() time.Time) *HMACAuthenticator {
	if now == nil {
		now = time.Now
	}
	copied := append([]byte(nil), secret...)
	return &HMACAuthenticator{
		secret: copied,
		now:    now,
	}
}

func (a *HMACAuthenticator) Authenticate(_ context.Context, token string) (Grant, error) {
	if a == nil || len(a.secret) == 0 {
		return Grant{}, ErrAuthFailed
	}
	return VerifyToken(a.secret, token, a.now())
}

type OpaqueTokenStore struct {
	mu     sync.RWMutex
	tokens map[string]Grant
	now    func() time.Time
}

func NewOpaqueTokenStore(now func() time.Time) *OpaqueTokenStore {
	if now == nil {
		now = time.Now
	}
	return &OpaqueTokenStore{
		tokens: make(map[string]Grant),
		now:    now,
	}
}

func (s *OpaqueTokenStore) Issue(grant Grant) (string, error) {
	norm, err := normalizeGrant(grant)
	if err != nil {
		return "", err
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(raw[:])
	s.mu.Lock()
	s.tokens[tok] = norm
	s.mu.Unlock()
	return tok, nil
}

func (s *OpaqueTokenStore) Revoke(token string) {
	s.mu.Lock()
	delete(s.tokens, token)
	s.mu.Unlock()
}

func (s *OpaqueTokenStore) Authenticate(_ context.Context, token string) (Grant, error) {
	if s == nil || token == "" {
		return Grant{}, ErrAuthFailed
	}
	s.mu.RLock()
	grant, ok := s.tokens[token]
	s.mu.RUnlock()
	if !ok {
		return Grant{}, ErrAuthFailed
	}
	if !grant.ExpiresAt.IsZero() && s.now().After(grant.ExpiresAt) {
		s.mu.Lock()
		delete(s.tokens, token)
		s.mu.Unlock()
		return Grant{}, ErrAuthExpired
	}
	return grant, nil
}

func AuthorizeMount(grant Grant, req MountRequest, now time.Time) (EffectiveMount, error) {
	norm, err := normalizeGrant(grant)
	if err != nil {
		return EffectiveMount{}, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if !norm.ExpiresAt.IsZero() && now.After(norm.ExpiresAt) {
		return EffectiveMount{}, ErrAuthExpired
	}
	if req.DiskID != uuid.Nil && req.DiskID != norm.DiskID {
		return EffectiveMount{}, ErrAuthDenied
	}
	reqBranch := strings.TrimSpace(req.Branch)
	if reqBranch != "" && reqBranch != norm.Branch {
		return EffectiveMount{}, ErrAuthDenied
	}
	if norm.ReadOnly && !req.ReadOnly {
		return EffectiveMount{}, ErrAuthDenied
	}
	if req.Force && !norm.AllowForce {
		return EffectiveMount{}, ErrForceDenied
	}
	return EffectiveMount{
		DiskID:   norm.DiskID,
		Branch:   norm.Branch,
		ReadOnly: norm.ReadOnly || req.ReadOnly,
		Force:    req.Force,
	}, nil
}
