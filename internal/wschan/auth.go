package wschan

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	tokenVersion byte = 2

	DefaultMaxTokenTTL    = 24 * time.Hour
	DefaultReplayCacheCap = 65536
	tokenNonceSize        = 16

	grantFlagReadOnly   byte = 1 << 0
	grantFlagAllowForce byte = 1 << 1
	grantFlagHasPeerUID byte = 1 << 2
	grantFlagHasPeerPID byte = 1 << 3
	grantFlagHasPeerCID byte = 1 << 4
	grantValidFlagsMask byte = grantFlagReadOnly | grantFlagAllowForce | grantFlagHasPeerUID | grantFlagHasPeerPID | grantFlagHasPeerCID

	grantV2HeaderLen = 1 + 16 + 16 + 8 + 1 + 4 + 4 + 4 + 8 + tokenNonceSize + 2
)

type Grant struct {
	DiskID             uuid.UUID
	Branch             string
	ReadOnly           bool
	AllowForce         bool
	SandboxInstanceUID uuid.UUID
	WriterEpoch        uint64
	PeerUID            *uint32
	PeerPID            *int32
	PeerCID            *uint32
	ExpiresAt          time.Time
	Nonce              [tokenNonceSize]byte
}

type MountRequest struct {
	DiskID   uuid.UUID
	Branch   string
	ReadOnly bool
	Force    bool
	Token    string
}

type QuiesceRequest struct {
	Quiesce        bool
	PinnedOpenInos []uint64
}

type QuiesceResponse struct {
	Quiesced       bool
	Branch         string
	WriterEpoch    uint64
	PinnedOpenInos []uint64
}

type RebindBranchRequest struct {
	DiskID             uuid.UUID
	Branch             string
	ReadOnly           bool
	Token              string
	SandboxInstanceUID uuid.UUID
	WriterEpoch        uint64
	PinnedOpenInos     []uint64
}

type EffectiveMount struct {
	DiskID             uuid.UUID
	Branch             string
	ReadOnly           bool
	Force              bool
	SandboxInstanceUID uuid.UUID
	WriterEpoch        uint64
}

type Authenticator interface {
	Authenticate(ctx context.Context, token string) (Grant, error)
}

func cloneUint32Ptr(p *uint32) *uint32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneInt32Ptr(p *int32) *int32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func isZeroNonce(n [tokenNonceSize]byte) bool {
	var zero [tokenNonceSize]byte
	return n == zero
}

func normalizeGrant(g Grant) (Grant, error) {
	if g.DiskID == uuid.Nil {
		return Grant{}, ErrAuthFailed
	}
	if g.ExpiresAt.IsZero() || g.ExpiresAt.UTC().UnixNano() <= 0 {
		return Grant{}, ErrAuthFailed
	}
	if g.PeerPID != nil && *g.PeerPID <= 0 {
		return Grant{}, ErrAuthFailed
	}
	if strings.TrimSpace(g.Branch) == "" {
		g.Branch = fsmodel.DefaultBranchName
	}
	g.ExpiresAt = g.ExpiresAt.UTC()
	g.PeerUID = cloneUint32Ptr(g.PeerUID)
	g.PeerPID = cloneInt32Ptr(g.PeerPID)
	g.PeerCID = cloneUint32Ptr(g.PeerCID)
	return g, nil
}

func encodeGrantPayload(g Grant, nonce [tokenNonceSize]byte) []byte {
	branchBytes := []byte(g.Branch)
	buf := make([]byte, grantV2HeaderLen+len(branchBytes))
	off := 0
	buf[off] = tokenVersion
	off++
	copy(buf[off:off+16], g.DiskID[:])
	off += 16
	copy(buf[off:off+16], g.SandboxInstanceUID[:])
	off += 16
	binary.BigEndian.PutUint64(buf[off:off+8], g.WriterEpoch)
	off += 8

	var flags byte
	if g.ReadOnly {
		flags |= grantFlagReadOnly
	}
	if g.AllowForce {
		flags |= grantFlagAllowForce
	}
	var peerUID uint32
	if g.PeerUID != nil {
		flags |= grantFlagHasPeerUID
		peerUID = *g.PeerUID
	}
	var peerPID uint32
	if g.PeerPID != nil {
		flags |= grantFlagHasPeerPID
		peerPID = uint32(*g.PeerPID)
	}
	var peerCID uint32
	if g.PeerCID != nil {
		flags |= grantFlagHasPeerCID
		peerCID = *g.PeerCID
	}
	buf[off] = flags
	off++
	binary.BigEndian.PutUint32(buf[off:off+4], peerUID)
	off += 4
	binary.BigEndian.PutUint32(buf[off:off+4], peerPID)
	off += 4
	binary.BigEndian.PutUint32(buf[off:off+4], peerCID)
	off += 4
	binary.BigEndian.PutUint64(buf[off:off+8], uint64(g.ExpiresAt.UTC().UnixNano()))
	off += 8
	copy(buf[off:off+tokenNonceSize], nonce[:])
	off += tokenNonceSize
	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(branchBytes)))
	off += 2
	copy(buf[off:], branchBytes)
	return buf
}

func decodeGrantPayload(raw []byte) (Grant, error) {
	if len(raw) < grantV2HeaderLen || raw[0] != tokenVersion {
		return Grant{}, ErrAuthFailed
	}
	off := 1
	var diskID uuid.UUID
	copy(diskID[:], raw[off:off+16])
	off += 16
	var sandboxUID uuid.UUID
	copy(sandboxUID[:], raw[off:off+16])
	off += 16
	writerEpoch := binary.BigEndian.Uint64(raw[off : off+8])
	off += 8

	flags := raw[off]
	off++
	if flags&^grantValidFlagsMask != 0 {
		return Grant{}, ErrAuthFailed
	}

	rawPeerUID := binary.BigEndian.Uint32(raw[off : off+4])
	off += 4
	rawPeerPID := binary.BigEndian.Uint32(raw[off : off+4])
	off += 4
	rawPeerCID := binary.BigEndian.Uint32(raw[off : off+4])
	off += 4

	var peerUID *uint32
	if flags&grantFlagHasPeerUID != 0 {
		v := rawPeerUID
		peerUID = &v
	} else if rawPeerUID != 0 {
		return Grant{}, ErrAuthFailed
	}

	var peerPID *int32
	if flags&grantFlagHasPeerPID != 0 {
		v := int32(rawPeerPID)
		if v <= 0 {
			return Grant{}, ErrAuthFailed
		}
		peerPID = &v
	} else if rawPeerPID != 0 {
		return Grant{}, ErrAuthFailed
	}

	var peerCID *uint32
	if flags&grantFlagHasPeerCID != 0 {
		v := rawPeerCID
		peerCID = &v
	} else if rawPeerCID != 0 {
		return Grant{}, ErrAuthFailed
	}

	expNano := int64(binary.BigEndian.Uint64(raw[off : off+8]))
	off += 8
	if expNano <= 0 {
		return Grant{}, ErrAuthFailed
	}

	var nonce [tokenNonceSize]byte
	copy(nonce[:], raw[off:off+tokenNonceSize])
	off += tokenNonceSize
	if isZeroNonce(nonce) {
		return Grant{}, ErrAuthFailed
	}

	branchLen := int(binary.BigEndian.Uint16(raw[off : off+2]))
	off += 2
	if off+branchLen != len(raw) {
		return Grant{}, ErrAuthFailed
	}

	return normalizeGrant(Grant{
		DiskID:             diskID,
		Branch:             string(raw[off:]),
		ReadOnly:           flags&grantFlagReadOnly != 0,
		AllowForce:         flags&grantFlagAllowForce != 0,
		SandboxInstanceUID: sandboxUID,
		WriterEpoch:        writerEpoch,
		PeerUID:            peerUID,
		PeerPID:            peerPID,
		PeerCID:            peerCID,
		ExpiresAt:          time.Unix(0, expNano).UTC(),
		Nonce:              nonce,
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
	var nonce [tokenNonceSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	if isZeroNonce(nonce) {
		return "", ErrAuthFailed
	}
	payload := encodeGrantPayload(norm, nonce)
	sig := signPayload(secret, payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func VerifyToken(secret []byte, token string, now time.Time) (Grant, error) {
	return VerifyTokenWithMaxTTL(secret, token, now, DefaultMaxTokenTTL)
}

func VerifyTokenWithMaxTTL(secret []byte, token string, now time.Time, maxTTL time.Duration) (Grant, error) {
	if len(secret) == 0 || strings.TrimSpace(token) == "" {
		return Grant{}, ErrAuthFailed
	}
	if maxTTL <= 0 {
		maxTTL = DefaultMaxTokenTTL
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
	if now.After(grant.ExpiresAt) {
		return Grant{}, ErrAuthExpired
	}
	if grant.ExpiresAt.Sub(now) > maxTTL {
		return Grant{}, ErrAuthFailed
	}
	return grant, nil
}

type HMACAuthenticatorOptions struct {
	Now            func() time.Time
	MaxTTL         time.Duration
	ReplayCapacity int
}

type HMACAuthenticator struct {
	secret    []byte
	now       func() time.Time
	maxTTL    time.Duration
	replayCap int

	replayMu  sync.Mutex
	seen      map[[tokenNonceSize]byte]time.Time
	lastSweep time.Time
}

func NewHMACAuthenticator(secret []byte, now func() time.Time) *HMACAuthenticator {
	return NewHMACAuthenticatorWithOptions(secret, HMACAuthenticatorOptions{Now: now})
}

func NewHMACAuthenticatorWithOptions(secret []byte, opts HMACAuthenticatorOptions) *HMACAuthenticator {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxTTL := opts.MaxTTL
	if maxTTL <= 0 {
		maxTTL = DefaultMaxTokenTTL
	}
	replayCap := opts.ReplayCapacity
	if replayCap <= 0 {
		replayCap = DefaultReplayCacheCap
	}
	copied := append([]byte(nil), secret...)
	return &HMACAuthenticator{
		secret:    copied,
		now:       nowFn,
		maxTTL:    maxTTL,
		replayCap: replayCap,
		seen:      make(map[[tokenNonceSize]byte]time.Time),
	}
}

func (a *HMACAuthenticator) evictExpiredLocked(now time.Time) {
	for nonce, exp := range a.seen {
		if now.After(exp) {
			delete(a.seen, nonce)
		}
	}
	a.lastSweep = now
}

func (a *HMACAuthenticator) Authenticate(_ context.Context, token string) (Grant, error) {
	if a == nil || len(a.secret) == 0 {
		return Grant{}, ErrAuthFailed
	}
	now := a.now()
	grant, err := VerifyTokenWithMaxTTL(a.secret, token, now, a.maxTTL)
	if err != nil {
		return Grant{}, err
	}

	a.replayMu.Lock()
	if _, exists := a.seen[grant.Nonce]; exists {
		a.replayMu.Unlock()
		return Grant{}, ErrTokenReplayed
	}
	if len(a.seen) >= a.replayCap || (len(a.seen) > 1024 && now.Sub(a.lastSweep) >= time.Minute) {
		a.evictExpiredLocked(now)
	}
	if len(a.seen) >= a.replayCap {
		a.replayMu.Unlock()
		return Grant{}, fmt.Errorf("%w: replay cache full", ErrAuthFailed)
	}
	a.seen[grant.Nonce] = grant.ExpiresAt
	a.replayMu.Unlock()

	return grant, nil
}

type OpaqueTokenStore struct {
	mu     sync.RWMutex
	tokens map[string]Grant
	now    func() time.Time
	maxTTL time.Duration
}

func NewOpaqueTokenStore(now func() time.Time) *OpaqueTokenStore {
	if now == nil {
		now = time.Now
	}
	return &OpaqueTokenStore{
		tokens: make(map[string]Grant),
		now:    now,
		maxTTL: DefaultMaxTokenTTL,
	}
}

func (s *OpaqueTokenStore) Issue(grant Grant) (string, error) {
	norm, err := normalizeGrant(grant)
	if err != nil {
		return "", err
	}
	now := s.now()
	if norm.ExpiresAt.Sub(now) > s.maxTTL {
		return "", ErrAuthFailed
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
	now := s.now()
	if now.After(grant.ExpiresAt) {
		s.mu.Lock()
		delete(s.tokens, token)
		s.mu.Unlock()
		return Grant{}, ErrAuthExpired
	}
	if grant.ExpiresAt.Sub(now) > s.maxTTL {
		return Grant{}, ErrAuthFailed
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
	if now.After(norm.ExpiresAt) {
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
		DiskID:             norm.DiskID,
		Branch:             norm.Branch,
		ReadOnly:           norm.ReadOnly || req.ReadOnly,
		Force:              req.Force,
		SandboxInstanceUID: norm.SandboxInstanceUID,
		WriterEpoch:        norm.WriterEpoch,
	}, nil
}

func AuthorizeRebind(grant Grant, req RebindBranchRequest, now time.Time) (EffectiveMount, error) {
	norm, err := normalizeGrant(grant)
	if err != nil {
		return EffectiveMount{}, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	if now.After(norm.ExpiresAt) {
		return EffectiveMount{}, ErrAuthExpired
	}
	if norm.SandboxInstanceUID == uuid.Nil {
		return EffectiveMount{}, ErrAuthDenied
	}
	if req.SandboxInstanceUID != uuid.Nil && req.SandboxInstanceUID != norm.SandboxInstanceUID {
		return EffectiveMount{}, ErrAuthDenied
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
	effectiveRO := norm.ReadOnly || req.ReadOnly
	if !effectiveRO && norm.WriterEpoch == 0 {
		return EffectiveMount{}, ErrAuthDenied
	}
	if effectiveRO && norm.WriterEpoch != 0 {
		return EffectiveMount{}, ErrAuthDenied
	}
	if req.WriterEpoch != 0 && req.WriterEpoch != norm.WriterEpoch {
		return EffectiveMount{}, ErrAuthDenied
	}
	return EffectiveMount{
		DiskID:             norm.DiskID,
		Branch:             norm.Branch,
		ReadOnly:           effectiveRO,
		Force:              norm.AllowForce,
		SandboxInstanceUID: norm.SandboxInstanceUID,
		WriterEpoch:        norm.WriterEpoch,
	}, nil
}
