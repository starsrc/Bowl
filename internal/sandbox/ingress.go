package sandbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
)

const (
	defaultIngressRateBytesPerSec = 50 << 20
	defaultIngressTokenTTL        = 15 * time.Minute
)

type IngressOptions struct {
	Public         bool
	AuthSecret     []byte
	MaxConns       int
	MaxBytesPerSec int64
}

type IngressSummary struct {
	Public         bool
	MaxConns       int
	MaxBytesPerSec int64
}

type IngressToken struct {
	Token        string
	ExpiresAt    time.Time
	SandboxID    ID
	ExposedPorts []uint16
}

type preparedIngressRoute struct {
	hasRoute   bool
	route      ingress.Route
	summary    *IngressSummary
	authSecret []byte
}

func isReservedGuestPort(port uint16, agentPort uint32) bool {
	return port == 0 ||
		uint32(port) == agentproto.DefaultPort ||
		uint32(port) == agentproto.IngressPort ||
		uint32(port) == agentPort
}

func validateExposedPorts(ports []uint16, agentPort uint32) ([]uint16, map[uint16]struct{}, error) {
	if agentPort == 0 {
		agentPort = agentproto.DefaultPort
	}
	if len(ports) == 0 {
		return nil, nil, nil
	}
	set := make(map[uint16]struct{}, len(ports))
	out := make([]uint16, 0, len(ports))
	for _, p := range ports {
		if isReservedGuestPort(p, agentPort) {
			return nil, nil, fmt.Errorf("%w: port %d cannot be exposed", ErrInvalidInput, p)
		}
		if _, dup := set[p]; !dup {
			set[p] = struct{}{}
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out, set, nil
}

func (m *Manager) prepareIngressRoute(id ID, opts *IngressOptions, exposedPorts []uint16, exposedPortSet map[uint16]struct{}) (preparedIngressRoute, error) {
	if opts != nil && m.ingressStore == nil {
		return preparedIngressRoute{}, fmt.Errorf("%w: ingress options specified but Manager.Ingress is nil", ErrInvalidInput)
	}
	if opts != nil && len(exposedPorts) == 0 {
		return preparedIngressRoute{}, fmt.Errorf("%w: ingress options require at least one exposed port", ErrInvalidInput)
	}
	if m.ingressStore != nil && len(exposedPorts) > 0 && opts == nil {
		return preparedIngressRoute{}, fmt.Errorf("%w: exposed ports require Ingress options when Manager.Ingress is configured", ErrInvalidInput)
	}
	if opts == nil {
		return preparedIngressRoute{}, nil
	}

	authSecret := slices.Clone(opts.AuthSecret)
	if !opts.Public && len(authSecret) == 0 {
		authSecret = make([]byte, ingress.MinAuthSecretBytes)
		if _, err := rand.Read(authSecret); err != nil {
			return preparedIngressRoute{}, fmt.Errorf("sandbox: generate ingress auth secret: %w", err)
		}
	}
	route := ingress.Route{
		SandboxID:      string(id),
		ExposedPorts:   exposedPortSet,
		Public:         opts.Public,
		AuthSecret:     authSecret,
		MaxConns:       opts.MaxConns,
		MaxBytesPerSec: opts.MaxBytesPerSec,
	}
	if err := ingress.ValidateRoute(route); err != nil {
		return preparedIngressRoute{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	effectiveMaxConns := route.MaxConns
	if effectiveMaxConns == 0 {
		effectiveMaxConns = ingress.DefaultMaxConns
	}
	summary := &IngressSummary{
		Public:         route.Public,
		MaxConns:       effectiveMaxConns,
		MaxBytesPerSec: route.MaxBytesPerSec,
	}
	var savedSecret []byte
	if !route.Public {
		savedSecret = slices.Clone(authSecret)
	}
	return preparedIngressRoute{
		hasRoute:   true,
		route:      route,
		summary:    summary,
		authSecret: savedSecret,
	}, nil
}

func newIngressBucket(bytesPerSec int64) *ratelimit.Bucket {
	if bytesPerSec <= 0 {
		return nil
	}
	burst := max(float64(bytesPerSec)/10, float64(64<<10))
	burst = min(burst, float64(bytesPerSec))
	return ratelimit.NewBucket(float64(bytesPerSec), burst)
}

func (m *Manager) runningInstance(ctx context.Context, id ID) (*instance, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return nil, err
	}
	if inst.isDestroyed() {
		return nil, ErrNotRunning
	}
	return inst, nil
}

func (m *Manager) IngressDialer() ingress.GuestDialer {
	return ingress.GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		return m.DialIngress(ctx, ID(sandboxID), guestPort)
	})
}

func (m *Manager) MintIngressToken(ctx context.Context, id ID, ttl time.Duration) (IngressToken, error) {
	inst, err := m.runningInstance(ctx, id)
	if err != nil {
		return IngressToken{}, err
	}
	if len(inst.exposedPorts) == 0 || inst.ingressSummary == nil {
		return IngressToken{}, fmt.Errorf("%w: sandbox %s does not have ingress configured", ErrInvalidInput, id)
	}
	if inst.ingressSummary.Public {
		return IngressToken{}, fmt.Errorf("%w: sandbox %s ingress is public", ErrInvalidInput, id)
	}
	if len(inst.ingressAuthSecret) < ingress.MinAuthSecretBytes {
		return IngressToken{}, fmt.Errorf("%w: sandbox %s has no private ingress auth secret", ErrInvalidInput, id)
	}

	if ttl <= 0 {
		ttl = defaultIngressTokenTTL
	}
	now := time.Now().UTC()
	expiresAt := now.Add(ttl).Truncate(time.Second)
	if !expiresAt.After(now) {
		expiresAt = now.Truncate(time.Second).Add(time.Second)
	}

	tok, err := ingress.SignToken(inst.ingressAuthSecret, string(inst.id), expiresAt)
	if err != nil {
		return IngressToken{}, wrapSubpackageErr("mint ingress token", err)
	}
	return IngressToken{
		Token:        tok,
		ExpiresAt:    expiresAt,
		SandboxID:    inst.id,
		ExposedPorts: slices.Clone(inst.exposedPorts),
	}, nil
}

func (m *Manager) DialIngress(ctx context.Context, id ID, guestPort uint16) (net.Conn, error) {
	inst, err := m.runningInstance(ctx, id)
	if err != nil {
		return nil, err
	}
	if isReservedGuestPort(guestPort, inst.agentPort) {
		return nil, fmt.Errorf("%w: port %d", ErrPortNotExposed, guestPort)
	}
	if _, ok := inst.exposedPortSet[guestPort]; !ok {
		return nil, fmt.Errorf("%w: port %d", ErrPortNotExposed, guestPort)
	}

	conn, err := inst.vm.DialGuest(ctx, agentproto.IngressPort)
	if err != nil {
		return nil, wrapSubpackageErr("dial ingress", err)
	}

	if err := agentproto.HandshakeIngress(ctx, conn, guestPort); err != nil {
		_ = conn.Close()
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", ErrIngressHandshake, err)
	}

	if inst.ingressLimiter != nil {
		return ratelimit.NewConn(conn, inst.ingressLimiter, inst.ingressLimiter), nil
	}
	return conn, nil
}
