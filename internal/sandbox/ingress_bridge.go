package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
)

const (
	defaultIngressRateBytesPerSec = 50 << 20
	defaultIngressTokenTTL        = 15 * time.Minute
	ingressHandshakeMaxLineBytes  = 64
	ingressHandshakeTimeout       = 5 * time.Second
)

func newIngressBucket(bytesPerSec int64) *ratelimit.TokenBucket {
	if bytesPerSec <= 0 {
		return nil
	}
	burst := max(float64(bytesPerSec)/10, float64(64<<10))
	burst = min(burst, float64(bytesPerSec))
	return ratelimit.NewBucket(float64(bytesPerSec), burst)
}

func (m *Manager) IngressDialer() ingress.GuestDialer {
	return ingress.GuestDialerFunc(func(ctx context.Context, sandboxID string, guestPort uint16) (net.Conn, error) {
		return m.DialIngress(ctx, SandboxID(sandboxID), guestPort)
	})
}

func (m *Manager) MintIngressToken(ctx context.Context, id SandboxID, ttl time.Duration) (IngressToken, error) {
	if ctx == nil {
		return IngressToken{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return IngressToken{}, err
	}
	inst, err := m.getInstance(ctx, id)
	if err != nil {
		return IngressToken{}, err
	}

	inst.commitMu.Lock()
	destroyed := inst.destroyed
	inst.commitMu.Unlock()
	if destroyed {
		return IngressToken{}, ErrNotRunning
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
		return IngressToken{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	return IngressToken{
		Token:        tok,
		ExpiresAt:    expiresAt,
		SandboxID:    inst.id,
		ExposedPorts: slices.Clone(inst.exposedPorts),
	}, nil
}

func (m *Manager) DialIngress(ctx context.Context, id SandboxID, guestPort uint16) (net.Conn, error) {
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
	inst.commitMu.Lock()
	destroyed := inst.destroyed
	inst.commitMu.Unlock()
	if destroyed {
		return nil, ErrNotRunning
	}

	if guestPort == 0 || uint32(guestPort) == agentproto.DefaultPort || uint32(guestPort) == agentproto.IngressPort || uint32(guestPort) == inst.agentPort {
		return nil, fmt.Errorf("%w: port %d", ErrPortNotExposed, guestPort)
	}
	if _, ok := inst.exposedPortSet[guestPort]; !ok {
		return nil, fmt.Errorf("%w: port %d", ErrPortNotExposed, guestPort)
	}

	conn, err := inst.vm.DialGuest(ctx, agentproto.IngressPort)
	if err != nil {
		return nil, err
	}

	if err := handshakeIngressBridge(ctx, conn, guestPort); err != nil {
		_ = conn.Close()
		return nil, err
	}

	if inst.ingressLimiter != nil {
		return ratelimit.NewConn(conn, inst.ingressLimiter, inst.ingressLimiter), nil
	}
	return conn, nil
}

func handshakeIngressBridge(ctx context.Context, conn net.Conn, guestPort uint16) error {
	deadline := time.Now().Add(ingressHandshakeTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)

	stopWatch := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-ctx.Done():
			_ = conn.SetDeadline(time.Now())
		case <-stopWatch:
		}
	})
	defer func() {
		close(stopWatch)
		wg.Wait()
		_ = conn.SetDeadline(time.Time{})
	}()

	cmd := fmt.Sprintf("OPEN %d\n", guestPort)
	if _, err := io.WriteString(conn, cmd); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: write open: %v", ErrIngressHandshake, err)
	}

	line, err := readLineExactBounded(conn, ingressHandshakeMaxLineBytes)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: read response: %v", ErrIngressHandshake, err)
	}
	trimmed := strings.TrimRight(line, "\r\n")
	if trimmed != "OK" {
		return fmt.Errorf("%w: %q", ErrIngressHandshake, trimmed)
	}
	return nil
}

func readLineExactBounded(r io.Reader, limit int) (string, error) {
	var (
		b   [1]byte
		out []byte
	)
	for len(out) < limit {
		n, err := r.Read(b[:])
		if n > 0 {
			out = append(out, b[0])
			if b[0] == '\n' {
				return string(out), nil
			}
		}
		if err != nil {
			return string(out), err
		}
	}
	return string(out), errors.New("handshake line too long")
}
