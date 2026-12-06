package sandbox

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/computestore"
)

type PreviewVisibility string

const (
	PreviewVisibilityPrivate PreviewVisibility = computestore.PreviewVisibilityPrivate
	PreviewVisibilityToken   PreviewVisibility = computestore.PreviewVisibilityToken

	DefaultPreviewScheme = "https"
)

type CreatePreviewRequest struct {
	SandboxID  string
	Port       uint16
	Visibility PreviewVisibility
}

type PreviewRoute struct {
	PreviewID          string
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	Port               uint16
	Visibility         PreviewVisibility
	Token              string
	URL                string
	CreatedAt          time.Time
}

type guestPreviewDialer interface {
	PreviewDial(ctx context.Context, port uint16) (net.Conn, error)
}

func (m *Manager) formatPreviewURL(sandboxID string, port uint16) string {
	domain := strings.ToLower(strings.TrimSpace(m.opts.PreviewDomain))
	if domain == "" {
		return ""
	}
	scheme := m.opts.PreviewScheme
	if scheme == "" {
		scheme = DefaultPreviewScheme
	}
	return fmt.Sprintf("%s://%d-%s.%s", scheme, port, sandboxID, domain)
}

func (m *Manager) previewRouteFromRecord(rec computestore.PreviewRouteRecord) PreviewRoute {
	return PreviewRoute{
		PreviewID:          rec.PreviewID,
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		Port:               rec.Port,
		Visibility:         PreviewVisibility(rec.Visibility),
		Token:              rec.Token,
		URL:                m.formatPreviewURL(rec.SandboxID, rec.Port),
		CreatedAt:          rec.CreatedAt,
	}
}

func generatePreviewToken() (string, error) {
	buf, err := randomSecret(32)
	if err != nil {
		return "", fmt.Errorf("generate preview token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func (m *Manager) CreatePreview(ctx context.Context, req CreatePreviewRequest) (PreviewRoute, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PreviewRoute{}, err
	}

	sandboxID := strings.TrimSpace(req.SandboxID)
	if sandboxID == "" {
		return PreviewRoute{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	if req.Port == 0 {
		return PreviewRoute{}, fmt.Errorf("%w: port must be between 1 and 65535", ErrInvalidRequest)
	}
	if strings.TrimSpace(m.opts.PreviewDomain) == "" {
		return PreviewRoute{}, ErrPreviewDisabled
	}

	visibility := PreviewVisibility(strings.ToLower(strings.TrimSpace(string(req.Visibility))))
	if visibility == "" {
		visibility = m.opts.PreviewDefaultVisibility
	}
	switch visibility {
	case PreviewVisibilityPrivate, PreviewVisibilityToken:
	default:
		return PreviewRoute{}, fmt.Errorf("%w: invalid preview visibility %q", ErrInvalidRequest, req.Visibility)
	}

	inst, err := m.runningInstanceOrStateErr(ctx, sandboxID)
	if err != nil {
		return PreviewRoute{}, err
	}

	var token string
	if visibility == PreviewVisibilityToken {
		token, err = generatePreviewToken()
		if err != nil {
			return PreviewRoute{}, err
		}
	}

	rec, err := m.opts.ComputeStore.PutPreviewRoute(ctx, computestore.PreviewRouteRecord{
		SandboxID:          inst.sandboxID,
		SandboxInstanceUID: inst.instanceUID,
		Port:               req.Port,
		Visibility:         string(visibility),
		Token:              token,
	})
	if err != nil {
		return PreviewRoute{}, err
	}
	return m.previewRouteFromRecord(rec), nil
}

func (m *Manager) ResolvePreview(ctx context.Context, sandboxID string, port uint16) (PreviewRoute, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PreviewRoute{}, err
	}
	rec, err := m.opts.ComputeStore.GetPreviewRoute(ctx, sandboxID, port)
	if err != nil {
		if errors.Is(err, computestore.ErrPreviewNotFound) {
			return PreviewRoute{}, ErrPreviewNotFound
		}
		if errors.Is(err, computestore.ErrInvalidRequest) {
			return PreviewRoute{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
		}
		return PreviewRoute{}, err
	}
	return m.previewRouteFromRecord(rec), nil
}

func (m *Manager) ListPreviews(ctx context.Context, sandboxID string) ([]PreviewRoute, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	recs, err := m.opts.ComputeStore.ListPreviewRoutes(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	out := make([]PreviewRoute, 0, len(recs))
	for i := range recs {
		out = append(out, m.previewRouteFromRecord(recs[i]))
	}
	return out, nil
}

func (m *Manager) DeletePreview(ctx context.Context, previewID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := m.opts.ComputeStore.DeletePreviewRoute(ctx, previewID); err != nil {
		if errors.Is(err, computestore.ErrPreviewNotFound) {
			return ErrPreviewNotFound
		}
		if errors.Is(err, computestore.ErrInvalidRequest) {
			return fmt.Errorf("%w: %w", ErrInvalidRequest, err)
		}
		return err
	}
	return nil
}

func (m *Manager) DialPreviewByInstanceUID(ctx context.Context, instanceUID uuid.UUID, port uint16) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if instanceUID == uuid.Nil {
		return nil, fmt.Errorf("%w: sandbox_instance_uid must not be nil", ErrInvalidRequest)
	}
	if port == 0 {
		return nil, fmt.Errorf("%w: port must be between 1 and 65535", ErrInvalidRequest)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrManagerClosed
	}
	var matched *activeSandbox
	for _, inst := range m.active {
		if inst.instanceUID == instanceUID {
			matched = inst
			break
		}
	}
	m.mu.Unlock()

	if matched == nil {
		rec, err := m.opts.ComputeStore.Get(ctx, instanceUID)
		if err == nil {
			m.mu.Lock()
			cur := m.active[rec.SandboxID]
			m.mu.Unlock()
			if cur != nil && cur.instanceUID != instanceUID {
				return nil, fmt.Errorf("%w: sandbox %s is running instance %s, not %s", ErrInstanceUIDMismatch, rec.SandboxID, cur.instanceUID, instanceUID)
			}
			return nil, fmt.Errorf("%w: sandbox %s instance %s is %s", ErrSandboxNotRunning, rec.SandboxID, instanceUID, rec.State)
		}
		if routes, listErr := m.opts.ComputeStore.ListPreviewRoutes(ctx, ""); listErr == nil {
			for i := range routes {
				if routes[i].SandboxInstanceUID != instanceUID {
					continue
				}
				m.mu.Lock()
				cur := m.active[routes[i].SandboxID]
				m.mu.Unlock()
				if cur != nil && cur.instanceUID != instanceUID {
					return nil, fmt.Errorf("%w: sandbox %s is running instance %s, not %s", ErrInstanceUIDMismatch, routes[i].SandboxID, cur.instanceUID, instanceUID)
				}
			}
		}
		return nil, fmt.Errorf("%w: sandbox instance %s is not running", ErrSandboxNotRunning, instanceUID)
	}

	if matched.guest == nil {
		return nil, fmt.Errorf("%w: sandbox %s guest client unavailable", ErrSandboxNotRunning, matched.sandboxID)
	}
	matched.touchActivity(m.now())

	dialer, ok := any(matched.guest).(guestPreviewDialer)
	if !ok {
		return nil, fmt.Errorf("%w: guest client does not support preview dial", ErrPreviewDisabled)
	}
	return dialer.PreviewDial(ctx, port)
}
