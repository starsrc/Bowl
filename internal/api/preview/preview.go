package preview

import (
	"context"
	"errors"
	"log/slog"
	"net"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/api/httpauth"
)

type Visibility string

const (
	VisibilityPrivate Visibility = "private"
	VisibilityToken   Visibility = "token"

	HeaderPreviewToken        = "X-Bowl-Preview-Token"
	CookiePreviewToken        = "bowl_preview_token"
	QueryPreviewToken         = "token"
	HeaderExpectedInstanceUID = "X-Bowl-Expected-Instance-UID"
	HeaderSandboxInstanceUID  = "X-Bowl-Sandbox-Instance-UID"
)

var (
	ErrPreviewNotFound     = errors.New("preview route not found")
	ErrSandboxNotRunning   = errors.New("sandbox is not running")
	ErrInstanceUIDMismatch = errors.New("sandbox instance uid mismatch")
	ErrInvalidDomain       = errors.New("invalid preview domain")
)

type Route struct {
	PreviewID          string
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	Port               uint16
	Visibility         Visibility
	Token              string
	URL                string
}

type Backend interface {
	ResolvePreview(ctx context.Context, sandboxID string, port uint16) (Route, error)
	DialPreviewByInstanceUID(ctx context.Context, instanceUID uuid.UUID, port uint16) (net.Conn, error)
}

type HandlerOptions struct {
	PreviewDomain      string
	ControlPlaneDomain string
	Backend            Backend
	Authenticator      *httpauth.Authenticator
	Logger             *slog.Logger
}
