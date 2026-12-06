package e2b

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
)

const (
	DefaultMaxFileBytes      int64 = 16 << 20
	DefaultMaxExecBytes      int64 = 4 << 20
	DefaultMaxJSONBodyBytes  int64 = 1 << 20
	DefaultSandboxTimeout          = 300 * time.Second
	MaxSandboxTimeoutSeconds       = 86400
)

var (
	_ Backend        = (*sandbox.Manager)(nil)
	_ WorkspaceStore = (*disk.NodeStore)(nil)
)

type Backend interface {
	CreateSandbox(ctx context.Context, req sandbox.CreateSandboxRequest) (sandbox.Info, error)
	GetSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
	ListSandboxes(ctx context.Context) ([]sandbox.Info, error)
	DeleteSandbox(ctx context.Context, req sandbox.DeleteSandboxRequest) error
	HibernateSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
	WakeSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
	Exec(ctx context.Context, sandboxID string, req sandbox.ExecRequest, stdout, stderr io.Writer) (guestproto.ProcWaitResponse, error)
	CreatePreview(ctx context.Context, req sandbox.CreatePreviewRequest) (sandbox.PreviewRoute, error)
	ResolvePreview(ctx context.Context, sandboxID string, port uint16) (sandbox.PreviewRoute, error)
}

type WorkspaceStore interface {
	WithDisk(ctx context.Context, diskID uuid.UUID, fn func(*disk.DiskStore) error) error
}

type HandlerOptions struct {
	Backend        Backend
	Workspace      WorkspaceStore
	Authenticator  *httpauth.Authenticator
	MaxFileBytes   int64
	MaxExecBytes   int64
	DefaultTimeout time.Duration
	Now            func() time.Time
	Logger         *slog.Logger
}

type ErrorResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type CreateSandboxRequest struct {
	TemplateID          string            `json:"templateID"`
	Timeout             int               `json:"timeout,omitempty"`
	Metadata            map[string]string `json:"metadata,omitempty"`
	EnvVars             map[string]string `json:"envVars,omitempty"`
	AllowInternetAccess *bool             `json:"allowInternetAccess,omitempty"`
	Secure              *bool             `json:"secure,omitempty"`
	Alias               string            `json:"alias,omitempty"`
}

type SandboxResponse struct {
	SandboxID  string            `json:"sandboxID"`
	TemplateID string            `json:"templateID"`
	ClientID   string            `json:"clientID"`
	Alias      string            `json:"alias,omitempty"`
	StartedAt  time.Time         `json:"startedAt"`
	EndAt      time.Time         `json:"endAt"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	State      string            `json:"state"`
}

type SetTimeoutRequest struct {
	Timeout int `json:"timeout"`
}

type ResumeSandboxRequest struct {
	Timeout int `json:"timeout,omitempty"`
}

type RunCommandRequest struct {
	Cmd  string            `json:"cmd"`
	Args []string          `json:"args,omitempty"`
	Envs map[string]string `json:"envs,omitempty"`
	Cwd  string            `json:"cwd,omitempty"`
}

type RunCommandResponse struct {
	ExitCode int    `json:"exitCode"`
	Stdout   string `json:"stdout"`
	Stderr   string `json:"stderr"`
}

type WriteFileResponse struct {
	Path string `json:"path"`
	Size int    `json:"size"`
}

type PreviewResponse struct {
	URL        string `json:"url"`
	Port       uint16 `json:"port"`
	SandboxID  string `json:"sandboxID"`
	Visibility string `json:"visibility"`
	Token      string `json:"token,omitempty"`
}
