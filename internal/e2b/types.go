package e2b

import (
	"context"
	"errors"
	"time"
)

const DefaultClientID = "bowl"

var (
	ErrNotFound     = errors.New("e2b: sandbox not found")
	ErrInvalidInput = errors.New("e2b: invalid input")
	ErrNotSupported = errors.New("e2b: operation not supported")
)

type CreateSandboxInput struct {
	ImageRef            string
	VCPUCount           int
	MemSizeMiB          int
	Env                 []string
	AllowInternetAccess bool
	AllowAllPorts       bool
	EnvdAccessToken     string
	TrafficAccessToken  string
	AllowPublicTraffic  bool
}

type CreateSandboxOutput struct {
	SandboxID  string
	VolumeID   string
	VCPUCount  int
	MemSizeMiB int
	StartedAt  time.Time
}

type SandboxBackend interface {
	CreateSandbox(ctx context.Context, in CreateSandboxInput) (CreateSandboxOutput, error)
	DestroySandbox(ctx context.Context, sandboxID string) error
	DeleteVolume(ctx context.Context, volumeID string) error
	IsRunning(ctx context.Context, sandboxID string) (bool, error)
}

type SandboxRecord struct {
	SandboxID          string
	TemplateID         string
	Alias              string
	Metadata           map[string]string
	EnvdAccessToken    string
	TrafficAccessToken string
	AllowPublicTraffic bool
	VCPUCount          int
	MemSizeMiB         int
	DiskSizeMiB        int
	EphemeralVolumeID  string
	CreatedAt          time.Time
	ExpiresAt          time.Time
	Running            bool
}

type RecordStore interface {
	Upsert(ctx context.Context, rec SandboxRecord) error
	Get(ctx context.Context, sandboxID string) (SandboxRecord, error)
	List(ctx context.Context) ([]SandboxRecord, error)
	UpdateExpiry(ctx context.Context, sandboxID string, expiresAt time.Time) (bool, error)
	ListExpired(ctx context.Context, now time.Time) ([]SandboxRecord, error)
	Delete(ctx context.Context, sandboxID string) (bool, error)
}

type ListFilter struct {
	Metadata     map[string]string
	States       []string
	Template     string
	Order        string
	StartedAfter *time.Time
	Limit        int
	NextToken    string
}

type ListResult struct {
	Sandboxes    []ListedSandbox
	TotalRunning int
	NextToken    string
}

type APIError struct {
	Code      int    `json:"code"`
	Message   string `json:"message"`
	ErrorCode string `json:"error_code,omitempty"`
}

type CreateSandboxNetwork struct {
	AllowPublicTraffic *bool `json:"allowPublicTraffic,omitempty"`
}

type CreateSandboxRequest struct {
	TemplateID          string                `json:"templateID"`
	Timeout             *int                  `json:"timeout,omitempty"`
	CPUCount            int                   `json:"cpuCount,omitempty"`
	MemoryMB            int                   `json:"memoryMB,omitempty"`
	Metadata            map[string]string     `json:"metadata,omitempty"`
	EnvVars             map[string]string     `json:"envVars,omitempty"`
	AllowInternetAccess *bool                 `json:"allow_internet_access,omitempty"`
	Network             *CreateSandboxNetwork `json:"network,omitempty"`
	Secure              *bool                 `json:"secure,omitempty"`
}

type SandboxConnectResponse struct {
	TemplateID         string `json:"templateID"`
	SandboxID          string `json:"sandboxID"`
	ClientID           string `json:"clientID"`
	EnvdVersion        string `json:"envdVersion"`
	Alias              string `json:"alias,omitempty"`
	EnvdAccessToken    string `json:"envdAccessToken,omitempty"`
	TrafficAccessToken string `json:"trafficAccessToken,omitempty"`
	Domain             string `json:"domain,omitempty"`
	CPUCount           int    `json:"cpuCount,omitempty"`
	MemoryMB           int    `json:"memoryMB,omitempty"`
}

type ListedSandbox struct {
	TemplateID             string            `json:"templateID"`
	SandboxID              string            `json:"sandboxID"`
	ClientID               string            `json:"clientID"`
	StartedAt              string            `json:"startedAt"`
	EndAt                  string            `json:"endAt"`
	CPUCount               int               `json:"cpuCount"`
	MemoryMB               int               `json:"memoryMB"`
	DiskSizeMB             int               `json:"diskSizeMB"`
	State                  string            `json:"state"`
	EnvdVersion            string            `json:"envdVersion"`
	PausedRetentionSeconds *int64            `json:"pausedRetentionSeconds"`
	ExpiresAt              *string           `json:"expiresAt"`
	Alias                  string            `json:"alias,omitempty"`
	Metadata               map[string]string `json:"metadata,omitempty"`
}

type SandboxDetail struct {
	ListedSandbox
	EnvdAccessToken string `json:"envdAccessToken,omitempty"`
	Domain          string `json:"domain,omitempty"`
}

type TimeoutRequest struct {
	Timeout *int `json:"timeout"`
}

type ConnectRequest struct {
	Timeout *int `json:"timeout,omitempty"`
}

type TemplateInfo struct {
	TemplateID    string   `json:"templateID"`
	BuildID       string   `json:"buildID"`
	CPUCount      int      `json:"cpuCount"`
	MemoryMB      int      `json:"memoryMB"`
	DiskSizeMB    int      `json:"diskSizeMB"`
	Public        bool     `json:"public"`
	Aliases       []string `json:"aliases"`
	Names         []string `json:"names"`
	CreatedAt     string   `json:"createdAt"`
	UpdatedAt     string   `json:"updatedAt"`
	CreatedBy     *string  `json:"createdBy"`
	LastSpawnedAt *string  `json:"lastSpawnedAt"`
	SpawnCount    int      `json:"spawnCount"`
	BuildCount    int      `json:"buildCount"`
	EnvdVersion   string   `json:"envdVersion"`
	BuildStatus   string   `json:"buildStatus"`
	IsDefault     bool     `json:"isDefault,omitempty"`
	Description   string   `json:"description,omitempty"`
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
