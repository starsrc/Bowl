package api

import "time"

const (
	CommandEventStart  = "start"
	CommandEventStdout = "stdout"
	CommandEventStderr = "stderr"
	CommandEventExit   = "exit"
)

type SandboxNetworkPolicy struct {
	AllowInternetAccess bool     `json:"allow_internet_access"`
	DenyOut             []string `json:"deny_out,omitempty"`
	AllowOut            []string `json:"allow_out,omitempty"`
}

type UpdateSandboxNetworkRequest struct {
	AllowInternetAccess *bool    `json:"allow_internet_access"`
	DenyOut             []string `json:"deny_out,omitempty"`
	AllowOut            []string `json:"allow_out,omitempty"`
}

type SandboxLifecyclePolicy struct {
	OnTimeout  string `json:"on_timeout,omitempty"`
	AutoResume bool   `json:"auto_resume,omitempty"`
}

type SnapshotSandboxRequest struct {
	EnvName    string `json:"env_name,omitempty"`
	EnvVersion string `json:"env_version,omitempty"`
}

type RollbackSandboxRequest struct {
	EnvName    string `json:"env_name,omitempty"`
	EnvVersion string `json:"env_version,omitempty"`
}

type CreateSandboxRequest struct {
	EnvName         string                  `json:"env_name"`
	EnvVersion      string                  `json:"env_version,omitempty"`
	VCPU            int                     `json:"vcpu,omitempty"`
	MemoryMB        int                     `json:"memory_mb,omitempty"`
	RootfsSizeBytes int64                   `json:"rootfs_size_bytes,omitempty"`
	TTL             string                  `json:"ttl,omitempty"`
	IdleTimeout     *string                 `json:"idle_timeout,omitempty"`
	Lifecycle       *SandboxLifecyclePolicy `json:"lifecycle,omitempty"`
	Env             map[string]string       `json:"env,omitempty"`
	Metadata        map[string]string       `json:"metadata,omitempty"`
	Network         *SandboxNetworkPolicy   `json:"network,omitempty"`
}

type SandboxInfo struct {
	ID              string                 `json:"id"`
	EnvName         string                 `json:"env_name"`
	EnvVersion      string                 `json:"env_version"`
	State           string                 `json:"state"`
	ErrorReason     string                 `json:"error_reason,omitempty"`
	VCPU            int                    `json:"vcpu"`
	MemoryMB        int                    `json:"memory_mb"`
	RootfsSizeBytes int64                  `json:"rootfs_size_bytes"`
	TTL             string                 `json:"ttl,omitempty"`
	IdleTimeout     string                 `json:"idle_timeout,omitempty"`
	Lifecycle       SandboxLifecyclePolicy `json:"lifecycle"`
	Env             map[string]string      `json:"env,omitempty"`
	Metadata        map[string]string      `json:"metadata,omitempty"`
	Network         SandboxNetworkPolicy   `json:"network"`
	HostIP          string                 `json:"host_ip,omitempty"`
	AccessToken     string                 `json:"access_token,omitempty"`
	CreatedAt       time.Time              `json:"created_at"`
	LastActiveAt    time.Time              `json:"last_active_at,omitzero"`
	PausedAt        time.Time              `json:"paused_at,omitzero"`
	ExpiresAt       time.Time              `json:"expires_at,omitzero"`
}

type AddSandboxSSHKeyRequest struct {
	PublicKey string `json:"public_key"`
}

type SandboxSSHKeyInfo struct {
	ID          string    `json:"id"`
	Fingerprint string    `json:"fingerprint"`
	PublicKey   string    `json:"public_key"`
	CreatedAt   time.Time `json:"created_at"`
}

type ExecSandboxRequest struct {
	Cmd        string            `json:"cmd,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Cwd        string            `json:"cwd,omitempty"`
	User       string            `json:"user,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
}

type ExecSandboxResponse struct {
	ExitCode   int    `json:"exit_code"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
	DurationMs int64  `json:"duration_ms"`
}

type StartCommandRequest struct {
	Cmd        string            `json:"cmd,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Cwd        string            `json:"cwd,omitempty"`
	User       string            `json:"user,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Background bool              `json:"background,omitempty"`
}

type ProcessInfo struct {
	PID      int    `json:"pid"`
	Cmd      string `json:"cmd"`
	Running  bool   `json:"running"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

type CommandEvent struct {
	Type     string `json:"type"`
	PID      int    `json:"pid,omitempty"`
	Data     string `json:"data,omitempty"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

type CommandStdinRequest struct {
	Data string `json:"data,omitempty"`
	EOF  bool   `json:"eof,omitempty"`
}

type KillCommandRequest struct {
	Signal string `json:"signal,omitempty"`
}

type CreatePTYRequest struct {
	Cmd  string            `json:"cmd,omitempty"`
	Args []string          `json:"args,omitempty"`
	Env  map[string]string `json:"env,omitempty"`
	Cwd  string            `json:"cwd,omitempty"`
	User string            `json:"user,omitempty"`
	Cols uint16            `json:"cols,omitempty"`
	Rows uint16            `json:"rows,omitempty"`
}

type ResizePTYRequest struct {
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

type SandboxMetricPoint struct {
	TimestampUnix int64   `json:"timestampUnix"`
	Timestamp     string  `json:"timestamp"`
	CPUCount      int32   `json:"cpuCount"`
	CPUUsedPct    float32 `json:"cpuUsedPct"`
	MemUsed       int64   `json:"memUsed"`
	MemTotal      int64   `json:"memTotal"`
	MemCache      int64   `json:"memCache"`
	DiskUsed      int64   `json:"diskUsed"`
	DiskTotal     int64   `json:"diskTotal"`
	HostMemRSS    int64   `json:"hostMemRss,omitempty"`
	CoWDeltaBytes int64   `json:"cowDeltaBytes,omitempty"`
	GuestOOMKills uint64  `json:"guestOomKills,omitempty"`
}
