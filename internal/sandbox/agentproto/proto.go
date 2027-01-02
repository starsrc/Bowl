package agentproto

import "errors"

const (
	VsockControlPort uint32 = 49983
	VsockCIDGuest    uint32 = 3

	EventStart  = "start"
	EventStdout = "stdout"
	EventStderr = "stderr"
	EventExit   = "exit"
)

var (
	ErrNotFound     = errors.New("agentproto: not found")
	ErrInvalidInput = errors.New("agentproto: invalid input")
)

type GuestNetConfig struct {
	IP         string   `json:"ip"`
	Gateway    string   `json:"gateway"`
	DNSServers []string `json:"dns_servers"`
}

type InitRequest struct {
	SandboxID    string            `json:"sandbox_id"`
	UnixTimeNano int64             `json:"unix_time_nano"`
	Env          map[string]string `json:"env"`
	Workdir      string            `json:"workdir"`
	User         string            `json:"user"`
	Network      *GuestNetConfig   `json:"network,omitempty"`
}

type ExecRequest struct {
	Cmd        string            `json:"cmd,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Cwd        string            `json:"cwd,omitempty"`
	User       string            `json:"user,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
}

type ExecResponse struct {
	ExitCode   int    `json:"exit_code"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
	DurationMs int64  `json:"duration_ms"`
}

type CommandRequest struct {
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

type StdinRequest struct {
	Data string `json:"data,omitempty"`
	EOF  bool   `json:"eof,omitempty"`
}

type KillRequest struct {
	Signal string `json:"signal,omitempty"`
}

type PTYRequest struct {
	Cmd  string            `json:"cmd,omitempty"`
	Args []string          `json:"args,omitempty"`
	Env  map[string]string `json:"env,omitempty"`
	Cwd  string            `json:"cwd,omitempty"`
	User string            `json:"user,omitempty"`
	Cols uint16            `json:"cols,omitempty"`
	Rows uint16            `json:"rows,omitempty"`
}

type PTYResizeRequest struct {
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

type GuestMetrics struct {
	CPUCount      int32   `json:"cpu_count"`
	CPUUsedPct    float32 `json:"cpu_used_pct"`
	MemUsed       int64   `json:"mem_used"`
	MemTotal      int64   `json:"mem_total"`
	MemCache      int64   `json:"mem_cache"`
	DiskUsed      int64   `json:"disk_used"`
	DiskTotal     int64   `json:"disk_total"`
	GuestOOMKills uint64  `json:"guest_oom_kills"`
}
