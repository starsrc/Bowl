package agentproto

const (
	VsockControlPort uint32 = 49983
	VsockCIDGuest    uint32 = 3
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
