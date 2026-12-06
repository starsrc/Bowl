package guestproto

import (
	"encoding/json"
	"fmt"
)

const (
	MaxPrivilegedPort  uint32 = 1023
	DefaultControlPort uint32 = 512
	DefaultDataPort    uint32 = 513
)

const ProtocolVersion uint8 = 1

const (
	HeaderSize                 = 20
	MaxFrameBytes              = 256 * 1024
	DefaultInitialStreamWindow = 256 * 1024
	MaxStreamBufferBytes       = 512 * 1024
	MaxControlPending          = 64
	DefaultMaxProcWaits        = 24
	MaxProcWaitsLimit          = 31
)

type FrameType uint8

const (
	FrameRPCRequest FrameType = iota + 1
	FrameRPCResponse
	FrameData
	FrameWindowUpdate
	FrameStreamEOF
	FrameStreamReset
)

const (
	MethodPing             = "ping"
	MethodMountWorkspace   = "mount_workspace"
	MethodExecStart        = "exec_start"
	MethodPTYSpawn         = "pty_spawn"
	MethodPTYAttach        = "pty_attach"
	MethodPTYDetach        = "pty_detach"
	MethodPTYResize        = "pty_resize"
	MethodProcList         = "proc_list"
	MethodProcKill         = "proc_kill"
	MethodProcStdin        = "proc_stdin"
	MethodProcConnect      = "proc_connect"
	MethodProcWait         = "proc_wait"
	MethodWatchSubscribe   = "watch_subscribe"
	MethodWatchUnsubscribe = "watch_unsubscribe"
	MethodShutdown         = "shutdown"
	MethodQuiesce          = "quiesce"
	MethodThaw             = "thaw"
	MethodPostRestore      = "post_restore"
	MethodPreviewDial      = "preview_dial"
)

type RPCRequest struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

type RPCResponse struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
}

type PingRequest struct{}

type PingResponse struct {
	PID              int   `json:"pid"`
	UptimeMillis     int64 `json:"uptime_millis"`
	WorkspaceMounted bool  `json:"workspace_mounted"`
	Ready            bool  `json:"ready"`
}

type MountWorkspaceRequest struct {
	Endpoint               string `json:"endpoint"`
	Token                  string `json:"token"`
	DiskID                 string `json:"disk_id,omitempty"`
	Branch                 string `json:"branch,omitempty"`
	MountPoint             string `json:"mount_point"`
	ReadOnly               bool   `json:"read_only,omitempty"`
	Force                  bool   `json:"force,omitempty"`
	AllowOther             bool   `json:"allow_other,omitempty"`
	DirectIO               bool   `json:"direct_io,omitempty"`
	ReconnectTimeoutMillis int64  `json:"reconnect_timeout_millis,omitempty"`
}

type MountWorkspaceResponse struct {
	MountPoint string `json:"mount_point"`
	Mounted    bool   `json:"mounted"`
}

type ExecStartRequest struct {
	Command    []string `json:"command"`
	Env        []string `json:"env,omitempty"`
	WorkDir    string   `json:"work_dir,omitempty"`
	Stdin      []byte   `json:"stdin,omitempty"`
	Background bool     `json:"background,omitempty"`
}

type ExecStartResponse struct {
	ProcID         string `json:"proc_id"`
	PID            int    `json:"pid"`
	StdoutStreamID uint64 `json:"stdout_stream_id,omitempty"`
	StderrStreamID uint64 `json:"stderr_stream_id,omitempty"`
}

type PTYSpawnRequest struct {
	Command         []string `json:"command"`
	Env             []string `json:"env,omitempty"`
	WorkDir         string   `json:"work_dir,omitempty"`
	Cols            uint16   `json:"cols,omitempty"`
	Rows            uint16   `json:"rows,omitempty"`
	ScrollbackBytes int      `json:"scrollback_bytes,omitempty"`
}

type PTYSpawnResponse struct {
	PTYID string `json:"pty_id"`
	PID   int    `json:"pid"`
}

type PTYAttachRequest struct {
	PTYID            string `json:"pty_id"`
	ReplayScrollback bool   `json:"replay_scrollback,omitempty"`
}

type PTYAttachResponse struct {
	SessionID      string `json:"session_id"`
	OutputStreamID uint64 `json:"output_stream_id"`
	InputStreamID  uint64 `json:"input_stream_id"`
}

type PTYDetachRequest struct {
	PTYID     string `json:"pty_id"`
	SessionID string `json:"session_id"`
}

type PTYDetachResponse struct {
	Detached bool `json:"detached"`
}

type PTYResizeRequest struct {
	PTYID string `json:"pty_id"`
	Cols  uint16 `json:"cols"`
	Rows  uint16 `json:"rows"`
}

type PTYResizeResponse struct {
	Resized bool `json:"resized"`
}

type ProcListRequest struct{}

type ProcessInfo struct {
	ProcID     string   `json:"proc_id"`
	PID        int      `json:"pid"`
	Command    []string `json:"command"`
	State      string   `json:"state"`
	ExitCode   int      `json:"exit_code"`
	Signal     int      `json:"signal"`
	IsPTY      bool     `json:"is_pty"`
	Background bool     `json:"background"`
}

type ProcListResponse struct {
	Processes []ProcessInfo `json:"processes"`
}

type ProcKillRequest struct {
	ProcID string `json:"proc_id"`
	Signal int    `json:"signal,omitempty"`
}

type ProcKillResponse struct {
	Signaled bool `json:"signaled"`
}

type ProcStdinRequest struct {
	ProcID   string `json:"proc_id"`
	Data     []byte `json:"data,omitempty"`
	CloseEOF bool   `json:"close_eof,omitempty"`
}

type ProcStdinResponse struct {
	Written int `json:"written"`
}

type ProcConnectRequest struct {
	ProcID string `json:"proc_id"`
}

type ProcConnectResponse struct {
	ProcID         string `json:"proc_id"`
	StdoutStreamID uint64 `json:"stdout_stream_id"`
	StderrStreamID uint64 `json:"stderr_stream_id"`
}

type ProcWaitRequest struct {
	ProcID string `json:"proc_id"`
}

type ProcWaitResponse struct {
	ProcID   string `json:"proc_id"`
	PID      int    `json:"pid"`
	ExitCode int    `json:"exit_code"`
	Signal   int    `json:"signal"`
	Exited   bool   `json:"exited"`
}

type WatchSubscribeRequest struct {
	Path     string `json:"path"`
	MaxQueue int    `json:"max_queue,omitempty"`
}

type WatchSubscribeResponse struct {
	WatchID  string `json:"watch_id"`
	StreamID uint64 `json:"stream_id"`
}

type WatchEvent struct {
	Path     string `json:"path"`
	Op       string `json:"op"`
	Overflow bool   `json:"overflow,omitempty"`
}

type WatchUnsubscribeRequest struct {
	WatchID string `json:"watch_id"`
}

type WatchUnsubscribeResponse struct {
	Stopped bool `json:"stopped"`
}

type ShutdownRequest struct {
	TimeoutMillis int64 `json:"timeout_millis,omitempty"`
}

type ShutdownResponse struct {
	Accepted bool `json:"accepted"`
}

type QuiesceRequest struct {
	TimeoutMillis        int64 `json:"timeout_millis,omitempty"`
	FreezeWatchdogMillis int64 `json:"freeze_watchdog_millis,omitempty"`
}

type QuiesceResponse struct {
	Quiesced          bool     `json:"quiesced"`
	CgroupFrozen      bool     `json:"cgroup_frozen"`
	WorkspaceQuiesced bool     `json:"workspace_quiesced"`
	FSFrozen          bool     `json:"fs_frozen"`
	PinnedOpenInos    []uint64 `json:"pinned_open_inos,omitempty"`
}

type ThawRequest struct {
	TimeoutMillis int64 `json:"timeout_millis,omitempty"`
}

type ThawResponse struct {
	Thawed           bool `json:"thawed"`
	FSThawed         bool `json:"fs_thawed"`
	WorkspaceResumed bool `json:"workspace_resumed"`
	CgroupThawed     bool `json:"cgroup_thawed"`
}

type WorkspaceRebindParams struct {
	Endpoint           string `json:"endpoint,omitempty"`
	Token              string `json:"token"`
	DiskID             string `json:"disk_id,omitempty"`
	Branch             string `json:"branch,omitempty"`
	ReadOnly           bool   `json:"read_only,omitempty"`
	SandboxInstanceUID string `json:"sandbox_instance_uid,omitempty"`
	WriterEpoch        uint64 `json:"writer_epoch,omitempty"`
}

type PostRestoreRequest struct {
	Workspace         *WorkspaceRebindParams `json:"workspace,omitempty"`
	EntropySeed       []byte                 `json:"entropy_seed,omitempty"`
	VMGenID           string                 `json:"vm_gen_id,omitempty"`
	WallClockUnixNano int64                  `json:"wall_clock_unix_nano,omitempty"`
	DropCaches        bool                   `json:"drop_caches,omitempty"`
	TimeoutMillis     int64                  `json:"timeout_millis,omitempty"`
}

type PostRestoreResponse struct {
	Restored         bool   `json:"restored"`
	WorkspaceRebound bool   `json:"workspace_rebound"`
	Branch           string `json:"branch,omitempty"`
	WriterEpoch      uint64 `json:"writer_epoch,omitempty"`
	EntropyReseeded  bool   `json:"entropy_reseeded"`
	ClockSynced      bool   `json:"clock_synced"`
	CachesDropped    bool   `json:"caches_dropped"`
	CacheInvalidated bool   `json:"cache_invalidated"`
	FSThawed         bool   `json:"fs_thawed"`
	CgroupThawed     bool   `json:"cgroup_thawed"`
}

type PreviewDialRequest struct {
	Port uint16 `json:"port"`
}

type PreviewDialResponse struct {
	StreamID uint64 `json:"stream_id"`
}

func ValidatePrivilegedPort(port uint32) error {
	if port == 0 || port > MaxPrivilegedPort {
		return fmt.Errorf("%w: got %d", ErrUnprivilegedPort, port)
	}
	return nil
}
