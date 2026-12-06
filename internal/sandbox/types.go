package sandbox

import (
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
)

const (
	DefaultRootFSBytes         uint64 = 1 << 30
	DefaultRootFSMaxBytes      uint64 = 1 << 30
	DefaultWorkspaceMaxBytes   uint64 = 1 << 30
	DefaultWorkspaceMountPoint        = "/workspace"
	DefaultWorkspaceGrantTTL          = 10 * time.Minute
	DefaultGuestCID            uint32 = 3
	DefaultBootArgs                   = "console=ttyS0 reboot=k panic=1 pci=off"
	DefaultMaxProcWaitsPerVM          = guestproto.DefaultMaxProcWaits
	MaxProcWaitsPerVMLimit            = guestproto.MaxProcWaitsLimit
	DefaultGuestReadyTimeout          = 15 * time.Second
	DefaultShutdownGracePeriod        = 3 * time.Second
	DefaultRollbackTimeout            = 10 * time.Second
)

type ManagerOptions struct {
	Node                     *disk.NodeStore
	BlkManager               *blk.Manager
	ComputeStore             *computestore.Store
	Driver                   *firecracker.Driver
	FirecrackerBin           string
	JailerBin                string
	KernelPath               string
	InitrdPath               string
	BaseEROFSPath            string
	BaseMountMode            string
	CPUTemplatePolicy        string
	ChrootBaseDir            string
	ParentCgroup             string
	CgroupRoot               string
	BootArgs                 string
	DefaultVCPUs             int
	DefaultMemMiB            int
	GuestCID                 uint32
	DefaultRootFSBytes       uint64
	DefaultRootFSMaxBytes    uint64
	DefaultWorkspaceMaxBytes uint64
	WorkspaceMountPoint      string
	WorkspaceGrantTTL        time.Duration
	MaxProcWaitsPerVM        int
	GuestReadyTimeout        time.Duration
	ShutdownGracePeriod      time.Duration
	RollbackTimeout          time.Duration
	Logger                   *slog.Logger
	Now                      func() time.Time
}

type CreateSandboxRequest struct {
	SandboxID           string
	RootFSDiskID        uuid.UUID
	RootFSBranch        string
	RootFSBytes         uint64
	RootFSMaxBytes      uint64
	WorkspaceDiskID     uuid.UUID
	WorkspaceBranch     string
	WorkspaceMaxBytes   uint64
	WorkspaceReadOnly   bool
	WorkspaceMountPoint string
	VCPUs               int
	MemSizeMiB          int
}

type DeleteSandboxRequest struct {
	SandboxID        string
	ForceDeleteDisks bool
}

type Info struct {
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	State              computestore.SandboxState
	RootFSDiskID       uuid.UUID
	RootFSBranch       string
	OwnsRootFSDisk     bool
	WorkspaceDiskID    uuid.UUID
	WorkspaceBranch    string
	OwnsWorkspaceDisk  bool
	JailerUID          uint32
	JailerGID          uint32
	UblkDevID          *int32
	VMPID              int
	CreatedAt          time.Time
	UpdatedAt          time.Time
	LastError          string
}

type ExecRequest struct {
	Command    []string
	Env        []string
	WorkDir    string
	Stdin      []byte
	Background bool
}

var _ slog.LogValuer = ExecRequest{}

func (r ExecRequest) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("command_argc", len(r.Command)),
		slog.Any("env_keys", redactedEnvKeys(r.Env)),
		slog.String("work_dir", r.WorkDir),
		slog.Int("stdin_bytes", len(r.Stdin)),
		slog.Bool("background", r.Background),
	)
}

type PTYSpawnRequest struct {
	Command         []string
	Env             []string
	WorkDir         string
	Cols            uint16
	Rows            uint16
	ScrollbackBytes int
}

var _ slog.LogValuer = PTYSpawnRequest{}

func (r PTYSpawnRequest) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("command_argc", len(r.Command)),
		slog.Any("env_keys", redactedEnvKeys(r.Env)),
		slog.String("work_dir", r.WorkDir),
		slog.Uint64("cols", uint64(r.Cols)),
		slog.Uint64("rows", uint64(r.Rows)),
		slog.Int("scrollback_bytes", r.ScrollbackBytes),
	)
}

type ProcStdinRequest struct {
	ProcID   string
	Data     []byte
	CloseEOF bool
}

var _ slog.LogValuer = ProcStdinRequest{}

func (r ProcStdinRequest) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("proc_id", r.ProcID),
		slog.Int("data_bytes", len(r.Data)),
		slog.Bool("close_eof", r.CloseEOF),
	)
}

func redactedEnvKeys(env []string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for _, entry := range env {
		key, _, hasEq := strings.Cut(entry, "=")
		if hasEq && key != "" {
			keys = append(keys, key)
		} else {
			keys = append(keys, "[REDACTED]")
		}
	}
	return keys
}

func infoFromRecord(rec computestore.SandboxRecord) Info {
	var ublkCopy *int32
	if rec.UblkDevID != nil {
		v := *rec.UblkDevID
		ublkCopy = &v
	}
	return Info{
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		State:              rec.State,
		RootFSDiskID:       rec.RootFSDiskID,
		RootFSBranch:       rec.RootFSBranch,
		OwnsRootFSDisk:     rec.OwnsRootFSDisk,
		WorkspaceDiskID:    rec.WorkspaceDiskID,
		WorkspaceBranch:    rec.WorkspaceBranch,
		OwnsWorkspaceDisk:  rec.OwnsWorkspaceDisk,
		JailerUID:          rec.JailerUID,
		JailerGID:          rec.JailerGID,
		UblkDevID:          ublkCopy,
		VMPID:              rec.VMPID,
		CreatedAt:          rec.CreatedAt,
		UpdatedAt:          rec.UpdatedAt,
		LastError:          rec.LastError,
	}
}
