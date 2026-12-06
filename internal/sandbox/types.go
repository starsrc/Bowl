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
	"github.com/starsrc/bowl/internal/uffd"
)

const (
	DefaultRootFSBytes            uint64 = 1 << 30
	DefaultRootFSMaxBytes         uint64 = 1 << 30
	DefaultWorkspaceMaxBytes      uint64 = 1 << 30
	DefaultWorkspaceMountPoint           = "/workspace"
	DefaultWorkspaceGrantTTL             = 10 * time.Minute
	DefaultGuestCID               uint32 = 3
	DefaultBootArgs                      = "console=ttyS0 reboot=k panic=1 pci=off"
	DefaultMaxProcWaitsPerVM             = guestproto.DefaultMaxProcWaits
	MaxProcWaitsPerVMLimit               = guestproto.MaxProcWaitsLimit
	DefaultGuestReadyTimeout             = 15 * time.Second
	DefaultShutdownGracePeriod           = 3 * time.Second
	DefaultRollbackTimeout               = 10 * time.Second
	DefaultMaxForkFanout                 = 16
	MaxForkFanoutCap                     = 32
	DefaultIdleTimeout                   = 5 * time.Minute
	DefaultIdleReaperInterval            = 5 * time.Second
	DefaultMaxDiffChainDepth             = 8
	DefaultPerVMREAPMaxBytes      uint64 = uffd.DefaultPerVMREAPMaxBytes
	DefaultRestoreBackend                = firecracker.MemBackendUffd
	AutoCheckpointModeWorkspace          = "workspace"
	AutoCheckpointModeFullVM             = "full_vm"
	RewindModeAuto                       = "auto"
	RewindModeFS                         = "fs"
	RewindModeVM                         = "vm"
	RewindReasonRootFSChanged            = "rootfs_changed"
	RewindReasonOpenInodeConflict        = "open_inode_conflict"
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
	SnapshotDir              string
	GlobalBudget             *uffd.GlobalBudget
	RestoreBackend           string
	PerVMREAPMaxBytes        uint64
	MaxForkFanout            int
	IdleTimeout              time.Duration
	IdleReaperInterval       time.Duration
	MaxDiffChainDepth        int
	AutoCheckpoint           bool
	SocketChown              func(path string, uid, gid int) error
	UFFDListenerFactory      func(socketPath string) (uffd.Listener, error)
	Network                  NetworkController
	SecretVault              SecretVault
	Security                 SecurityController
	MITMEnabled              bool
	HITLDefaultAction        HITLAction
	HITLTimeout              time.Duration
	PreviewDomain            string
	PreviewScheme            string
	PreviewDefaultVisibility PreviewVisibility
	TraceEnabled             bool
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
	NetworkMode         NetworkMode
	EgressPolicy        *EgressPolicy
	SecretNames         []string
	HITLRules           []HITLRule
	MITMEnabled         bool
	TraceEnabled        bool
}

type DeleteSandboxRequest struct {
	SandboxID        string
	ForceDeleteDisks bool
}

type Info struct {
	SandboxID           string
	SandboxInstanceUID  uuid.UUID
	State               computestore.SandboxState
	RootFSDiskID        uuid.UUID
	RootFSBranch        string
	OwnsRootFSDisk      bool
	WorkspaceDiskID     uuid.UUID
	WorkspaceBranch     string
	OwnsWorkspaceDisk   bool
	HibernateSnapshotID string
	SourceSnapshotID    string
	ParentSandboxID     string
	JailerUID           uint32
	JailerGID           uint32
	UblkDevID           *int32
	VMPID               int
	NetworkMode         NetworkMode
	SlotIPv4            string
	SlotIPv6            string
	TapName             string
	GuestMAC            string
	NetworkGeneration   uint64
	EgressPolicy        *EgressPolicy
	NetworkDenials      *NetworkDenialStats
	SecretNames         []string
	HITLRules           []HITLRule
	MITMEnabled         bool
	TraceEnabled        bool
	CreatedAt           time.Time
	UpdatedAt           time.Time
	LastError           string
}

type ExecRequest struct {
	Command            []string
	Env                []string
	WorkDir            string
	Stdin              []byte
	Background         bool
	AutoCheckpoint     bool
	AutoCheckpointMode string
}

type ExecStartResult struct {
	guestproto.ExecStartResponse
	SnapshotID        string
	WorkspaceCommitID uuid.UUID
}

var _ slog.LogValuer = ExecRequest{}

func (r ExecRequest) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("command_argc", len(r.Command)),
		slog.Any("env_keys", redactedEnvKeys(r.Env)),
		slog.String("work_dir", r.WorkDir),
		slog.Int("stdin_bytes", len(r.Stdin)),
		slog.Bool("background", r.Background),
		slog.Bool("auto_checkpoint", r.AutoCheckpoint),
		slog.String("auto_checkpoint_mode", r.AutoCheckpointMode),
	)
}

type SnapshotInfo struct {
	SnapshotID         string
	ParentSnapshotID   string
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	Kind               computestore.SnapshotKind
	MemMode            computestore.SnapshotMemMode
	State              computestore.SnapshotState
	RootFSDiskID       uuid.UUID
	RootFSBranch       string
	RootFSCommitID     uuid.UUID
	WorkspaceDiskID    uuid.UUID
	WorkspaceBranch    string
	WorkspaceCommitID  uuid.UUID
	VMStatePath        string
	MemFilePath        string
	REAPPath           string
	MemSizeMiB         int
	VCPUs              int
	BaseMountMode      string
	CPUTemplate        string
	NetworkMode        NetworkMode
	SlotIPv4           string
	SlotIPv6           string
	TapName            string
	GuestMAC           string
	NetworkGeneration  uint64
	EgressPolicy       *EgressPolicy
	ChildRefCount      int64
	CreatedAt          time.Time
	UpdatedAt          time.Time
	LastError          string
}

type CheckpointRequest struct {
	SandboxID  string
	SnapshotID string
	Kind       computestore.SnapshotKind
	MemMode    computestore.SnapshotMemMode
	Message    string
}

type ForkSandboxRequest struct {
	SourceSandboxID  string
	FromSnapshotID   string
	Count            int
	Prefix           string
	TargetSandboxIDs []string
	NetworkMode      NetworkMode
	EgressPolicy     *EgressPolicy
}

type ForkSandboxResult struct {
	SourceSnapshotID string
	Sandboxes        []Info
}

type RewindSandboxRequest struct {
	SandboxID               string
	TargetSnapshotID        string
	TargetWorkspaceCommitID uuid.UUID
	Mode                    string
	AllowVMRestart          bool
}

type RewindSandboxResult struct {
	Sandbox           Info
	ModeUsed          string
	VMRestarted       bool
	WorkspaceCommitID uuid.UUID
	RootFSCommitID    uuid.UUID
}

type MergeSandboxRequest struct {
	SourceSandboxID string
	TargetSandboxID string
	Strategy        disk.MergeStrategy
	Resolve         map[string]disk.MergeStrategy
	DryRun          bool
	AutoSeal        bool
	StripPrivBits   *bool
	NoFastForward   bool
	Message         string
}

type MergeSandboxResult struct {
	CommitID       uuid.UUID
	BaseCommitID   uuid.UUID
	TargetCommitID uuid.UUID
	SourceCommitID uuid.UUID
	FastForward    bool
	UpToDate       bool
	WriterEpoch    uint64
	Summary        disk.DiffSummary
	StrippedCount  uint64
	TargetRebound  bool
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
		SandboxID:           rec.SandboxID,
		SandboxInstanceUID:  rec.SandboxInstanceUID,
		State:               rec.State,
		RootFSDiskID:        rec.RootFSDiskID,
		RootFSBranch:        rec.RootFSBranch,
		OwnsRootFSDisk:      rec.OwnsRootFSDisk,
		WorkspaceDiskID:     rec.WorkspaceDiskID,
		WorkspaceBranch:     rec.WorkspaceBranch,
		OwnsWorkspaceDisk:   rec.OwnsWorkspaceDisk,
		HibernateSnapshotID: rec.HibernateSnapshotID,
		SourceSnapshotID:    rec.SourceSnapshotID,
		ParentSandboxID:     rec.ParentSandboxID,
		JailerUID:           rec.JailerUID,
		JailerGID:           rec.JailerGID,
		UblkDevID:           ublkCopy,
		VMPID:               rec.VMPID,
		NetworkMode:         effectiveNetworkMode(rec.NetworkMode),
		SlotIPv4:            rec.SlotIPv4,
		SlotIPv6:            rec.SlotIPv6,
		TapName:             rec.TapName,
		GuestMAC:            rec.GuestMAC,
		NetworkGeneration:   rec.NetworkGeneration,
		EgressPolicy:        rec.EgressPolicy.Clone(),
		SecretNames:         append([]string(nil), rec.SecretNames...),
		HITLRules:           hitlRulesFromRecords(rec.HITLRules),
		MITMEnabled:         rec.MITMEnabled,
		TraceEnabled:        rec.TraceEnabled,
		CreatedAt:           rec.CreatedAt,
		UpdatedAt:           rec.UpdatedAt,
		LastError:           rec.LastError,
	}
}

func snapshotInfoFromRecord(rec computestore.SnapshotRecord) SnapshotInfo {
	return SnapshotInfo{
		SnapshotID:         rec.SnapshotID,
		ParentSnapshotID:   rec.ParentSnapshotID,
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		Kind:               rec.Kind,
		MemMode:            rec.MemMode,
		State:              rec.State,
		RootFSDiskID:       rec.RootFSDiskID,
		RootFSBranch:       rec.RootFSBranch,
		RootFSCommitID:     rec.RootFSCommitID,
		WorkspaceDiskID:    rec.WorkspaceDiskID,
		WorkspaceBranch:    rec.WorkspaceBranch,
		WorkspaceCommitID:  rec.WorkspaceCommitID,
		VMStatePath:        rec.VMStatePath,
		MemFilePath:        rec.MemFilePath,
		REAPPath:           rec.REAPPath,
		MemSizeMiB:         rec.MemSizeMiB,
		VCPUs:              rec.VCPUs,
		BaseMountMode:      rec.BaseMountMode,
		CPUTemplate:        rec.CPUTemplate,
		NetworkMode:        effectiveNetworkMode(rec.NetworkMode),
		SlotIPv4:           rec.SlotIPv4,
		SlotIPv6:           rec.SlotIPv6,
		TapName:            rec.TapName,
		GuestMAC:           rec.GuestMAC,
		NetworkGeneration:  rec.NetworkGeneration,
		EgressPolicy:       rec.EgressPolicy.Clone(),
		ChildRefCount:      rec.ChildRefCount,
		CreatedAt:          rec.CreatedAt,
		UpdatedAt:          rec.UpdatedAt,
		LastError:          rec.LastError,
	}
}
