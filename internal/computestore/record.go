package computestore

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrInvalidOptions         = errors.New("computestore: invalid options")
	ErrInvalidRequest         = errors.New("computestore: invalid request")
	ErrNotFound               = errors.New("computestore: sandbox record not found")
	ErrSandboxAlreadyActive   = errors.New("computestore: sandbox already active")
	ErrSandboxHibernated      = errors.New("computestore: sandbox is hibernated")
	ErrInvalidStateTransition = errors.New("computestore: invalid state transition")
	ErrUIDPoolExhausted       = errors.New("computestore: jailer uid pool exhausted")
	ErrUblkDevIDInUse         = errors.New("computestore: ublk device id already in use")
	ErrReconciliationRequired = errors.New("computestore: startup orphan reconciliation required")
	ErrNilOrphanCleaner       = errors.New("computestore: orphan cleaner must not be nil")
	ErrStoreClosed            = errors.New("computestore: store is closed")
	ErrPreviewNotFound        = errors.New("computestore: preview route not found")
	ErrCanaryIncidentNotFound = errors.New("computestore: canary incident not found")
)

type SandboxState string

type NetworkMode string

const (
	NetworkModeNone   NetworkMode = "none"
	NetworkModeEgress NetworkMode = "egress"
)

func (m NetworkMode) IsValid() bool {
	switch m {
	case NetworkModeNone, NetworkModeEgress:
		return true
	default:
		return false
	}
}

type EgressPolicy struct {
	DefaultDeny     bool     `json:"default_deny,omitempty"`
	AllowedCIDRs    []string `json:"allowed_cidrs,omitempty"`
	DeniedCIDRs     []string `json:"denied_cidrs,omitempty"`
	AllowedDomains  []string `json:"allowed_domains,omitempty"`
	DeniedDomains   []string `json:"denied_domains,omitempty"`
	AllowedPorts    []uint16 `json:"allowed_ports,omitempty"`
	DeniedPorts     []uint16 `json:"denied_ports,omitempty"`
	RateBytesPerSec uint64   `json:"rate_bytes_per_sec,omitempty"`
	MaxConns        int      `json:"max_conns,omitempty"`
	MaxDNSQPS       int      `json:"max_dns_qps,omitempty"`
}

func (p *EgressPolicy) IsEmpty() bool {
	if p == nil {
		return true
	}
	return !p.DefaultDeny &&
		len(p.AllowedCIDRs) == 0 &&
		len(p.DeniedCIDRs) == 0 &&
		len(p.AllowedDomains) == 0 &&
		len(p.DeniedDomains) == 0 &&
		len(p.AllowedPorts) == 0 &&
		len(p.DeniedPorts) == 0 &&
		p.RateBytesPerSec == 0 &&
		p.MaxConns == 0 &&
		p.MaxDNSQPS == 0
}

func (p *EgressPolicy) Clone() *EgressPolicy {
	if p == nil {
		return nil
	}
	cp := *p
	if p.AllowedCIDRs != nil {
		cp.AllowedCIDRs = append([]string(nil), p.AllowedCIDRs...)
	}
	if p.DeniedCIDRs != nil {
		cp.DeniedCIDRs = append([]string(nil), p.DeniedCIDRs...)
	}
	if p.AllowedDomains != nil {
		cp.AllowedDomains = append([]string(nil), p.AllowedDomains...)
	}
	if p.DeniedDomains != nil {
		cp.DeniedDomains = append([]string(nil), p.DeniedDomains...)
	}
	if p.AllowedPorts != nil {
		cp.AllowedPorts = append([]uint16(nil), p.AllowedPorts...)
	}
	if p.DeniedPorts != nil {
		cp.DeniedPorts = append([]uint16(nil), p.DeniedPorts...)
	}
	return &cp
}

const (
	StateSpawning   SandboxState = "spawning"
	StateRunning    SandboxState = "running"
	StateStopping   SandboxState = "stopping"
	StateHibernated SandboxState = "hibernated"
	StateStopped    SandboxState = "stopped"
	StateFailed     SandboxState = "failed"
	StateOrphaned   SandboxState = "orphaned"
)

func (s SandboxState) IsActive() bool {
	switch s {
	case StateSpawning, StateRunning, StateStopping:
		return true
	case StateHibernated, StateStopped, StateFailed, StateOrphaned:
		return false
	default:
		return false
	}
}

const (
	PreviewVisibilityPrivate = "private"
	PreviewVisibilityToken   = "token"

	HITLActionDeny = "deny"
	HITLActionWait = "wait"
)

type HITLRuleRecord struct {
	DomainPatterns []string `json:"domain_patterns,omitempty"`
	Action         string   `json:"action,omitempty"`
	TimeoutMillis  int64    `json:"timeout_millis,omitempty"`
}

func (r HITLRuleRecord) Clone() HITLRuleRecord {
	cp := r
	if r.DomainPatterns != nil {
		cp.DomainPatterns = append([]string(nil), r.DomainPatterns...)
	}
	return cp
}

type PreviewRouteRecord struct {
	PreviewID          string    `json:"preview_id"`
	SandboxID          string    `json:"sandbox_id"`
	SandboxInstanceUID uuid.UUID `json:"sandbox_instance_uid"`
	Port               uint16    `json:"port"`
	Visibility         string    `json:"visibility"`
	Token              string    `json:"token,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
}

type CanaryIncidentRecord struct {
	IncidentID         string    `json:"incident_id"`
	SandboxID          string    `json:"sandbox_id"`
	SandboxInstanceUID uuid.UUID `json:"sandbox_instance_uid"`
	SecretName         string    `json:"secret_name"`
	TargetHost         string    `json:"target_host"`
	ForensicSnapshotID string    `json:"forensic_snapshot_id,omitempty"`
	DetectedAt         time.Time `json:"detected_at"`
}

type SandboxRecord struct {
	SandboxID           string           `json:"sandbox_id"`
	SandboxInstanceUID  uuid.UUID        `json:"sandbox_instance_uid"`
	State               SandboxState     `json:"state"`
	RootFSDiskID        uuid.UUID        `json:"rootfs_disk_id,omitempty"`
	RootFSBranch        string           `json:"rootfs_branch,omitempty"`
	WorkspaceDiskID     uuid.UUID        `json:"workspace_disk_id,omitempty"`
	WorkspaceBranch     string           `json:"workspace_branch,omitempty"`
	OwnsRootFSDisk      bool             `json:"owns_rootfs_disk,omitempty"`
	OwnsWorkspaceDisk   bool             `json:"owns_workspace_disk,omitempty"`
	HibernateSnapshotID string           `json:"hibernate_snapshot_id,omitempty"`
	SourceSnapshotID    string           `json:"source_snapshot_id,omitempty"`
	ParentSandboxID     string           `json:"parent_sandbox_id,omitempty"`
	JailerUID           uint32           `json:"jailer_uid"`
	JailerGID           uint32           `json:"jailer_gid"`
	CgroupPath          string           `json:"cgroup_path,omitempty"`
	ChrootDir           string           `json:"chroot_dir,omitempty"`
	UblkDevID           *int32           `json:"ublk_dev_id,omitempty"`
	VsockUDSPath        string           `json:"vsock_uds_path,omitempty"`
	NetworkMode         NetworkMode      `json:"network_mode,omitempty"`
	SlotIPv4            string           `json:"slot_ipv4,omitempty"`
	SlotIPv6            string           `json:"slot_ipv6,omitempty"`
	TapName             string           `json:"tap_name,omitempty"`
	GuestMAC            string           `json:"guest_mac,omitempty"`
	NetworkGeneration   uint64           `json:"network_generation,omitempty"`
	EgressPolicy        *EgressPolicy    `json:"egress_policy,omitempty"`
	SecretNames         []string         `json:"secret_names,omitempty"`
	HITLRules           []HITLRuleRecord `json:"hitl_rules,omitempty"`
	MITMEnabled         bool             `json:"mitm_enabled,omitempty"`
	TraceEnabled        bool             `json:"trace_enabled,omitempty"`
	VMPID               int              `json:"vm_pid,omitempty"`
	CreatedAt           time.Time        `json:"created_at"`
	UpdatedAt           time.Time        `json:"updated_at"`
	LastError           string           `json:"last_error,omitempty"`
}

type SpawnIntentRequest struct {
	SandboxID         string
	RootFSDiskID      uuid.UUID
	RootFSBranch      string
	WorkspaceDiskID   uuid.UUID
	WorkspaceBranch   string
	OwnsRootFSDisk    bool
	OwnsWorkspaceDisk bool
	SourceSnapshotID  string
	ParentSandboxID   string
	CgroupPath        string
	ChrootDir         string
	UblkDevID         *int32
	VsockUDSPath      string
	NetworkMode       NetworkMode
	SlotIPv4          string
	SlotIPv6          string
	TapName           string
	GuestMAC          string
	NetworkGeneration uint64
	EgressPolicy      *EgressPolicy
	SecretNames       []string
	HITLRules         []HITLRuleRecord
	MITMEnabled       bool
	TraceEnabled      bool
}

type SpawnResourcesUpdate struct {
	CgroupPath        string
	ChrootDir         string
	UblkDevID         *int32
	VsockUDSPath      string
	NetworkMode       NetworkMode
	SlotIPv4          string
	SlotIPv6          string
	TapName           string
	GuestMAC          string
	NetworkGeneration uint64
	EgressPolicy      *EgressPolicy
}

type RunningUpdate struct {
	VMPID        int
	UblkDevID    *int32
	VsockUDSPath string
}

type ReconcileReport struct {
	Found            int
	Cleaned          int
	Failed           int
	SnapshotsFound   int
	SnapshotsCleaned int
	SnapshotsFailed  int
}

type DiskRefReport struct {
	DiskID      uuid.UUID
	SandboxIDs  []string
	SnapshotIDs []string
}

func (r DiskRefReport) Referenced() bool {
	return len(r.SandboxIDs) > 0 || len(r.SnapshotIDs) > 0
}
