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
)

type SandboxState string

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

type SandboxRecord struct {
	SandboxID           string       `json:"sandbox_id"`
	SandboxInstanceUID  uuid.UUID    `json:"sandbox_instance_uid"`
	State               SandboxState `json:"state"`
	RootFSDiskID        uuid.UUID    `json:"rootfs_disk_id,omitempty"`
	RootFSBranch        string       `json:"rootfs_branch,omitempty"`
	WorkspaceDiskID     uuid.UUID    `json:"workspace_disk_id,omitempty"`
	WorkspaceBranch     string       `json:"workspace_branch,omitempty"`
	OwnsRootFSDisk      bool         `json:"owns_rootfs_disk,omitempty"`
	OwnsWorkspaceDisk   bool         `json:"owns_workspace_disk,omitempty"`
	HibernateSnapshotID string       `json:"hibernate_snapshot_id,omitempty"`
	SourceSnapshotID    string       `json:"source_snapshot_id,omitempty"`
	ParentSandboxID     string       `json:"parent_sandbox_id,omitempty"`
	JailerUID           uint32       `json:"jailer_uid"`
	JailerGID           uint32       `json:"jailer_gid"`
	CgroupPath          string       `json:"cgroup_path,omitempty"`
	ChrootDir           string       `json:"chroot_dir,omitempty"`
	UblkDevID           *int32       `json:"ublk_dev_id,omitempty"`
	VsockUDSPath        string       `json:"vsock_uds_path,omitempty"`
	VMPID               int          `json:"vm_pid,omitempty"`
	CreatedAt           time.Time    `json:"created_at"`
	UpdatedAt           time.Time    `json:"updated_at"`
	LastError           string       `json:"last_error,omitempty"`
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
}

type SpawnResourcesUpdate struct {
	CgroupPath   string
	ChrootDir    string
	UblkDevID    *int32
	VsockUDSPath string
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
