package syncer

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

const (
	ManifestVersion     = 1
	GCLockStateLocked   = "locked"
	GCLockStateUnlocked = "unlocked"
)

type Manifest struct {
	Version          int                       `json:"version"`
	DiskID           string                    `json:"disk_id"`
	DefaultBranch    string                    `json:"default_branch"`
	DiskKind         uint8                     `json:"disk_kind,omitempty"`
	VirtualSizeBytes uint64                    `json:"virtual_size_bytes,omitempty"`
	Commits          map[string]ManifestCommit `json:"commits"`
	Branches         map[string]ManifestBranch `json:"branches"`
	UpdatedAt        int64                     `json:"updated_at"`
}

type ManifestCommit struct {
	ID            string   `json:"id"`
	ParentID      string   `json:"parent_id,omitempty"`
	MergeParentID string   `json:"merge_parent_id,omitempty"`
	Kind          uint8    `json:"kind"`
	OwnedBytes    uint64   `json:"owned_bytes"`
	Message       string   `json:"message,omitempty"`
	CreatedAt     int64    `json:"created_at"`
	SSTKey        string   `json:"sst_key"`
	PackIDs       []string `json:"pack_ids,omitempty"`
}

type ManifestBranch struct {
	Name         string `json:"name"`
	HeadCommitID string `json:"head_commit_id"`
	UpdatedAt    int64  `json:"updated_at"`
}

type GCLockDocument struct {
	State        string `json:"state"`
	HolderNodeID string `json:"holder_node_id,omitempty"`
	LeaseID      string `json:"lease_id,omitempty"`
	AcquiredAt   int64  `json:"acquired_at,omitempty"`
	UpdatedAt    int64  `json:"updated_at"`
}

type ConflictPolicy uint8

const (
	ConflictPolicyDefault ConflictPolicy = iota
	ConflictPolicyPreferLocal
	ConflictPolicyPreferRemote
)

type ConflictKind string

const (
	ConflictKindDiverged       ConflictKind = "diverged"
	ConflictKindDirtyWorkLayer ConflictKind = "dirty_work_layer"
)

type BranchConflict struct {
	Branch         string
	Kind           ConflictKind
	BaseCommitID   uuid.UUID
	LocalCommitID  uuid.UUID
	RemoteCommitID uuid.UUID
}

type SyncConflictError struct {
	Conflicts []BranchConflict
}

func (e *SyncConflictError) Error() string {
	parts := make([]string, 0, len(e.Conflicts))
	for _, c := range e.Conflicts {
		parts = append(parts, fmt.Sprintf("%s(%s)", c.Branch, c.Kind))
	}
	return "syncer: branch conflict: " + strings.Join(parts, ", ")
}

func (e *SyncConflictError) Unwrap() error {
	return ErrBranchConflict
}

type ResurrectDirection string

const (
	ResurrectLocalToRemote ResurrectDirection = "local_to_remote"
	ResurrectRemoteToLocal ResurrectDirection = "remote_to_local"
)

type ResurrectedBranch struct {
	Branch              string
	CommitID            uuid.UUID
	Direction           ResurrectDirection
	AncestorCloneRescue bool
}

type SyncOptions struct {
	ConflictPolicy ConflictPolicy
	CloseDisk      bool
}

type SyncResult struct {
	CommitsPulled       int
	CommitsPushed       int
	CommitsReplaced     int
	CommitsPrunedLocal  int
	LocalPacksDeleted   int
	ResurrectedBranches []ResurrectedBranch
	Conflicts           []BranchConflict
	ManifestETag        string
}

type GlobalGCOptions struct {
	SyncOptions SyncOptions
}

type GlobalGCResult struct {
	PreGCSync            SyncResult
	PeerNotified         bool
	PeerNotifyErr        error
	CommitsPruned        int
	LocalPacksReaped     int
	LocalBytesReclaimed  uint64
	RemoteObjectsDeleted int
	OrphansDeleted       int
	ManifestETag         string
}
