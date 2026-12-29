package api

import (
	"time"
)

type HealthDBPoolInfo struct {
	AcquiredConns int32 `json:"acquired_conns"`
	IdleConns     int32 `json:"idle_conns"`
	TotalConns    int32 `json:"total_conns"`
	MaxConns      int32 `json:"max_conns"`
	EmptyAcquire  int64 `json:"empty_acquire_count"`
}

type HealthResponse struct {
	Status          string            `json:"status"`
	Version         string            `json:"version,omitempty"`
	Database        string            `json:"database,omitempty"`
	DBPool          *HealthDBPoolInfo `json:"db_pool,omitempty"`
	ImageCacheTotal int               `json:"image_cache_total,omitempty"`
	ImageCacheIdle  int               `json:"image_cache_idle,omitempty"`
}

type QuotaInfo struct {
	MaxBytes int64 `json:"max_bytes,omitempty"`
	MaxFiles int64 `json:"max_files,omitempty"`
}

type UsageInfo struct {
	Bytes int64 `json:"bytes"`
	Files int64 `json:"files"`
}

type CreateVolumeRequest struct {
	ID            string    `json:"id,omitempty"`
	Name          string    `json:"name,omitempty"`
	Kind          string    `json:"kind,omitempty"`
	DefaultBranch string    `json:"default_branch,omitempty"`
	Quota         QuotaInfo `json:"quota,omitzero"`
	Message       string    `json:"message,omitempty"`
	Author        string    `json:"author,omitempty"`
}

type CreateVolumeResponse struct {
	Volume VolumeInfo `json:"volume"`
	Commit CommitInfo `json:"commit"`
}

type VolumeInfo struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Kind          string    `json:"kind"`
	ImageRef      string    `json:"image_ref,omitempty"`
	DefaultBranch string    `json:"default_branch"`
	Quota         QuotaInfo `json:"quota"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type UpdateQuotaRequest struct {
	MaxBytes int64 `json:"max_bytes"`
	MaxFiles int64 `json:"max_files"`
}

type CreateBranchRequest struct {
	Name    string `json:"name"`
	FromRef string `json:"from_ref"`
}

type BranchInfo struct {
	VolumeID            string    `json:"volume_id"`
	Name                string    `json:"name"`
	CommitID            string    `json:"commit_id"`
	HasUncommittedUpper bool      `json:"has_uncommitted_upper,omitempty"`
	UpperBytes          int64     `json:"upper_bytes,omitempty"`
	UpperFiles          int64     `json:"upper_files,omitempty"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

type VolumeCommitRequest struct {
	Branch  string `json:"branch,omitempty"`
	Message string `json:"message,omitempty"`
	Author  string `json:"author,omitempty"`
}

type ResetBranchRequest struct {
	Name      string `json:"name"`
	TargetRef string `json:"target_ref"`
	Prune     bool   `json:"prune,omitempty"`
}

type CommitInfo struct {
	ID            string    `json:"id"`
	VolumeID      string    `json:"volume_id"`
	LayerID       string    `json:"layer_id"`
	ParentIDs     []string  `json:"parent_ids"`
	MergedSubpath string    `json:"merged_subpath,omitempty"`
	Message       string    `json:"message,omitempty"`
	Author        string    `json:"author,omitempty"`
	Usage         UsageInfo `json:"usage"`
	CreatedAt     time.Time `json:"created_at"`
}

type DiffEntryInfo struct {
	Path    string `json:"path"`
	Kind    string `json:"kind"`
	OldKind string `json:"old_kind,omitempty"`
	NewKind string `json:"new_kind,omitempty"`
}

type MergeRequest struct {
	TargetBranch  string `json:"target_branch"`
	SourceRef     string `json:"source_ref"`
	Subpath       string `json:"subpath,omitempty"`
	Strategy      string `json:"strategy,omitempty"`
	NoFastForward bool   `json:"no_fast_forward,omitempty"`
	Message       string `json:"message,omitempty"`
	Author        string `json:"author,omitempty"`
}

type MergeResponse struct {
	Commit          CommitInfo `json:"commit"`
	FastForward     bool       `json:"fast_forward"`
	AlreadyUpToDate bool       `json:"already_up_to_date"`
}

type MergeConflict struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

type FileAttrInfo struct {
	Ino   uint64    `json:"ino"`
	Kind  string    `json:"kind"`
	Mode  uint32    `json:"mode"`
	UID   uint32    `json:"uid"`
	GID   uint32    `json:"gid"`
	Nlink uint32    `json:"nlink"`
	Size  int64     `json:"size"`
	Rdev  uint64    `json:"rdev,omitempty"`
	Atime time.Time `json:"atime,omitzero"`
	Mtime time.Time `json:"mtime,omitzero"`
	Ctime time.Time `json:"ctime,omitzero"`
}

type DirEntryInfo struct {
	Name string `json:"name"`
	Ino  uint64 `json:"ino"`
	Kind string `json:"kind"`
}

type MountInfo struct {
	ID          string    `json:"id"`
	VolumeID    string    `json:"volume_id"`
	Branch      string    `json:"branch"`
	CommitID    string    `json:"commit_id"`
	LayerID     string    `json:"layer_id"`
	Mode        string    `json:"mode"`
	HolderID    string    `json:"holder_id"`
	CreatedAt   time.Time `json:"created_at"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}
