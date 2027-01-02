package api

import "time"

const (
	HeaderMountID        = "X-Bowl-Mount-ID"
	HeaderIdempotencyKey = "Idempotency-Key"
)

const (
	CodeInvalidInput      = "invalid_input"
	CodeForbidden         = "forbidden"
	CodeReadOnly          = "read_only"
	CodeNotFound          = "not_found"
	CodeConflict          = "conflict"
	CodeNotRunning        = "not_running"
	CodeTransitioning     = "transitioning"
	CodeAlreadyExists     = "already_exists"
	CodeNotDir            = "not_dir"
	CodeIsDir             = "is_dir"
	CodeNotEmpty          = "not_empty"
	CodeWouldBlock        = "would_block"
	CodeSessionClosed     = "session_closed"
	CodeMountActive       = "mount_active"
	CodeQuotaExceeded     = "quota_exceeded"
	CodeIntegrityMismatch = "integrity_mismatch"
	CodePolicyViolation   = "policy_violation"
	CodeIncompatible      = "incompatible"
	CodeInternal          = "internal"
)

type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

type ErrorBody struct {
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Conflicts []MergeConflict `json:"conflicts,omitempty"`
}

type HealthDBPoolInfo struct {
	AcquiredConns int32 `json:"acquired_conns"`
	IdleConns     int32 `json:"idle_conns"`
	TotalConns    int32 `json:"total_conns"`
	MaxConns      int32 `json:"max_conns"`
	EmptyAcquire  int64 `json:"empty_acquire_count"`
}

type HealthResponse struct {
	Status   string            `json:"status"`
	Version  string            `json:"version,omitempty"`
	Database string            `json:"database,omitempty"`
	DBPool   *HealthDBPoolInfo `json:"db_pool,omitempty"`
}

type LayerCompatInfo struct {
	OS   string `json:"os,omitempty"`
	Arch string `json:"arch,omitempty"`
	ABI  string `json:"abi,omitempty"`
}

type LayerRuntimeInfo struct {
	Path    []string          `json:"path,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Workdir string            `json:"workdir,omitempty"`
	User    string            `json:"user,omitempty"`
}

type LayerInfo struct {
	Digest       string            `json:"digest"`
	MediaType    string            `json:"media_type"`
	ArtifactType string            `json:"artifact_type,omitempty"`
	ConfigDigest string            `json:"config_digest"`
	Kind         string            `json:"kind"`
	Name         string            `json:"name"`
	Version      string            `json:"version"`
	Prefix       string            `json:"prefix"`
	Compat       LayerCompatInfo   `json:"compat"`
	Runtime      *LayerRuntimeInfo `json:"runtime,omitempty"`
	DetectedABI  string            `json:"detected_abi,omitempty"`
	LayerDigests []string          `json:"layer_digests"`
	TotalSize    int64             `json:"total_size"`
	Refs         []string          `json:"refs"`
	CreatedAt    time.Time         `json:"created_at"`
}

type PullLayerRequest struct {
	Ref       string `json:"ref"`
	OS        string `json:"os,omitempty"`
	Arch      string `json:"arch,omitempty"`
	PlainHTTP bool   `json:"plain_http,omitempty"`
	Username  string `json:"username,omitempty"`
	Password  string `json:"password,omitempty"`
}

type PushLayerRequest struct {
	LocalRef  string `json:"local_ref"`
	TargetRef string `json:"target_ref"`
	PlainHTTP bool   `json:"plain_http,omitempty"`
	Username  string `json:"username,omitempty"`
	Password  string `json:"password,omitempty"`
}

type PushLayerResponse struct {
	Digest    string `json:"digest"`
	TargetRef string `json:"target_ref"`
}

type BuildLayersRequest struct {
	Envfile string `json:"envfile"`
	Target  string `json:"target,omitempty"`
	OS      string `json:"os,omitempty"`
	Arch    string `json:"arch,omitempty"`
	NoCache bool   `json:"no_cache,omitempty"`
}

type ExportLayerRequest struct {
	Ref      string `json:"ref"`
	DestPath string `json:"dest_path"`
}

type PruneLayersRequest struct {
	IncludeCache bool `json:"include_cache,omitempty"`
}

type PruneLayersResponse struct {
	DeletedArtifacts int64 `json:"deleted_artifacts"`
	DeletedBlobs     int64 `json:"deleted_blobs"`
	ReclaimedBytes   int64 `json:"reclaimed_bytes"`
}

type ApplyEnvRequest struct {
	Envfile       string `json:"envfile"`
	OS            string `json:"os,omitempty"`
	Arch          string `json:"arch,omitempty"`
	NoCache       bool   `json:"no_cache,omitempty"`
	VCPU          int    `json:"vcpu,omitempty"`
	MemoryMB      int    `json:"memory_mb,omitempty"`
	DiskSizeBytes int64  `json:"disk_size_bytes,omitempty"`
}

type GoldenSnapshotInfo struct {
	KernelID       string `json:"kernel_id"`
	VMStateBytes   int64  `json:"vmstate_bytes"`
	MemSizeBytes   int64  `json:"mem_size_bytes"`
	MemStoredBytes int64  `json:"mem_stored_bytes"`
	DiskDeltaBytes int64  `json:"disk_delta_bytes"`
}

type EnvVersionInfo struct {
	EnvName         string              `json:"env_name"`
	Version         string              `json:"version"`
	OS              string              `json:"os,omitempty"`
	Arch            string              `json:"arch,omitempty"`
	Envfile         string              `json:"envfile"`
	EnvfileHash     string              `json:"envfile_hash"`
	ArtifactDigests []string            `json:"artifact_digests"`
	BlobDigests     []string            `json:"blob_digests"`
	Runtime         *LayerRuntimeInfo   `json:"runtime,omitempty"`
	DetectedABI     string              `json:"detected_abi,omitempty"`
	VCPU            int                 `json:"vcpu"`
	MemoryMB        int                 `json:"memory_mb"`
	DiskSizeBytes   int64               `json:"disk_size_bytes"`
	InodeCount      int64               `json:"inode_count"`
	GoldenSnapshot  *GoldenSnapshotInfo `json:"golden_snapshot,omitempty"`
	CreatedAt       time.Time           `json:"created_at"`
}

type PruneEnvsResponse struct {
	DeletedBlobs int64 `json:"deleted_blobs"`
	FreedObjects int64 `json:"freed_objects"`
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
	Name  string    `json:"name,omitempty"`
	Quota QuotaInfo `json:"quota,omitzero"`
}

type CreateVolumeResponse struct {
	Volume VolumeInfo `json:"volume"`
	Commit CommitInfo `json:"commit"`
}

type VolumeInfo struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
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
	VolumeID  string    `json:"volume_id"`
	Name      string    `json:"name"`
	CommitID  string    `json:"commit_id"`
	Dirty     bool      `json:"dirty,omitempty"`
	Usage     UsageInfo `json:"usage"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type VolumeCommitRequest struct {
	Branch         string `json:"branch,omitempty"`
	Message        string `json:"message,omitempty"`
	Author         string `json:"author,omitempty"`
	ExpectedParent string `json:"expected_parent,omitempty"`
}

type ResetBranchRequest struct {
	Name      string `json:"name"`
	TargetRef string `json:"target_ref"`
	Prune     bool   `json:"prune,omitempty"`
}

type CommitInfo struct {
	ID        string    `json:"id"`
	VolumeID  string    `json:"volume_id"`
	ParentIDs []string  `json:"parent_ids"`
	Message   string    `json:"message,omitempty"`
	Author    string    `json:"author,omitempty"`
	Usage     UsageInfo `json:"usage"`
	CreatedAt time.Time `json:"created_at"`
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
	Kind          string    `json:"kind"`
	Mode          uint32    `json:"mode"`
	UID           uint32    `json:"uid"`
	GID           uint32    `json:"gid"`
	Size          int64     `json:"size"`
	Mtime         time.Time `json:"mtime,omitzero"`
	Ctime         time.Time `json:"ctime,omitzero"`
	SymlinkTarget string    `json:"symlink_target,omitempty"`
	ContentHash   string    `json:"content_hash,omitempty"`
}

type DirEntryInfo struct {
	Name          string    `json:"name"`
	Kind          string    `json:"kind"`
	Mode          uint32    `json:"mode"`
	UID           uint32    `json:"uid"`
	GID           uint32    `json:"gid"`
	Size          int64     `json:"size"`
	Mtime         time.Time `json:"mtime,omitzero"`
	Ctime         time.Time `json:"ctime,omitzero"`
	SymlinkTarget string    `json:"symlink_target,omitempty"`
}

type MkdirRequest struct {
	Branch string `json:"branch,omitempty"`
	Path   string `json:"path"`
	Mode   uint32 `json:"mode,omitempty"`
}

type SymlinkRequest struct {
	Branch string `json:"branch,omitempty"`
	Path   string `json:"path"`
	Target string `json:"target"`
}

type RenameRequest struct {
	Branch  string `json:"branch,omitempty"`
	OldPath string `json:"old_path"`
	NewPath string `json:"new_path"`
}

type SetAttrRequest struct {
	Branch string     `json:"branch,omitempty"`
	Path   string     `json:"path"`
	Mode   *uint32    `json:"mode,omitempty"`
	UID    *uint32    `json:"uid,omitempty"`
	GID    *uint32    `json:"gid,omitempty"`
	Mtime  *time.Time `json:"mtime,omitempty"`
	Size   *int64     `json:"size,omitempty"`
}

type AcquireMountRequest struct {
	Branch     string `json:"branch,omitempty"`
	CommitID   string `json:"commit_id,omitempty"`
	Mode       string `json:"mode,omitempty"`
	Mountpoint string `json:"mountpoint,omitempty"`
	TTL        string `json:"ttl,omitempty"`
}

type HeartbeatMountRequest struct {
	TTL string `json:"ttl,omitempty"`
}

type MountInfo struct {
	ID          string    `json:"id"`
	VolumeID    string    `json:"volume_id"`
	Branch      string    `json:"branch,omitempty"`
	CommitID    string    `json:"commit_id,omitempty"`
	Mode        string    `json:"mode"`
	Mountpoint  string    `json:"mountpoint,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}
