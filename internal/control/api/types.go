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

type LayerMountSpec struct {
	Ref       string `json:"ref"`
	MountPath string `json:"mount_path,omitempty"`
	Strategy  string `json:"strategy,omitempty"`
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

type LayerProvenanceInfo struct {
	Source         string `json:"source,omitempty"`
	FromVolume     string `json:"from_volume,omitempty"`
	FromCommit     string `json:"from_commit,omitempty"`
	FromBaseCommit string `json:"from_base_commit,omitempty"`
	ExtractMode    string `json:"extract_mode,omitempty"`
	Subpath        string `json:"subpath,omitempty"`
	CreatedAt      string `json:"created_at,omitempty"`
}

type LayerInfo struct {
	Digest       string               `json:"digest"`
	MediaType    string               `json:"media_type"`
	ArtifactType string               `json:"artifact_type,omitempty"`
	ConfigDigest string               `json:"config_digest"`
	Kind         string               `json:"kind"`
	Name         string               `json:"name"`
	Version      string               `json:"version"`
	Prefix       string               `json:"prefix"`
	Compat       LayerCompatInfo      `json:"compat"`
	Runtime      *LayerRuntimeInfo    `json:"runtime,omitempty"`
	Provenance   *LayerProvenanceInfo `json:"provenance,omitempty"`
	DetectedABI  string               `json:"detected_abi,omitempty"`
	LayerDigests []string             `json:"layer_digests"`
	TotalSize    int64                `json:"total_size"`
	Refs         []string             `json:"refs"`
	CreatedAt    time.Time            `json:"created_at"`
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

type PackLayerRequest struct {
	Dir          string `json:"dir"`
	ManifestPath string `json:"manifest_path,omitempty"`
	Ref          string `json:"ref,omitempty"`
}

type ExtractLayerRequest struct {
	VolumeID    string            `json:"volume_id"`
	Ref         string            `json:"ref"`
	BaseRef     string            `json:"base_ref,omitempty"`
	Mode        string            `json:"mode,omitempty"`
	Subpath     string            `json:"subpath,omitempty"`
	Kind        string            `json:"kind,omitempty"`
	Name        string            `json:"name"`
	Version     string            `json:"version"`
	Prefix      string            `json:"prefix,omitempty"`
	Compat      LayerCompatInfo   `json:"compat,omitzero"`
	Runtime     *LayerRuntimeInfo `json:"runtime,omitempty"`
	Compression string            `json:"compression,omitempty"`
	TargetRef   string            `json:"target_ref,omitempty"`
}

type ExportLayerRequest struct {
	Ref      string `json:"ref"`
	DestPath string `json:"dest_path"`
}

type ExportLayerResponse struct {
	Ref      string `json:"ref"`
	DestPath string `json:"dest_path"`
}

type PruneLayersRequest struct{}

type PruneLayersResponse struct {
	DeletedArtifacts int64 `json:"deleted_artifacts"`
	DeletedBlobs     int64 `json:"deleted_blobs"`
	ReclaimedBytes   int64 `json:"reclaimed_bytes"`
}

type CreateEnvRequest struct {
	ID           string            `json:"id,omitempty"`
	Name         string            `json:"name"`
	Description  string            `json:"description,omitempty"`
	Rootfs       string            `json:"rootfs,omitempty"`
	Layers       []LayerMountSpec  `json:"layers,omitempty"`
	OS           string            `json:"os,omitempty"`
	Arch         string            `json:"arch,omitempty"`
	EnvOverrides map[string]string `json:"env_overrides,omitempty"`
	Message      string            `json:"message,omitempty"`
	Author       string            `json:"author,omitempty"`
}

type CreateEnvResponse struct {
	Env     EnvInfo         `json:"env"`
	Version *EnvVersionInfo `json:"version,omitempty"`
}

type EnvInfo struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Description   string    `json:"description,omitempty"`
	LatestVersion int32     `json:"latest_version"`
	ActiveVersion int32     `json:"active_version"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type PublishEnvVersionRequest struct {
	Rootfs       string            `json:"rootfs,omitempty"`
	Layers       []LayerMountSpec  `json:"layers,omitempty"`
	OS           string            `json:"os,omitempty"`
	Arch         string            `json:"arch,omitempty"`
	EnvOverrides map[string]string `json:"env_overrides,omitempty"`
	Activate     bool              `json:"activate,omitempty"`
	Message      string            `json:"message,omitempty"`
	Author       string            `json:"author,omitempty"`
}

type EnvVersionInfo struct {
	RecipeID        string            `json:"recipe_id"`
	Version         int32             `json:"version"`
	Rootfs          string            `json:"rootfs,omitempty"`
	Layers          []LayerMountSpec  `json:"layers,omitempty"`
	OS              string            `json:"os,omitempty"`
	Arch            string            `json:"arch,omitempty"`
	EnvOverrides    map[string]string `json:"env_overrides,omitempty"`
	ArtifactDigests []string          `json:"artifact_digests"`
	StackDigest     string            `json:"stack_digest"`
	Runtime         *LayerRuntimeInfo `json:"runtime,omitempty"`
	DetectedABI     string            `json:"detected_abi,omitempty"`
	Message         string            `json:"message,omitempty"`
	Author          string            `json:"author,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
}

type ActivateEnvVersionRequest struct {
	Version int32 `json:"version"`
}

type PrepareEnvRequest struct {
	Version int32 `json:"version,omitempty"`
}

type PreparedImageInfo struct {
	StackDigest   string            `json:"stack_digest"`
	DiskSizeBytes int64             `json:"disk_size_bytes"`
	InodeCount    int64             `json:"inode_count"`
	BlobDigests   []string          `json:"blob_digests"`
	DetectedABI   string            `json:"detected_abi,omitempty"`
	Runtime       *LayerRuntimeInfo `json:"runtime,omitempty"`
	CacheHit      bool              `json:"cache_hit"`
	CreatedAt     time.Time         `json:"created_at"`
	LastUsedAt    time.Time         `json:"last_used_at"`
}

type PruneEnvsRequest struct {
	KeepEntries       int    `json:"keep_entries,omitempty"`
	MaxAge            string `json:"max_age,omitempty"`
	EvictAll          bool   `json:"evict_all,omitempty"`
	IncludeReferenced bool   `json:"include_referenced,omitempty"`
}

type PruneEnvsResponse struct {
	DeletedImages int64 `json:"deleted_images"`
	DeletedBlobs  int64 `json:"deleted_blobs"`
	FreedObjects  int64 `json:"freed_objects"`
}

type CreateVolumeRequest struct {
	ID            string    `json:"id,omitempty"`
	Name          string    `json:"name,omitempty"`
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
	Mode        string    `json:"mode"`
	HolderID    string    `json:"holder_id"`
	CreatedAt   time.Time `json:"created_at"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}
