package volume

import (
	"time"

	"github.com/starsrc/bowl/internal/layer"
)

type Kind string

const (
	KindData   Kind = "data"
	KindRootfs Kind = "rootfs"
)

type MountMode string

const (
	MountModeRO MountMode = "ro"
	MountModeRW MountMode = "rw"
)

type Usage struct {
	Bytes int64
	Files int64
}

type Quota struct {
	MaxBytes int64
	MaxFiles int64
}

type RootfsSource struct {
	ImageRef    string
	BaseLayerID layer.LayerID
	BaseUsage   Usage
}

type Volume struct {
	ID            VolumeID
	Name          string
	Kind          Kind
	ImageRef      string
	DefaultBranch string
	Quota         Quota
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type Commit struct {
	ID            CommitID
	VolumeID      VolumeID
	LayerID       layer.LayerID
	ParentIDs     []CommitID
	MergedSubpath string
	Message       string
	Author        string
	Usage         Usage
	CreatedAt     time.Time
}

type Branch struct {
	VolumeID            VolumeID
	Name                string
	CommitID            CommitID
	UpperLayerID        layer.LayerID
	UpperBytes          int64
	UpperFiles          int64
	HasUncommittedUpper bool
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type Mount struct {
	ID            MountID
	VolumeID      VolumeID
	Branch        string
	CommitID      CommitID
	LayerID       layer.LayerID
	PinnedLayerID layer.LayerID
	Mode          MountMode
	HolderID      string
	CreatedAt     time.Time
	HeartbeatAt   time.Time
	ExpiresAt     time.Time
}
