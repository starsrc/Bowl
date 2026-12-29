package volume

import (
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

type EntryKind = fstree.Kind

const (
	EntryKindDir     = fstree.KindDir
	EntryKindRegular = fstree.KindRegular
	EntryKindSymlink = fstree.KindSymlink
	EntryKindFIFO    = fstree.KindFIFO
	EntryKindChar    = fstree.KindChar
	EntryKindBlock   = fstree.KindBlock
	EntryKindSocket  = fstree.KindSocket
)

type Attr = fstree.Attr
type DirEntry = fstree.DirEntry
type DiffKind = fstree.DiffKind

const (
	DiffAdded    = fstree.DiffAdded
	DiffModified = fstree.DiffModified
	DiffDeleted  = fstree.DiffDeleted
)

type DiffEntry = fstree.DiffEntry
type TreeID = fstree.TreeID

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

type ComposedSource struct {
	BaseTreeID  TreeID
	BaseUsage   Usage
	ImageRef    string
	LayerRefs   []string
	RuntimeJSON []byte
}

type Volume struct {
	ID            VolumeID
	Name          string
	Kind          Kind
	ImageRef      string
	LayerRefs     []string
	RuntimeJSON   []byte
	DefaultBranch string
	Quota         Quota
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type Commit struct {
	ID            CommitID
	VolumeID      VolumeID
	TreeID        TreeID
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
	UpperTreeID         TreeID
	UpperBytes          int64
	UpperFiles          int64
	HasUncommittedUpper bool
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type Mount struct {
	ID           MountID
	VolumeID     VolumeID
	Branch       string
	CommitID     CommitID
	TreeID       TreeID
	PinnedTreeID TreeID
	Mode         MountMode
	HolderID     string
	CreatedAt    time.Time
	HeartbeatAt  time.Time
	ExpiresAt    time.Time
}
