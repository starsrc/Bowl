package fsmodel

import "github.com/google/uuid"

type DiskMeta struct {
	DiskID           string
	Name             string
	DefaultBranch    string
	MaxBytes         uint64
	BlockSize        uint32
	SyncBound        bool
	CreatedAt        int64
	UpdatedAt        int64
	Kind             DiskKind
	VirtualSizeBytes uint64
}

type DiskInfo struct {
	DiskMeta
	UsedBytes  uint64
	UsedInodes uint64
	MaxInodes  uint64
}

type BranchMeta struct {
	Name           string
	HeadCommitID   uuid.UUID
	WorkDeltaID    uuid.UUID
	WriterEpoch    uint64
	WorkOwnedBytes uint64
	CreatedAt      int64
	UpdatedAt      int64
}

type MountMeta struct {
	ID          string
	BranchName  string
	ReadOnly    bool
	WriterEpoch uint64
	MountedAt   int64
	ExpiresAt   int64
}

type MountBranchResult struct {
	Mount           MountMeta
	RootInode       Inode
	UpdatedBranch   *BranchMeta
	DeletedMountIDs []string
}

type Inode struct {
	Ino           uint64
	ParentIno     uint64
	Mode          uint32
	Nlink         uint32
	UID           uint32
	GID           uint32
	Rdev          uint32
	Size          uint64
	Atime         int64
	Mtime         int64
	Ctime         int64
	Flags         uint32
	Generation    uint64
	WriteSeq      uint64
	SymlinkTarget []byte
}

type Entry struct {
	Ino  uint64
	Mode uint32
}

type DirEntry struct {
	Name       string
	Ino        uint64
	Mode       uint32
	NextOffset uint64
}

type DirEntryPlus struct {
	Name       string
	Ino        uint64
	Mode       uint32
	NextOffset uint64
	Inode      Inode
}

type StatFSResult struct {
	TotalBytes uint64
	UsedBytes  uint64
	AvailBytes uint64
	Bsize      uint32
	Frsize     uint32
	Blocks     uint64
	Bfree      uint64
	Bavail     uint64
	Files      uint64
	Ffree      uint64
	Namelen    uint32
}

type WriteOptions struct {
	WriteCache       bool
	KillSUIDGID      bool
	ExplicitKillPriv bool
	Append           bool
}

type SetAttrReq struct {
	Mode             *uint32
	UID              *uint32
	GID              *uint32
	Size             *uint64
	Atime            *int64
	Mtime            *int64
	Ctime            *int64
	AtimeNow         bool
	MtimeNow         bool
	CtimeNow         bool
	Flags            *uint32
	KillSUIDGID      bool
	ExplicitKillPriv bool
}

type RenameReq struct {
	OldParentIno       uint64
	OldName            string
	NewParentIno       uint64
	NewName            string
	Flags              uint32
	TargetOpenInClient bool
}
