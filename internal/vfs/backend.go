package vfs

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

type Backend interface {
	Lookup(ctx context.Context, parentIno uint64, name string) (fsmodel.Entry, fsmodel.Inode, error)
	GetAttr(ctx context.Context, ino uint64) (fsmodel.Inode, error)
	SetAttr(ctx context.Context, ino uint64, req fsmodel.SetAttrReq) (fsmodel.Inode, error)
	Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error)
	CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (fsmodel.Inode, error)
	Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error)
	Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (fsmodel.Inode, error)
	Symlink(ctx context.Context, parentIno uint64, name, target string, uid, gid uint32) (fsmodel.Inode, error)
	Readlink(ctx context.Context, ino uint64) ([]byte, error)
	Link(ctx context.Context, ino, newParentIno uint64, newName string) (fsmodel.Inode, error)
	Unlink(ctx context.Context, parentIno uint64, name string, openInClient bool) error
	Rmdir(ctx context.Context, parentIno uint64, name string) error
	Rename(ctx context.Context, req fsmodel.RenameReq) error
	ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error)
	WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts fsmodel.WriteOptions) (int, fsmodel.Inode, error)
	Fsync(ctx context.Context, ino uint64) error
	FsyncDir(ctx context.Context, ino uint64) error
	Fallocate(ctx context.Context, ino, offset, length uint64, mode uint32) error
	ReadDirPlusAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]fsmodel.DirEntryPlus, error)
	StatFS(ctx context.Context) (fsmodel.StatFSResult, error)
	GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error)
	ListXattr(ctx context.Context, ino uint64) ([]string, error)
	SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error
	RemoveXattr(ctx context.Context, ino uint64, name string) error
	PurgeOrphanInode(ctx context.Context, ino uint64) error
	Sync(ctx context.Context) error
	BranchInfo(ctx context.Context) (fsmodel.BranchMeta, error)
}

type DirReader interface {
	ReadDirAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]fsmodel.DirEntry, error)
}

type LeaseClient interface {
	MountBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly, force bool) (fsmodel.MountBranchResult, error)
	RenewMount(ctx context.Context, diskID uuid.UUID, branch string, mountID uuid.UUID, readOnly bool, epoch uint64) (fsmodel.MountMeta, error)
	UnmountBranch(ctx context.Context, diskID, mountID uuid.UUID) error
	MountLeaseTTL() time.Duration
}

type LeaseReattacher interface {
	ReattachBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly bool, expectedEpoch uint64) (fsmodel.MountBranchResult, error)
}

type DiskInfoGetter interface {
	GetDisk(ctx context.Context, diskID uuid.UUID) (fsmodel.DiskInfo, error)
}

type BackendFactory func(diskID uuid.UUID, branch string) Backend
