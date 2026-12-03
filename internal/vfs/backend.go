package vfs

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

type Backend interface {
	Lookup(ctx context.Context, parentIno uint64, name string) (disk.Entry, disk.Inode, error)
	GetAttr(ctx context.Context, ino uint64) (disk.Inode, error)
	SetAttr(ctx context.Context, ino uint64, req disk.SetAttrReq) (disk.Inode, error)
	Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (disk.Inode, error)
	CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (disk.Inode, error)
	Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (disk.Inode, error)
	Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (disk.Inode, error)
	Symlink(ctx context.Context, parentIno uint64, name, target string, uid, gid uint32) (disk.Inode, error)
	Readlink(ctx context.Context, ino uint64) ([]byte, error)
	Link(ctx context.Context, ino, newParentIno uint64, newName string) (disk.Inode, error)
	Unlink(ctx context.Context, parentIno uint64, name string, openInClient bool) error
	Rmdir(ctx context.Context, parentIno uint64, name string) error
	Rename(ctx context.Context, req disk.RenameReq) error
	ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error)
	WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts disk.WriteOptions) (int, disk.Inode, error)
	Fsync(ctx context.Context, ino uint64) error
	FsyncDir(ctx context.Context, ino uint64) error
	Fallocate(ctx context.Context, ino, offset, length uint64, mode uint32) error
	ReadDirPlusAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]disk.DirEntryPlus, error)
	StatFS(ctx context.Context) (disk.StatFSResult, error)
	GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error)
	ListXattr(ctx context.Context, ino uint64) ([]string, error)
	SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error
	RemoveXattr(ctx context.Context, ino uint64, name string) error
	PurgeOrphanInode(ctx context.Context, ino uint64) error
	Sync(ctx context.Context) error
	BranchInfo(ctx context.Context) (disk.BranchMeta, error)
}

type LeaseClient interface {
	MountBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly, force bool) (disk.MountBranchResult, error)
	RenewMount(ctx context.Context, diskID uuid.UUID, branch string, mountID uuid.UUID, readOnly bool, epoch uint64) (disk.MountMeta, error)
	UnmountBranch(ctx context.Context, diskID, mountID uuid.UUID) error
	MountLeaseTTL() time.Duration
}

type BackendFactory func(diskID uuid.UUID, branch string) Backend

var _ LeaseClient = (*disk.NodeStore)(nil)

type nodeBackend struct {
	node   *disk.NodeStore
	diskID uuid.UUID
	branch string
}

func NewNodeBackend(node *disk.NodeStore, diskID uuid.UUID, branch string) Backend {
	if node == nil {
		return nil
	}
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	return &nodeBackend{
		node:   node,
		diskID: diskID,
		branch: branch,
	}
}

func (b *nodeBackend) Lookup(ctx context.Context, parentIno uint64, name string) (disk.Entry, disk.Inode, error) {
	var (
		ent   disk.Entry
		inode disk.Inode
	)
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		e, i, opErr := ds.Lookup(ctx, b.branch, parentIno, name)
		if opErr != nil {
			return opErr
		}
		ent = e
		inode = i
		return nil
	})
	return ent, inode, err
}

func (b *nodeBackend) GetAttr(ctx context.Context, ino uint64) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.GetAttr(ctx, b.branch, ino)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) SetAttr(ctx context.Context, ino uint64, req disk.SetAttrReq) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.SetAttr(ctx, b.branch, ino, req)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.Create(ctx, b.branch, parentIno, name, mode, uid, gid)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.CreateTmpfile(ctx, b.branch, parentIno, mode, uid, gid, exclusive)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.Mkdir(ctx, b.branch, parentIno, name, mode, uid, gid)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.Mknod(ctx, b.branch, parentIno, name, mode, uid, gid, rdev)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) Symlink(ctx context.Context, parentIno uint64, name, target string, uid, gid uint32) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.Symlink(ctx, b.branch, parentIno, name, target, uid, gid)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) Readlink(ctx context.Context, ino uint64) ([]byte, error) {
	var target []byte
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.Readlink(ctx, b.branch, ino)
		if opErr != nil {
			return opErr
		}
		target = got
		return nil
	})
	return target, err
}

func (b *nodeBackend) Link(ctx context.Context, ino, newParentIno uint64, newName string) (disk.Inode, error) {
	var inode disk.Inode
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.Link(ctx, b.branch, ino, newParentIno, newName)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *nodeBackend) Unlink(ctx context.Context, parentIno uint64, name string, openInClient bool) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.Unlink(ctx, b.branch, parentIno, name, openInClient)
	})
}

func (b *nodeBackend) Rmdir(ctx context.Context, parentIno uint64, name string) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.Rmdir(ctx, b.branch, parentIno, name)
	})
}

func (b *nodeBackend) Rename(ctx context.Context, req disk.RenameReq) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.Rename(ctx, b.branch, req)
	})
}

func (b *nodeBackend) ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error) {
	var data []byte
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.ReadInto(ctx, b.branch, ino, offset, size, dst)
		if opErr != nil {
			return opErr
		}
		data = got
		return nil
	})
	return data, err
}

func (b *nodeBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts disk.WriteOptions) (int, disk.Inode, error) {
	var (
		written int
		inode   disk.Inode
	)
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		n, got, opErr := ds.WriteWithOptions(ctx, b.branch, ino, offset, data, opts)
		if opErr != nil {
			return opErr
		}
		written = n
		inode = got
		return nil
	})
	return written, inode, err
}

func (b *nodeBackend) Fsync(ctx context.Context, ino uint64) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.Fsync(ctx, b.branch, ino)
	})
}

func (b *nodeBackend) FsyncDir(ctx context.Context, ino uint64) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.FsyncDir(ctx, b.branch, ino)
	})
}

func (b *nodeBackend) Fallocate(ctx context.Context, ino, offset, length uint64, mode uint32) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.Fallocate(ctx, b.branch, ino, offset, length, mode)
	})
}

func (b *nodeBackend) ReadDirPlusAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]disk.DirEntryPlus, error) {
	var entries []disk.DirEntryPlus
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.ReadDirPlusAfter(ctx, b.branch, parentIno, startAfterName, limit)
		if opErr != nil {
			return opErr
		}
		entries = got
		return nil
	})
	return entries, err
}

func (b *nodeBackend) StatFS(ctx context.Context) (disk.StatFSResult, error) {
	var res disk.StatFSResult
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.StatFSBranch(ctx, b.branch)
		if opErr != nil {
			return opErr
		}
		res = got
		return nil
	})
	return res, err
}

func (b *nodeBackend) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	var val []byte
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.GetXattr(ctx, b.branch, ino, name)
		if opErr != nil {
			return opErr
		}
		val = got
		return nil
	})
	return val, err
}

func (b *nodeBackend) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	var names []string
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.ListXattr(ctx, b.branch, ino)
		if opErr != nil {
			return opErr
		}
		names = got
		return nil
	})
	return names, err
}

func (b *nodeBackend) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.SetXattr(ctx, b.branch, ino, name, value, flags)
	})
}

func (b *nodeBackend) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.RemoveXattr(ctx, b.branch, ino, name)
	})
}

func (b *nodeBackend) PurgeOrphanInode(ctx context.Context, ino uint64) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.PurgeOrphanInode(ctx, b.branch, ino)
	})
}

func (b *nodeBackend) Sync(ctx context.Context) error {
	return b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		return ds.Sync(ctx)
	})
}

func (b *nodeBackend) BranchInfo(ctx context.Context) (disk.BranchMeta, error) {
	var bm disk.BranchMeta
	err := b.node.WithDisk(ctx, b.diskID, func(ds *disk.DiskStore) error {
		got, opErr := ds.GetBranch(b.branch)
		if opErr != nil {
			return opErr
		}
		bm = got
		return nil
	})
	return bm, err
}
