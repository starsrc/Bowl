package disk

import (
	"context"

	"github.com/google/uuid"
)

type BranchBackend struct {
	node   *NodeStore
	diskID uuid.UUID
	branch string
}

func NewBranchBackend(node *NodeStore, diskID uuid.UUID, branch string) *BranchBackend {
	if node == nil {
		return nil
	}
	if branch == "" {
		branch = DefaultBranchName
	}
	return &BranchBackend{
		node:   node,
		diskID: diskID,
		branch: branch,
	}
}

func (b *BranchBackend) withDisk(ctx context.Context, fn func(*DiskStore) error) error {
	if b == nil || b.node == nil {
		return ErrInvalid
	}
	return b.node.WithDisk(ctx, b.diskID, fn)
}

func (b *BranchBackend) Lookup(ctx context.Context, parentIno uint64, name string) (ent Entry, inode Inode, err error) {
	err = b.withDisk(ctx, func(ds *DiskStore) error {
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

func (b *BranchBackend) GetAttr(ctx context.Context, ino uint64) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.GetAttr(ctx, b.branch, ino)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) SetAttr(ctx context.Context, ino uint64, req SetAttrReq) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.SetAttr(ctx, b.branch, ino, req)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.Create(ctx, b.branch, parentIno, name, mode, uid, gid)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.CreateTmpfile(ctx, b.branch, parentIno, mode, uid, gid, exclusive)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.Mkdir(ctx, b.branch, parentIno, name, mode, uid, gid)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.Mknod(ctx, b.branch, parentIno, name, mode, uid, gid, rdev)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) Symlink(ctx context.Context, parentIno uint64, name, target string, uid, gid uint32) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.Symlink(ctx, b.branch, parentIno, name, target, uid, gid)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) Readlink(ctx context.Context, ino uint64) ([]byte, error) {
	var target []byte
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.Readlink(ctx, b.branch, ino)
		if opErr != nil {
			return opErr
		}
		target = got
		return nil
	})
	return target, err
}

func (b *BranchBackend) Link(ctx context.Context, ino, newParentIno uint64, newName string) (Inode, error) {
	var inode Inode
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.Link(ctx, b.branch, ino, newParentIno, newName)
		if opErr != nil {
			return opErr
		}
		inode = got
		return nil
	})
	return inode, err
}

func (b *BranchBackend) Unlink(ctx context.Context, parentIno uint64, name string, openInClient bool) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.Unlink(ctx, b.branch, parentIno, name, openInClient)
	})
}

func (b *BranchBackend) Rmdir(ctx context.Context, parentIno uint64, name string) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.Rmdir(ctx, b.branch, parentIno, name)
	})
}

func (b *BranchBackend) Rename(ctx context.Context, req RenameReq) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.Rename(ctx, b.branch, req)
	})
}

func (b *BranchBackend) ReadInto(ctx context.Context, ino uint64, offset int64, size int, dst []byte) ([]byte, error) {
	var data []byte
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.ReadInto(ctx, b.branch, ino, offset, size, dst)
		if opErr != nil {
			return opErr
		}
		data = got
		return nil
	})
	return data, err
}

func (b *BranchBackend) WriteWithOptions(ctx context.Context, ino uint64, offset int64, data []byte, opts WriteOptions) (written int, inode Inode, err error) {
	err = b.withDisk(ctx, func(ds *DiskStore) error {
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

func (b *BranchBackend) Fsync(ctx context.Context, ino uint64) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.Fsync(ctx, b.branch, ino)
	})
}

func (b *BranchBackend) FsyncDir(ctx context.Context, ino uint64) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.FsyncDir(ctx, b.branch, ino)
	})
}

func (b *BranchBackend) Fallocate(ctx context.Context, ino, offset, length uint64, mode uint32) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.Fallocate(ctx, b.branch, ino, offset, length, mode)
	})
}

func (b *BranchBackend) ReadDirAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]DirEntry, error) {
	var entries []DirEntry
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.ReadDirAfter(ctx, b.branch, parentIno, startAfterName, limit)
		if opErr != nil {
			return opErr
		}
		entries = got
		return nil
	})
	return entries, err
}

func (b *BranchBackend) ReadDirPlusAfter(ctx context.Context, parentIno uint64, startAfterName string, limit uint32) ([]DirEntryPlus, error) {
	var entries []DirEntryPlus
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.ReadDirPlusAfter(ctx, b.branch, parentIno, startAfterName, limit)
		if opErr != nil {
			return opErr
		}
		entries = got
		return nil
	})
	return entries, err
}

func (b *BranchBackend) StatFS(ctx context.Context) (StatFSResult, error) {
	var res StatFSResult
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.StatFSBranch(ctx, b.branch)
		if opErr != nil {
			return opErr
		}
		res = got
		return nil
	})
	return res, err
}

func (b *BranchBackend) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	var val []byte
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.GetXattr(ctx, b.branch, ino, name)
		if opErr != nil {
			return opErr
		}
		val = got
		return nil
	})
	return val, err
}

func (b *BranchBackend) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	var names []string
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.ListXattr(ctx, b.branch, ino)
		if opErr != nil {
			return opErr
		}
		names = got
		return nil
	})
	return names, err
}

func (b *BranchBackend) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.SetXattr(ctx, b.branch, ino, name, value, flags)
	})
}

func (b *BranchBackend) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.RemoveXattr(ctx, b.branch, ino, name)
	})
}

func (b *BranchBackend) PurgeOrphanInode(ctx context.Context, ino uint64) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.PurgeOrphanInode(ctx, b.branch, ino)
	})
}

func (b *BranchBackend) Sync(ctx context.Context) error {
	return b.withDisk(ctx, func(ds *DiskStore) error {
		return ds.Sync(ctx)
	})
}

func (b *BranchBackend) BranchInfo(ctx context.Context) (BranchMeta, error) {
	var bm BranchMeta
	err := b.withDisk(ctx, func(ds *DiskStore) error {
		got, opErr := ds.GetBranch(b.branch)
		if opErr != nil {
			return opErr
		}
		bm = got
		return nil
	})
	return bm, err
}
