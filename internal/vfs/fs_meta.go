package vfs

import (
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	setAttrUpdateMask = fuse.FATTR_MODE |
		fuse.FATTR_UID |
		fuse.FATTR_GID |
		fuse.FATTR_SIZE |
		fuse.FATTR_ATIME |
		fuse.FATTR_ATIME_NOW |
		fuse.FATTR_MTIME |
		fuse.FATTR_MTIME_NOW |
		fuse.FATTR_CTIME |
		fuse.FATTR_KILL_SUIDGID

	renameNoReplace uint32 = 0x1
	renameExchange  uint32 = 0x2
	renameWhiteout  uint32 = 0x4
)

func (fs *RawFS) Lookup(cancel <-chan struct{}, header *fuse.InHeader, name string, out *fuse.EntryOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opLookup, start, status, 0) }()

	if fs.isVirtualStatsName(header.NodeId, name) {
		fs.fillVirtualStatsEntryOut(out)
		return fuse.OK
	}
	if fs.isVirtualStatsIno(header.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	ctx, done := fs.readContext(cancel)
	defer done()

	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		_, got, err := b.Lookup(ctx, header.NodeId, name)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	fs.trackCachedEntry(header.NodeId, name, inode.Ino)
	fs.fillEntryOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) Forget(nodeid, _ uint64) {
	start := time.Now()
	fs.forgetCachedInode(nodeid)
	fs.stats.record(opForget, start, fuse.OK, 0)
}

func (fs *RawFS) GetAttr(cancel <-chan struct{}, input *fuse.GetAttrIn, out *fuse.AttrOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opGetAttr, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		out.SetTimeout(0)
		fs.fillVirtualStatsAttr(&out.Attr)
		return fuse.OK
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()
	if removed, ok := fs.handles.removedDirInode(input.NodeId); ok {
		out.SetTimeout(0)
		fs.fillAttrOut(out, removed)
		return fuse.OK
	}

	ctx, done := fs.readContext(cancel)
	defer done()

	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.GetAttr(ctx, input.NodeId)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		if fs.IsFenced() && fs.cfg.EnableStatsFile && input.NodeId == fuse.FUSE_ROOT_ID {
			out.SetTimeout(0)
			out.Attr = fuse.Attr{
				Ino:     fuse.FUSE_ROOT_ID,
				Mode:    syscall.S_IFDIR | 0o555,
				Nlink:   2,
				Blksize: fsmodel.DefaultStatFSBlockSize,
			}
			return fuse.OK
		}
		return status
	}
	fs.trackCachedInode(inode.Ino)
	fs.fillAttrOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) SetAttr(cancel <-chan struct{}, input *fuse.SetAttrIn, out *fuse.AttrOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opSetAttr, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.EACCES
	}

	valid := input.Valid
	if valid&fuse.FATTR_FH != 0 {
		h, st := fs.checkedHandle(input.NodeId, input.Fh, false)
		if st != fuse.OK {
			return st
		}
		if valid&fuse.FATTR_SIZE != 0 && !h.canWrite {
			return fuse.EBADF
		}
	}

	hasUpdate := valid&setAttrUpdateMask != 0
	if !hasUpdate {
		ctx, done := fs.readContext(cancel)
		defer done()
		var inode fsmodel.Inode
		status = fs.withBackend(func(b Backend) error {
			got, err := b.GetAttr(ctx, input.NodeId)
			if err != nil {
				return err
			}
			inode = got
			return nil
		})
		if status != fuse.OK {
			return status
		}
		fs.fillAttrOut(out, inode)
		return fuse.OK
	}

	unlock := fs.inodeLocks.lock(input.NodeId)
	defer unlock()

	req := fsmodel.SetAttrReq{
		ExplicitKillPriv: fs.explicitKillPriv.Load(),
		KillSUIDGID:      valid&fuse.FATTR_KILL_SUIDGID != 0,
	}
	if valid&fuse.FATTR_MODE != 0 {
		mode := input.Mode
		req.Mode = &mode
	}
	if valid&fuse.FATTR_UID != 0 {
		uid := input.Uid
		req.UID = &uid
	}
	if valid&fuse.FATTR_GID != 0 {
		gid := input.Gid
		req.GID = &gid
	}
	if valid&fuse.FATTR_SIZE != 0 {
		size := input.Size
		req.Size = &size
	}
	if valid&fuse.FATTR_ATIME_NOW != 0 {
		req.AtimeNow = true
	} else if valid&fuse.FATTR_ATIME != 0 {
		at := fuseTimeToNano(input.Atime, input.Atimensec)
		req.Atime = &at
	}
	if valid&fuse.FATTR_MTIME_NOW != 0 {
		req.MtimeNow = true
	} else if valid&fuse.FATTR_MTIME != 0 {
		mt := fuseTimeToNano(input.Mtime, input.Mtimensec)
		req.Mtime = &mt
	}
	if valid&fuse.FATTR_CTIME != 0 {
		ct := fuseTimeToNano(input.Ctime, input.Ctimensec)
		req.Ctime = &ct
	}

	ctx := fs.writeContext()
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.SetAttr(ctx, input.NodeId, req)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	fs.fillAttrOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) Mkdir(cancel <-chan struct{}, input *fuse.MkdirIn, name string, out *fuse.EntryOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opMkdir, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsName(input.NodeId, name) {
		return fuse.EACCES
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx := fs.writeContext()
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.Mkdir(ctx, input.NodeId, name, input.Mode&0o7777, input.Uid, input.Gid)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	fs.trackCachedEntry(input.NodeId, name, inode.Ino)
	fs.fillEntryOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) Mknod(cancel <-chan struct{}, input *fuse.MknodIn, name string, out *fuse.EntryOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opMknod, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsName(input.NodeId, name) {
		return fuse.EACCES
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx := fs.writeContext()
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.Mknod(ctx, input.NodeId, name, input.Mode&0o177777, input.Uid, input.Gid, input.Rdev)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	fs.trackCachedEntry(input.NodeId, name, inode.Ino)
	fs.fillEntryOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) Symlink(cancel <-chan struct{}, header *fuse.InHeader, pointedTo, linkName string, out *fuse.EntryOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opSymlink, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsName(header.NodeId, linkName) {
		return fuse.EACCES
	}
	if fs.isVirtualStatsIno(header.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx := fs.writeContext()
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.Symlink(ctx, header.NodeId, linkName, pointedTo, header.Uid, header.Gid)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	fs.trackCachedEntry(header.NodeId, linkName, inode.Ino)
	fs.fillEntryOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) Readlink(cancel <-chan struct{}, header *fuse.InHeader) (target []byte, status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opReadlink, start, status, 0) }()

	if fs.isVirtualStatsIno(header.NodeId) {
		return nil, fuse.EINVAL
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return nil, status
	}
	defer fs.endOp()

	ctx, done := fs.readContext(cancel)
	defer done()

	status = fs.withBackend(func(b Backend) error {
		got, err := b.Readlink(ctx, header.NodeId)
		if err != nil {
			return err
		}
		target = got
		return nil
	})
	if status != fuse.OK {
		return nil, status
	}
	return target, fuse.OK
}

func (fs *RawFS) Link(cancel <-chan struct{}, input *fuse.LinkIn, filename string, out *fuse.EntryOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opLink, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsIno(input.Oldnodeid) || fs.isVirtualStatsName(input.NodeId, filename) {
		return fuse.EACCES
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	unlock := fs.inodeLocks.lock(input.Oldnodeid)
	defer unlock()

	ctx := fs.writeContext()
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.Link(ctx, input.Oldnodeid, input.NodeId, filename)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	fs.handles.clearOrphan(input.Oldnodeid)
	fs.trackCachedEntry(input.NodeId, filename, inode.Ino)
	fs.fillEntryOut(out, inode)
	return fuse.OK
}

func (fs *RawFS) Unlink(cancel <-chan struct{}, header *fuse.InHeader, name string) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opUnlink, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsName(header.NodeId, name) {
		return fuse.EACCES
	}
	if fs.isVirtualStatsIno(header.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx := fs.writeContext()
	var childIno uint64
	if fs.handles.anyOpenFiles() {
		lookupSt := fs.withBackend(func(b Backend) error {
			ent, _, err := b.Lookup(ctx, header.NodeId, name)
			if err != nil {
				return err
			}
			childIno = ent.Ino
			return nil
		})
		if lookupSt != fuse.OK {
			return lookupSt
		}
	}

	if childIno != 0 {
		unlock := fs.inodeLocks.lock(childIno)
		defer unlock()
	}

	openInClient := childIno != 0 && fs.handles.isOpen(childIno)
	status = fs.withBackend(func(b Backend) error {
		return b.Unlink(ctx, header.NodeId, name, openInClient)
	})
	if status != fuse.OK {
		return status
	}
	fs.forgetCachedEntry(header.NodeId, name)
	if openInClient {
		fs.handles.markOrphan(childIno)
	}
	return fuse.OK
}

func (fs *RawFS) Rmdir(cancel <-chan struct{}, header *fuse.InHeader, name string) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opRmdir, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsName(header.NodeId, name) || fs.isVirtualStatsIno(header.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx := fs.writeContext()
	var (
		childInode fsmodel.Inode
		hasChild   bool
	)
	if fs.handles.anyOpenDirs() {
		_ = fs.withBackend(func(b Backend) error {
			_, got, err := b.Lookup(ctx, header.NodeId, name)
			if err != nil {
				return err
			}
			childInode = got
			hasChild = true
			return nil
		})
	}

	status = fs.withBackend(func(b Backend) error {
		return b.Rmdir(ctx, header.NodeId, name)
	})
	if status != fuse.OK {
		return status
	}
	fs.forgetCachedEntry(header.NodeId, name)
	if hasChild {
		fs.handles.markRemovedDir(childInode)
	}
	return fuse.OK
}

func (fs *RawFS) Rename(cancel <-chan struct{}, input *fuse.RenameIn, oldName, newName string) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opRename, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsName(input.NodeId, oldName) || fs.isVirtualStatsName(input.Newdir, newName) {
		return fuse.EACCES
	}
	if fs.isVirtualStatsIno(input.NodeId) || fs.isVirtualStatsIno(input.Newdir) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx := fs.writeContext()
	var targetInode fsmodel.Inode
	var hasTarget bool
	if input.Flags&(renameExchange|renameNoReplace) == 0 && (fs.handles.anyOpenFiles() || fs.handles.anyOpenDirs()) {
		_ = fs.withBackend(func(b Backend) error {
			_, got, err := b.Lookup(ctx, input.Newdir, newName)
			if err != nil {
				return err
			}
			targetInode = got
			hasTarget = true
			return nil
		})
	}

	var targetOpen bool
	if hasTarget {
		unlock := fs.inodeLocks.lock(targetInode.Ino)
		defer unlock()
		if targetInode.Mode&fsmodel.ModeTypeMask != fsmodel.ModeDir {
			targetOpen = fs.handles.isOpen(targetInode.Ino)
		}
	}

	var diskFlags uint32
	if input.Flags&renameNoReplace != 0 {
		diskFlags |= fsmodel.RenameNoReplace
	}
	if input.Flags&renameExchange != 0 {
		diskFlags |= fsmodel.RenameExchange
	}
	if input.Flags&renameWhiteout != 0 {
		diskFlags |= fsmodel.RenameWhiteout
	}
	if unknown := input.Flags &^ (renameNoReplace | renameExchange | renameWhiteout); unknown != 0 {
		diskFlags |= unknown
	}

	status = fs.withBackend(func(b Backend) error {
		return b.Rename(ctx, fsmodel.RenameReq{
			OldParentIno:       input.NodeId,
			OldName:            oldName,
			NewParentIno:       input.Newdir,
			NewName:            newName,
			Flags:              diskFlags,
			TargetOpenInClient: targetOpen,
		})
	})
	if status != fuse.OK {
		return status
	}
	fs.forgetCachedEntry(input.NodeId, oldName)
	fs.trackCachedEntry(input.Newdir, newName, 0)
	if hasTarget && input.Flags&renameExchange == 0 {
		if targetInode.Mode&fsmodel.ModeTypeMask == fsmodel.ModeDir {
			fs.handles.markRemovedDir(targetInode)
		} else if targetOpen {
			fs.handles.markOrphan(targetInode.Ino)
		}
	}
	return fuse.OK
}

func (fs *RawFS) StatFs(cancel <-chan struct{}, _ *fuse.InHeader, out *fuse.StatfsOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opStatFs, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	ctx, done := fs.readContext(cancel)
	defer done()

	var res fsmodel.StatFSResult
	status = fs.withBackend(func(b Backend) error {
		got, err := b.StatFS(ctx)
		if err != nil {
			return err
		}
		res = got
		return nil
	})
	if status != fuse.OK {
		return status
	}
	*out = fuse.StatfsOut{
		Blocks:  res.Blocks,
		Bfree:   res.Bfree,
		Bavail:  res.Bavail,
		Files:   res.Files,
		Ffree:   res.Ffree,
		Bsize:   res.Bsize,
		NameLen: res.Namelen,
		Frsize:  res.Frsize,
	}
	return fuse.OK
}
