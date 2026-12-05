package vfs

import (
	"context"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
)

func (fs *RawFS) Create(cancel <-chan struct{}, input *fuse.CreateIn, name string, out *fuse.CreateOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opCreate, start, status, 0) }()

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
	if input.Flags&uint32(syscall.O_ACCMODE) == syscall.O_ACCMODE {
		return fuse.EINVAL
	}

	ctx := fs.writeContext()
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.Create(ctx, input.NodeId, name, fsmodel.ModeRegular|(input.Mode&0o7777), input.Uid, input.Gid)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}

	directIO := fs.cfg.DirectIO ||
		input.Flags&openFlagDirect != 0 ||
		inode.Flags&(fsmodel.FlagAppend|fsmodel.FlagImmutable) != 0

	h := fs.handles.open(inode.Ino, input.Flags, false, directIO)
	fs.trackCachedEntry(input.NodeId, name, inode.Ino)
	fs.fillEntryOut(&out.EntryOut, inode)
	out.Fh = h.fh
	switch {
	case directIO:
		out.OpenFlags = fuse.FOPEN_DIRECT_IO
	case input.Flags&uint32(syscall.O_TRUNC) != 0:
		out.OpenFlags = 0
	default:
		out.OpenFlags = fuse.FOPEN_KEEP_CACHE
	}
	return fuse.OK
}

func (fs *RawFS) Tmpfile(cancel <-chan struct{}, input *fuse.CreateIn, out *fuse.CreateOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opTmpfile, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if status = fs.checkWritable(); status != fuse.OK {
		return status
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}
	accMode := input.Flags & uint32(syscall.O_ACCMODE)
	if accMode != syscall.O_WRONLY && accMode != syscall.O_RDWR {
		return fuse.EINVAL
	}

	ctx := fs.writeContext()
	exclusive := input.Flags&uint32(syscall.O_EXCL) != 0
	var inode fsmodel.Inode
	status = fs.withBackend(func(b Backend) error {
		got, err := b.CreateTmpfile(ctx, input.NodeId, fsmodel.ModeRegular|(input.Mode&0o7777), input.Uid, input.Gid, exclusive)
		if err != nil {
			return err
		}
		inode = got
		return nil
	})
	if status != fuse.OK {
		return status
	}

	directIO := fs.cfg.DirectIO ||
		input.Flags&openFlagDirect != 0 ||
		inode.Flags&(fsmodel.FlagAppend|fsmodel.FlagImmutable) != 0

	h := fs.handles.open(inode.Ino, input.Flags, false, directIO)
	fs.handles.markOrphan(inode.Ino)
	fs.trackCachedInode(inode.Ino)
	fs.fillEntryOut(&out.EntryOut, inode)
	out.Fh = h.fh
	if directIO {
		out.OpenFlags = fuse.FOPEN_DIRECT_IO
	} else {
		out.OpenFlags = fuse.FOPEN_KEEP_CACHE
	}
	return fuse.OK
}

func (fs *RawFS) Open(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opOpen, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		return fs.openVirtualStats(input, out)
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()
	accMode := input.Flags & uint32(syscall.O_ACCMODE)
	if accMode == syscall.O_ACCMODE {
		return fuse.EINVAL
	}
	trunc := input.Flags&uint32(syscall.O_TRUNC) != 0
	if accMode != syscall.O_RDONLY || trunc {
		if status = fs.checkWritable(); status != fuse.OK {
			return status
		}
	}

	var unlock func()
	if trunc {
		unlock = fs.inodeLocks.lock(input.NodeId)
	} else {
		unlock = fs.inodeLocks.rlock(input.NodeId)
	}
	defer unlock()

	var inode fsmodel.Inode
	if trunc {
		ctx := fs.writeContext()
		zero := uint64(0)
		status = fs.withBackend(func(b Backend) error {
			got, err := b.SetAttr(ctx, input.NodeId, fsmodel.SetAttrReq{
				Size:             &zero,
				ExplicitKillPriv: fs.explicitKillPriv.Load(),
				KillSUIDGID:      input.Mode&fuseOpenKillSUIDGID != 0,
			})
			if err != nil {
				return err
			}
			inode = got
			return nil
		})
	} else {
		ctx, done := fs.readContext(cancel)
		defer done()
		status = fs.withBackend(func(b Backend) error {
			got, err := b.GetAttr(ctx, input.NodeId)
			if err != nil {
				return err
			}
			if got.Mode&fsmodel.ModeTypeMask == fsmodel.ModeDir {
				return fsmodel.ErrIsDir
			}
			inode = got
			return nil
		})
	}
	if status != fuse.OK {
		return status
	}

	directIO := fs.cfg.DirectIO ||
		input.Flags&openFlagDirect != 0 ||
		inode.Flags&(fsmodel.FlagAppend|fsmodel.FlagImmutable) != 0

	h := fs.handles.open(input.NodeId, input.Flags, false, directIO)
	out.Fh = h.fh
	switch {
	case directIO:
		out.OpenFlags = fuse.FOPEN_DIRECT_IO
	case !fs.cfg.ReadOnly && !trunc && !fs.IsFenced():
		out.OpenFlags = fuse.FOPEN_KEEP_CACHE
	default:
		out.OpenFlags = 0
	}
	return fuse.OK
}

func (fs *RawFS) Read(cancel <-chan struct{}, input *fuse.ReadIn, buf []byte) (res fuse.ReadResult, status fuse.Status) {
	start := time.Now()
	defer func() {
		var n uint64
		if status == fuse.OK && res != nil {
			n = uint64(res.Size())
		}
		fs.stats.record(opRead, start, status, n)
	}()

	if fs.isVirtualStatsIno(input.NodeId) {
		return fs.readVirtualStats(input, buf)
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return nil, status
	}
	defer fs.endOp()
	if _, status = fs.checkedHandle(input.NodeId, input.Fh, false); status != fuse.OK {
		return nil, status
	}

	want := int(input.Size)
	if len(buf) > 0 && len(buf) < want {
		want = len(buf)
	}
	if want <= 0 {
		return fuse.ReadResultData(nil), fuse.OK
	}

	dest := buf
	if len(dest) < want {
		dest = make([]byte, want)
	} else {
		dest = dest[:want]
	}

	ctx, done := fs.readContext(cancel)
	defer done()

	var data []byte
	status = fs.withBackend(func(b Backend) error {
		got, err := b.ReadInto(ctx, input.NodeId, int64(input.Offset), want, dest)
		if err != nil {
			return err
		}
		data = got
		return nil
	})
	if status != fuse.OK {
		return nil, status
	}
	return fuse.ReadResultData(data), fuse.OK
}

func (fs *RawFS) writeData(cancel <-chan struct{}, input *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
	if st := fs.beginOp(cancel); st != fuse.OK {
		return 0, st
	}
	defer fs.endOp()

	if st := fs.checkWritable(); st != fuse.OK {
		return 0, st
	}
	if fs.isVirtualStatsIno(input.NodeId) {
		return 0, fuse.EACCES
	}
	h, st := fs.checkedHandle(input.NodeId, input.Fh, false)
	if st != fuse.OK {
		return 0, st
	}
	if !h.canWrite {
		return 0, fuse.EBADF
	}

	isWriteCache := input.WriteFlags&fuseWriteCache != 0
	opts := fsmodel.WriteOptions{
		WriteCache:       isWriteCache,
		ExplicitKillPriv: fs.explicitKillPriv.Load(),
		KillSUIDGID:      input.WriteFlags&fuseWriteKillSUIDGID != 0,
		Append:           h.directIO && h.appendMode && !isWriteCache,
	}

	ctx := fs.writeContext()
	var written int
	st = fs.withBackend(func(b Backend) error {
		n, _, err := b.WriteWithOptions(ctx, input.NodeId, int64(input.Offset), data, opts)
		if err != nil {
			return err
		}
		written = n
		return nil
	})
	if st != fuse.OK {
		return 0, st
	}
	return uint32(written), fuse.OK
}

func (fs *RawFS) Write(cancel <-chan struct{}, input *fuse.WriteIn, data []byte) (written uint32, status fuse.Status) {
	start := time.Now()
	defer func() {
		var n uint64
		if status == fuse.OK {
			n = uint64(written)
		}
		fs.stats.record(opWrite, start, status, n)
	}()
	return fs.writeData(cancel, input, data)
}

func (fs *RawFS) Writev(cancel <-chan struct{}, input *fuse.WriteIn, data [][]byte) (written uint32, status fuse.Status) {
	start := time.Now()
	defer func() {
		var n uint64
		if status == fuse.OK {
			n = uint64(written)
		}
		fs.stats.record(opWritev, start, status, n)
	}()

	switch len(data) {
	case 0:
		return fs.writeData(cancel, input, nil)
	case 1:
		return fs.writeData(cancel, input, data[0])
	default:
		var total int
		for _, seg := range data {
			total += len(seg)
		}
		merged := make([]byte, 0, total)
		for _, seg := range data {
			merged = append(merged, seg...)
		}
		return fs.writeData(cancel, input, merged)
	}
}

func (fs *RawFS) Flush(cancel <-chan struct{}, input *fuse.FlushIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFlush, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		_, status = fs.checkedHandle(VirtualStatsIno, input.Fh, false)
		return status
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	h, status := fs.checkedHandle(input.NodeId, input.Fh, false)
	if status != fuse.OK {
		return status
	}
	if fs.IsFenced() {
		return fuse.EBUSY
	}
	epoch := fs.SessionState().Epoch
	if !fs.cfg.ReadOnly && h.canWrite && epoch != 0 {
		ctx := fsmodel.WithWriterEpoch(context.Background(), epoch)
		status = fs.withBackend(func(b Backend) error {
			bm, err := b.BranchInfo(ctx)
			if err != nil {
				return err
			}
			if bm.WriterEpoch != epoch {
				return fsmodel.ErrStaleEpoch
			}
			return nil
		})
		if status != fuse.OK {
			return status
		}
	}
	return fuse.OK
}

func (fs *RawFS) Fsync(cancel <-chan struct{}, input *fuse.FsyncIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFsync, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		_, status = fs.checkedHandle(VirtualStatsIno, input.Fh, false)
		return status
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	if _, status = fs.checkedHandle(input.NodeId, input.Fh, false); status != fuse.OK {
		return status
	}
	if fs.IsFenced() {
		return fuse.EBUSY
	}
	if fs.cfg.ReadOnly {
		return fuse.OK
	}

	ctx, done := fs.readContext(cancel)
	defer done()
	if epoch := fs.SessionState().Epoch; epoch != 0 {
		ctx = fsmodel.WithWriterEpoch(ctx, epoch)
	}
	return fs.withBackend(func(b Backend) error {
		return b.Fsync(ctx, input.NodeId)
	})
}

func (fs *RawFS) Release(_ <-chan struct{}, input *fuse.ReleaseIn) {
	start := time.Now()
	defer func() { fs.stats.record(opRelease, start, fuse.OK, 0) }()

	if input.NodeId == VirtualStatsIno {
		fs.handles.release(input.Fh)
		return
	}
	if fs.beginOp(nil) != fuse.OK {
		return
	}
	defer fs.endOp()

	unlock := fs.inodeLocks.lock(input.NodeId)
	defer unlock()

	h, lastForIno, wasOrphan := fs.handles.release(input.Fh)
	if h == nil || h.isDir {
		return
	}
	if lastForIno && wasOrphan && !fs.cfg.ReadOnly && !fs.IsFenced() {
		ctx := fs.writeContext()
		_ = fs.withBackend(func(b Backend) error {
			return b.PurgeOrphanInode(ctx, input.NodeId)
		})
	}
}

func (fs *RawFS) Fallocate(cancel <-chan struct{}, input *fuse.FallocateIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFallocate, start, status, 0) }()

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
	h, status := fs.checkedHandle(input.NodeId, input.Fh, false)
	if status != fuse.OK {
		return status
	}
	if !h.canWrite {
		return fuse.EBADF
	}

	unlock := fs.inodeLocks.lock(input.NodeId)
	defer unlock()

	ctx := fs.writeContext()
	return fs.withBackend(func(b Backend) error {
		return b.Fallocate(ctx, input.NodeId, input.Offset, input.Length, input.Mode)
	})
}
