package vfs

import (
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/disk"
)

func (fs *RawFS) Create(_ <-chan struct{}, input *fuse.CreateIn, name string, out *fuse.CreateOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opCreate, start, status, 0) }()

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
	var inode disk.Inode
	status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		got, err := ds.Create(ctx, fs.cfg.Branch, input.NodeId, name, disk.ModeRegular|(input.Mode&0o7777), input.Uid, input.Gid)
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
		inode.Flags&(disk.FlagAppend|disk.FlagImmutable) != 0

	h := fs.handles.open(inode.Ino, input.Flags, false, directIO)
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

func (fs *RawFS) Tmpfile(_ <-chan struct{}, input *fuse.CreateIn, out *fuse.CreateOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opTmpfile, start, status, 0) }()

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
	var inode disk.Inode
	status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		got, err := ds.CreateTmpfile(ctx, fs.cfg.Branch, input.NodeId, disk.ModeRegular|(input.Mode&0o7777), input.Uid, input.Gid, exclusive)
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
		inode.Flags&(disk.FlagAppend|disk.FlagImmutable) != 0

	h := fs.handles.open(inode.Ino, input.Flags, false, directIO)
	fs.handles.markOrphan(inode.Ino)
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

	var inode disk.Inode
	if trunc {
		ctx := fs.writeContext()
		zero := uint64(0)
		status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
			got, err := ds.SetAttr(ctx, fs.cfg.Branch, input.NodeId, disk.SetAttrReq{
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
		status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
			got, err := ds.GetAttr(ctx, fs.cfg.Branch, input.NodeId)
			if err != nil {
				return err
			}
			if got.Mode&disk.ModeTypeMask == disk.ModeDir {
				return disk.ErrIsDir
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
		inode.Flags&(disk.FlagAppend|disk.FlagImmutable) != 0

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
	status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		got, err := ds.ReadInto(ctx, fs.cfg.Branch, input.NodeId, int64(input.Offset), want, dest)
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

func (fs *RawFS) writeData(input *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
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
	opts := disk.WriteOptions{
		WriteCache:       isWriteCache,
		ExplicitKillPriv: fs.explicitKillPriv.Load(),
		KillSUIDGID:      input.WriteFlags&fuseWriteKillSUIDGID != 0,
		Append:           h.directIO && h.appendMode && !isWriteCache,
	}

	ctx := fs.writeContext()
	var written int
	st = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		n, _, err := ds.WriteWithOptions(ctx, fs.cfg.Branch, input.NodeId, int64(input.Offset), data, opts)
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

func (fs *RawFS) Write(_ <-chan struct{}, input *fuse.WriteIn, data []byte) (written uint32, status fuse.Status) {
	start := time.Now()
	defer func() {
		var n uint64
		if status == fuse.OK {
			n = uint64(written)
		}
		fs.stats.record(opWrite, start, status, n)
	}()
	return fs.writeData(input, data)
}

func (fs *RawFS) Writev(_ <-chan struct{}, input *fuse.WriteIn, data [][]byte) (written uint32, status fuse.Status) {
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
		return fs.writeData(input, nil)
	case 1:
		return fs.writeData(input, data[0])
	default:
		var total int
		for _, seg := range data {
			total += len(seg)
		}
		merged := make([]byte, 0, total)
		for _, seg := range data {
			merged = append(merged, seg...)
		}
		return fs.writeData(input, merged)
	}
}

func (fs *RawFS) Flush(_ <-chan struct{}, input *fuse.FlushIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFlush, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		_, status = fs.checkedHandle(VirtualStatsIno, input.Fh, false)
		return status
	}
	h, status := fs.checkedHandle(input.NodeId, input.Fh, false)
	if status != fuse.OK {
		return status
	}
	if fs.IsFenced() {
		return fuse.EBUSY
	}
	if !fs.cfg.ReadOnly && h.canWrite && fs.cfg.Epoch != 0 {
		ctx := fs.writeContext()
		status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
			bm, err := ds.GetBranch(fs.cfg.Branch)
			if err != nil {
				return err
			}
			if bm.WriterEpoch != fs.cfg.Epoch {
				return disk.ErrStaleEpoch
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
	if fs.cfg.Epoch != 0 {
		ctx = disk.WithWriterEpoch(ctx, fs.cfg.Epoch)
	}
	return fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		return ds.Fsync(ctx, fs.cfg.Branch, input.NodeId)
	})
}

func (fs *RawFS) Release(_ <-chan struct{}, input *fuse.ReleaseIn) {
	start := time.Now()
	defer func() { fs.stats.record(opRelease, start, fuse.OK, 0) }()

	if input.NodeId == VirtualStatsIno {
		fs.handles.release(input.Fh)
		return
	}

	unlock := fs.inodeLocks.lock(input.NodeId)
	defer unlock()

	h, lastForIno, wasOrphan := fs.handles.release(input.Fh)
	if h == nil || h.isDir {
		return
	}
	if lastForIno && wasOrphan && !fs.cfg.ReadOnly && !fs.IsFenced() {
		ctx := fs.writeContext()
		_ = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
			return ds.PurgeOrphanInode(ctx, fs.cfg.Branch, input.NodeId)
		})
	}
}

func (fs *RawFS) Fallocate(_ <-chan struct{}, input *fuse.FallocateIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFallocate, start, status, 0) }()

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
	return fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		return ds.Fallocate(ctx, fs.cfg.Branch, input.NodeId, input.Offset, input.Length, input.Mode)
	})
}
