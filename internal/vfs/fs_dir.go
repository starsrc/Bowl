package vfs

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/disk"
)

func (fs *RawFS) OpenDir(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opOpenDir, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}

	ctx, done := fs.readContext(cancel)
	defer done()

	status = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		inode, err := ds.GetAttr(ctx, fs.cfg.Branch, input.NodeId)
		if err != nil {
			return err
		}
		if inode.Mode&disk.ModeTypeMask != disk.ModeDir {
			return disk.ErrNotDir
		}
		return nil
	})
	if status != fuse.OK {
		return status
	}

	h := fs.handles.open(input.NodeId, input.Flags, true, false)
	out.Fh = h.fh
	return fuse.OK
}

func (fs *RawFS) fetchDirPage(ctx context.Context, parentIno uint64, startAfter string) ([]disk.DirEntryPlus, fuse.Status) {
	var page []disk.DirEntryPlus
	st := fs.withDisk(ctx, func(ds *disk.DiskStore) error {
		got, err := ds.ReadDirPlusAfter(ctx, fs.cfg.Branch, parentIno, startAfter, disk.MaxReadDirAfterLimit)
		if err != nil {
			return err
		}
		page = got
		return nil
	})
	return page, st
}

func (fs *RawFS) readDirStream(
	cancel <-chan struct{},
	input *fuse.ReadIn,
	emit func(ent disk.DirEntryPlus, off uint64, isDot bool) bool,
) fuse.Status {
	h, st := fs.checkedHandle(input.NodeId, input.Fh, true)
	if st != fuse.OK {
		return st
	}
	if fs.handles.isRemovedDir(input.NodeId) {
		return fuse.OK
	}

	h.dirMu.Lock()
	defer h.dirMu.Unlock()

	if input.Offset == 0 {
		h.resetDirCacheLocked()
	}

	ctx, done := fs.readContext(cancel)
	defer done()

	if input.Offset < 2 {
		var dirInode, parentInode disk.Inode
		st = fs.withDisk(ctx, func(ds *disk.DiskStore) error {
			got, err := ds.GetAttr(ctx, fs.cfg.Branch, input.NodeId)
			if err != nil {
				return err
			}
			if got.Mode&disk.ModeTypeMask != disk.ModeDir {
				return disk.ErrNotDir
			}
			dirInode = got
			parentInode = got
			if input.NodeId != disk.RootIno && got.ParentIno > 0 {
				p, pErr := ds.GetAttr(ctx, fs.cfg.Branch, got.ParentIno)
				if pErr == nil {
					parentInode = p
				} else if !errors.Is(pErr, disk.ErrNotFound) {
					return pErr
				}
			}
			return nil
		})
		if st != fuse.OK {
			return st
		}
		if dirInode.Nlink == 0 {
			return fuse.OK
		}
		if input.Offset < 1 {
			if !emit(disk.DirEntryPlus{Name: ".", Ino: dirInode.Ino, Mode: dirInode.Mode, Inode: dirInode}, 1, true) {
				return fuse.OK
			}
		}
		if input.Offset < 2 {
			if !emit(disk.DirEntryPlus{Name: "..", Ino: parentInode.Ino, Mode: parentInode.Mode, Inode: parentInode}, 2, true) {
				return fuse.OK
			}
		}
	}

	curOff := max(input.Offset, uint64(2))
	for {
		nextOff := curOff + 1
		if h.dirBaseOff > 0 && nextOff >= h.dirBaseOff && nextOff < h.dirBaseOff+uint64(len(h.dirPage)) {
			startIdx := int(nextOff - h.dirBaseOff)
			for i := startIdx; i < len(h.dirPage); i++ {
				entOff := h.dirBaseOff + uint64(i)
				if !emit(h.dirPage[i], entOff, false) {
					return fuse.OK
				}
				curOff = entOff
			}
			continue
		}

		if h.dirBaseOff > 0 && nextOff == h.dirBaseOff+uint64(len(h.dirPage)) {
			if h.dirEOF {
				return fuse.OK
			}
			page, fetchSt := fs.fetchDirPage(ctx, input.NodeId, h.dirLastName)
			if fetchSt != fuse.OK {
				return fetchSt
			}
			h.dirPage = page
			h.dirBaseOff = nextOff
			if len(page) > 0 {
				h.dirLastName = page[len(page)-1].Name
			}
			if len(page) < int(disk.MaxReadDirAfterLimit) {
				h.dirEOF = true
			}
			if len(page) == 0 {
				return fuse.OK
			}
			continue
		}

		if h.dirBaseOff == 0 && curOff == 2 {
			page, fetchSt := fs.fetchDirPage(ctx, input.NodeId, "")
			if fetchSt != fuse.OK {
				return fetchSt
			}
			h.dirPage = page
			h.dirBaseOff = 3
			if len(page) > 0 {
				h.dirLastName = page[len(page)-1].Name
			}
			if len(page) < int(disk.MaxReadDirAfterLimit) {
				h.dirEOF = true
			}
			if len(page) == 0 {
				return fuse.OK
			}
			continue
		}

		h.resetDirCacheLocked()
		base := uint64(3)
		cursor := ""
		for {
			page, fetchSt := fs.fetchDirPage(ctx, input.NodeId, cursor)
			if fetchSt != fuse.OK {
				return fetchSt
			}
			eof := len(page) < int(disk.MaxReadDirAfterLimit)
			if len(page) > 0 {
				cursor = page[len(page)-1].Name
			}
			if nextOff < base+uint64(len(page)) || eof {
				h.dirPage = page
				h.dirBaseOff = base
				h.dirLastName = cursor
				h.dirEOF = eof
				if len(page) == 0 || nextOff >= base+uint64(len(page)) {
					return fuse.OK
				}
				break
			}
			base += uint64(len(page))
		}
	}
}

func (fs *RawFS) ReadDir(cancel <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opReadDir, start, status, 0) }()

	return fs.readDirStream(cancel, input, func(ent disk.DirEntryPlus, off uint64, _ bool) bool {
		return out.AddDirEntry(fuse.DirEntry{
			Ino:  ent.Ino,
			Name: ent.Name,
			Mode: ent.Mode,
			Off:  off,
		})
	})
}

func (fs *RawFS) ReadDirPlus(cancel <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opReadDirPlus, start, status, 0) }()

	return fs.readDirStream(cancel, input, func(ent disk.DirEntryPlus, off uint64, isDot bool) bool {
		eo := out.AddDirLookupEntry(fuse.DirEntry{
			Ino:  ent.Ino,
			Name: ent.Name,
			Mode: ent.Mode,
			Off:  off,
		})
		if eo == nil {
			return false
		}
		if isDot {
			*eo = fuse.EntryOut{}
		} else {
			fs.fillEntryOut(eo, ent.Inode)
		}
		return true
	})
}

func (fs *RawFS) FsyncDir(cancel <-chan struct{}, input *fuse.FsyncIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFsyncDir, start, status, 0) }()

	if _, status = fs.checkedHandle(input.NodeId, input.Fh, true); status != fuse.OK {
		return status
	}
	if fs.handles.isRemovedDir(input.NodeId) {
		return fuse.OK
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
		return ds.FsyncDir(ctx, fs.cfg.Branch, input.NodeId)
	})
}

func (fs *RawFS) ReleaseDir(input *fuse.ReleaseIn) {
	start := time.Now()
	defer func() { fs.stats.record(opReleaseDir, start, fuse.OK, 0) }()

	h, ok := fs.handles.get(input.Fh)
	if !ok || !h.isDir || h.ino != input.NodeId {
		return
	}
	fs.handles.release(input.Fh)
}
