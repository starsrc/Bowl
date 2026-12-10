package vfs

import (
	"context"
	"errors"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
)

func (fs *RawFS) OpenDir(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opOpenDir, start, status, 0) }()

	if fs.isVirtualStatsIno(input.NodeId) {
		return fuse.Status(syscall.ENOTDIR)
	}
	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

	ctx, done := fs.readContext(cancel)
	defer done()

	status = fs.withBackend(func(b Backend) error {
		inode, err := b.GetAttr(ctx, input.NodeId)
		if err != nil {
			return err
		}
		if inode.Mode&fsmodel.ModeTypeMask != fsmodel.ModeDir {
			return fsmodel.ErrNotDir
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

func (fs *RawFS) fetchDirPage(ctx context.Context, parentIno uint64, startAfter string, needInodes bool) (page []fsmodel.DirEntryPlus, hasInodes bool, st fuse.Status) {
	st = fs.withBackend(func(b Backend) error {
		if !needInodes {
			if dr, ok := b.(DirReader); ok {
				got, err := dr.ReadDirAfter(ctx, parentIno, startAfter, fsmodel.MaxReadDirAfterLimit)
				if err != nil {
					return err
				}
				page = make([]fsmodel.DirEntryPlus, len(got))
				for i, ent := range got {
					page[i] = fsmodel.DirEntryPlus{
						Name:       ent.Name,
						Ino:        ent.Ino,
						Mode:       ent.Mode,
						NextOffset: ent.NextOffset,
					}
				}
				hasInodes = false
				return nil
			}
		}
		got, err := b.ReadDirPlusAfter(ctx, parentIno, startAfter, fsmodel.MaxReadDirAfterLimit)
		if err != nil {
			return err
		}
		page = got
		hasInodes = true
		return nil
	})
	return page, hasInodes, st
}

func (fs *RawFS) readDirStream(
	cancel <-chan struct{},
	input *fuse.ReadIn,
	needInodes bool,
	emit func(ent fsmodel.DirEntryPlus, off uint64, isDot bool) bool,
) fuse.Status {
	if st := fs.beginOp(cancel); st != fuse.OK {
		return st
	}
	defer fs.endOp()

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
		var dirInode, parentInode fsmodel.Inode
		st = fs.withBackend(func(b Backend) error {
			got, err := b.GetAttr(ctx, input.NodeId)
			if err != nil {
				return err
			}
			if got.Mode&fsmodel.ModeTypeMask != fsmodel.ModeDir {
				return fsmodel.ErrNotDir
			}
			dirInode = got
			parentInode = got
			if input.NodeId != fsmodel.RootIno && got.ParentIno > 0 {
				p, pErr := b.GetAttr(ctx, got.ParentIno)
				if pErr == nil {
					parentInode = p
				} else if !errors.Is(pErr, fsmodel.ErrNotFound) {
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
			if !emit(fsmodel.DirEntryPlus{Name: ".", Ino: dirInode.Ino, Mode: dirInode.Mode, Inode: dirInode}, 1, true) {
				return fuse.OK
			}
		}
		if input.Offset < 2 {
			if !emit(fsmodel.DirEntryPlus{Name: "..", Ino: parentInode.Ino, Mode: parentInode.Mode, Inode: parentInode}, 2, true) {
				return fuse.OK
			}
		}
	}

	curOff := max(input.Offset, uint64(2))
	for {
		nextOff := curOff + 1
		if h.dirBaseOff > 0 && (!needInodes || h.dirPageHasInodes) && nextOff >= h.dirBaseOff && nextOff < h.dirBaseOff+uint64(len(h.dirPage)) {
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
			page, hasInodes, fetchSt := fs.fetchDirPage(ctx, input.NodeId, h.dirLastName, needInodes)
			if fetchSt != fuse.OK {
				return fetchSt
			}
			h.dirPage = page
			h.dirPageHasInodes = hasInodes
			h.dirBaseOff = nextOff
			if len(page) > 0 {
				h.dirLastName = page[len(page)-1].Name
			}
			if len(page) < int(fsmodel.MaxReadDirAfterLimit) {
				h.dirEOF = true
			}
			if len(page) == 0 {
				return fuse.OK
			}
			continue
		}

		if h.dirBaseOff == 0 && curOff == 2 {
			page, hasInodes, fetchSt := fs.fetchDirPage(ctx, input.NodeId, "", needInodes)
			if fetchSt != fuse.OK {
				return fetchSt
			}
			h.dirPage = page
			h.dirPageHasInodes = hasInodes
			h.dirBaseOff = 3
			if len(page) > 0 {
				h.dirLastName = page[len(page)-1].Name
			}
			if len(page) < int(fsmodel.MaxReadDirAfterLimit) {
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
			page, hasInodes, fetchSt := fs.fetchDirPage(ctx, input.NodeId, cursor, needInodes)
			if fetchSt != fuse.OK {
				return fetchSt
			}
			eof := len(page) < int(fsmodel.MaxReadDirAfterLimit)
			if len(page) > 0 {
				cursor = page[len(page)-1].Name
			}
			if nextOff < base+uint64(len(page)) || eof {
				h.dirPage = page
				h.dirPageHasInodes = hasInodes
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

	return fs.readDirStream(cancel, input, false, func(ent fsmodel.DirEntryPlus, off uint64, _ bool) bool {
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

	return fs.readDirStream(cancel, input, true, func(ent fsmodel.DirEntryPlus, off uint64, isDot bool) bool {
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
			fs.trackCachedEntry(input.NodeId, ent.Name, ent.Inode.Ino)
			fs.fillEntryOut(eo, ent.Inode)
		}
		return true
	})
}

func (fs *RawFS) FsyncDir(cancel <-chan struct{}, input *fuse.FsyncIn) (status fuse.Status) {
	start := time.Now()
	defer func() { fs.stats.record(opFsyncDir, start, status, 0) }()

	if status = fs.beginOp(cancel); status != fuse.OK {
		return status
	}
	defer fs.endOp()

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
	if epoch := fs.SessionState().Epoch; epoch != 0 {
		ctx = fsmodel.WithWriterEpoch(ctx, epoch)
	}
	return fs.withBackend(func(b Backend) error {
		return b.FsyncDir(ctx, input.NodeId)
	})
}

func (fs *RawFS) ReleaseDir(input *fuse.ReleaseIn) {
	start := time.Now()
	defer func() { fs.stats.record(opReleaseDir, start, fuse.OK, 0) }()

	if fs.beginOp(nil) != fuse.OK {
		return
	}
	defer fs.endOp()

	h, ok := fs.handles.get(input.Fh)
	if !ok || !h.isDir || h.ino != input.NodeId {
		return
	}
	fs.handles.release(input.Fh)
}
