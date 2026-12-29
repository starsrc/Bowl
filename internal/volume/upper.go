package volume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

var (
	_ ext4blk.UpperWriter          = (*tempUpper)(nil)
	_ ext4blk.TreeBatchUpperWriter = (*tempUpper)(nil)
)

type tempUpper struct {
	trees   treeStore
	volID   VolumeID
	treeID fstree.TreeID
	quota   Quota

	mu     sync.RWMutex
	usage  Usage
	closed bool
}

func newTempUpper(trees treeStore, volID VolumeID, treeID fstree.TreeID, quota Quota, usage Usage) *tempUpper {
	return &tempUpper{
		trees:   trees,
		volID:   volID,
		treeID: treeID,
		quota:   quota,
		usage:   usage,
	}
}

func (u *tempUpper) QuotaLimits() (maxBytes, maxFiles int64) {
	return u.quota.MaxBytes, u.quota.MaxFiles
}

func (u *tempUpper) CurrentUsage() (usedBytes, usedFiles int64) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.usage.Bytes, u.usage.Files
}

func (u *tempUpper) commitLocked(fn func(treeID fstree.TreeID, usage Usage) (consumed bool, err error)) (bool, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return false, ErrUpperClosed
	}
	consumed, err := fn(u.treeID, u.usage)
	if consumed {
		u.closed = true
	}
	return consumed, err
}

func (u *tempUpper) close(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	if u.closed {
		u.mu.Unlock()
		return nil
	}
	u.closed = true
	u.mu.Unlock()

	if err := u.trees.Delete(ctx, u.treeID); err != nil && !errors.Is(err, fstree.ErrNotFound) {
		return err
	}
	return nil
}

func (u *tempUpper) withReadLock(ctx context.Context, fn func() error) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return ErrUpperClosed
	}
	return fn()
}

func (u *tempUpper) withWriteLock(ctx context.Context, fn func() error) error {
	if ctx == nil {
		return ErrNilContext
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return ErrUpperClosed
	}
	return fn()
}

func (u *tempUpper) lookup(ctx context.Context, dirIno fstree.Ino, name string) (attr fstree.Attr, err error) {
	err = u.withReadLock(ctx, func() error {
		attr, err = u.trees.Lookup(ctx, u.treeID, dirIno, name)
		return err
	})
	return attr, err
}

func (u *tempUpper) readDir(ctx context.Context, dirIno fstree.Ino) (entries []fstree.DirEntry, err error) {
	err = u.withReadLock(ctx, func() error {
		entries, err = u.trees.ReadDir(ctx, u.treeID, dirIno)
		return err
	})
	return entries, err
}

func (u *tempUpper) listXattr(ctx context.Context, ino fstree.Ino) (names []string, err error) {
	err = u.withReadLock(ctx, func() error {
		names, err = u.trees.ListXattr(ctx, u.treeID, ino)
		return err
	})
	return names, err
}

func (u *tempUpper) checkFileQuotaLocked() error {
	if u.quota.MaxFiles > 0 && u.usage.Files+1 > u.quota.MaxFiles {
		return ErrQuotaExceeded
	}
	return nil
}

func (u *tempUpper) checkByteDeltaLocked(delta int64) error {
	if delta > 0 && u.quota.MaxBytes > 0 && delta > u.quota.MaxBytes-u.usage.Bytes {
		return ErrQuotaExceeded
	}
	return nil
}

func (u *tempUpper) addBytesLocked(delta int64) {
	u.usage.Bytes = max(u.usage.Bytes+delta, 0)
}

func (u *tempUpper) addFilesLocked(delta int64) {
	u.usage.Files = max(u.usage.Files+delta, 0)
}

func (u *tempUpper) createEntry(ctx context.Context, create func() (fstree.Attr, error)) (attr fstree.Attr, err error) {
	err = u.withWriteLock(ctx, func() error {
		if err := u.checkFileQuotaLocked(); err != nil {
			return err
		}
		attr, err = create()
		if err != nil {
			return err
		}
		u.addFilesLocked(1)
		return nil
	})
	if err != nil {
		return fstree.Attr{}, err
	}
	return attr, nil
}

func (u *tempUpper) CreateFile(ctx context.Context, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.createEntry(ctx, func() (fstree.Attr, error) {
		return u.trees.CreateFile(ctx, u.treeID, dirIno, name, meta)
	})
}

func (u *tempUpper) Mkdir(ctx context.Context, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.createEntry(ctx, func() (fstree.Attr, error) {
		return u.trees.Mkdir(ctx, u.treeID, dirIno, name, meta)
	})
}

func (u *tempUpper) Symlink(ctx context.Context, dirIno fstree.Ino, name, target string, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.createEntry(ctx, func() (fstree.Attr, error) {
		return u.trees.Symlink(ctx, u.treeID, dirIno, name, target, meta)
	})
}

func (u *tempUpper) Mknod(ctx context.Context, dirIno fstree.Ino, name string, kind fstree.Kind, meta fstree.CreateMeta) (fstree.Attr, error) {
	return u.createEntry(ctx, func() (fstree.Attr, error) {
		return u.trees.Mknod(ctx, u.treeID, dirIno, name, kind, meta)
	})
}

func (u *tempUpper) Link(ctx context.Context, dirIno fstree.Ino, name string, targetIno fstree.Ino) (attr fstree.Attr, err error) {
	err = u.withWriteLock(ctx, func() error {
		attr, err = u.trees.Link(ctx, u.treeID, dirIno, name, targetIno)
		return err
	})
	if err != nil {
		return fstree.Attr{}, err
	}
	return attr, nil
}

func (u *tempUpper) Unlink(ctx context.Context, dirIno fstree.Ino, name string) error {
	return u.withWriteLock(ctx, func() error {
		attr, err := u.trees.Lookup(ctx, u.treeID, dirIno, name)
		if err != nil {
			return err
		}
		if err := u.trees.Unlink(ctx, u.treeID, dirIno, name); err != nil {
			return err
		}
		if attr.Nlink <= 1 {
			u.releaseEntryLocked(attr)
		}
		return nil
	})
}

func (u *tempUpper) Rmdir(ctx context.Context, dirIno fstree.Ino, name string) error {
	return u.withWriteLock(ctx, func() error {
		if err := u.trees.Rmdir(ctx, u.treeID, dirIno, name); err != nil {
			return err
		}
		u.addFilesLocked(-1)
		return nil
	})
}

func (u *tempUpper) Rename(ctx context.Context, oldDirIno fstree.Ino, oldName string, newDirIno fstree.Ino, newName string) error {
	return u.withWriteLock(ctx, func() error {
		srcAttr, srcErr := u.trees.Lookup(ctx, u.treeID, oldDirIno, oldName)
		dstAttr, dstErr := u.trees.Lookup(ctx, u.treeID, newDirIno, newName)
		if err := u.trees.Rename(ctx, u.treeID, oldDirIno, oldName, newDirIno, newName); err != nil {
			return err
		}
		replaced := srcErr == nil && dstErr == nil && srcAttr.Ino != dstAttr.Ino
		if replaced && (dstAttr.Kind == fstree.KindDir || dstAttr.Nlink <= 1) {
			u.releaseEntryLocked(dstAttr)
		}
		return nil
	})
}

func (u *tempUpper) releaseEntryLocked(attr fstree.Attr) {
	u.addFilesLocked(-1)
	if attr.Kind == fstree.KindRegular {
		u.addBytesLocked(-attr.Size)
	}
}

func (u *tempUpper) writeFile(ctx context.Context, ino fstree.Ino, r io.Reader) (written int64, err error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if r == nil {
		return 0, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	err = u.withWriteLock(ctx, func() error {
		written, err = u.writeFileLocked(ctx, ino, r)
		return err
	})
	if err != nil {
		return 0, err
	}
	return written, nil
}

func (u *tempUpper) writeFileLocked(ctx context.Context, ino fstree.Ino, r io.Reader) (int64, error) {
	attr, err := u.trees.GetAttr(ctx, u.treeID, ino)
	if err != nil {
		return 0, err
	}
	if attr.Kind != fstree.KindRegular {
		return u.trees.WriteFile(ctx, u.treeID, ino, r)
	}

	baseBytes := max(u.usage.Bytes-attr.Size, 0)
	src := r
	var limiter *quotaLimitReader
	if u.quota.MaxBytes > 0 {
		maxAllowed := u.quota.MaxBytes - baseBytes
		if maxAllowed < 0 {
			return 0, ErrQuotaExceeded
		}
		limiter = &quotaLimitReader{r: r, remaining: maxAllowed}
		src = limiter
	}

	written, err := u.trees.WriteFile(ctx, u.treeID, ino, src)
	if err != nil {
		if limiter != nil && limiter.exceeded {
			return 0, ErrQuotaExceeded
		}
		return 0, err
	}
	u.usage.Bytes = baseBytes + written
	return written, nil
}

func (u *tempUpper) WriteFilesBatch(ctx context.Context, writes []fstree.FileDataWrite) error {
	return u.withWriteLock(ctx, func() error {
		netDelta, ok, err := u.batchByteDeltaLocked(ctx, writes)
		if err != nil {
			return err
		}
		if !ok {
			return u.trees.WriteFilesBatch(ctx, u.treeID, writes)
		}
		if err := u.checkByteDeltaLocked(netDelta); err != nil {
			return err
		}
		if err := u.trees.WriteFilesBatch(ctx, u.treeID, writes); err != nil {
			return err
		}
		u.addBytesLocked(netDelta)
		return nil
	})
}

func (u *tempUpper) batchByteDeltaLocked(ctx context.Context, writes []fstree.FileDataWrite) (delta int64, accounted bool, err error) {
	if len(writes) == 0 {
		return 0, false, nil
	}
	origSize := make(map[fstree.Ino]int64, len(writes))
	curSize := make(map[fstree.Ino]int64, len(writes))
	for _, w := range writes {
		if w.Offset < 0 || w.Size < 0 {
			return 0, false, nil
		}
		if w.Offset > math.MaxInt64-w.Size {
			return 0, false, fmt.Errorf("%w: write offset overflow", ErrInvalidInput)
		}
		if _, ok := origSize[w.Ino]; !ok {
			attr, err := u.trees.GetAttr(ctx, u.treeID, w.Ino)
			if err != nil {
				return 0, false, err
			}
			if attr.Kind != fstree.KindRegular {
				return 0, false, nil
			}
			origSize[w.Ino] = attr.Size
			curSize[w.Ino] = attr.Size
		}
		size, ok := nextFileSize(w, curSize[w.Ino])
		if !ok {
			return 0, false, nil
		}
		curSize[w.Ino] = size
	}

	for ino, finalSize := range curSize {
		d := finalSize - origSize[ino]
		if d > 0 && delta > math.MaxInt64-d {
			return 0, false, ErrQuotaExceeded
		}
		delta += d
	}
	return delta, true, nil
}

func nextFileSize(w fstree.FileDataWrite, cur int64) (int64, bool) {
	switch {
	case w.PunchHole:
		if w.Replace || w.Truncate || w.Size <= 0 || w.Reader != nil {
			return 0, false
		}
		return cur, true
	case w.Truncate:
		if w.Replace || w.Size != 0 || w.Reader != nil {
			return 0, false
		}
		return w.Offset, true
	case w.Replace:
		return w.Offset + w.Size, true
	case w.Size > 0:
		return max(cur, w.Offset+w.Size), true
	default:
		return cur, true
	}
}

func (u *tempUpper) ApplyTreeOpsBatch(ctx context.Context, ops []fstree.TreeOp) (res fstree.TreeBatchResult, err error) {
	err = u.withWriteLock(ctx, func() error {
		var batchErr error
		res, batchErr = u.trees.ApplyTreeOpsBatch(ctx, u.treeID, ops, fstree.TreeBatchOptions{
			CheckQuota: func(filesDelta, bytesDelta int64) error {
				if filesDelta > 0 && u.quota.MaxFiles > 0 && (u.usage.Files >= u.quota.MaxFiles || filesDelta > u.quota.MaxFiles-u.usage.Files) {
					return ErrQuotaExceeded
				}
				return u.checkByteDeltaLocked(bytesDelta)
			},
		})
		if batchErr != nil {
			return batchErr
		}
		u.addFilesLocked(res.FilesDelta)
		u.addBytesLocked(res.BytesDelta)
		return nil
	})
	if err != nil {
		return fstree.TreeBatchResult{}, err
	}
	return res, nil
}

func (u *tempUpper) SetAttr(ctx context.Context, ino fstree.Ino, in fstree.SetAttrInput) (attr fstree.Attr, err error) {
	err = u.withWriteLock(ctx, func() error {
		attr, err = u.trees.SetAttr(ctx, u.treeID, ino, in)
		return err
	})
	if err != nil {
		return fstree.Attr{}, err
	}
	return attr, nil
}

func (u *tempUpper) SetXattr(ctx context.Context, ino fstree.Ino, name string, value []byte) error {
	return u.withWriteLock(ctx, func() error {
		return u.trees.SetXattr(ctx, u.treeID, ino, name, value)
	})
}

func (u *tempUpper) RemoveXattr(ctx context.Context, ino fstree.Ino, name string) error {
	return u.withWriteLock(ctx, func() error {
		return u.trees.RemoveXattr(ctx, u.treeID, ino, name)
	})
}

func (u *tempUpper) ensureParentDirs(ctx context.Context, cleanPath string) (fstree.Ino, string, error) {
	dirs, name := splitCleanPath(cleanPath)
	curIno := fstree.RootIno
	for _, dirName := range dirs {
		attr, err := u.lookup(ctx, curIno, dirName)
		switch {
		case err == nil:
			if attr.Kind != fstree.KindDir {
				return 0, "", fmt.Errorf("%w: %w", ErrInvalidInput, fstree.ErrNotDir)
			}
		case errors.Is(err, fstree.ErrNotFound):
			attr, err = u.Mkdir(ctx, curIno, dirName, fstree.CreateMeta{Mode: defaultDirMode})
			if err != nil {
				return 0, "", mapTreeErr(err)
			}
		default:
			return 0, "", mapTreeErr(err)
		}
		curIno = attr.Ino
	}
	return curIno, name, nil
}

func (u *tempUpper) lookupParentDir(ctx context.Context, cleanPath string) (fstree.Ino, string, error) {
	dirs, name := splitCleanPath(cleanPath)
	parentIno := fstree.RootIno
	for _, dirName := range dirs {
		attr, err := u.lookup(ctx, parentIno, dirName)
		if err != nil {
			return 0, "", mapTreeErr(err)
		}
		if attr.Kind != fstree.KindDir {
			return 0, "", fmt.Errorf("%w: %w", ErrInvalidInput, fstree.ErrNotDir)
		}
		parentIno = attr.Ino
	}
	return parentIno, name, nil
}

func (u *tempUpper) prepareRegularFile(ctx context.Context, parentIno fstree.Ino, name string, mode uint32, explicitMode bool) (fstree.Attr, error) {
	attr, err := u.lookup(ctx, parentIno, name)
	if errors.Is(err, fstree.ErrNotFound) {
		attr, err = u.CreateFile(ctx, parentIno, name, fstree.CreateMeta{Mode: mode})
		return attr, mapTreeErr(err)
	}
	if err != nil {
		return fstree.Attr{}, mapTreeErr(err)
	}
	if err := requireRegular(attr); err != nil {
		return fstree.Attr{}, err
	}
	if explicitMode && attr.Mode != mode {
		if _, err := u.SetAttr(ctx, attr.Ino, fstree.SetAttrInput{Mode: &mode}); err != nil {
			return fstree.Attr{}, mapTreeErr(err)
		}
	}
	return attr, nil
}

func (u *tempUpper) removeEntryRecursive(ctx context.Context, parentIno fstree.Ino, name string, attr fstree.Attr) error {
	if attr.Kind != fstree.KindDir {
		return mapTreeErr(u.Unlink(ctx, parentIno, name))
	}
	entries, err := u.readDir(ctx, attr.Ino)
	if err != nil {
		return mapTreeErr(err)
	}
	for _, entry := range entries {
		child := fstree.Attr{Ino: entry.Ino, Kind: entry.Kind}
		if err := u.removeEntryRecursive(ctx, attr.Ino, entry.Name, child); err != nil {
			return err
		}
	}
	return mapTreeErr(u.Rmdir(ctx, parentIno, name))
}

type quotaLimitReader struct {
	r         io.Reader
	remaining int64
	exceeded  bool
}

func (q *quotaLimitReader) Read(p []byte) (int, error) {
	if q.exceeded {
		return 0, ErrQuotaExceeded
	}
	if q.remaining == 0 {
		var one [1]byte
		n, err := q.r.Read(one[:])
		if n > 0 {
			q.exceeded = true
			return 0, ErrQuotaExceeded
		}
		return 0, err
	}
	if q.remaining < math.MaxInt64 {
		if limit := q.remaining + 1; int64(len(p)) > limit {
			p = p[:limit]
		}
	}
	n, err := q.r.Read(p)
	if int64(n) > q.remaining {
		q.exceeded = true
		return 0, ErrQuotaExceeded
	}
	q.remaining -= int64(n)
	return n, err
}
