package disk

import (
	"context"
	"errors"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

var securityCapabilityXattr = []byte("security.capability")

func clearSecurityCapability(batch *pebble.Batch, dk diskKeys, work uuid.UUID, cursor *branchLayerCursor, ino uint64) (uint64, error) {
	_, err := cursor.getXattr(ino, securityCapabilityXattr)
	if errors.Is(err, ErrNoData) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	oldWorkLen, liveInWork, wlErr := readWorkXattrLiveLen(batch, dk, work, ino, securityCapabilityXattr)
	if wlErr != nil {
		return 0, wlErr
	}
	if setErr := batch.Set(dk.LayerXattrKey(work, ino, securityCapabilityXattr), EncodeTombstone(), nil); setErr != nil {
		return 0, setErr
	}
	if liveInWork {
		return xattrQuotaBytes(string(securityCapabilityXattr), int(oldWorkLen)), nil
	}
	return 0, nil
}

func (d *DiskStore) Mknod(ctx context.Context, branch string, parentIno uint64, name string, mode, uid, gid, rdev uint32) (Inode, error) {
	if err := d.requireWorkspace("Mknod"); err != nil {
		return Inode{}, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 {
		return Inode{}, ErrInvalid
	}
	if err := validateName(name); err != nil {
		return Inode{}, err
	}
	if mode > 0o177777 || uid > math.MaxInt32 || gid > math.MaxInt32 {
		return Inode{}, ErrInvalid
	}
	modeType := mode & ModeTypeMask
	switch modeType {
	case ModeRegular, ModeFIFO, ModeChar, ModeBlock, ModeSocket:
	default:
		return Inode{}, ErrInvalid
	}
	normMode := modeType | (mode & ModePermMask)

	var child Inode
	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		parent, err := cursor.getInode(parentIno)
		if err != nil {
			return err
		}
		if parent.Mode&ModeTypeMask != ModeDir {
			return ErrNotDir
		}
		if parent.Nlink == 0 {
			return ErrNotFound
		}
		if _, entryErr := cursor.getEntry(parentIno, []byte(name)); entryErr == nil {
			return ErrExist
		} else if !errors.Is(entryErr, ErrNotFound) {
			return entryErr
		}

		charge := entryQuotaBytes(name)
		if resErr := quota.reserve(charge); resErr != nil {
			return resErr
		}
		if resErr := quota.reserveInodes(1); resErr != nil {
			return resErr
		}

		inoNum, err := d.allocIno()
		if err != nil {
			return err
		}
		childGID := gid
		if parent.Mode&ModeSetGID != 0 {
			childGID = parent.GID
		}
		var childRdev uint32
		if modeType == ModeChar || modeType == ModeBlock {
			childRdev = rdev
		}

		nowNano := d.now().UnixNano()
		child = Inode{
			Ino:        inoNum,
			ParentIno:  parentIno,
			Mode:       normMode,
			Nlink:      1,
			UID:        uid,
			GID:        childGID,
			Rdev:       childRdev,
			Atime:      nowNano,
			Mtime:      nowNano,
			Ctime:      nowNano,
			Generation: 1,
			WriteSeq:   1,
		}
		parent.Mtime = nowNano
		parent.Ctime = nowNano

		childRaw, err := EncodeInode(child)
		if err != nil {
			return err
		}
		parentRaw, err := EncodeInode(parent)
		if err != nil {
			return err
		}

		work := bm.WorkDeltaID
		if setErr := batch.Set(dk.LayerInodeKey(work, child.Ino), EncodeLiveEnvelope(childRaw), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, parent.Ino), EncodeLiveEnvelope(parentRaw), nil); setErr != nil {
			return setErr
		}
		ent := Entry{Ino: child.Ino, Mode: child.Mode}
		if setErr := batch.Set(dk.LayerEntryKey(work, parentIno, []byte(name)), EncodeLiveEnvelope(EncodeEntry(ent)), nil); setErr != nil {
			return setErr
		}
		bm.WorkOwnedBytes += charge
		return batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil)
	})
	if err != nil {
		return Inode{}, err
	}
	return child, nil
}

func (d *DiskStore) validateFsyncTarget(ctx context.Context, branch string, ino uint64, wantDir bool) error {
	snap, snapGen := d.newReadSnapshot()
	defer func() { _ = snap.Close() }()

	bm, err := readBranchMeta(snap, d.keys, branch)
	if err != nil {
		return err
	}
	if epoch := writerEpochFromContext(ctx); epoch != 0 && epoch != bm.WriterEpoch {
		return ErrStaleEpoch
	}
	var cursor branchLayerCursor
	d.initBranchCursor(&cursor, snap, bm, snapGen)
	inode, err := cursor.getInode(ino)
	if err != nil {
		return err
	}
	isDir := inode.Mode&ModeTypeMask == ModeDir
	if wantDir && !isDir {
		return ErrNotDir
	}
	if !wantDir && isDir {
		return ErrIsDir
	}
	return nil
}

func (d *DiskStore) Fsync(ctx context.Context, branch string, ino uint64) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if err := d.requireWorkspace("Fsync"); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if ino == 0 || ino > math.MaxInt64 {
		return ErrInvalid
	}
	if err := d.validateFsyncTarget(ctx, branch, ino, false); err != nil {
		return err
	}
	return d.Sync(ctx)
}

func (d *DiskStore) FsyncDir(ctx context.Context, branch string, ino uint64) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if err := d.requireWorkspace("FsyncDir"); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if ino == 0 || ino > math.MaxInt64 {
		return ErrInvalid
	}
	if err := d.validateFsyncTarget(ctx, branch, ino, true); err != nil {
		return err
	}
	return d.Sync(ctx)
}

func (d *DiskStore) Fallocate(ctx context.Context, branch string, ino, offset, length uint64, mode uint32) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if err := d.requireWorkspace("Fallocate"); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if ino == 0 || ino > math.MaxInt64 {
		return ErrInvalid
	}
	if length == 0 || offset > MaxFileSize || length > MaxFileSize-offset {
		return ErrInvalid
	}
	if mode == FallocPunchHole {
		return ErrInvalid
	}
	switch mode {
	case 0, FallocKeepSize, FallocPunchHole | FallocKeepSize, FallocZeroRange, FallocZeroRange | FallocKeepSize:
	default:
		return ErrNotSupported
	}

	zeroRange := mode&FallocPunchHole != 0 || mode&FallocZeroRange != 0

	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		inode, err := cursor.getInode(ino)
		if err != nil {
			return err
		}
		switch inode.Mode & ModeTypeMask {
		case ModeDir:
			return ErrIsDir
		case ModeRegular:
		default:
			return ErrNotSupported
		}
		if inode.Flags&(FlagImmutable|FlagAppend) != 0 {
			return ErrPerm
		}

		work := bm.WorkDeltaID
		end := offset + length
		oldSize := inode.Size
		newSize := oldSize
		if mode&FallocKeepSize == 0 && end > newSize {
			newSize = end
		}

		var freedWork uint64
		if zeroRange {
			maskEnd := end
			if mode&FallocKeepSize != 0 && maskEnd > oldSize {
				maskEnd = oldSize
			}
			if offset < maskEnd {
				var punchErr error
				freedWork, punchErr = punchWorkRangeWithHole(batch, dk, work, inode.Ino, offset, maskEnd)
				if punchErr != nil {
					return punchErr
				}
			}
			inode.Mode &^= ModeSetUID | ModeSetGID
		}

		freedCap, capErr := clearSecurityCapability(batch, dk, work, cursor, inode.Ino)
		if capErr != nil {
			return capErr
		}
		freedWork += freedCap

		nowNano := d.now().UnixNano()
		inode.Size = newSize
		if zeroRange || newSize > oldSize {
			inode.Mtime = nowNano
		}
		inode.Ctime = nowNano
		inode.WriteSeq++

		encoded, err := EncodeInode(inode)
		if err != nil {
			return err
		}
		if setErr := batch.Set(dk.LayerInodeKey(work, inode.Ino), EncodeLiveEnvelope(encoded), nil); setErr != nil {
			return setErr
		}
		if freedWork > 0 {
			bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, freedWork)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
			quota.release(freedWork)
		}
		return nil
	})
}
