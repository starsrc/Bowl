package disk

import (
	"context"
	"errors"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

type orphanRecord struct {
	ino  uint64
	kind byte
}

func isValidOrphanKind(kind byte) bool {
	return kind == OrphanUnlinked || kind == OrphanTmpfileExcl || kind == OrphanTmpfileLinkable
}

func readLayerOrphanKind(r pebbleReader, dk diskKeys, layerID uuid.UUID, ino uint64) (kind byte, ok bool, err error) {
	val, closer, getErr := r.Get(dk.LayerOrphanKey(layerID, ino))
	if errors.Is(getErr, pebble.ErrNotFound) {
		return 0, false, nil
	}
	if getErr != nil {
		return 0, false, getErr
	}
	var decErr error
	if len(val) != 1 || !isValidOrphanKind(val[0]) {
		decErr = ErrInvalidValue
	} else {
		kind = val[0]
	}
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return 0, false, errors.Join(decErr, closeErr)
	}
	return kind, true, nil
}

func collectLayerOrphans(r pebbleReader, dk diskKeys, layerID uuid.UUID) ([]orphanRecord, error) {
	prefix := dk.LayerOrphanPrefix(layerID)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	var out []orphanRecord
	for iter.First(); iter.Valid(); iter.Next() {
		_, ino, keyErr := dk.DecodeLayerOrphanKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return nil, keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return nil, valErr
		}
		if len(val) != 1 || !isValidOrphanKind(val[0]) {
			_ = iter.Close()
			return nil, ErrInvalidValue
		}
		out = append(out, orphanRecord{ino: ino, kind: val[0]})
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	return out, nil
}

func deletePrefixRange(batch *pebble.Batch, prefix []byte) error {
	return batch.DeleteRange(prefix, PrefixUpperBound(prefix), nil)
}

func purgeOrphanFromLayer(batch *pebble.Batch, dk diskKeys, workDeltaID uuid.UUID, ancestorLayers []uuid.UUID, ino uint64) error {
	if delErr := batch.Delete(dk.LayerOrphanKey(workDeltaID, ino), nil); delErr != nil {
		return delErr
	}
	if delErr := deletePrefixRange(batch, dk.LayerXattrPrefix(workDeltaID, ino)); delErr != nil {
		return delErr
	}
	if delErr := deletePrefixRange(batch, dk.LayerExtentPrefix(workDeltaID, ino)); delErr != nil {
		return delErr
	}
	if delErr := deletePrefixRange(batch, dk.LayerParentPrefix(workDeltaID, ino)); delErr != nil {
		return delErr
	}

	if len(ancestorLayers) > 0 {
		_, ancErr := overlayGetInode(batch, dk, ancestorLayers, ino)
		if ancErr == nil {
			return batch.Set(dk.LayerInodeKey(workDeltaID, ino), EncodeTombstone(), nil)
		}
		if !errors.Is(ancErr, ErrNotFound) {
			return ancErr
		}
	}
	return batch.Delete(dk.LayerInodeKey(workDeltaID, ino), nil)
}

func (d *DiskStore) sweepOrphansInWorkLayer(batch *pebble.Batch, workDeltaID, headCommitID uuid.UUID) (freedWork, freedInodes uint64, err error) {
	freedWork, freedInodes, _, err = d.sweepOrphansInWorkLayerExcept(batch, workDeltaID, headCommitID, nil)
	return freedWork, freedInodes, err
}

func (d *DiskStore) sweepOrphansInWorkLayerExcept(
	batch *pebble.Batch,
	workDeltaID, headCommitID uuid.UUID,
	pinnedOpenInos map[uint64]struct{},
) (freedWork, freedInodes uint64, preserved []orphanRecord, err error) {
	dk := d.keys
	orphans, err := collectLayerOrphans(batch, dk, workDeltaID)
	if err != nil || len(orphans) == 0 {
		return 0, 0, nil, err
	}

	var ancestorLayers []uuid.UUID
	if headCommitID != uuid.Nil {
		_, ancestorLayers, err = d.resolveCommitLayers(batch, headCommitID)
		if err != nil {
			return 0, 0, nil, err
		}
	}
	allLayers := make([]uuid.UUID, 0, 1+len(ancestorLayers))
	allLayers = append(allLayers, workDeltaID)
	allLayers = append(allLayers, ancestorLayers...)

	for _, rec := range orphans {
		inode, getErr := overlayGetInode(batch, dk, allLayers, rec.ino)
		if getErr == nil && inode.Nlink > 0 {
			if delErr := batch.Delete(dk.LayerOrphanKey(workDeltaID, rec.ino), nil); delErr != nil {
				return 0, 0, nil, delErr
			}
			continue
		}
		if getErr != nil && !errors.Is(getErr, ErrNotFound) {
			return 0, 0, nil, getErr
		}
		if getErr == nil && len(pinnedOpenInos) > 0 {
			if _, pinned := pinnedOpenInos[rec.ino]; pinned {
				preserved = append(preserved, rec)
				continue
			}
		}
		var ownBytes uint64
		if getErr == nil {
			ownBytes, err = sumLayerDataExtentBytes(batch, dk, workDeltaID, rec.ino)
			if err != nil {
				return 0, 0, nil, err
			}
			xBytes, xErr := sumAllWorkXattrBytes(batch, dk, workDeltaID, rec.ino)
			if xErr != nil {
				return 0, 0, nil, xErr
			}
			ownBytes += xBytes
			inAnc, ancErr := inodeExistsInAncestors(batch, dk, ancestorLayers, rec.ino)
			if ancErr != nil {
				return 0, 0, nil, ancErr
			}
			if !inAnc {
				ownBytes += MetadataBaseBytes + uint64(len(inode.SymlinkTarget))
				freedInodes++
			}
		}
		if purgeErr := purgeOrphanFromLayer(batch, dk, workDeltaID, ancestorLayers, rec.ino); purgeErr != nil {
			return 0, 0, nil, purgeErr
		}
		freedWork += ownBytes
	}
	return freedWork, freedInodes, preserved, nil
}

func (d *DiskStore) CreateTmpfile(ctx context.Context, branch string, parentIno uint64, mode, uid, gid uint32, exclusive bool) (Inode, error) {
	if err := d.requireWorkspace("CreateTmpfile"); err != nil {
		return Inode{}, err
	}
	if parentIno == 0 || parentIno > math.MaxInt64 {
		return Inode{}, ErrInvalid
	}
	if mode > 0o177777 || uid > math.MaxInt32 || gid > math.MaxInt32 {
		return Inode{}, ErrInvalid
	}
	modeType := mode & ModeTypeMask
	if modeType != 0 && modeType != ModeRegular {
		return Inode{}, ErrInvalid
	}
	normMode := ModeRegular | (mode & ModePermMask)

	var child Inode
	err := d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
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

		if resErr := quota.reserve(MetadataBaseBytes); resErr != nil {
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
		nowNano := d.now().UnixNano()
		child = Inode{
			Ino:        inoNum,
			ParentIno:  0,
			Mode:       normMode,
			Nlink:      0,
			UID:        uid,
			GID:        childGID,
			Atime:      nowNano,
			Mtime:      nowNano,
			Ctime:      nowNano,
			Generation: 1,
			WriteSeq:   1,
		}
		childRaw, err := EncodeInode(child)
		if err != nil {
			return err
		}
		kind := OrphanTmpfileLinkable
		if exclusive {
			kind = OrphanTmpfileExcl
		}

		work := bm.WorkDeltaID
		dk := d.keys
		if setErr := batch.Set(dk.LayerInodeKey(work, child.Ino), EncodeLiveEnvelope(childRaw), nil); setErr != nil {
			return setErr
		}
		if setErr := batch.Set(dk.LayerOrphanKey(work, child.Ino), []byte{kind}, nil); setErr != nil {
			return setErr
		}
		bm.WorkOwnedBytes += MetadataBaseBytes
		return batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil)
	})
	if err != nil {
		return Inode{}, err
	}
	return child, nil
}

func (d *DiskStore) PurgeOrphanInode(ctx context.Context, branch string, ino uint64) error {
	if err := d.requireWorkspace("PurgeOrphanInode"); err != nil {
		return err
	}
	if ino == 0 || ino > math.MaxInt64 {
		return ErrInvalid
	}
	return d.execBranchWrite(ctx, branch, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		work := bm.WorkDeltaID
		dk := d.keys
		inode, err := cursor.getInode(ino)
		if errors.Is(err, ErrNotFound) {
			return batch.Delete(dk.LayerOrphanKey(work, ino), nil)
		}
		if err != nil {
			return err
		}
		if inode.Nlink > 0 {
			return nil
		}
		_, hasOrphan, err := readLayerOrphanKind(batch, dk, work, ino)
		if err != nil {
			return err
		}
		if !hasOrphan {
			return nil
		}
		hasActiveRO, roErr := hasActiveMountOnReader(batch, dk, bm.Name, d.now().UnixNano(), activeMountROOnly)
		if roErr != nil {
			return roErr
		}
		if hasActiveRO {
			return nil
		}
		dropWorkBytes, err := sumLayerDataExtentBytes(batch, dk, work, ino)
		if err != nil {
			return err
		}
		dropWorkXattrs, err := sumAllWorkXattrBytes(batch, dk, work, ino)
		if err != nil {
			return err
		}
		dropWorkBytes += dropWorkXattrs
		layers, err := cursor.allLayers()
		if err != nil {
			return err
		}
		var ancestorLayers []uuid.UUID
		if len(layers) > 1 {
			ancestorLayers = layers[1:]
		}
		inAnc, err := inodeExistsInAncestors(batch, dk, ancestorLayers, ino)
		if err != nil {
			return err
		}
		var freedInodes uint64
		if !inAnc {
			dropWorkBytes += MetadataBaseBytes + uint64(len(inode.SymlinkTarget))
			freedInodes = 1
		}
		if purgeErr := purgeOrphanFromLayer(batch, dk, work, ancestorLayers, ino); purgeErr != nil {
			return purgeErr
		}
		if dropWorkBytes > 0 {
			bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, dropWorkBytes)
			if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
				return setErr
			}
			quota.release(dropWorkBytes)
		}
		if freedInodes > 0 {
			quota.releaseInodes(freedInodes)
		}
		return nil
	})
}
