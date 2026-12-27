package layer

import (
	"context"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

func (s *Store) SetAttr(ctx context.Context, id LayerID, ino Ino, in SetAttrInput) (Attr, error) {
	if ctx == nil {
		return Attr{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return Attr{}, err
	}
	if err := validateIno(ino); err != nil {
		return Attr{}, err
	}
	if in.Mode != nil {
		if err := validateMode(*in.Mode); err != nil {
			return Attr{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Attr{}, err
	}

	nowNS := s.nowNS()
	var attr Attr
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		if _, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino); err != nil {
			return err
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.InodeID(ino)
		if targetID == 0 {
			return ErrNotFound
		}

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, []int64{targetID})
		if err != nil {
			return err
		}
		row, cloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[targetID])
		if err != nil {
			return err
		}

		if in.Mode != nil {
			row.Mode = int32(*in.Mode)
		}
		if in.UID != nil {
			row.Uid = int32(*in.UID)
		}
		if in.GID != nil {
			row.Gid = int32(*in.GID)
		}
		if in.Rdev != nil {
			row.Rdev = int64(*in.Rdev)
		}
		if in.Atime != nil {
			row.AtimeNs = in.Atime.UTC().UnixNano()
		}
		if in.Mtime != nil {
			row.MtimeNs = in.Mtime.UTC().UnixNano()
		}
		if in.Ctime != nil {
			row.CtimeNs = in.Ctime.UTC().UnixNano()
		} else {
			row.CtimeNs = nowNS
		}

		if cloned && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
				Ids:    []int64{row.DirRootID.Int64},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		if err := updateInodeRow(ctx, q, row); err != nil {
			return err
		}

		if cloned && len(row.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(row.ObjectKeys))
			for _, k := range normalizeKeySet(row.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := applyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
				return err
			}
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}

		attr = inodeToAttr(row)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) createEntry(
	ctx context.Context,
	id LayerID,
	dirIno Ino,
	name string,
	kind Kind,
	symlinkTarget string,
	meta CreateMeta,
) (Attr, error) {
	if ctx == nil {
		return Attr{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return Attr{}, err
	}
	if err := validateIno(dirIno); err != nil {
		return Attr{}, err
	}
	if err := ValidateEntryName(name); err != nil {
		return Attr{}, err
	}
	if err := validateMode(meta.Mode); err != nil {
		return Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return Attr{}, err
	}

	nowNS := s.nowNS()
	atimeNS := timeOrNow(meta.Atime, nowNS)
	mtimeNS := timeOrNow(meta.Mtime, nowNS)
	ctimeNS := timeOrNow(meta.Ctime, nowNS)

	var attr Attr
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if Kind(dirRead.Kind) != KindDir {
			return ErrNotDir
		}
		if kind == KindDir && dirRead.Nlink == math.MaxInt32 {
			return fmt.Errorf("%w: directory link count overflow", ErrInvalidInput)
		}
		if _, exists, err := dirLookup(ctx, q, dirRead.DirRootID.Int64, name); err != nil {
			return err
		} else if exists {
			return ErrAlreadyExists
		}

		newIno := Ino(layerRow.NextIno)
		layerRow.NextIno++

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{dirIno, newIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, []int64{dirInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
		if err != nil {
			return err
		}

		var nlink int32 = 1
		var parentIno int64
		var size int64
		var rdev int64
		switch kind {
		case KindDir:
			nlink = 2
			parentIno = int64(dirIno)
		case KindSymlink:
			size = int64(len(symlinkTarget))
		case KindFIFO, KindChar, KindBlock, KindSocket:
			rdev = int64(meta.Rdev)
		}

		newInode, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			RefCount:      1,
			Ino:           int64(newIno),
			Kind:          int16(kind),
			Mode:          int32(meta.Mode),
			Uid:           int32(meta.UID),
			Gid:           int32(meta.GID),
			Nlink:         nlink,
			Size:          size,
			Rdev:          rdev,
			AtimeNs:       atimeNS,
			MtimeNs:       mtimeNS,
			CtimeNs:       ctimeNS,
			ParentIno:     parentIno,
			EntryCount:    0,
			DirRootID:     pgtype.Int8{Valid: false},
			SymlinkTarget: symlinkTarget,
			Xattrs:        []byte("{}"),
			Extents:       []byte("[]"),
			ObjectKeys:    []string{},
		})
		if err != nil {
			return err
		}
		if err := prepared.SetInodeID(ctx, q, newIno, newInode.ID); err != nil {
			return err
		}

		var incDirRoots map[int64]int64
		if dirCloned && dirRow.DirRootID.Valid && dirRow.DirRootID.Int64 > 0 {
			incDirRoots = map[int64]int64{dirRow.DirRootID.Int64: 1}
		}
		roots, err := dirTreeEnsureExclusive(ctx, q, incDirRoots, nil, []dirTreePathTarget{
			{RootID: nullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newParentDirRoot, err := dirSetExclusive(ctx, q, roots[0], name, newIno)
		if err != nil {
			return err
		}

		dirRow.DirRootID = toNullableInt64(newParentDirRoot)
		dirRow.EntryCount++
		if kind == KindDir {
			dirRow.Nlink++
		}
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := updateInodeRow(ctx, q, dirRow); err != nil {
			return err
		}

		if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
			ID:            layerRow.ID,
			InodeTreeRoot: layerRow.InodeTreeRoot,
			NextIno:       layerRow.NextIno,
		}); err != nil {
			return err
		}

		attr = inodeToAttr(newInode)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) CreateFile(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error) {
	return s.createEntry(ctx, id, dirIno, name, KindRegular, "", meta)
}

func (s *Store) Mkdir(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error) {
	return s.createEntry(ctx, id, dirIno, name, KindDir, "", meta)
}

func (s *Store) Symlink(ctx context.Context, id LayerID, dirIno Ino, name, target string, meta CreateMeta) (Attr, error) {
	if len(target) == 0 {
		return Attr{}, fmt.Errorf("%w: symlink target must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(target) {
		return Attr{}, fmt.Errorf("%w: symlink target is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(target, 0) >= 0 {
		return Attr{}, fmt.Errorf("%w: symlink target must not contain NUL byte", ErrInvalidInput)
	}
	return s.createEntry(ctx, id, dirIno, name, KindSymlink, target, meta)
}

func (s *Store) Mknod(ctx context.Context, id LayerID, dirIno Ino, name string, kind Kind, meta CreateMeta) (Attr, error) {
	if !kind.IsSpecial() {
		return Attr{}, fmt.Errorf("%w: mknod kind %s must be fifo, char, block, or socket", ErrInvalidInput, kind)
	}
	return s.createEntry(ctx, id, dirIno, name, kind, "", meta)
}

func (s *Store) Link(ctx context.Context, id LayerID, dirIno Ino, name string, targetIno Ino) (Attr, error) {
	if ctx == nil {
		return Attr{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return Attr{}, err
	}
	if err := validateIno(dirIno); err != nil {
		return Attr{}, err
	}
	if err := ValidateEntryName(name); err != nil {
		return Attr{}, err
	}
	if err := validateIno(targetIno); err != nil {
		return Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return Attr{}, err
	}

	nowNS := s.nowNS()
	var attr Attr
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if Kind(dirRead.Kind) != KindDir {
			return ErrNotDir
		}
		if _, exists, err := dirLookup(ctx, q, dirRead.DirRootID.Int64, name); err != nil {
			return err
		} else if exists {
			return ErrAlreadyExists
		}

		targetRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, targetIno)
		if err != nil {
			return err
		}
		if Kind(targetRead.Kind) == KindDir {
			return ErrIsDir
		}
		if targetRead.Nlink == math.MaxInt32 {
			return fmt.Errorf("%w: inode link count overflow", ErrInvalidInput)
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{dirIno, targetIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)
		targetInodeID := prepared.InodeID(targetIno)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, []int64{dirInodeID, targetInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
		if err != nil {
			return err
		}
		targetRow, targetCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[targetInodeID])
		if err != nil {
			return err
		}

		targetRow.Nlink++
		targetRow.CtimeNs = nowNS
		if err := updateInodeRow(ctx, q, targetRow); err != nil {
			return err
		}

		var incDirRoots map[int64]int64
		if dirCloned && dirRow.DirRootID.Valid && dirRow.DirRootID.Int64 > 0 {
			incDirRoots = map[int64]int64{dirRow.DirRootID.Int64: 1}
		}
		roots, err := dirTreeEnsureExclusive(ctx, q, incDirRoots, nil, []dirTreePathTarget{
			{RootID: nullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newDirRoot, err := dirSetExclusive(ctx, q, roots[0], name, targetIno)
		if err != nil {
			return err
		}

		dirRow.DirRootID = toNullableInt64(newDirRoot)
		dirRow.EntryCount++
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := updateInodeRow(ctx, q, dirRow); err != nil {
			return err
		}

		if targetCloned && len(targetRow.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(targetRow.ObjectKeys))
			for _, k := range normalizeKeySet(targetRow.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := applyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
				return err
			}
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}

		attr = inodeToAttr(targetRow)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) Unlink(ctx context.Context, id LayerID, dirIno Ino, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := validateIno(dirIno); err != nil {
		return err
	}
	if err := ValidateEntryName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if Kind(dirRead.Kind) != KindDir {
			return ErrNotDir
		}
		targetIno, exists, err := dirLookup(ctx, q, dirRead.DirRootID.Int64, name)
		if err != nil {
			return err
		}
		if !exists {
			return ErrNotFound
		}

		targetRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, targetIno)
		if err != nil {
			return err
		}
		if Kind(targetRead.Kind) == KindDir {
			return ErrIsDir
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{dirIno, targetIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)
		targetInodeID := prepared.InodeID(targetIno)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, []int64{dirInodeID, targetInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
		if err != nil {
			return err
		}

		targetLocked := lockedInodes[targetInodeID]
		objDeltas := make(map[string]int64)
		if targetLocked.Nlink <= 1 {
			if err := prepared.SetInodeID(ctx, q, targetIno, 0); err != nil {
				return err
			}
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    []int64{targetLocked.ID},
				Deltas: []int64{1},
			})
			if err != nil {
				return err
			}
			for _, del := range deleted {
				for _, k := range normalizeKeySet(del.ObjectKeys) {
					objDeltas[k]--
				}
			}
		} else {
			targetRow, targetCloned, err := cowInodeForMutation(ctx, q, prepared, targetLocked)
			if err != nil {
				return err
			}
			targetRow.Nlink--
			targetRow.CtimeNs = nowNS
			if err := updateInodeRow(ctx, q, targetRow); err != nil {
				return err
			}
			if targetCloned {
				for _, k := range normalizeKeySet(targetRow.ObjectKeys) {
					objDeltas[k]++
				}
			}
		}

		var incDirRoots map[int64]int64
		if dirCloned && dirRow.DirRootID.Valid && dirRow.DirRootID.Int64 > 0 {
			incDirRoots = map[int64]int64{dirRow.DirRootID.Int64: 1}
		}
		roots, err := dirTreeEnsureExclusive(ctx, q, incDirRoots, nil, []dirTreePathTarget{
			{RootID: nullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newDirRoot, obsoleteDirRoot, err := dirDeleteExclusive(ctx, q, roots[0], name)
		if err != nil {
			return err
		}

		dirRow.DirRootID = toNullableInt64(newDirRoot)
		dirRow.EntryCount--
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := updateInodeRow(ctx, q, dirRow); err != nil {
			return err
		}
		if obsoleteDirRoot > 0 {
			if _, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
				Ids:    []int64{obsoleteDirRoot},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	if len(zeroedKeys) > 0 {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, false)
	}
	return nil
}

func (s *Store) Rmdir(ctx context.Context, id LayerID, dirIno Ino, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := validateIno(dirIno); err != nil {
		return err
	}
	if err := ValidateEntryName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if Kind(dirRead.Kind) != KindDir {
			return ErrNotDir
		}
		targetIno, exists, err := dirLookup(ctx, q, dirRead.DirRootID.Int64, name)
		if err != nil {
			return err
		}
		if !exists {
			return ErrNotFound
		}
		if targetIno == RootIno {
			return fmt.Errorf("%w: cannot remove root directory", ErrInvalidInput)
		}

		targetRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, targetIno)
		if err != nil {
			return err
		}
		if Kind(targetRead.Kind) != KindDir {
			return ErrNotDir
		}
		if targetRead.EntryCount > 0 {
			return ErrNotEmpty
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, []Ino{dirIno, targetIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)
		targetInodeID := prepared.InodeID(targetIno)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, []int64{dirInodeID, targetInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
		if err != nil {
			return err
		}

		targetLocked := lockedInodes[targetInodeID]
		if err := prepared.SetInodeID(ctx, q, targetIno, 0); err != nil {
			return err
		}
		deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
			Ids:    []int64{targetLocked.ID},
			Deltas: []int64{1},
		})
		if err != nil {
			return err
		}

		incDirRoots := make(map[int64]int64)
		decDirRoots := make(map[int64]int64)
		if dirCloned && dirRow.DirRootID.Valid && dirRow.DirRootID.Int64 > 0 {
			incDirRoots[dirRow.DirRootID.Int64]++
		}
		for _, del := range deleted {
			if del.DirRootID.Valid && del.DirRootID.Int64 > 0 {
				decDirRoots[del.DirRootID.Int64]++
			}
		}

		roots, err := dirTreeEnsureExclusive(ctx, q, incDirRoots, decDirRoots, []dirTreePathTarget{
			{RootID: nullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newDirRoot, obsoleteDirRoot, err := dirDeleteExclusive(ctx, q, roots[0], name)
		if err != nil {
			return err
		}

		dirRow.DirRootID = toNullableInt64(newDirRoot)
		dirRow.EntryCount--
		if dirRow.Nlink > 0 {
			dirRow.Nlink--
		}
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := updateInodeRow(ctx, q, dirRow); err != nil {
			return err
		}
		if obsoleteDirRoot > 0 {
			if _, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
				Ids:    []int64{obsoleteDirRoot},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) Rename(ctx context.Context, id LayerID, oldDirIno Ino, oldName string, newDirIno Ino, newName string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return err
	}
	if err := validateIno(oldDirIno); err != nil {
		return err
	}
	if err := ValidateEntryName(oldName); err != nil {
		return err
	}
	if err := validateIno(newDirIno); err != nil {
		return err
	}
	if err := ValidateEntryName(newName); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		oldDirRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, oldDirIno)
		if err != nil {
			return err
		}
		if Kind(oldDirRead.Kind) != KindDir {
			return ErrNotDir
		}

		newDirRead := oldDirRead
		if newDirIno != oldDirIno {
			newDirRead, err = lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, newDirIno)
			if err != nil {
				return err
			}
			if Kind(newDirRead.Kind) != KindDir {
				return ErrNotDir
			}
		}

		srcIno, srcExists, err := dirLookup(ctx, q, oldDirRead.DirRootID.Int64, oldName)
		if err != nil {
			return err
		}
		if !srcExists {
			return ErrNotFound
		}
		if srcIno == RootIno {
			return fmt.Errorf("%w: cannot rename root directory", ErrInvalidInput)
		}

		if oldDirIno == newDirIno && oldName == newName {
			return nil
		}

		srcRead, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, srcIno)
		if err != nil {
			return err
		}

		dstIno, dstExists, err := dirLookup(ctx, q, newDirRead.DirRootID.Int64, newName)
		if err != nil {
			return err
		}
		var dstRead sqlcgen.LayerInode
		if dstExists {
			if dstIno == srcIno {
				return nil
			}
			if dstIno == RootIno {
				return fmt.Errorf("%w: cannot overwrite root directory", ErrInvalidInput)
			}
			dstRead, err = lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dstIno)
			if err != nil {
				return err
			}
			if Kind(srcRead.Kind) == KindDir {
				if Kind(dstRead.Kind) != KindDir {
					return ErrNotDir
				}
				if dstRead.EntryCount > 0 {
					return ErrNotEmpty
				}
			} else if Kind(dstRead.Kind) == KindDir {
				return ErrIsDir
			}
		}

		if Kind(srcRead.Kind) == KindDir && oldDirIno != newDirIno {
			if !dstExists && newDirRead.Nlink == math.MaxInt32 {
				return fmt.Errorf("%w: directory link count overflow", ErrInvalidInput)
			}
			cur := newDirIno
			for {
				if cur == srcIno {
					return fmt.Errorf("%w: cannot move directory into its own descendant", ErrInvalidInput)
				}
				if cur == RootIno {
					break
				}
				curRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, cur)
				if err != nil {
					return err
				}
				next := Ino(curRow.ParentIno)
				if next == 0 || next == cur {
					break
				}
				cur = next
			}
		}

		affectedInos := []Ino{oldDirIno, srcIno}
		if newDirIno != oldDirIno {
			affectedInos = append(affectedInos, newDirIno)
		}
		if dstExists {
			affectedInos = append(affectedInos, dstIno)
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &layerRow, affectedInos)
		if err != nil {
			return err
		}

		targetIDs := []int64{prepared.InodeID(oldDirIno), prepared.InodeID(srcIno)}
		if newDirIno != oldDirIno {
			targetIDs = append(targetIDs, prepared.InodeID(newDirIno))
		}
		if dstExists {
			targetIDs = append(targetIDs, prepared.InodeID(dstIno))
		}

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, targetIDs)
		if err != nil {
			return err
		}

		incDirRoots := make(map[int64]int64)
		decDirRoots := make(map[int64]int64)
		objDeltas := make(map[string]int64)

		oldDirRow, oldDirCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[prepared.InodeID(oldDirIno)])
		if err != nil {
			return err
		}
		if oldDirCloned && oldDirRow.DirRootID.Valid && oldDirRow.DirRootID.Int64 > 0 {
			incDirRoots[oldDirRow.DirRootID.Int64]++
		}

		var newDirRow sqlcgen.LayerInode
		if newDirIno != oldDirIno {
			var newDirCloned bool
			newDirRow, newDirCloned, err = cowInodeForMutation(ctx, q, prepared, lockedInodes[prepared.InodeID(newDirIno)])
			if err != nil {
				return err
			}
			if newDirCloned && newDirRow.DirRootID.Valid && newDirRow.DirRootID.Int64 > 0 {
				incDirRoots[newDirRow.DirRootID.Int64]++
			}
		}

		srcRow, srcCloned, err := cowInodeForMutation(ctx, q, prepared, lockedInodes[prepared.InodeID(srcIno)])
		if err != nil {
			return err
		}
		if srcCloned {
			if srcRow.DirRootID.Valid && srcRow.DirRootID.Int64 > 0 {
				incDirRoots[srcRow.DirRootID.Int64]++
			}
			for _, k := range normalizeKeySet(srcRow.ObjectKeys) {
				objDeltas[k]++
			}
		}
		srcRow.CtimeNs = nowNS
		if Kind(srcRow.Kind) == KindDir && oldDirIno != newDirIno {
			srcRow.ParentIno = int64(newDirIno)
		}

		if dstExists {
			dstLocked := lockedInodes[prepared.InodeID(dstIno)]
			if Kind(dstLocked.Kind) == KindDir || dstLocked.Nlink <= 1 {
				if err := prepared.SetInodeID(ctx, q, dstIno, 0); err != nil {
					return err
				}
				deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
					Ids:    []int64{dstLocked.ID},
					Deltas: []int64{1},
				})
				if err != nil {
					return err
				}
				for _, del := range deleted {
					if del.DirRootID.Valid && del.DirRootID.Int64 > 0 {
						decDirRoots[del.DirRootID.Int64]++
					}
					for _, k := range normalizeKeySet(del.ObjectKeys) {
						objDeltas[k]--
					}
				}
			} else {
				dstRow, dstCloned, err := cowInodeForMutation(ctx, q, prepared, dstLocked)
				if err != nil {
					return err
				}
				dstRow.Nlink--
				dstRow.CtimeNs = nowNS
				if err := updateInodeRow(ctx, q, dstRow); err != nil {
					return err
				}
				if dstCloned {
					for _, k := range normalizeKeySet(dstRow.ObjectKeys) {
						objDeltas[k]++
					}
				}
			}
		}

		var obsoleteDirRoot int64
		if oldDirIno == newDirIno {
			roots, err := dirTreeEnsureExclusive(ctx, q, incDirRoots, decDirRoots, []dirTreePathTarget{
				{RootID: nullableInt64(oldDirRow.DirRootID), Name: oldName},
				{RootID: nullableInt64(oldDirRow.DirRootID), Name: newName},
			})
			if err != nil {
				return err
			}

			if err := updateInodeRow(ctx, q, srcRow); err != nil {
				return err
			}
			exRoot, obRoot, err := dirDeleteExclusive(ctx, q, roots[0], oldName)
			if err != nil {
				return err
			}
			obsoleteDirRoot = obRoot
			exRoot, err = dirSetExclusive(ctx, q, exRoot, newName, srcIno)
			if err != nil {
				return err
			}
			oldDirRow.DirRootID = toNullableInt64(exRoot)
			if dstExists {
				oldDirRow.EntryCount--
				if Kind(dstRead.Kind) == KindDir && oldDirRow.Nlink > 0 {
					oldDirRow.Nlink--
				}
			}
			oldDirRow.MtimeNs = nowNS
			oldDirRow.CtimeNs = nowNS
			if err := updateInodeRow(ctx, q, oldDirRow); err != nil {
				return err
			}
		} else {
			roots, err := dirTreeEnsureExclusive(ctx, q, incDirRoots, decDirRoots, []dirTreePathTarget{
				{RootID: nullableInt64(oldDirRow.DirRootID), Name: oldName},
				{RootID: nullableInt64(newDirRow.DirRootID), Name: newName},
			})
			if err != nil {
				return err
			}
			if err := updateInodeRow(ctx, q, srcRow); err != nil {
				return err
			}
			newOldRoot, obRoot, err := dirDeleteExclusive(ctx, q, roots[0], oldName)
			if err != nil {
				return err
			}
			obsoleteDirRoot = obRoot
			newNewRoot, err := dirSetExclusive(ctx, q, roots[1], newName, srcIno)
			if err != nil {
				return err
			}

			oldDirRow.DirRootID = toNullableInt64(newOldRoot)
			oldDirRow.EntryCount--
			if Kind(srcRead.Kind) == KindDir && oldDirRow.Nlink > 0 {
				oldDirRow.Nlink--
			}
			oldDirRow.MtimeNs = nowNS
			oldDirRow.CtimeNs = nowNS
			if err := updateInodeRow(ctx, q, oldDirRow); err != nil {
				return err
			}

			newDirRow.DirRootID = toNullableInt64(newNewRoot)
			if !dstExists {
				newDirRow.EntryCount++
				if Kind(srcRead.Kind) == KindDir {
					newDirRow.Nlink++
				}
			}
			newDirRow.MtimeNs = nowNS
			newDirRow.CtimeNs = nowNS
			if err := updateInodeRow(ctx, q, newDirRow); err != nil {
				return err
			}
		}

		if obsoleteDirRoot > 0 {
			if _, err := q.DecDirNodeRefs(ctx, sqlcgen.DecDirNodeRefsParams{
				Ids:    []int64{obsoleteDirRoot},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	if len(zeroedKeys) > 0 {
		sweepPendingObjects(ctx, s.db, s.objects, zeroedKeys, false)
	}
	return nil
}
