package namespace

import (
	"context"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

func (s *Store) SetAttr(ctx context.Context, id core.LayerID, ino core.Ino, in core.SetAttrInput) (core.Attr, error) {
	if ctx == nil {
		return core.Attr{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateIno(ino); err != nil {
		return core.Attr{}, err
	}
	if in.Mode != nil {
		if err := core.ValidateMode(*in.Mode); err != nil {
			return core.Attr{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return core.Attr{}, err
	}

	nowNS := s.base.NowNS()
	var attr core.Attr
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		if _, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino); err != nil {
			return err
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.InodeID(ino)
		if targetID == 0 {
			return core.ErrNotFound
		}

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{targetID})
		if err != nil {
			return err
		}
		row, cloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[targetID])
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

		if err := core.UpdateInodeRow(ctx, q, row); err != nil {
			return err
		}

		if cloned && len(row.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(row.ObjectKeys))
			for _, k := range core.NormalizeKeySet(row.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := core.ApplyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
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

		attr = core.InodeToAttr(row)
		return nil
	}); err != nil {
		return core.Attr{}, err
	}
	return attr, nil
}

func (s *Store) createEntry(
	ctx context.Context,
	id core.LayerID,
	dirIno core.Ino,
	name string,
	kind core.Kind,
	symlinkTarget string,
	meta core.CreateMeta,
) (core.Attr, error) {
	if ctx == nil {
		return core.Attr{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateIno(dirIno); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateEntryName(name); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateMode(meta.Mode); err != nil {
		return core.Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.Attr{}, err
	}

	nowNS := s.base.NowNS()
	atimeNS := core.TimeOrNow(meta.Atime, nowNS)
	mtimeNS := core.TimeOrNow(meta.Mtime, nowNS)
	ctimeNS := core.TimeOrNow(meta.Ctime, nowNS)

	var attr core.Attr
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if core.Kind(dirRead.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		if kind == core.KindDir && dirRead.Nlink == math.MaxInt32 {
			return fmt.Errorf("%w: directory link count overflow", core.ErrInvalidInput)
		}
		if _, exists, err := core.DirLookup(ctx, q, dirRead.DirRootID.Int64, name); err != nil {
			return err
		} else if exists {
			return core.ErrAlreadyExists
		}

		newIno := core.Ino(layerRow.NextIno)
		layerRow.NextIno++

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{dirIno, newIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{dirInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
		if err != nil {
			return err
		}

		var nlink int32 = 1
		var parentIno int64
		var size int64
		var rdev int64
		switch kind {
		case core.KindDir:
			nlink = 2
			parentIno = int64(dirIno)
		case core.KindSymlink:
			size = int64(len(symlinkTarget))
		case core.KindFIFO, core.KindChar, core.KindBlock, core.KindSocket:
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
		roots, err := core.DirTreeEnsureExclusive(ctx, q, incDirRoots, nil, []core.DirTreePathTarget{
			{RootID: core.NullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newParentDirRoot, err := core.DirSetExclusive(ctx, q, roots[0], name, newIno)
		if err != nil {
			return err
		}

		dirRow.DirRootID = core.ToNullableInt64(newParentDirRoot)
		dirRow.EntryCount++
		if kind == core.KindDir {
			dirRow.Nlink++
		}
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := core.UpdateInodeRow(ctx, q, dirRow); err != nil {
			return err
		}

		if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
			ID:            layerRow.ID,
			InodeTreeRoot: layerRow.InodeTreeRoot,
			NextIno:       layerRow.NextIno,
		}); err != nil {
			return err
		}

		attr = core.InodeToAttr(newInode)
		return nil
	}); err != nil {
		return core.Attr{}, err
	}
	return attr, nil
}

func (s *Store) CreateFile(ctx context.Context, id core.LayerID, dirIno core.Ino, name string, meta core.CreateMeta) (core.Attr, error) {
	return s.createEntry(ctx, id, dirIno, name, core.KindRegular, "", meta)
}

func (s *Store) Mkdir(ctx context.Context, id core.LayerID, dirIno core.Ino, name string, meta core.CreateMeta) (core.Attr, error) {
	return s.createEntry(ctx, id, dirIno, name, core.KindDir, "", meta)
}

func (s *Store) Symlink(ctx context.Context, id core.LayerID, dirIno core.Ino, name, target string, meta core.CreateMeta) (core.Attr, error) {
	if len(target) == 0 {
		return core.Attr{}, fmt.Errorf("%w: symlink target must not be empty", core.ErrInvalidInput)
	}
	if !utf8.ValidString(target) {
		return core.Attr{}, fmt.Errorf("%w: symlink target is not valid UTF-8", core.ErrInvalidInput)
	}
	if strings.IndexByte(target, 0) >= 0 {
		return core.Attr{}, fmt.Errorf("%w: symlink target must not contain NUL byte", core.ErrInvalidInput)
	}
	return s.createEntry(ctx, id, dirIno, name, core.KindSymlink, target, meta)
}

func (s *Store) Mknod(ctx context.Context, id core.LayerID, dirIno core.Ino, name string, kind core.Kind, meta core.CreateMeta) (core.Attr, error) {
	if !kind.IsSpecial() {
		return core.Attr{}, fmt.Errorf("%w: mknod kind %s must be fifo, char, block, or socket", core.ErrInvalidInput, kind)
	}
	return s.createEntry(ctx, id, dirIno, name, kind, "", meta)
}

func (s *Store) Link(ctx context.Context, id core.LayerID, dirIno core.Ino, name string, targetIno core.Ino) (core.Attr, error) {
	if ctx == nil {
		return core.Attr{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateIno(dirIno); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateEntryName(name); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateIno(targetIno); err != nil {
		return core.Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.Attr{}, err
	}

	nowNS := s.base.NowNS()
	var attr core.Attr
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if core.Kind(dirRead.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		if _, exists, err := core.DirLookup(ctx, q, dirRead.DirRootID.Int64, name); err != nil {
			return err
		} else if exists {
			return core.ErrAlreadyExists
		}

		targetRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, targetIno)
		if err != nil {
			return err
		}
		if core.Kind(targetRead.Kind) == core.KindDir {
			return core.ErrIsDir
		}
		if targetRead.Nlink == math.MaxInt32 {
			return fmt.Errorf("%w: inode link count overflow", core.ErrInvalidInput)
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{dirIno, targetIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)
		targetInodeID := prepared.InodeID(targetIno)

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{dirInodeID, targetInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
		if err != nil {
			return err
		}
		targetRow, targetCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[targetInodeID])
		if err != nil {
			return err
		}

		targetRow.Nlink++
		targetRow.CtimeNs = nowNS
		if err := core.UpdateInodeRow(ctx, q, targetRow); err != nil {
			return err
		}

		var incDirRoots map[int64]int64
		if dirCloned && dirRow.DirRootID.Valid && dirRow.DirRootID.Int64 > 0 {
			incDirRoots = map[int64]int64{dirRow.DirRootID.Int64: 1}
		}
		roots, err := core.DirTreeEnsureExclusive(ctx, q, incDirRoots, nil, []core.DirTreePathTarget{
			{RootID: core.NullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newDirRoot, err := core.DirSetExclusive(ctx, q, roots[0], name, targetIno)
		if err != nil {
			return err
		}

		dirRow.DirRootID = core.ToNullableInt64(newDirRoot)
		dirRow.EntryCount++
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := core.UpdateInodeRow(ctx, q, dirRow); err != nil {
			return err
		}

		if targetCloned && len(targetRow.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(targetRow.ObjectKeys))
			for _, k := range core.NormalizeKeySet(targetRow.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := core.ApplyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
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

		attr = core.InodeToAttr(targetRow)
		return nil
	}); err != nil {
		return core.Attr{}, err
	}
	return attr, nil
}

func (s *Store) Unlink(ctx context.Context, id core.LayerID, dirIno core.Ino, name string) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := core.ValidateIno(dirIno); err != nil {
		return err
	}
	if err := core.ValidateEntryName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.base.NowNS()
	var zeroedKeys []string
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if core.Kind(dirRead.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		targetIno, exists, err := core.DirLookup(ctx, q, dirRead.DirRootID.Int64, name)
		if err != nil {
			return err
		}
		if !exists {
			return core.ErrNotFound
		}

		targetRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, targetIno)
		if err != nil {
			return err
		}
		if core.Kind(targetRead.Kind) == core.KindDir {
			return core.ErrIsDir
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{dirIno, targetIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)
		targetInodeID := prepared.InodeID(targetIno)

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{dirInodeID, targetInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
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
				for _, k := range core.NormalizeKeySet(del.ObjectKeys) {
					objDeltas[k]--
				}
			}
		} else {
			targetRow, targetCloned, err := core.CowInodeForMutation(ctx, q, prepared, targetLocked)
			if err != nil {
				return err
			}
			targetRow.Nlink--
			targetRow.CtimeNs = nowNS
			if err := core.UpdateInodeRow(ctx, q, targetRow); err != nil {
				return err
			}
			if targetCloned {
				for _, k := range core.NormalizeKeySet(targetRow.ObjectKeys) {
					objDeltas[k]++
				}
			}
		}

		var incDirRoots map[int64]int64
		if dirCloned && dirRow.DirRootID.Valid && dirRow.DirRootID.Int64 > 0 {
			incDirRoots = map[int64]int64{dirRow.DirRootID.Int64: 1}
		}
		roots, err := core.DirTreeEnsureExclusive(ctx, q, incDirRoots, nil, []core.DirTreePathTarget{
			{RootID: core.NullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newDirRoot, obsoleteDirRoot, err := core.DirDeleteExclusive(ctx, q, roots[0], name)
		if err != nil {
			return err
		}

		dirRow.DirRootID = core.ToNullableInt64(newDirRoot)
		dirRow.EntryCount--
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := core.UpdateInodeRow(ctx, q, dirRow); err != nil {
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

		zeroedKeys, err = core.ApplyObjectRefDeltas(ctx, q, objDeltas, nowNS)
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
		core.SweepPendingObjects(ctx, s.base.DB, s.base.Objects, zeroedKeys, false)
	}
	return nil
}

func (s *Store) Rmdir(ctx context.Context, id core.LayerID, dirIno core.Ino, name string) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := core.ValidateIno(dirIno); err != nil {
		return err
	}
	if err := core.ValidateEntryName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.base.NowNS()
	return s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		dirRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if core.Kind(dirRead.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		targetIno, exists, err := core.DirLookup(ctx, q, dirRead.DirRootID.Int64, name)
		if err != nil {
			return err
		}
		if !exists {
			return core.ErrNotFound
		}
		if targetIno == core.RootIno {
			return fmt.Errorf("%w: cannot remove root directory", core.ErrInvalidInput)
		}

		targetRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, targetIno)
		if err != nil {
			return err
		}
		if core.Kind(targetRead.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		if targetRead.EntryCount > 0 {
			return core.ErrNotEmpty
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{dirIno, targetIno})
		if err != nil {
			return err
		}
		dirInodeID := prepared.InodeID(dirIno)
		targetInodeID := prepared.InodeID(targetIno)

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{dirInodeID, targetInodeID})
		if err != nil {
			return err
		}
		dirRow, dirCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[dirInodeID])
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

		roots, err := core.DirTreeEnsureExclusive(ctx, q, incDirRoots, decDirRoots, []core.DirTreePathTarget{
			{RootID: core.NullableInt64(dirRow.DirRootID), Name: name},
		})
		if err != nil {
			return err
		}
		newDirRoot, obsoleteDirRoot, err := core.DirDeleteExclusive(ctx, q, roots[0], name)
		if err != nil {
			return err
		}

		dirRow.DirRootID = core.ToNullableInt64(newDirRoot)
		dirRow.EntryCount--
		if dirRow.Nlink > 0 {
			dirRow.Nlink--
		}
		dirRow.MtimeNs = nowNS
		dirRow.CtimeNs = nowNS
		if err := core.UpdateInodeRow(ctx, q, dirRow); err != nil {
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

func (s *Store) Rename(ctx context.Context, id core.LayerID, oldDirIno core.Ino, oldName string, newDirIno core.Ino, newName string) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := core.ValidateIno(oldDirIno); err != nil {
		return err
	}
	if err := core.ValidateEntryName(oldName); err != nil {
		return err
	}
	if err := core.ValidateIno(newDirIno); err != nil {
		return err
	}
	if err := core.ValidateEntryName(newName); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.base.NowNS()
	var zeroedKeys []string
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}

		oldDirRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, oldDirIno)
		if err != nil {
			return err
		}
		if core.Kind(oldDirRead.Kind) != core.KindDir {
			return core.ErrNotDir
		}

		newDirRead := oldDirRead
		if newDirIno != oldDirIno {
			newDirRead, err = core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, newDirIno)
			if err != nil {
				return err
			}
			if core.Kind(newDirRead.Kind) != core.KindDir {
				return core.ErrNotDir
			}
		}

		srcIno, srcExists, err := core.DirLookup(ctx, q, oldDirRead.DirRootID.Int64, oldName)
		if err != nil {
			return err
		}
		if !srcExists {
			return core.ErrNotFound
		}
		if srcIno == core.RootIno {
			return fmt.Errorf("%w: cannot rename root directory", core.ErrInvalidInput)
		}

		if oldDirIno == newDirIno && oldName == newName {
			return nil
		}

		srcRead, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, srcIno)
		if err != nil {
			return err
		}

		dstIno, dstExists, err := core.DirLookup(ctx, q, newDirRead.DirRootID.Int64, newName)
		if err != nil {
			return err
		}
		var dstRead sqlcgen.LayerInode
		if dstExists {
			if dstIno == srcIno {
				return nil
			}
			if dstIno == core.RootIno {
				return fmt.Errorf("%w: cannot overwrite root directory", core.ErrInvalidInput)
			}
			dstRead, err = core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dstIno)
			if err != nil {
				return err
			}
			if core.Kind(srcRead.Kind) == core.KindDir {
				if core.Kind(dstRead.Kind) != core.KindDir {
					return core.ErrNotDir
				}
				if dstRead.EntryCount > 0 {
					return core.ErrNotEmpty
				}
			} else if core.Kind(dstRead.Kind) == core.KindDir {
				return core.ErrIsDir
			}
		}

		if core.Kind(srcRead.Kind) == core.KindDir && oldDirIno != newDirIno {
			if !dstExists && newDirRead.Nlink == math.MaxInt32 {
				return fmt.Errorf("%w: directory link count overflow", core.ErrInvalidInput)
			}
			cur := newDirIno
			for {
				if cur == srcIno {
					return fmt.Errorf("%w: cannot move directory into its own descendant", core.ErrInvalidInput)
				}
				if cur == core.RootIno {
					break
				}
				curRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, cur)
				if err != nil {
					return err
				}
				next := core.Ino(curRow.ParentIno)
				if next == 0 || next == cur {
					break
				}
				cur = next
			}
		}

		affectedInos := []core.Ino{oldDirIno, srcIno}
		if newDirIno != oldDirIno {
			affectedInos = append(affectedInos, newDirIno)
		}
		if dstExists {
			affectedInos = append(affectedInos, dstIno)
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, affectedInos)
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

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, targetIDs)
		if err != nil {
			return err
		}

		incDirRoots := make(map[int64]int64)
		decDirRoots := make(map[int64]int64)
		objDeltas := make(map[string]int64)

		oldDirRow, oldDirCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[prepared.InodeID(oldDirIno)])
		if err != nil {
			return err
		}
		if oldDirCloned && oldDirRow.DirRootID.Valid && oldDirRow.DirRootID.Int64 > 0 {
			incDirRoots[oldDirRow.DirRootID.Int64]++
		}

		var newDirRow sqlcgen.LayerInode
		if newDirIno != oldDirIno {
			var newDirCloned bool
			newDirRow, newDirCloned, err = core.CowInodeForMutation(ctx, q, prepared, lockedInodes[prepared.InodeID(newDirIno)])
			if err != nil {
				return err
			}
			if newDirCloned && newDirRow.DirRootID.Valid && newDirRow.DirRootID.Int64 > 0 {
				incDirRoots[newDirRow.DirRootID.Int64]++
			}
		}

		srcRow, srcCloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[prepared.InodeID(srcIno)])
		if err != nil {
			return err
		}
		if srcCloned {
			if srcRow.DirRootID.Valid && srcRow.DirRootID.Int64 > 0 {
				incDirRoots[srcRow.DirRootID.Int64]++
			}
			for _, k := range core.NormalizeKeySet(srcRow.ObjectKeys) {
				objDeltas[k]++
			}
		}
		srcRow.CtimeNs = nowNS
		if core.Kind(srcRow.Kind) == core.KindDir && oldDirIno != newDirIno {
			srcRow.ParentIno = int64(newDirIno)
		}

		if dstExists {
			dstLocked := lockedInodes[prepared.InodeID(dstIno)]
			if core.Kind(dstLocked.Kind) == core.KindDir || dstLocked.Nlink <= 1 {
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
					for _, k := range core.NormalizeKeySet(del.ObjectKeys) {
						objDeltas[k]--
					}
				}
			} else {
				dstRow, dstCloned, err := core.CowInodeForMutation(ctx, q, prepared, dstLocked)
				if err != nil {
					return err
				}
				dstRow.Nlink--
				dstRow.CtimeNs = nowNS
				if err := core.UpdateInodeRow(ctx, q, dstRow); err != nil {
					return err
				}
				if dstCloned {
					for _, k := range core.NormalizeKeySet(dstRow.ObjectKeys) {
						objDeltas[k]++
					}
				}
			}
		}

		var obsoleteDirRoot int64
		if oldDirIno == newDirIno {
			roots, err := core.DirTreeEnsureExclusive(ctx, q, incDirRoots, decDirRoots, []core.DirTreePathTarget{
				{RootID: core.NullableInt64(oldDirRow.DirRootID), Name: oldName},
				{RootID: core.NullableInt64(oldDirRow.DirRootID), Name: newName},
			})
			if err != nil {
				return err
			}

			if err := core.UpdateInodeRow(ctx, q, srcRow); err != nil {
				return err
			}
			exRoot, obRoot, err := core.DirDeleteExclusive(ctx, q, roots[0], oldName)
			if err != nil {
				return err
			}
			obsoleteDirRoot = obRoot
			exRoot, err = core.DirSetExclusive(ctx, q, exRoot, newName, srcIno)
			if err != nil {
				return err
			}
			oldDirRow.DirRootID = core.ToNullableInt64(exRoot)
			if dstExists {
				oldDirRow.EntryCount--
				if core.Kind(dstRead.Kind) == core.KindDir && oldDirRow.Nlink > 0 {
					oldDirRow.Nlink--
				}
			}
			oldDirRow.MtimeNs = nowNS
			oldDirRow.CtimeNs = nowNS
			if err := core.UpdateInodeRow(ctx, q, oldDirRow); err != nil {
				return err
			}
		} else {
			roots, err := core.DirTreeEnsureExclusive(ctx, q, incDirRoots, decDirRoots, []core.DirTreePathTarget{
				{RootID: core.NullableInt64(oldDirRow.DirRootID), Name: oldName},
				{RootID: core.NullableInt64(newDirRow.DirRootID), Name: newName},
			})
			if err != nil {
				return err
			}
			if err := core.UpdateInodeRow(ctx, q, srcRow); err != nil {
				return err
			}
			newOldRoot, obRoot, err := core.DirDeleteExclusive(ctx, q, roots[0], oldName)
			if err != nil {
				return err
			}
			obsoleteDirRoot = obRoot
			newNewRoot, err := core.DirSetExclusive(ctx, q, roots[1], newName, srcIno)
			if err != nil {
				return err
			}

			oldDirRow.DirRootID = core.ToNullableInt64(newOldRoot)
			oldDirRow.EntryCount--
			if core.Kind(srcRead.Kind) == core.KindDir && oldDirRow.Nlink > 0 {
				oldDirRow.Nlink--
			}
			oldDirRow.MtimeNs = nowNS
			oldDirRow.CtimeNs = nowNS
			if err := core.UpdateInodeRow(ctx, q, oldDirRow); err != nil {
				return err
			}

			newDirRow.DirRootID = core.ToNullableInt64(newNewRoot)
			if !dstExists {
				newDirRow.EntryCount++
				if core.Kind(srcRead.Kind) == core.KindDir {
					newDirRow.Nlink++
				}
			}
			newDirRow.MtimeNs = nowNS
			newDirRow.CtimeNs = nowNS
			if err := core.UpdateInodeRow(ctx, q, newDirRow); err != nil {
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

		zeroedKeys, err = core.ApplyObjectRefDeltas(ctx, q, objDeltas, nowNS)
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
		core.SweepPendingObjects(ctx, s.base.DB, s.base.Objects, zeroedKeys, false)
	}
	return nil
}
