package fileio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

type Store struct {
	base *core.Base
}

func New(base *core.Base) *Store {
	return &Store{base: base}
}

func (s *Store) ReadAt(ctx context.Context, id core.LayerID, ino core.Ino, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return 0, err
	}
	if err := core.ValidateIno(ino); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", core.ErrOutOfRange, off)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	var (
		extents  []core.FileExtent
		fileSize int64
	)
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := core.CheckRegular(core.Kind(inodeRow.Kind)); err != nil {
			return err
		}
		extents, err = core.UnmarshalExtents(inodeRow.Extents)
		if err != nil {
			return err
		}
		fileSize = inodeRow.Size
		return nil
	}); err != nil {
		return 0, err
	}

	return core.ReadAtExtents(ctx, s.base.Objects, extents, fileSize, dst, off)
}

func (s *Store) precheckWritableRegular(ctx context.Context, id core.LayerID, ino core.Ino) error {
	return s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if layerRow.State != string(core.StateWritable) {
			return core.ErrReadOnly
		}
		inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		return core.CheckRegular(core.Kind(inodeRow.Kind))
	})
}

func (s *Store) WriteFile(ctx context.Context, id core.LayerID, ino core.Ino, r io.Reader) (int64, error) {
	if ctx == nil {
		return 0, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return 0, err
	}
	if err := core.ValidateIno(ino); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, fmt.Errorf("%w: reader must not be nil", core.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if err := s.precheckWritableRegular(ctx, id, ino); err != nil {
		return 0, err
	}

	putExtents, err := s.base.Objects.Put(ctx, r)
	if err != nil {
		return 0, err
	}

	newExtents, totalSize, err := core.ApplyWriteExtents(nil, 0, putExtents)
	if err != nil {
		objectstore.CleanupPutObjects(s.base.Objects, putExtents)
		return 0, err
	}
	newKeys := core.CollectObjectKeys(newExtents)
	rawExtents, err := core.MarshalExtents(newExtents)
	if err != nil {
		objectstore.CleanupPutObjects(s.base.Objects, putExtents)
		return 0, err
	}

	nowNS := s.base.NowNS()
	var zeroedKeys []string
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := core.CheckRegular(core.Kind(readInode.Kind)); err != nil {
			return err
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.InodeID(ino)

		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{targetID})
		if err != nil {
			return err
		}
		cur := lockedInodes[targetID]

		objDeltas := make(map[string]int64)
		if cur.RefCount > 1 {
			clone, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
				RefCount:      1,
				Ino:           cur.Ino,
				Kind:          cur.Kind,
				Mode:          cur.Mode,
				Uid:           cur.Uid,
				Gid:           cur.Gid,
				Nlink:         cur.Nlink,
				Size:          totalSize,
				Rdev:          cur.Rdev,
				AtimeNs:       cur.AtimeNs,
				MtimeNs:       nowNS,
				CtimeNs:       nowNS,
				ParentIno:     cur.ParentIno,
				EntryCount:    cur.EntryCount,
				DirRootID:     cur.DirRootID,
				SymlinkTarget: cur.SymlinkTarget,
				Xattrs:        slices.Clone(cur.Xattrs),
				Extents:       rawExtents,
				ObjectKeys:    newKeys,
			})
			if err != nil {
				return err
			}
			if err := prepared.SetInodeID(ctx, q, ino, clone.ID); err != nil {
				return err
			}
			deleted, err := q.DecInodeRefs(ctx, sqlcgen.DecInodeRefsParams{
				Ids:    []int64{cur.ID},
				Deltas: []int64{1},
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				return fmt.Errorf("%w: unexpected deletion of shared inode %d during WriteFile", core.ErrIntegrityMismatch, cur.ID)
			}
			for _, k := range newKeys {
				objDeltas[k]++
			}
		} else {
			added, removed := core.DiffObjectKeys(cur.ObjectKeys, newKeys)
			for _, k := range added {
				objDeltas[k]++
			}
			for _, k := range removed {
				objDeltas[k]--
			}
			cur.Size = totalSize
			cur.MtimeNs = nowNS
			cur.CtimeNs = nowNS
			cur.Extents = rawExtents
			cur.ObjectKeys = newKeys
			if err := core.UpdateInodeRow(ctx, q, cur); err != nil {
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
		objectstore.CleanupPutObjects(s.base.Objects, putExtents)
		return 0, err
	}

	if len(zeroedKeys) > 0 {
		core.SweepPendingObjects(ctx, s.base.DB, s.base.Objects, zeroedKeys, false)
	}
	return totalSize, nil
}
