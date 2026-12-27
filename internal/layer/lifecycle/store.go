package lifecycle

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

type Store struct {
	base *core.Base
}

func New(base *core.Base) *Store {
	return &Store{base: base}
}

func (s *Store) Create(ctx context.Context) (core.LayerMeta, error) {
	if ctx == nil {
		return core.LayerMeta{}, core.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return core.LayerMeta{}, err
	}

	id, err := core.GenerateLayerID()
	if err != nil {
		return core.LayerMeta{}, err
	}
	nowNS := s.base.NowNS()

	var layerRow sqlcgen.LayerLayer
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		rootInode, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			RefCount:      1,
			Ino:           int64(core.RootIno),
			Kind:          int16(core.KindDir),
			Mode:          0o755,
			Uid:           0,
			Gid:           0,
			Nlink:         2,
			Size:          0,
			Rdev:          0,
			AtimeNs:       nowNS,
			MtimeNs:       nowNS,
			CtimeNs:       nowNS,
			ParentIno:     int64(core.RootIno),
			EntryCount:    0,
			DirRootID:     pgtype.Int8{Valid: false},
			SymlinkTarget: "",
			Xattrs:        []byte("{}"),
			Extents:       []byte("[]"),
			ObjectKeys:    []string{},
		})
		if err != nil {
			return err
		}

		children := make([]int64, core.InodeTreeFanout)
		children[core.InodeTreeSlot(core.RootIno, 0)] = rootInode.ID
		treeRoot, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
			RefCount: 1,
			Level:    0,
			Children: children,
		})
		if err != nil {
			return err
		}

		if err := q.InsertLayer(ctx, sqlcgen.InsertLayerParams{
			ID:            string(id),
			State:         string(core.StateWritable),
			InodeTreeRoot: treeRoot.ID,
			NextIno:       int64(core.RootIno) + 1,
			CreatedAtNs:   nowNS,
			SealedAtNs:    pgtype.Int8{Valid: false},
		}); err != nil {
			return err
		}

		layerRow = sqlcgen.LayerLayer{
			ID:            string(id),
			State:         string(core.StateWritable),
			InodeTreeRoot: treeRoot.ID,
			NextIno:       int64(core.RootIno) + 1,
			CreatedAtNs:   nowNS,
		}
		return nil
	}); err != nil {
		return core.LayerMeta{}, err
	}

	return core.LayerToMeta(layerRow), nil
}

func (s *Store) Seal(ctx context.Context, id core.LayerID) (core.LayerMeta, error) {
	if ctx == nil {
		return core.LayerMeta{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.LayerMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.LayerMeta{}, err
	}

	var (
		alreadySealed bool
		sealedMeta    core.LayerMeta
	)
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetLayerForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if row.State == string(core.StateSealed) {
			alreadySealed = true
			sealedMeta = core.LayerToMeta(row)
			return nil
		}
		sealedRow, err := q.SealLayer(ctx, sqlcgen.SealLayerParams{
			SealedAtNs: s.base.NowNS(),
			ID:         string(id),
		})
		if err != nil {
			return err
		}
		sealedMeta = core.LayerToMeta(sealedRow)
		return nil
	}); err != nil {
		return core.LayerMeta{}, err
	}

	if !alreadySealed {
		core.SweepPendingObjects(ctx, s.base.DB, s.base.Objects, nil, true)
	}
	return sealedMeta, nil
}

func (s *Store) Clone(ctx context.Context, baseID core.LayerID) (core.LayerMeta, error) {
	if ctx == nil {
		return core.LayerMeta{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(baseID); err != nil {
		return core.LayerMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.LayerMeta{}, err
	}

	newID, err := core.GenerateLayerID()
	if err != nil {
		return core.LayerMeta{}, err
	}
	nowNS := s.base.NowNS()

	var createdRow sqlcgen.LayerLayer
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		base, err := q.GetLayerForShare(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if base.State != string(core.StateSealed) {
			return core.ErrNotSealed
		}

		if err := q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
			Ids:    []int64{base.InodeTreeRoot},
			Deltas: []int64{1},
		}); err != nil {
			return err
		}

		if err := q.InsertLayer(ctx, sqlcgen.InsertLayerParams{
			ID:            string(newID),
			State:         string(core.StateWritable),
			InodeTreeRoot: base.InodeTreeRoot,
			NextIno:       base.NextIno,
			CreatedAtNs:   nowNS,
			SealedAtNs:    pgtype.Int8{Valid: false},
		}); err != nil {
			return err
		}

		createdRow = sqlcgen.LayerLayer{
			ID:            string(newID),
			State:         string(core.StateWritable),
			InodeTreeRoot: base.InodeTreeRoot,
			NextIno:       base.NextIno,
			CreatedAtNs:   nowNS,
		}
		return nil
	}); err != nil {
		return core.LayerMeta{}, err
	}

	return core.LayerToMeta(createdRow), nil
}

func (s *Store) Delete(ctx context.Context, id core.LayerID) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.base.NowNS()
	var zeroedKeys []string
	if err := s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetLayerForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}

		if err := q.DeleteLayer(ctx, string(id)); err != nil {
			return err
		}
		zeroedKeys, err = core.ReleaseInodeTreeSubtree(ctx, q, row.InodeTreeRoot, nowNS)
		return err
	}); err != nil {
		return err
	}

	core.SweepPendingObjects(ctx, s.base.DB, s.base.Objects, zeroedKeys, true)
	return nil
}
