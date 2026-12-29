package fstree

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/volume/fstree/metadata/sqlcgen"
)

func (s *Store) Create(ctx context.Context) (TreeMeta, error) {
	if ctx == nil {
		return TreeMeta{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return TreeMeta{}, err
	}

	id, err := generateTreeID()
	if err != nil {
		return TreeMeta{}, err
	}
	nowNS := s.nowNS()

	var treeRow sqlcgen.FstreeTree
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		rootInode, err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			RefCount:      1,
			Ino:           int64(RootIno),
			Kind:          int16(KindDir),
			Mode:          0o755,
			Uid:           0,
			Gid:           0,
			Nlink:         2,
			Size:          0,
			Rdev:          0,
			AtimeNs:       nowNS,
			MtimeNs:       nowNS,
			CtimeNs:       nowNS,
			ParentIno:     int64(RootIno),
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

		children := make([]int64, inodeTreeFanout)
		children[inodeTreeSlot(RootIno, 0)] = rootInode.ID
		treeRoot, err := q.InsertInodeTreeNode(ctx, sqlcgen.InsertInodeTreeNodeParams{
			RefCount: 1,
			Level:    0,
			Children: children,
		})
		if err != nil {
			return err
		}

		if err := q.InsertTree(ctx, sqlcgen.InsertTreeParams{
			ID:            string(id),
			State:         string(StateWritable),
			InodeTreeRoot: treeRoot.ID,
			NextIno:       int64(RootIno) + 1,
			CreatedAtNs:   nowNS,
			SealedAtNs:    pgtype.Int8{Valid: false},
		}); err != nil {
			return err
		}

		treeRow = sqlcgen.FstreeTree{
			ID:            string(id),
			State:         string(StateWritable),
			InodeTreeRoot: treeRoot.ID,
			NextIno:       int64(RootIno) + 1,
			CreatedAtNs:   nowNS,
		}
		return nil
	}); err != nil {
		return TreeMeta{}, err
	}

	return treeToMeta(treeRow), nil
}

func (s *Store) Seal(ctx context.Context, id TreeID) (TreeMeta, error) {
	if ctx == nil {
		return TreeMeta{}, ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return TreeMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return TreeMeta{}, err
	}

	var (
		alreadySealed bool
		sealedMeta    TreeMeta
	)
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetTreeForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if row.State == string(StateSealed) {
			alreadySealed = true
			sealedMeta = treeToMeta(row)
			return nil
		}
		sealedRow, err := q.SealTree(ctx, sqlcgen.SealTreeParams{
			SealedAtNs: s.nowNS(),
			ID:         string(id),
		})
		if err != nil {
			return err
		}
		sealedMeta = treeToMeta(sealedRow)
		return nil
	}); err != nil {
		return TreeMeta{}, err
	}

	if !alreadySealed {
		s.sweepPendingObjects(ctx, nil, true)
	}
	return sealedMeta, nil
}

func (s *Store) Clone(ctx context.Context, baseID TreeID) (TreeMeta, error) {
	if ctx == nil {
		return TreeMeta{}, ErrNilContext
	}
	if err := ValidateTreeID(baseID); err != nil {
		return TreeMeta{}, err
	}
	if err := ctx.Err(); err != nil {
		return TreeMeta{}, err
	}

	newID, err := generateTreeID()
	if err != nil {
		return TreeMeta{}, err
	}
	nowNS := s.nowNS()

	var createdRow sqlcgen.FstreeTree
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		base, err := q.GetTreeForShare(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if base.State != string(StateSealed) {
			return ErrNotSealed
		}

		if err := q.IncInodeTreeNodeRefs(ctx, sqlcgen.IncInodeTreeNodeRefsParams{
			Ids:    []int64{base.InodeTreeRoot},
			Deltas: []int64{1},
		}); err != nil {
			return err
		}

		if err := q.InsertTree(ctx, sqlcgen.InsertTreeParams{
			ID:            string(newID),
			State:         string(StateWritable),
			InodeTreeRoot: base.InodeTreeRoot,
			NextIno:       base.NextIno,
			CreatedAtNs:   nowNS,
			SealedAtNs:    pgtype.Int8{Valid: false},
		}); err != nil {
			return err
		}

		createdRow = sqlcgen.FstreeTree{
			ID:            string(newID),
			State:         string(StateWritable),
			InodeTreeRoot: base.InodeTreeRoot,
			NextIno:       base.NextIno,
			CreatedAtNs:   nowNS,
		}
		return nil
	}); err != nil {
		return TreeMeta{}, err
	}

	return treeToMeta(createdRow), nil
}

func (s *Store) Delete(ctx context.Context, id TreeID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetTreeForUpdate(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}

		if err := q.DeleteTree(ctx, string(id)); err != nil {
			return err
		}
		zeroedKeys, err = releaseInodeTreeSubtree(ctx, q, row.InodeTreeRoot, nowNS)
		return err
	}); err != nil {
		return err
	}

	s.sweepPendingObjects(ctx, zeroedKeys, true)
	return nil
}
