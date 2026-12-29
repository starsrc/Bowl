package fstree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/fstree/metadata/sqlcgen"
)

func (s *Store) ReadAt(ctx context.Context, id TreeID, ino Ino, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return 0, err
	}
	if err := validateIno(ino); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	var (
		extents  []FileExtent
		fileSize int64
	)
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		treeRow, err := q.GetTree(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, treeRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := checkRegular(Kind(inodeRow.Kind)); err != nil {
			return err
		}
		extents, err = unmarshalExtents(inodeRow.Extents)
		if err != nil {
			return err
		}
		fileSize = inodeRow.Size
		return nil
	}); err != nil {
		return 0, err
	}

	return readAtExtents(ctx, s.objects, extents, fileSize, dst, off)
}

func (s *Store) precheckWritableRegular(ctx context.Context, id TreeID, ino Ino) error {
	return s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		treeRow, err := q.GetTree(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if treeRow.State != string(StateWritable) {
			return ErrReadOnly
		}
		inodeRow, err := lookupInodeRead(ctx, q, treeRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		return checkRegular(Kind(inodeRow.Kind))
	})
}

func (s *Store) mutateRegularInode(
	ctx context.Context,
	id TreeID,
	ino Ino,
	opName string,
	transform func(existing []FileExtent, curSize int64) (newExtents []FileExtent, newSize int64, err error),
) error {
	nowNS := s.nowNS()
	var zeroedKeys []string
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		treeRow, err := loadTreeWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := lookupInodeRead(ctx, q, treeRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if err := checkRegular(Kind(readInode.Kind)); err != nil {
			return err
		}

		prepared, err := ensureInodeTreePaths(ctx, q, &treeRow, []Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.InodeID(ino)

		lockedInodes, err := lockInodesOrdered(ctx, q, prepared, []int64{targetID})
		if err != nil {
			return err
		}
		cur := lockedInodes[targetID]

		existing, err := unmarshalExtents(cur.Extents)
		if err != nil {
			return err
		}
		newExtents, newSize, err := transform(existing, cur.Size)
		if err != nil {
			return err
		}
		newKeys := collectObjectKeys(newExtents)
		rawExtents, err := marshalExtents(newExtents)
		if err != nil {
			return err
		}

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
				Size:          newSize,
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
				return fmt.Errorf("%w: unexpected deletion of shared inode %d during %s", ErrIntegrityMismatch, cur.ID, opName)
			}
			for _, k := range newKeys {
				objDeltas[k]++
			}
		} else {
			added, removed := diffObjectKeys(cur.ObjectKeys, newKeys)
			for _, k := range added {
				objDeltas[k]++
			}
			for _, k := range removed {
				objDeltas[k]--
			}
			cur.Size = newSize
			cur.MtimeNs = nowNS
			cur.CtimeNs = nowNS
			cur.Extents = rawExtents
			cur.ObjectKeys = newKeys
			if err := updateInodeRow(ctx, q, cur); err != nil {
				return err
			}
		}

		zeroedKeys, err = applyObjectRefDeltas(ctx, q, objDeltas, nowNS)
		if err != nil {
			return err
		}

		if prepared.RootChanged() {
			if err := q.UpdateTreeRoot(ctx, sqlcgen.UpdateTreeRootParams{
				ID:            treeRow.ID,
				InodeTreeRoot: treeRow.InodeTreeRoot,
				NextIno:       treeRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}

	if len(zeroedKeys) > 0 {
		s.sweepPendingObjects(ctx, zeroedKeys, false)
	}
	return nil
}

func (s *Store) WriteFile(ctx context.Context, id TreeID, ino Ino, r io.Reader) (int64, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return 0, err
	}
	if err := validateIno(ino); err != nil {
		return 0, err
	}
	if r == nil {
		return 0, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if err := s.precheckWritableRegular(ctx, id, ino); err != nil {
		return 0, err
	}

	putExtents, err := s.objects.Put(ctx, r)
	if err != nil {
		return 0, err
	}

	newExtents, totalSize, err := applyWriteExtents(nil, 0, putExtents)
	if err != nil {
		objectstore.CleanupPutObjects(s.objects, putExtents)
		return 0, err
	}

	if err := s.mutateRegularInode(ctx, id, ino, "WriteFile", func(_ []FileExtent, _ int64) ([]FileExtent, int64, error) {
		return newExtents, totalSize, nil
	}); err != nil {
		objectstore.CleanupPutObjects(s.objects, putExtents)
		return 0, err
	}
	return totalSize, nil
}

func (s *Store) WriteAt(ctx context.Context, id TreeID, ino Ino, data []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return 0, err
	}
	if err := validateIno(ino); err != nil {
		return 0, err
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if off > math.MaxInt64-int64(len(data)) {
		return 0, fmt.Errorf("%w: write range overflows int64", ErrOutOfRange)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if err := s.precheckWritableRegular(ctx, id, ino); err != nil {
		return 0, err
	}
	if len(data) == 0 {
		return 0, nil
	}

	putExtents, err := s.objects.Put(ctx, bytes.NewReader(data))
	if err != nil {
		return 0, err
	}

	if err := s.mutateRegularInode(ctx, id, ino, "WriteAt", func(existing []FileExtent, curSize int64) ([]FileExtent, int64, error) {
		newExtents, writeEnd, err := applyWriteExtents(existing, off, putExtents)
		if err != nil {
			return nil, 0, err
		}
		return newExtents, max(curSize, writeEnd), nil
	}); err != nil {
		objectstore.CleanupPutObjects(s.objects, putExtents)
		return 0, err
	}
	return len(data), nil
}

func (s *Store) Truncate(ctx context.Context, id TreeID, ino Ino, size int64) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return err
	}
	if err := validateIno(ino); err != nil {
		return err
	}
	if size < 0 {
		return fmt.Errorf("%w: negative size %d", ErrInvalidInput, size)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	return s.mutateRegularInode(ctx, id, ino, "Truncate", func(existing []FileExtent, _ int64) ([]FileExtent, int64, error) {
		newExtents, err := applyTruncateExtents(existing, size)
		if err != nil {
			return nil, 0, err
		}
		return newExtents, size, nil
	})
}

func (s *Store) PunchHole(ctx context.Context, id TreeID, ino Ino, off, length int64) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateTreeID(id); err != nil {
		return err
	}
	if err := validateIno(ino); err != nil {
		return err
	}
	if off < 0 {
		return fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if length < 0 {
		return fmt.Errorf("%w: negative length %d", ErrInvalidInput, length)
	}
	if off > math.MaxInt64-length {
		return fmt.Errorf("%w: hole range overflows int64", ErrOutOfRange)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if length == 0 {
		return s.precheckWritableRegular(ctx, id, ino)
	}

	return s.mutateRegularInode(ctx, id, ino, "PunchHole", func(existing []FileExtent, curSize int64) ([]FileExtent, int64, error) {
		newExtents, err := applyPunchHoleExtents(existing, off, length)
		if err != nil {
			return nil, 0, err
		}
		return newExtents, curSize, nil
	})
}
