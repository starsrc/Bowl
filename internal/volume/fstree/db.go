package fstree

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/volume/fstree/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg"
)

type ObjectStore interface {
	Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error)
	ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error)
	Delete(ctx context.Context, key objectstore.ObjectKey) error
}

func (s *Store) nowNS() int64 {
	if s.now == nil {
		return time.Now().UTC().UnixNano()
	}
	return s.now().UTC().UnixNano()
}

func (s *Store) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func (s *Store) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func timeOrNow(t *time.Time, nowNS int64) int64 {
	if t != nil {
		return t.UTC().UnixNano()
	}
	return nowNS
}

func treeToMeta(row sqlcgen.FstreeTree) TreeMeta {
	meta := TreeMeta{
		ID:    TreeID(row.ID),
		State: TreeState(row.State),
	}
	if row.SealedAtNs.Valid {
		t := time.Unix(0, row.SealedAtNs.Int64).UTC()
		meta.SealedAt = &t
	}
	return meta
}

func inodeToAttr(row sqlcgen.FstreeInode) Attr {
	return Attr{
		Ino:   Ino(row.Ino),
		Kind:  Kind(row.Kind),
		Mode:  uint32(row.Mode),
		UID:   uint32(row.Uid),
		GID:   uint32(row.Gid),
		Nlink: uint32(row.Nlink),
		Size:  row.Size,
		Rdev:  uint64(row.Rdev),
		Atime: time.Unix(0, row.AtimeNs).UTC(),
		Mtime: time.Unix(0, row.MtimeNs).UTC(),
		Ctime: time.Unix(0, row.CtimeNs).UTC(),
	}
}

func marshalExtents(extents []FileExtent) ([]byte, error) {
	if len(extents) == 0 {
		return []byte("[]"), nil
	}
	raw, err := json.Marshal(extents)
	if err != nil {
		return nil, fmt.Errorf("fstree: marshal extents: %w", err)
	}
	return raw, nil
}

func unmarshalExtents(raw []byte) ([]FileExtent, error) {
	if len(raw) == 0 {
		return []FileExtent{}, nil
	}
	var extents []FileExtent
	if err := json.Unmarshal(raw, &extents); err != nil {
		return nil, fmt.Errorf("%w: unmarshal extents: %w", ErrIntegrityMismatch, err)
	}
	if extents == nil {
		return []FileExtent{}, nil
	}
	return extents, nil
}

func unmarshalXattrs(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return map[string]string{}, nil
	}
	var m map[string]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%w: unmarshal xattrs: %w", ErrIntegrityMismatch, err)
	}
	if m == nil {
		return map[string]string{}, nil
	}
	return m, nil
}

func marshalXattrs(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("fstree: marshal xattrs: %w", err)
	}
	return raw, nil
}

func loadTreeWritableForUpdate(ctx context.Context, q *sqlcgen.Queries, id TreeID) (sqlcgen.FstreeTree, error) {
	row, err := q.GetTreeForUpdate(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.FstreeTree{}, ErrNotFound
		}
		return sqlcgen.FstreeTree{}, err
	}
	if row.State != string(StateWritable) {
		return sqlcgen.FstreeTree{}, ErrReadOnly
	}
	return row, nil
}

func lookupInodeRead(ctx context.Context, q *sqlcgen.Queries, rootID int64, ino Ino) (sqlcgen.FstreeInode, error) {
	inodeID, err := q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{
		Ino:    int64(ino),
		RootID: rootID,
	})
	if err != nil {
		return sqlcgen.FstreeInode{}, err
	}
	if inodeID == 0 {
		return sqlcgen.FstreeInode{}, ErrNotFound
	}
	row, err := q.GetInode(ctx, inodeID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.FstreeInode{}, fmt.Errorf("%w: inode row %d missing for ino %d", ErrIntegrityMismatch, inodeID, ino)
		}
		return sqlcgen.FstreeInode{}, err
	}
	return row, nil
}

func lookupInodeIDRead(ctx context.Context, q *sqlcgen.Queries, rootID int64, ino Ino) (int64, error) {
	inodeID, err := q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{
		Ino:    int64(ino),
		RootID: rootID,
	})
	if err != nil {
		return 0, err
	}
	if inodeID == 0 {
		return 0, ErrNotFound
	}
	return inodeID, nil
}

func nullableInt64(v pgtype.Int8) int64 {
	if !v.Valid {
		return 0
	}
	return v.Int64
}

func toNullableInt64(v int64) pgtype.Int8 {
	if v <= 0 {
		return pgtype.Int8{Valid: false}
	}
	return pgtype.Int8{Int64: v, Valid: true}
}
