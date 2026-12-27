package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/objectstore"
)

type ObjectStore interface {
	Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error)
	ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error)
	ReadBatch(ctx context.Context, reqs []objectstore.ReadRequest) ([]objectstore.ReadResult, error)
	Delete(ctx context.Context, key objectstore.ObjectKey) error
}

type Base struct {
	DB      *pgxpool.Pool
	Objects ObjectStore
	Queries *sqlcgen.Queries
	Now     func() time.Time
}

func (b *Base) NowNS() int64 {
	if b.Now == nil {
		return time.Now().UTC().UnixNano()
	}
	return b.Now().UTC().UnixNano()
}

func (b *Base) WithReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := b.DB.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	return fn(sqlcgen.New(tx))
}

func (b *Base) WithWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := b.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func TimeOrNow(t *time.Time, nowNS int64) int64 {
	if t != nil {
		return t.UTC().UnixNano()
	}
	return nowNS
}

func LayerToMeta(row sqlcgen.LayerLayer) LayerMeta {
	meta := LayerMeta{
		ID:    LayerID(row.ID),
		State: LayerState(row.State),
	}
	if row.SealedAtNs.Valid {
		t := time.Unix(0, row.SealedAtNs.Int64).UTC()
		meta.SealedAt = &t
	}
	return meta
}

func InodeToAttr(row sqlcgen.LayerInode) Attr {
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

func MarshalExtents(extents []FileExtent) ([]byte, error) {
	if len(extents) == 0 {
		return []byte("[]"), nil
	}
	raw, err := json.Marshal(extents)
	if err != nil {
		return nil, fmt.Errorf("layer: marshal extents: %w", err)
	}
	return raw, nil
}

func UnmarshalExtents(raw []byte) ([]FileExtent, error) {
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

func UnmarshalXattrs(raw []byte) (map[string]string, error) {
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

func MarshalXattrs(m map[string]string) ([]byte, error) {
	if len(m) == 0 {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("layer: marshal xattrs: %w", err)
	}
	return raw, nil
}

func LoadLayerWritableForUpdate(ctx context.Context, q *sqlcgen.Queries, id LayerID) (sqlcgen.LayerLayer, error) {
	row, err := q.GetLayerForUpdate(ctx, string(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.LayerLayer{}, ErrNotFound
		}
		return sqlcgen.LayerLayer{}, err
	}
	if row.State != string(StateWritable) {
		return sqlcgen.LayerLayer{}, ErrReadOnly
	}
	return row, nil
}

func LookupInodeRead(ctx context.Context, q *sqlcgen.Queries, rootID int64, ino Ino) (sqlcgen.LayerInode, error) {
	inodeID, err := q.LookupInodeID(ctx, sqlcgen.LookupInodeIDParams{
		Ino:    int64(ino),
		RootID: rootID,
	})
	if err != nil {
		return sqlcgen.LayerInode{}, err
	}
	if inodeID == 0 {
		return sqlcgen.LayerInode{}, ErrNotFound
	}
	row, err := q.GetInode(ctx, inodeID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.LayerInode{}, fmt.Errorf("%w: inode row %d missing for ino %d", ErrIntegrityMismatch, inodeID, ino)
		}
		return sqlcgen.LayerInode{}, err
	}
	return row, nil
}

func LookupInodeIDRead(ctx context.Context, q *sqlcgen.Queries, rootID int64, ino Ino) (int64, error) {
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

func NullableInt64(v pgtype.Int8) int64 {
	if !v.Valid {
		return 0
	}
	return v.Int64
}

func ToNullableInt64(v int64) pgtype.Int8 {
	if v <= 0 {
		return pgtype.Int8{Valid: false}
	}
	return pgtype.Int8{Int64: v, Valid: true}
}
