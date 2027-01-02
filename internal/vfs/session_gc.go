package vfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

func (s *Store) OpenSessionTx(ctx context.Context, tx pgx.Tx, sid SessionID, ws WorkspaceID, expiresAt time.Time) error {
	if sid == "" || ws == "" {
		return fmt.Errorf("%w: session id and workspace id must not be empty", ErrInvalidInput)
	}
	err := sqlcgen.New(tx).InsertSession(ctx, sqlcgen.InsertSessionParams{
		ID:          string(sid),
		WorkspaceID: string(ws),
		ExpiresAtNs: expiresAt.UnixNano(),
	})
	if err != nil {
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
			switch pgErr.Code {
			case "23505":
				return ErrAlreadyExists
			case "23503":
				return ErrNotFound
			}
		}
		return err
	}
	return nil
}

func (s *Store) HeartbeatSessionTx(ctx context.Context, tx pgx.Tx, sid SessionID, expiresAt time.Time) error {
	n, err := sqlcgen.New(tx).HeartbeatSession(ctx, sqlcgen.HeartbeatSessionParams{
		ID:          string(sid),
		ExpiresAtNs: expiresAt.UnixNano(),
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrSessionClosed
	}
	return nil
}

func (s *Store) CloseSessionTx(ctx context.Context, tx pgx.Tx, sid SessionID) error {
	q := sqlcgen.New(tx)
	orphans, err := q.DeleteSustainedBySessions(ctx, []string{string(sid)})
	if err != nil {
		return err
	}
	if err := q.DeleteSession(ctx, string(sid)); err != nil {
		return err
	}
	return s.cleanupOrphanInodes(ctx, tx, orphans)
}

func (s *Store) Open(ctx context.Context, ws WorkspaceID, sid SessionID, ino Ino) (Attr, error) {
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		row, err := q.GetInode(ctx, sqlcgen.GetInodeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if sid != "" {
			if err := requireSession(ctx, q, sid, time.Now().UnixNano()); err != nil {
				return err
			}
			if err := q.UpsertOpenFile(ctx, sqlcgen.UpsertOpenFileParams{
				SessionID:   string(sid),
				WorkspaceID: string(ws),
				Ino:         int64(ino),
			}); err != nil {
				return err
			}
		}
		attr = inodeToAttr(row)
		return nil
	})
	return attr, err
}

func (s *Store) Release(ctx context.Context, ws WorkspaceID, sid SessionID, ino Ino) error {
	if sid == "" {
		return nil
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		closed, err := q.DecOpenFile(ctx, sqlcgen.DecOpenFileParams{
			SessionID:   string(sid),
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return err
		}
		if !closed {
			return nil
		}
		n, err := q.DeleteSustainedEntry(ctx, sqlcgen.DeleteSustainedEntryParams{
			SessionID: string(sid),
			Ino:       int64(ino),
		})
		if err != nil || n == 0 {
			return err
		}
		return s.cleanupOrphanInodes(ctx, tx, []sqlcgen.DeleteSustainedBySessionsRow{
			{WorkspaceID: string(ws), Ino: int64(ino)},
		})
	})
}

func (s *Store) IncObjectRefsTx(ctx context.Context, tx pgx.Tx, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	q := sqlcgen.New(tx)
	if err := q.IncObjectRefs(ctx, keys); err != nil {
		return err
	}
	return q.DeleteFromDeletedObjects(ctx, keys)
}

func (s *Store) DecObjectRefsTx(ctx context.Context, tx pgx.Tx, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	q := sqlcgen.New(tx)
	deleted, err := q.DecObjectRefs(ctx, keys)
	if err != nil || len(deleted) == 0 {
		return err
	}
	return q.InsertDeletedObjects(ctx, sqlcgen.InsertDeletedObjectsParams{
		ObjectKeys:    deleted,
		DeleteAfterNs: time.Now().Add(s.gcGrace).UnixNano(),
	})
}

func (s *Store) ReapExpiredSessions(ctx context.Context) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		expired, err := q.ListExpiredSessions(ctx, time.Now().UnixNano())
		if err != nil || len(expired) == 0 {
			return err
		}
		orphans, err := q.DeleteSustainedBySessions(ctx, expired)
		if err != nil {
			return err
		}
		if err := q.DeleteSessionsByIDs(ctx, expired); err != nil {
			return err
		}
		return s.cleanupOrphanInodes(ctx, tx, orphans)
	})
}

func (s *Store) SweepDeletedObjects(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, fmt.Errorf("%w: limit must be positive", ErrInvalidInput)
	}
	var swept int
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		keys, err := q.SelectDueDeletedObjects(ctx, sqlcgen.SelectDueDeletedObjectsParams{
			DeleteAfterNs: time.Now().UnixNano(),
			Limit:         int32(limit),
		})
		if err != nil || len(keys) == 0 {
			return err
		}
		for _, k := range keys {
			if err := s.objects.Delete(ctx, objectstore.ObjectKey(k)); err != nil {
				return err
			}
		}
		if err := q.DeleteFromDeletedObjects(ctx, keys); err != nil {
			return err
		}
		swept = len(keys)
		return nil
	})
	return swept, err
}

func requireSession(ctx context.Context, q *sqlcgen.Queries, sid SessionID, now int64) error {
	if _, err := q.GetActiveSession(ctx, sqlcgen.GetActiveSessionParams{
		ID:          string(sid),
		ExpiresAtNs: now,
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrSessionClosed
		}
		return err
	}
	return nil
}

func (s *Store) cleanupOrphanInodes(ctx context.Context, tx pgx.Tx, orphans []sqlcgen.DeleteSustainedBySessionsRow) error {
	if len(orphans) == 0 {
		return nil
	}
	sorted := slices.Clone(orphans)
	slices.SortFunc(sorted, func(a, b sqlcgen.DeleteSustainedBySessionsRow) int {
		if c := cmp.Compare(a.WorkspaceID, b.WorkspaceID); c != 0 {
			return c
		}
		return cmp.Compare(a.Ino, b.Ino)
	})
	sorted = slices.Compact(sorted)

	q := sqlcgen.New(tx)
	now := time.Now().UnixNano()
	var lockedWS string
	for _, o := range sorted {
		if o.WorkspaceID != lockedWS {
			if _, err := q.GetWorkspaceForUpdate(ctx, o.WorkspaceID); errors.Is(err, pgx.ErrNoRows) {
				continue
			} else if err != nil {
				return err
			}
			lockedWS = o.WorkspaceID
		}
		cnt, err := q.CountSustainedForInode(ctx, sqlcgen.CountSustainedForInodeParams{
			WorkspaceID: o.WorkspaceID,
			Ino:         o.Ino,
		})
		if err != nil {
			return err
		}
		if cnt > 0 {
			continue
		}
		row, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
			WorkspaceID: o.WorkspaceID,
			Ino:         o.Ino,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if err := s.deleteUnlinkedInode(ctx, tx, WorkspaceID(o.WorkspaceID), row, now); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) deleteUnlinkedInode(ctx context.Context, tx pgx.Tx, ws WorkspaceID, inode sqlcgen.VfsInode, now int64) error {
	q := sqlcgen.New(tx)
	if err := q.DeleteInode(ctx, sqlcgen.DeleteInodeParams{
		WorkspaceID: string(ws),
		Ino:         inode.Ino,
	}); err != nil {
		return err
	}
	var freedBytes int64
	if Kind(inode.Kind) == KindRegular {
		freedBytes = inode.Size
	}
	if err := q.UpdateWorkspaceUsageOnly(ctx, sqlcgen.UpdateWorkspaceUsageOnlyParams{
		ID:          string(ws),
		UsedBytes:   -freedBytes,
		UsedFiles:   -1,
		UpdatedAtNs: now,
	}); err != nil {
		return err
	}
	if Kind(inode.Kind) == KindRegular {
		exts, err := unmarshalExtents(inode.Extents)
		if err != nil {
			return err
		}
		return s.DecObjectRefsTx(ctx, tx, uniqueExtentKeys(exts))
	}
	return nil
}
