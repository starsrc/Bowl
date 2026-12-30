package vfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/vfs/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type XattrFlags uint32

const (
	XattrCreate  XattrFlags = 1 << 0
	XattrReplace XattrFlags = 1 << 1
)

type LockType uint8

const (
	LockUnlock LockType = 0
	LockShared LockType = 1
	LockExcl   LockType = 2
)

type Plock struct {
	Owner uint64
	PID   uint32
	Type  LockType
	Start int64
	End   int64
}

func (s *Store) GetXattr(ctx context.Context, ws WorkspaceID, ino Ino, name string) ([]byte, error) {
	if name == "" {
		return nil, fmt.Errorf("%w: xattr name must not be empty", ErrInvalidInput)
	}
	var val []byte
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		v, err := sqlcgen.New(tx).GetXattr(ctx, sqlcgen.GetXattrParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Name:        name,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		val = v
		return nil
	})
	return val, err
}

func (s *Store) SetXattr(ctx context.Context, ws WorkspaceID, ino Ino, name string, value []byte, flags XattrFlags) error {
	if name == "" {
		return fmt.Errorf("%w: xattr name must not be empty", ErrInvalidInput)
	}
	if flags&(XattrCreate|XattrReplace) == (XattrCreate | XattrReplace) {
		return fmt.Errorf("%w: XattrCreate and XattrReplace are mutually exclusive", ErrInvalidInput)
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		}); err != nil {
			return mapNotFoundErr(err)
		}

		if flags&(XattrCreate|XattrReplace) != 0 {
			_, err := q.GetXattr(ctx, sqlcgen.GetXattrParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
				Name:        name,
			})
			exists := err == nil
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if exists && flags&XattrCreate != 0 {
				return ErrAlreadyExists
			}
			if !exists && flags&XattrReplace != 0 {
				return ErrNotFound
			}
		}

		if value == nil {
			value = []byte{}
		}
		if err := q.UpsertXattr(ctx, sqlcgen.UpsertXattrParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Name:        name,
			Value:       value,
		}); err != nil {
			return err
		}
		now := time.Now().UnixNano()
		if err := q.UpdateInodeCtime(ctx, sqlcgen.UpdateInodeCtimeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			CtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{
			ID:          string(ws),
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		return q.MarkParentsDirty(ctx, sqlcgen.MarkParentsDirtyParams{
			WorkspaceID: string(ws),
			ChildIno:    int64(ino),
		})
	})
}

func (s *Store) ListXattr(ctx context.Context, ws WorkspaceID, ino Ino) ([]string, error) {
	var names []string
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetInode(ctx, sqlcgen.GetInodeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		}); err != nil {
			return mapNotFoundErr(err)
		}
		var err error
		names, err = q.ListXattrNames(ctx, sqlcgen.ListXattrNamesParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		return err
	})
	return names, err
}

func (s *Store) RemoveXattr(ctx context.Context, ws WorkspaceID, ino Ino, name string) error {
	if name == "" {
		return fmt.Errorf("%w: xattr name must not be empty", ErrInvalidInput)
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		}); err != nil {
			return mapNotFoundErr(err)
		}
		n, err := q.DeleteXattr(ctx, sqlcgen.DeleteXattrParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Name:        name,
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		now := time.Now().UnixNano()
		if err := q.UpdateInodeCtime(ctx, sqlcgen.UpdateInodeCtimeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			CtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{
			ID:          string(ws),
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		return q.MarkParentsDirty(ctx, sqlcgen.MarkParentsDirtyParams{
			WorkspaceID: string(ws),
			ChildIno:    int64(ino),
		})
	})
}

func (s *Store) Flock(ctx context.Context, ws WorkspaceID, sid SessionID, ino Ino, owner uint64, typ LockType, block bool) error {
	if typ != LockUnlock && typ != LockShared && typ != LockExcl {
		return fmt.Errorf("%w: invalid lock type %d", ErrInvalidInput, typ)
	}
	delay := 10 * time.Millisecond
	for {
		err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
			q := sqlcgen.New(tx)
			now := time.Now().UnixNano()
			if err := requireSession(ctx, q, sid, now); err != nil {
				return err
			}
			if _, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
			}); err != nil {
				return mapNotFoundErr(err)
			}
			if typ == LockUnlock {
				return q.DeleteFlock(ctx, sqlcgen.DeleteFlockParams{
					WorkspaceID: string(ws),
					Ino:         int64(ino),
					SessionID:   string(sid),
					Owner:       int64(owner),
				})
			}

			locks, err := q.ListActiveFlocks(ctx, sqlcgen.ListActiveFlocksParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
				ExpiresAtNs: now,
			})
			if err != nil {
				return err
			}
			for _, l := range locks {
				if l.SessionID == string(sid) && l.Owner == int64(owner) {
					continue
				}
				if typ == LockExcl || LockType(l.LockType) == LockExcl {
					return ErrWouldBlock
				}
			}
			return q.UpsertFlock(ctx, sqlcgen.UpsertFlockParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
				SessionID:   string(sid),
				Owner:       int64(owner),
				LockType:    int16(typ),
			})
		})
		if !block || !errors.Is(err, ErrWouldBlock) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			delay = min(delay*2, 100*time.Millisecond)
		}
	}
}

func (s *Store) Getlk(ctx context.Context, ws WorkspaceID, sid SessionID, ino Ino, lk Plock) (Plock, error) {
	if lk.Start < 0 || lk.End < lk.Start {
		return Plock{}, fmt.Errorf("%w: invalid lock range [%d, %d]", ErrInvalidInput, lk.Start, lk.End)
	}
	if lk.Type == LockUnlock {
		return Plock{Type: LockUnlock}, nil
	}
	result := Plock{Type: LockUnlock}
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetInode(ctx, sqlcgen.GetInodeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		}); err != nil {
			return mapNotFoundErr(err)
		}
		locks, err := q.ListActivePlocks(ctx, sqlcgen.ListActivePlocksParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			ExpiresAtNs: time.Now().UnixNano(),
		})
		if err != nil {
			return err
		}
		for _, l := range locks {
			if l.SessionID == string(sid) && l.Owner == int64(lk.Owner) {
				continue
			}
			if l.StartOff <= lk.End && lk.Start <= l.EndOff && (lk.Type == LockExcl || LockType(l.LockType) == LockExcl) {
				result = Plock{
					Owner: uint64(l.Owner),
					PID:   uint32(l.Pid),
					Type:  LockType(l.LockType),
					Start: l.StartOff,
					End:   l.EndOff,
				}
				return nil
			}
		}
		return nil
	})
	return result, err
}

func (s *Store) Setlk(ctx context.Context, ws WorkspaceID, sid SessionID, ino Ino, lk Plock, block bool) error {
	if lk.Start < 0 || lk.End < lk.Start {
		return fmt.Errorf("%w: invalid lock range [%d, %d]", ErrInvalidInput, lk.Start, lk.End)
	}
	if lk.Type != LockUnlock && lk.Type != LockShared && lk.Type != LockExcl {
		return fmt.Errorf("%w: invalid lock type %d", ErrInvalidInput, lk.Type)
	}
	delay := 10 * time.Millisecond
	for {
		err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
			q := sqlcgen.New(tx)
			now := time.Now().UnixNano()
			if err := requireSession(ctx, q, sid, now); err != nil {
				return err
			}
			if _, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
			}); err != nil {
				return mapNotFoundErr(err)
			}

			locks, err := q.ListActivePlocks(ctx, sqlcgen.ListActivePlocksParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
				ExpiresAtNs: now,
			})
			if err != nil {
				return err
			}

			var owned []Plock
			for _, l := range locks {
				if l.SessionID == string(sid) && l.Owner == int64(lk.Owner) {
					owned = append(owned, Plock{
						Owner: lk.Owner,
						PID:   uint32(l.Pid),
						Type:  LockType(l.LockType),
						Start: l.StartOff,
						End:   l.EndOff,
					})
					continue
				}
				if lk.Type != LockUnlock && l.StartOff <= lk.End && lk.Start <= l.EndOff && (lk.Type == LockExcl || LockType(l.LockType) == LockExcl) {
					return ErrWouldBlock
				}
			}

			next := make([]Plock, 0, len(owned)+2)
			for _, cur := range owned {
				if cur.End < lk.Start || cur.Start > lk.End {
					next = append(next, cur)
					continue
				}
				if cur.Start < lk.Start {
					next = append(next, Plock{Owner: cur.Owner, PID: cur.PID, Type: cur.Type, Start: cur.Start, End: lk.Start - 1})
				}
				if cur.End > lk.End {
					next = append(next, Plock{Owner: cur.Owner, PID: cur.PID, Type: cur.Type, Start: lk.End + 1, End: cur.End})
				}
			}
			if lk.Type != LockUnlock {
				next = append(next, lk)
			}
			slices.SortFunc(next, func(a, b Plock) int {
				return cmp.Compare(a.Start, b.Start)
			})
			merged := next[:0]
			for _, cur := range next {
				if len(merged) > 0 {
					last := &merged[len(merged)-1]
					if last.Type == cur.Type && (last.End == math.MaxInt64 || last.End+1 >= cur.Start) {
						last.End = max(last.End, cur.End)
						continue
					}
				}
				merged = append(merged, cur)
			}

			if err := q.DeleteOwnerPlocks(ctx, sqlcgen.DeleteOwnerPlocksParams{
				WorkspaceID: string(ws),
				Ino:         int64(ino),
				SessionID:   string(sid),
				Owner:       int64(lk.Owner),
			}); err != nil {
				return err
			}
			for _, m := range merged {
				if err := q.InsertPlock(ctx, sqlcgen.InsertPlockParams{
					WorkspaceID: string(ws),
					Ino:         int64(ino),
					SessionID:   string(sid),
					Owner:       int64(lk.Owner),
					Pid:         int32(m.PID),
					LockType:    int16(m.Type),
					StartOff:    m.Start,
					EndOff:      m.End,
				}); err != nil {
					return err
				}
			}
			return nil
		})
		if !block || !errors.Is(err, ErrWouldBlock) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			delay = min(delay*2, 100*time.Millisecond)
		}
	}
}
