package vfs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type Attr struct {
	Ino     Ino
	Kind    Kind
	Mode    uint32
	UID     uint32
	GID     uint32
	Nlink   uint32
	Size    int64
	MtimeNs int64
	CtimeNs int64
}

type DirEntry struct {
	Name string
	Ino  Ino
	Kind Kind
	Attr *Attr
}

type SetAttrOptions struct {
	Mode    *uint32
	UID     *uint32
	GID     *uint32
	MtimeNs *int64
	Size    *int64
}

type RenameFlags uint32

const (
	RenameNoReplace RenameFlags = 1 << 0
	RenameExchange  RenameFlags = 1 << 1
)

func (s *Store) Lookup(ctx context.Context, ws WorkspaceID, parent Ino, name string) (Attr, error) {
	if err := validateName(name); err != nil {
		return Attr{}, err
	}
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := s.ensureExpanded(ctx, tx, ws, parent); err != nil {
			return err
		}
		row, err := sqlcgen.New(tx).GetDentryWithInode(ctx, sqlcgen.GetDentryWithInodeParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		attr = Attr{
			Ino:     Ino(row.Ino),
			Kind:    Kind(row.Kind),
			Mode:    uint32(row.Mode),
			UID:     uint32(row.Uid),
			GID:     uint32(row.Gid),
			Nlink:   uint32(row.Nlink),
			Size:    row.Size,
			MtimeNs: row.MtimeNs,
			CtimeNs: row.CtimeNs,
		}
		return nil
	})
	return attr, err
}

func (s *Store) GetAttr(ctx context.Context, ws WorkspaceID, ino Ino) (Attr, error) {
	var attr Attr
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		row, err := sqlcgen.New(tx).GetInode(ctx, sqlcgen.GetInodeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		attr = inodeToAttr(row)
		return nil
	})
	return attr, err
}

func (s *Store) ReadDir(ctx context.Context, ws WorkspaceID, dir Ino, plus bool) ([]DirEntry, error) {
	var entries []DirEntry
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := s.ensureExpanded(ctx, tx, ws, dir); err != nil {
			return err
		}
		q := sqlcgen.New(tx)
		if plus {
			rows, err := q.ListDirEntriesWithInode(ctx, sqlcgen.ListDirEntriesWithInodeParams{
				WorkspaceID: string(ws),
				ParentIno:   int64(dir),
			})
			if err != nil {
				return err
			}
			entries = make([]DirEntry, len(rows))
			for i, r := range rows {
				a := Attr{
					Ino:     Ino(r.Ino),
					Kind:    Kind(r.Kind),
					Mode:    uint32(r.Mode),
					UID:     uint32(r.Uid),
					GID:     uint32(r.Gid),
					Nlink:   uint32(r.Nlink),
					Size:    r.Size,
					MtimeNs: r.MtimeNs,
					CtimeNs: r.CtimeNs,
				}
				entries[i] = DirEntry{Name: r.Name, Ino: a.Ino, Kind: a.Kind, Attr: &a}
			}
			return nil
		}
		rows, err := q.ListDirEntries(ctx, sqlcgen.ListDirEntriesParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(dir),
		})
		if err != nil {
			return err
		}
		entries = make([]DirEntry, len(rows))
		for i, r := range rows {
			entries[i] = DirEntry{Name: r.Name, Ino: Ino(r.ChildIno), Kind: Kind(r.Kind)}
		}
		return nil
	})
	return entries, err
}

func (s *Store) Create(ctx context.Context, ws WorkspaceID, parent Ino, name string, mode uint32, uid, gid uint32, excl bool) (Attr, error) {
	if err := validateName(name); err != nil {
		return Attr{}, err
	}
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, parent); err != nil {
			return err
		}

		existing, err := q.GetDentryWithInode(ctx, sqlcgen.GetDentryWithInodeParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		})
		if err == nil {
			if excl {
				return ErrAlreadyExists
			}
			if Kind(existing.Kind) == KindDir {
				return ErrIsDir
			}
			attr = Attr{
				Ino:     Ino(existing.Ino),
				Kind:    Kind(existing.Kind),
				Mode:    uint32(existing.Mode),
				UID:     uint32(existing.Uid),
				GID:     uint32(existing.Gid),
				Nlink:   uint32(existing.Nlink),
				Size:    existing.Size,
				MtimeNs: existing.MtimeNs,
				CtimeNs: existing.CtimeNs,
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if err := checkQuota(wsRow.MaxBytes, wsRow.MaxFiles, wsRow.UsedBytes, wsRow.UsedFiles+1); err != nil {
			return err
		}
		ino, err := q.AllocInos(ctx, sqlcgen.AllocInosParams{ID: string(ws), Count: 1})
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		if err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			WorkspaceID: string(ws),
			Ino:         ino,
			Kind:        int16(KindRegular),
			Mode:        int32(mode),
			Uid:         int32(uid),
			Gid:         int32(gid),
			Nlink:       1,
			MtimeNs:     now,
			CtimeNs:     now,
			ContentHash: emptySHA256,
			Extents:     []byte("[]"),
			Expanded:    true,
			Dirty:       false,
		}); err != nil {
			return err
		}
		if err := q.InsertDentry(ctx, sqlcgen.InsertDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
			ChildIno:    ino,
			Kind:        int16(KindRegular),
		}); err != nil {
			return err
		}
		if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
			WorkspaceID: string(ws),
			Ino:         int64(parent),
			MtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
			ID:          string(ws),
			UsedBytes:   0,
			UsedFiles:   1,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(parent)},
		}); err != nil {
			return err
		}
		attr = Attr{
			Ino:     Ino(ino),
			Kind:    KindRegular,
			Mode:    mode,
			UID:     uid,
			GID:     gid,
			Nlink:   1,
			MtimeNs: now,
			CtimeNs: now,
		}
		return nil
	})
	return attr, err
}

func (s *Store) Mkdir(ctx context.Context, ws WorkspaceID, parent Ino, name string, mode uint32, uid, gid uint32) (Attr, error) {
	if err := validateName(name); err != nil {
		return Attr{}, err
	}
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, parent); err != nil {
			return err
		}
		if _, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		}); err == nil {
			return ErrAlreadyExists
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if err := checkQuota(wsRow.MaxBytes, wsRow.MaxFiles, wsRow.UsedBytes, wsRow.UsedFiles+1); err != nil {
			return err
		}
		ino, err := q.AllocInos(ctx, sqlcgen.AllocInosParams{ID: string(ws), Count: 1})
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		if err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			WorkspaceID: string(ws),
			Ino:         ino,
			Kind:        int16(KindDir),
			Mode:        int32(mode),
			Uid:         int32(uid),
			Gid:         int32(gid),
			Nlink:       2,
			MtimeNs:     now,
			CtimeNs:     now,
			Extents:     []byte("[]"),
			Expanded:    true,
			Dirty:       true,
		}); err != nil {
			return err
		}
		if err := q.InsertDentry(ctx, sqlcgen.InsertDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
			ChildIno:    ino,
			Kind:        int16(KindDir),
		}); err != nil {
			return err
		}
		if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
			WorkspaceID: string(ws),
			Ino:         int64(parent),
			Nlink:       1,
			MtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
			ID:          string(ws),
			UsedBytes:   0,
			UsedFiles:   1,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(parent)},
		}); err != nil {
			return err
		}
		attr = Attr{
			Ino:     Ino(ino),
			Kind:    KindDir,
			Mode:    mode,
			UID:     uid,
			GID:     gid,
			Nlink:   2,
			MtimeNs: now,
			CtimeNs: now,
		}
		return nil
	})
	return attr, err
}

func (s *Store) Symlink(ctx context.Context, ws WorkspaceID, parent Ino, name, target string, uid, gid uint32) (Attr, error) {
	if err := validateName(name); err != nil {
		return Attr{}, err
	}
	if target == "" {
		return Attr{}, fmt.Errorf("%w: symlink target must not be empty", ErrInvalidInput)
	}
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, parent); err != nil {
			return err
		}
		if _, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		}); err == nil {
			return ErrAlreadyExists
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if err := checkQuota(wsRow.MaxBytes, wsRow.MaxFiles, wsRow.UsedBytes, wsRow.UsedFiles+1); err != nil {
			return err
		}
		ino, err := q.AllocInos(ctx, sqlcgen.AllocInosParams{ID: string(ws), Count: 1})
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		if err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
			WorkspaceID:   string(ws),
			Ino:           ino,
			Kind:          int16(KindSymlink),
			Mode:          0o777,
			Uid:           int32(uid),
			Gid:           int32(gid),
			Nlink:         1,
			Size:          int64(len(target)),
			MtimeNs:       now,
			CtimeNs:       now,
			SymlinkTarget: target,
			Extents:       []byte("[]"),
			Expanded:      true,
			Dirty:         false,
		}); err != nil {
			return err
		}
		if err := q.InsertDentry(ctx, sqlcgen.InsertDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
			ChildIno:    ino,
			Kind:        int16(KindSymlink),
		}); err != nil {
			return err
		}
		if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
			WorkspaceID: string(ws),
			Ino:         int64(parent),
			MtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
			ID:          string(ws),
			UsedBytes:   0,
			UsedFiles:   1,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(parent)},
		}); err != nil {
			return err
		}
		attr = Attr{
			Ino:     Ino(ino),
			Kind:    KindSymlink,
			Mode:    0o777,
			UID:     uid,
			GID:     gid,
			Nlink:   1,
			Size:    int64(len(target)),
			MtimeNs: now,
			CtimeNs: now,
		}
		return nil
	})
	return attr, err
}

func (s *Store) ReadLink(ctx context.Context, ws WorkspaceID, ino Ino) (string, error) {
	var target string
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		row, err := sqlcgen.New(tx).GetInode(ctx, sqlcgen.GetInodeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if Kind(row.Kind) != KindSymlink {
			return fmt.Errorf("%w: inode %d is not a symlink", ErrInvalidInput, ino)
		}
		target = row.SymlinkTarget
		return nil
	})
	return target, err
}

func (s *Store) Link(ctx context.Context, ws WorkspaceID, ino, newParent Ino, newName string) (Attr, error) {
	if err := validateName(newName); err != nil {
		return Attr{}, err
	}
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, newParent); err != nil {
			return err
		}
		locked, err := lockInodes(ctx, q, ws, ino, newParent)
		if err != nil {
			return err
		}
		targetRow, ok := locked[ino]
		if !ok || targetRow.Nlink == 0 {
			return ErrNotFound
		}
		if Kind(targetRow.Kind) == KindDir {
			return ErrIsDir
		}
		if _, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(newParent),
			Name:        newName,
		}); err == nil {
			return ErrAlreadyExists
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		now := time.Now().UnixNano()
		if err := q.InsertDentry(ctx, sqlcgen.InsertDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(newParent),
			Name:        newName,
			ChildIno:    int64(ino),
			Kind:        targetRow.Kind,
		}); err != nil {
			return err
		}
		updated, err := q.UpdateInodeNlinkCtime(ctx, sqlcgen.UpdateInodeNlinkCtimeParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Nlink:       1,
			CtimeNs:     now,
		})
		if err != nil {
			return err
		}
		if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
			WorkspaceID: string(ws),
			Ino:         int64(newParent),
			MtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{
			ID:          string(ws),
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(newParent)},
		}); err != nil {
			return err
		}
		attr = inodeToAttr(updated)
		return nil
	})
	return attr, err
}

func (s *Store) Unlink(ctx context.Context, ws WorkspaceID, sid SessionID, parent Ino, name string) error {
	if err := validateName(name); err != nil {
		return err
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		now := time.Now().UnixNano()
		if sid != "" {
			if err := requireSession(ctx, q, sid, now); err != nil {
				return err
			}
		}
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, parent); err != nil {
			return err
		}
		dentry, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if Kind(dentry.Kind) == KindDir {
			return ErrIsDir
		}

		locked, err := lockInodes(ctx, q, ws, parent, Ino(dentry.ChildIno))
		if err != nil {
			return err
		}
		child, ok := locked[Ino(dentry.ChildIno)]
		if !ok {
			return ErrNotFound
		}

		if err := q.DeleteDentry(ctx, sqlcgen.DeleteDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		}); err != nil {
			return err
		}
		updated, err := q.UpdateInodeNlinkCtime(ctx, sqlcgen.UpdateInodeNlinkCtimeParams{
			WorkspaceID: string(ws),
			Ino:         child.Ino,
			Nlink:       -1,
			CtimeNs:     now,
		})
		if err != nil {
			return err
		}
		if updated.Nlink == 0 {
			openSessions, err := q.ListOpenSessionsForInode(ctx, sqlcgen.ListOpenSessionsForInodeParams{
				WorkspaceID: string(ws),
				Ino:         updated.Ino,
			})
			if err != nil {
				return err
			}
			if len(openSessions) > 0 {
				if err := q.InsertSustainedBatch(ctx, sqlcgen.InsertSustainedBatchParams{
					SessionIds:  openSessions,
					WorkspaceID: string(ws),
					Ino:         updated.Ino,
				}); err != nil {
					return err
				}
			} else if err := s.deleteUnlinkedInode(ctx, tx, ws, updated, now); err != nil {
				return err
			}
		}
		if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
			WorkspaceID: string(ws),
			Ino:         int64(parent),
			MtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{
			ID:          string(ws),
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		return q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(parent)},
		})
	})
}

func (s *Store) Rmdir(ctx context.Context, ws WorkspaceID, parent Ino, name string) error {
	if err := validateName(name); err != nil {
		return err
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, parent); err != nil {
			return err
		}
		dentry, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if Kind(dentry.Kind) != KindDir {
			return ErrNotDir
		}
		if _, err := s.ensureExpanded(ctx, tx, ws, Ino(dentry.ChildIno)); err != nil {
			return err
		}
		if _, err := lockInodes(ctx, q, ws, parent, Ino(dentry.ChildIno)); err != nil {
			return err
		}
		cnt, err := q.CountDirEntries(ctx, sqlcgen.CountDirEntriesParams{
			WorkspaceID: string(ws),
			ParentIno:   dentry.ChildIno,
		})
		if err != nil {
			return err
		}
		if cnt > 0 {
			return ErrNotEmpty
		}
		now := time.Now().UnixNano()
		if err := q.DeleteDentry(ctx, sqlcgen.DeleteDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(parent),
			Name:        name,
		}); err != nil {
			return err
		}
		if err := q.DeleteInode(ctx, sqlcgen.DeleteInodeParams{
			WorkspaceID: string(ws),
			Ino:         dentry.ChildIno,
		}); err != nil {
			return err
		}
		if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
			WorkspaceID: string(ws),
			Ino:         int64(parent),
			Nlink:       -1,
			MtimeNs:     now,
		}); err != nil {
			return err
		}
		if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
			ID:          string(ws),
			UsedBytes:   0,
			UsedFiles:   -1,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		return q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(parent)},
		})
	})
}

func (s *Store) Rename(ctx context.Context, ws WorkspaceID, sid SessionID, oldParent Ino, oldName string, newParent Ino, newName string, flags RenameFlags) error {
	if err := validateName(oldName); err != nil {
		return err
	}
	if err := validateName(newName); err != nil {
		return err
	}
	if flags&(RenameNoReplace|RenameExchange) == (RenameNoReplace | RenameExchange) {
		return fmt.Errorf("%w: RenameNoReplace and RenameExchange are mutually exclusive", ErrInvalidInput)
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		now := time.Now().UnixNano()
		if sid != "" {
			if err := requireSession(ctx, q, sid, now); err != nil {
				return err
			}
		}
		if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
			return mapNotFoundErr(err)
		}

		if _, err := s.ensureExpanded(ctx, tx, ws, oldParent); err != nil {
			return err
		}
		if newParent != oldParent {
			if _, err := s.ensureExpanded(ctx, tx, ws, newParent); err != nil {
				return err
			}
		}

		srcDentry, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(oldParent),
			Name:        oldName,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}

		dstDentry, err := q.GetDentry(ctx, sqlcgen.GetDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(newParent),
			Name:        newName,
		})
		dstExists := err == nil
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		if flags&RenameExchange != 0 {
			if !dstExists {
				return ErrNotFound
			}
			if oldParent == newParent && oldName == newName {
				return nil
			}
			if _, err := lockInodes(ctx, q, ws, oldParent, newParent, Ino(srcDentry.ChildIno), Ino(dstDentry.ChildIno)); err != nil {
				return err
			}
			if oldParent != newParent {
				if Kind(srcDentry.Kind) == KindDir {
					cycle, err := q.IsAncestor(ctx, sqlcgen.IsAncestorParams{
						WorkspaceID: string(ws),
						StartIno:    int64(newParent),
						AncestorIno: srcDentry.ChildIno,
					})
					if err != nil {
						return err
					}
					if cycle {
						return fmt.Errorf("%w: rename creates directory cycle", ErrInvalidInput)
					}
				}
				if Kind(dstDentry.Kind) == KindDir {
					cycle, err := q.IsAncestor(ctx, sqlcgen.IsAncestorParams{
						WorkspaceID: string(ws),
						StartIno:    int64(oldParent),
						AncestorIno: dstDentry.ChildIno,
					})
					if err != nil {
						return err
					}
					if cycle {
						return fmt.Errorf("%w: rename creates directory cycle", ErrInvalidInput)
					}
				}
			}
			if err := q.UpdateDentryChild(ctx, sqlcgen.UpdateDentryChildParams{
				WorkspaceID: string(ws),
				ParentIno:   int64(oldParent),
				Name:        oldName,
				ChildIno:    dstDentry.ChildIno,
				Kind:        dstDentry.Kind,
			}); err != nil {
				return err
			}
			if err := q.UpdateDentryChild(ctx, sqlcgen.UpdateDentryChildParams{
				WorkspaceID: string(ws),
				ParentIno:   int64(newParent),
				Name:        newName,
				ChildIno:    srcDentry.ChildIno,
				Kind:        srcDentry.Kind,
			}); err != nil {
				return err
			}
			if oldParent != newParent && (Kind(srcDentry.Kind) == KindDir) != (Kind(dstDentry.Kind) == KindDir) {
				delta := int32(1)
				if Kind(srcDentry.Kind) == KindDir {
					delta = -1
				}
				if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
					WorkspaceID: string(ws), Ino: int64(oldParent), Nlink: delta, MtimeNs: now,
				}); err != nil {
					return err
				}
				if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
					WorkspaceID: string(ws), Ino: int64(newParent), Nlink: -delta, MtimeNs: now,
				}); err != nil {
					return err
				}
			} else {
				if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
					WorkspaceID: string(ws), Ino: int64(oldParent), MtimeNs: now,
				}); err != nil {
					return err
				}
				if newParent != oldParent {
					if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
						WorkspaceID: string(ws), Ino: int64(newParent), MtimeNs: now,
					}); err != nil {
						return err
					}
				}
			}
			if err := q.UpdateInodeCtime(ctx, sqlcgen.UpdateInodeCtimeParams{WorkspaceID: string(ws), Ino: srcDentry.ChildIno, CtimeNs: now}); err != nil {
				return err
			}
			if err := q.UpdateInodeCtime(ctx, sqlcgen.UpdateInodeCtimeParams{WorkspaceID: string(ws), Ino: dstDentry.ChildIno, CtimeNs: now}); err != nil {
				return err
			}
			if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{ID: string(ws), UpdatedAtNs: now}); err != nil {
				return err
			}
			return q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
				WorkspaceID: string(ws),
				StartInos:   []int64{int64(oldParent), int64(newParent)},
			})
		}

		if dstExists && flags&RenameNoReplace != 0 {
			return ErrAlreadyExists
		}
		if dstExists && dstDentry.ChildIno == srcDentry.ChildIno {
			return nil
		}
		if dstExists && Kind(dstDentry.Kind) == KindDir {
			if _, err := s.ensureExpanded(ctx, tx, ws, Ino(dstDentry.ChildIno)); err != nil {
				return err
			}
		}

		toLock := []Ino{oldParent, newParent, Ino(srcDentry.ChildIno)}
		if dstExists {
			toLock = append(toLock, Ino(dstDentry.ChildIno))
		}
		if _, err := lockInodes(ctx, q, ws, toLock...); err != nil {
			return err
		}

		if Kind(srcDentry.Kind) == KindDir && oldParent != newParent {
			cycle, err := q.IsAncestor(ctx, sqlcgen.IsAncestorParams{
				WorkspaceID: string(ws),
				StartIno:    int64(newParent),
				AncestorIno: srcDentry.ChildIno,
			})
			if err != nil {
				return err
			}
			if cycle {
				return fmt.Errorf("%w: rename creates directory cycle", ErrInvalidInput)
			}
		}

		if dstExists {
			if Kind(srcDentry.Kind) == KindDir && Kind(dstDentry.Kind) != KindDir {
				return ErrNotDir
			}
			if Kind(srcDentry.Kind) != KindDir && Kind(dstDentry.Kind) == KindDir {
				return ErrIsDir
			}
			if Kind(dstDentry.Kind) == KindDir {
				cnt, err := q.CountDirEntries(ctx, sqlcgen.CountDirEntriesParams{
					WorkspaceID: string(ws),
					ParentIno:   dstDentry.ChildIno,
				})
				if err != nil {
					return err
				}
				if cnt > 0 {
					return ErrNotEmpty
				}
			}
		}

		if err := q.DeleteDentry(ctx, sqlcgen.DeleteDentryParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(oldParent),
			Name:        oldName,
		}); err != nil {
			return err
		}

		if dstExists {
			if err := q.UpdateDentryChild(ctx, sqlcgen.UpdateDentryChildParams{
				WorkspaceID: string(ws),
				ParentIno:   int64(newParent),
				Name:        newName,
				ChildIno:    srcDentry.ChildIno,
				Kind:        srcDentry.Kind,
			}); err != nil {
				return err
			}
			if Kind(dstDentry.Kind) == KindDir {
				if err := q.DeleteInode(ctx, sqlcgen.DeleteInodeParams{
					WorkspaceID: string(ws),
					Ino:         dstDentry.ChildIno,
				}); err != nil {
					return err
				}
				if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
					WorkspaceID: string(ws), Ino: int64(newParent), Nlink: -1, MtimeNs: now,
				}); err != nil {
					return err
				}
				if err := q.UpdateWorkspaceUsageOnly(ctx, sqlcgen.UpdateWorkspaceUsageOnlyParams{
					ID: string(ws), UsedBytes: 0, UsedFiles: -1, UpdatedAtNs: now,
				}); err != nil {
					return err
				}
			} else {
				updatedDst, err := q.UpdateInodeNlinkCtime(ctx, sqlcgen.UpdateInodeNlinkCtimeParams{
					WorkspaceID: string(ws),
					Ino:         dstDentry.ChildIno,
					Nlink:       -1,
					CtimeNs:     now,
				})
				if err != nil {
					return err
				}
				if updatedDst.Nlink == 0 {
					openSessions, err := q.ListOpenSessionsForInode(ctx, sqlcgen.ListOpenSessionsForInodeParams{
						WorkspaceID: string(ws),
						Ino:         updatedDst.Ino,
					})
					if err != nil {
						return err
					}
					if len(openSessions) > 0 {
						if err := q.InsertSustainedBatch(ctx, sqlcgen.InsertSustainedBatchParams{
							SessionIds:  openSessions,
							WorkspaceID: string(ws),
							Ino:         updatedDst.Ino,
						}); err != nil {
							return err
						}
					} else if err := s.deleteUnlinkedInode(ctx, tx, ws, updatedDst, now); err != nil {
						return err
					}
				}
			}
		} else {
			if err := q.InsertDentry(ctx, sqlcgen.InsertDentryParams{
				WorkspaceID: string(ws),
				ParentIno:   int64(newParent),
				Name:        newName,
				ChildIno:    srcDentry.ChildIno,
				Kind:        srcDentry.Kind,
			}); err != nil {
				return err
			}
		}

		if Kind(srcDentry.Kind) == KindDir && oldParent != newParent {
			if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
				WorkspaceID: string(ws), Ino: int64(oldParent), Nlink: -1, MtimeNs: now,
			}); err != nil {
				return err
			}
			if err := q.UpdateDirNlinkTimes(ctx, sqlcgen.UpdateDirNlinkTimesParams{
				WorkspaceID: string(ws), Ino: int64(newParent), Nlink: 1, MtimeNs: now,
			}); err != nil {
				return err
			}
		} else {
			if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
				WorkspaceID: string(ws), Ino: int64(oldParent), MtimeNs: now,
			}); err != nil {
				return err
			}
			if newParent != oldParent {
				if err := q.UpdateInodeTimes(ctx, sqlcgen.UpdateInodeTimesParams{
					WorkspaceID: string(ws), Ino: int64(newParent), MtimeNs: now,
				}); err != nil {
					return err
				}
			}
		}
		if err := q.UpdateInodeCtime(ctx, sqlcgen.UpdateInodeCtimeParams{
			WorkspaceID: string(ws), Ino: srcDentry.ChildIno, CtimeNs: now,
		}); err != nil {
			return err
		}
		if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{
			ID: string(ws), UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		return q.MarkAncestorsDirty(ctx, sqlcgen.MarkAncestorsDirtyParams{
			WorkspaceID: string(ws),
			StartInos:   []int64{int64(oldParent), int64(newParent)},
		})
	})
}

func (s *Store) SetAttr(ctx context.Context, ws WorkspaceID, ino Ino, opts SetAttrOptions) (Attr, error) {
	var attr Attr
	err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
		if err != nil {
			return mapNotFoundErr(err)
		}
		row, err := q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}

		mode := row.Mode
		uid := row.Uid
		gid := row.Gid
		size := row.Size
		mtimeNs := row.MtimeNs
		contentHash := row.ContentHash
		rawExtents := row.Extents
		now := time.Now().UnixNano()

		if opts.Mode != nil {
			mode = int32(*opts.Mode)
		}
		if opts.UID != nil {
			uid = int32(*opts.UID)
		}
		if opts.GID != nil {
			gid = int32(*opts.GID)
		}
		if opts.MtimeNs != nil {
			mtimeNs = *opts.MtimeNs
		}

		var deltaBytes int64
		if opts.Size != nil {
			if Kind(row.Kind) == KindDir {
				return ErrIsDir
			}
			if Kind(row.Kind) != KindRegular {
				return fmt.Errorf("%w: cannot resize non-regular inode", ErrInvalidInput)
			}
			newSize := *opts.Size
			if newSize < 0 {
				return fmt.Errorf("%w: negative size", ErrInvalidInput)
			}
			if newSize != row.Size {
				deltaBytes = newSize - row.Size
				if deltaBytes > 0 {
					if err := checkQuota(wsRow.MaxBytes, wsRow.MaxFiles, wsRow.UsedBytes+deltaBytes, wsRow.UsedFiles); err != nil {
						return err
					}
				}
				oldExtents, err := unmarshalExtents(row.Extents)
				if err != nil {
					return err
				}
				var newExtents []objectstore.Extent
				if newSize > 0 {
					newExtents = make([]objectstore.Extent, 0, len(oldExtents)+1)
					var pos int64
					for _, ext := range oldExtents {
						if pos >= newSize {
							break
						}
						if pos+ext.Length <= newSize {
							newExtents = appendExtent(newExtents, ext)
							pos += ext.Length
							continue
						}
						newExtents = appendExtent(newExtents, objectstore.Extent{Key: ext.Key, Offset: ext.Offset, Length: newSize - pos})
						pos = newSize
						break
					}
					if pos < newSize {
						newExtents = appendExtent(newExtents, objectstore.Extent{Key: "", Offset: 0, Length: newSize - pos})
					}
				}
				removed := diffKeys(uniqueExtentKeys(oldExtents), uniqueExtentKeys(newExtents))
				if err := s.DecObjectRefsTx(ctx, tx, removed); err != nil {
					return err
				}
				rawExtents, err = marshalExtents(newExtents)
				if err != nil {
					return err
				}
				size = newSize
				if newSize == 0 {
					contentHash = emptySHA256
				} else {
					contentHash = ""
				}
				if opts.MtimeNs == nil {
					mtimeNs = now
				}
			}
		}

		updated, err := q.UpdateInodeAttr(ctx, sqlcgen.UpdateInodeAttrParams{
			WorkspaceID: string(ws),
			Ino:         int64(ino),
			Mode:        mode,
			Uid:         uid,
			Gid:         gid,
			Size:        size,
			MtimeNs:     mtimeNs,
			CtimeNs:     now,
			ContentHash: contentHash,
			Extents:     rawExtents,
		})
		if err != nil {
			return err
		}
		if deltaBytes != 0 {
			if err := q.UpdateWorkspaceUsage(ctx, sqlcgen.UpdateWorkspaceUsageParams{
				ID:          string(ws),
				UsedBytes:   deltaBytes,
				UsedFiles:   0,
				UpdatedAtNs: now,
			}); err != nil {
				return err
			}
		} else {
			if err := q.MarkWorkspaceDirty(ctx, sqlcgen.MarkWorkspaceDirtyParams{
				ID:          string(ws),
				UpdatedAtNs: now,
			}); err != nil {
				return err
			}
		}
		if err := q.MarkParentsDirty(ctx, sqlcgen.MarkParentsDirtyParams{
			WorkspaceID: string(ws),
			ChildIno:    int64(ino),
		}); err != nil {
			return err
		}
		attr = inodeToAttr(updated)
		return nil
	})
	return attr, err
}
