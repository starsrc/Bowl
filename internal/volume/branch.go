package volume

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type Branch struct {
	VolumeID  VolumeID
	Name      string
	CommitID  CommitID
	Dirty     bool
	Usage     Usage
	CreatedAt time.Time
	UpdatedAt time.Time
}

type ResetBranchOptions struct {
	Prune bool
}

type refTarget struct {
	branchName     string
	workspaceID    vfs.WorkspaceID
	workspaceDirty bool
	rootHash       string
}

func (s *Store) ResolveRef(ctx context.Context, volID VolumeID, ref string) (Commit, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if ref == "" {
		return Commit{}, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	var row sqlcgen.GetCommitRow
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = resolveCommitTx(ctx, sqlcgen.New(tx), volID, ref)
		return err
	}); err != nil {
		return Commit{}, err
	}
	return commitFromGetRow(row), nil
}

func (s *Store) CreateBranch(ctx context.Context, volID VolumeID, name, fromRef string) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if fromRef == "" {
		return Branch{}, fmt.Errorf("%w: fromRef must not be empty", ErrInvalidInput)
	}
	now := time.Now().UTC().UnixNano()
	var (
		branchRow sqlcgen.VolumeBranch
		target    sqlcgen.GetCommitRow
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetVolumeForShare(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		var err error
		target, err = resolveCommitTx(ctx, q, volID, fromRef)
		if err != nil {
			return err
		}
		if err := q.IncTreeNodeRefs(ctx, []string{target.RootHash}); err != nil {
			return err
		}
		branchRow, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:     string(volID),
			Name:         name,
			CommitID:     target.ID,
			WorkRootHash: target.RootHash,
			CreatedAtNs:  now,
			UpdatedAtNs:  now,
		})
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
			return ErrAlreadyExists
		}
		return err
	}); err != nil {
		return Branch{}, err
	}
	return Branch{
		VolumeID:  VolumeID(branchRow.VolumeID),
		Name:      branchRow.Name,
		CommitID:  CommitID(branchRow.CommitID),
		Dirty:     false,
		Usage:     Usage{Bytes: target.SubtreeBytes, Files: target.SubtreeFiles},
		CreatedAt: time.Unix(0, branchRow.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, branchRow.UpdatedAtNs).UTC(),
	}, nil
}

func (s *Store) GetBranch(ctx context.Context, volID VolumeID, name string) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	var row sqlcgen.GetBranchRow
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     name,
		})
		return mapNotFoundErr(err)
	}); err != nil {
		return Branch{}, err
	}
	return Branch{
		VolumeID:  VolumeID(row.VolumeID),
		Name:      row.Name,
		CommitID:  CommitID(row.CommitID),
		Dirty:     row.WorkspaceDirty || row.WorkRootHash != row.CommitRootHash,
		Usage:     Usage{Bytes: row.UsedBytes, Files: row.UsedFiles},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
	}, nil
}

func (s *Store) ListBranches(ctx context.Context, volID VolumeID) ([]Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	var rows []sqlcgen.ListBranchesRow
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		var err error
		rows, err = q.ListBranches(ctx, string(volID))
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]Branch, len(rows))
	for i, row := range rows {
		out[i] = Branch{
			VolumeID:  VolumeID(row.VolumeID),
			Name:      row.Name,
			CommitID:  CommitID(row.CommitID),
			Dirty:     row.WorkspaceDirty || row.WorkRootHash != row.CommitRootHash,
			Usage:     Usage{Bytes: row.UsedBytes, Files: row.UsedFiles},
			CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
			UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
		}
	}
	return out, nil
}

func (s *Store) ResetBranch(ctx context.Context, volID VolumeID, name, targetRef string, opts ResetBranchOptions) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if targetRef == "" {
		return Branch{}, fmt.Errorf("%w: targetRef must not be empty", ErrInvalidInput)
	}
	now := time.Now().UTC().UnixNano()
	var (
		updated sqlcgen.VolumeBranch
		target  sqlcgen.GetCommitRow
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		if err := s.assertWriter(ctx, tx, q, volID, name, "", now); err != nil {
			return err
		}
		cur, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     name,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		target, err = resolveCommitTx(ctx, q, volID, targetRef)
		if err != nil {
			return err
		}
		if err := q.IncTreeNodeRefs(ctx, []string{target.RootHash}); err != nil {
			return err
		}
		updated, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:     string(volID),
			Name:         name,
			CommitID:     target.ID,
			WorkRootHash: target.RootHash,
			UpdatedAtNs:  now,
		})
		if err != nil {
			return err
		}
		if cur.HasWorkspace {
			if err := s.vfs.DeleteWorkspaceTx(ctx, tx, branchWorkspaceID(volID, name)); err != nil {
				return err
			}
		}
		decRoots := []string{cur.WorkRootHash}
		if opts.Prune {
			pruned, err := q.DeleteUnreachableCommits(ctx, string(volID))
			if err != nil {
				return err
			}
			decRoots = append(decRoots, pruned...)
		}
		return s.decTreeNodesTx(ctx, tx, q, decRoots)
	}); err != nil {
		return Branch{}, err
	}
	return Branch{
		VolumeID:  VolumeID(updated.VolumeID),
		Name:      updated.Name,
		CommitID:  CommitID(updated.CommitID),
		Dirty:     false,
		Usage:     Usage{Bytes: target.SubtreeBytes, Files: target.SubtreeFiles},
		CreatedAt: time.Unix(0, updated.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, updated.UpdatedAtNs).UTC(),
	}, nil
}

func (s *Store) DeleteBranch(ctx context.Context, volID VolumeID, name string) error {
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateRefName(name); err != nil {
		return err
	}
	now := time.Now().UTC().UnixNano()
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		vol, err := q.GetVolumeForUpdate(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if name == vol.DefaultBranch {
			return ErrProtectedBranch
		}
		if err := s.assertWriter(ctx, tx, q, volID, name, "", now); err != nil {
			return err
		}
		deleted, err := q.DeleteBranch(ctx, sqlcgen.DeleteBranchParams{
			VolumeID: string(volID),
			Name:     name,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if deleted.HasWorkspace {
			if err := s.vfs.DeleteWorkspaceTx(ctx, tx, branchWorkspaceID(volID, name)); err != nil {
				return err
			}
		}
		pruned, err := q.DeleteUnreachableCommits(ctx, string(volID))
		if err != nil {
			return err
		}
		return s.decTreeNodesTx(ctx, tx, q, append([]string{deleted.WorkRootHash}, pruned...))
	})
}

func resolveCommitTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (sqlcgen.GetCommitRow, error) {
	commitID := ref
	b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	})
	switch {
	case err == nil:
		commitID = b.CommitID
	case !errors.Is(err, pgx.ErrNoRows):
		return sqlcgen.GetCommitRow{}, err
	}
	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       commitID,
	})
	if err != nil {
		return sqlcgen.GetCommitRow{}, mapNotFoundErr(err)
	}
	return c, nil
}

func resolveRefTargetTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (refTarget, error) {
	b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	})
	switch {
	case err == nil:
		var wsID vfs.WorkspaceID
		if b.HasWorkspace {
			wsID = branchWorkspaceID(volID, b.Name)
		}
		return refTarget{
			branchName:     b.Name,
			workspaceID:    wsID,
			workspaceDirty: b.WorkspaceDirty,
			rootHash:       b.WorkRootHash,
		}, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return refTarget{}, err
	}
	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       ref,
	})
	if err != nil {
		return refTarget{}, mapNotFoundErr(err)
	}
	return refTarget{rootHash: c.RootHash}, nil
}
