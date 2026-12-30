package volume

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type Volume struct {
	ID            VolumeID
	Name          string
	DefaultBranch string
	Quota         Quota
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type CreateOptions struct {
	Name  string
	Quota Quota
}

func (s *Store) CreateVolume(ctx context.Context, opts CreateOptions) (Volume, Commit, error) {
	if opts.Quota.MaxBytes < 0 || opts.Quota.MaxFiles < 0 {
		return Volume{}, Commit{}, fmt.Errorf("%w: quota must not be negative", ErrInvalidInput)
	}
	quota := opts.Quota
	if quota.MaxBytes == 0 {
		quota.MaxBytes = s.defaultMaxBytes
	}
	volID, err := newUUIDv7()
	if err != nil {
		return Volume{}, Commit{}, err
	}
	commitID, err := newUUIDv7()
	if err != nil {
		return Volume{}, Commit{}, err
	}

	now := time.Now().UTC().UnixNano()
	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		emptyNodes := map[string]treeNode{emptyTreeNode.Hash: emptyTreeNode}
		if err := s.upsertTreeTx(ctx, tx, q, emptyTreeNode.Hash, emptyNodes); err != nil {
			return err
		}
		if err := q.IncTreeNodeRefs(ctx, []string{emptyTreeNode.Hash}); err != nil {
			return err
		}
		var err error
		volRow, err = q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
			ID:            volID,
			Name:          opts.Name,
			DefaultBranch: DefaultBranchName,
			MaxBytes:      quota.MaxBytes,
			MaxFiles:      quota.MaxFiles,
			CreatedAtNs:   now,
			UpdatedAtNs:   now,
		})
		if err != nil {
			return err
		}
		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:          commitID,
			VolumeID:    volID,
			RootHash:    emptyTreeNode.Hash,
			ParentIDs:   []string{},
			CreatedAtNs: now,
		})
		if err != nil {
			return err
		}
		_, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:     volID,
			Name:         DefaultBranchName,
			CommitID:     commitID,
			WorkRootHash: emptyTreeNode.Hash,
			CreatedAtNs:  now,
			UpdatedAtNs:  now,
		})
		return err
	}); err != nil {
		return Volume{}, Commit{}, err
	}

	return volumeFromRow(volRow), Commit{
		ID:        CommitID(commitRow.ID),
		VolumeID:  VolumeID(commitRow.VolumeID),
		ParentIDs: []CommitID{},
		Message:   commitRow.Message,
		Author:    commitRow.Author,
		Usage:     Usage{},
		CreatedAt: time.Unix(0, commitRow.CreatedAtNs).UTC(),
	}, nil
}

func (s *Store) GetVolume(ctx context.Context, id VolumeID) (Volume, error) {
	if err := ValidateVolumeID(id); err != nil {
		return Volume{}, err
	}
	var row sqlcgen.VolumeVolume
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).GetVolume(ctx, string(id))
		return mapNotFoundErr(err)
	}); err != nil {
		return Volume{}, err
	}
	return volumeFromRow(row), nil
}

func (s *Store) ListVolumes(ctx context.Context) ([]Volume, error) {
	var rows []sqlcgen.VolumeVolume
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		rows, err = sqlcgen.New(tx).ListVolumes(ctx)
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]Volume, len(rows))
	for i, row := range rows {
		out[i] = volumeFromRow(row)
	}
	return out, nil
}

func (s *Store) UpdateQuota(ctx context.Context, id VolumeID, quota Quota) (Volume, error) {
	if err := ValidateVolumeID(id); err != nil {
		return Volume{}, err
	}
	if quota.MaxBytes < 0 || quota.MaxFiles < 0 {
		return Volume{}, fmt.Errorf("%w: quota must not be negative", ErrInvalidInput)
	}
	if quota.MaxBytes == 0 {
		quota.MaxBytes = s.defaultMaxBytes
	}
	var row sqlcgen.VolumeVolume
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		row, err = q.UpdateVolumeQuota(ctx, sqlcgen.UpdateVolumeQuotaParams{
			ID:          string(id),
			MaxBytes:    quota.MaxBytes,
			MaxFiles:    quota.MaxFiles,
			UpdatedAtNs: time.Now().UTC().UnixNano(),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		wsIDs, err := q.ListVolumeBranchWorkspacesForUpdate(ctx, string(id))
		if err != nil {
			return err
		}
		for _, wsID := range wsIDs {
			if err := s.vfs.UpdateQuotaTx(ctx, tx, vfs.WorkspaceID(wsID), quota.MaxBytes, quota.MaxFiles); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return Volume{}, err
	}
	return volumeFromRow(row), nil
}

func (s *Store) DeleteVolume(ctx context.Context, id VolumeID) error {
	if err := ValidateVolumeID(id); err != nil {
		return err
	}
	now := time.Now().UTC().UnixNano()
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetVolumeForUpdate(ctx, string(id)); err != nil {
			return mapNotFoundErr(err)
		}
		if err := s.deleteExpiredMountsTx(ctx, tx, q, now); err != nil {
			return err
		}
		active, err := q.CountActiveVolumeMounts(ctx, sqlcgen.CountActiveVolumeMountsParams{
			VolumeID:    string(id),
			ExpiresAtNs: now,
		})
		if err != nil {
			return err
		}
		if active > 0 {
			return ErrMountActive
		}
		branchRows, err := q.DeleteVolumeBranches(ctx, string(id))
		if err != nil {
			return err
		}
		branchRoots := make([]string, 0, len(branchRows))
		var wsIDs []string
		for _, br := range branchRows {
			branchRoots = append(branchRoots, br.WorkRootHash)
			if br.WorkspaceID.Valid {
				wsIDs = append(wsIDs, br.WorkspaceID.String)
			}
		}
		slices.Sort(wsIDs)
		for _, wsID := range wsIDs {
			if err := s.vfs.DeleteWorkspaceTx(ctx, tx, vfs.WorkspaceID(wsID)); err != nil {
				return err
			}
		}
		commitRoots, err := q.DeleteVolumeCommits(ctx, string(id))
		if err != nil {
			return err
		}
		if _, err := q.DeleteVolume(ctx, string(id)); err != nil {
			return err
		}
		return s.decTreeNodesTx(ctx, tx, q, append(branchRoots, commitRoots...))
	})
}

func volumeFromRow(row sqlcgen.VolumeVolume) Volume {
	return Volume{
		ID:            VolumeID(row.ID),
		Name:          row.Name,
		DefaultBranch: row.DefaultBranch,
		Quota: Quota{
			MaxBytes: row.MaxBytes,
			MaxFiles: row.MaxFiles,
		},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}
