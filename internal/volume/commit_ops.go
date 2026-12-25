package volume

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func (s *pgStore) GetCommit(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateCommitID(commitID); err != nil {
		return Commit{}, err
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	row, err := s.queries.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       string(commitID),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Commit{}, ErrNotFound
		}
		return Commit{}, err
	}
	return commitRowToCommit(row), nil
}

func (s *pgStore) ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := s.layers.ReadExtent(ctx, ext, dst, relOff)
	return n, mapLayerErr(err)
}

func (s *pgStore) ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results, err := s.layers.ReadExtentBatch(ctx, reqs)
	for i := range results {
		if results[i].Err != nil {
			results[i].Err = mapLayerErr(results[i].Err)
		}
	}
	return results, mapLayerErr(err)
}

func (s *pgStore) loadBranchHead(ctx context.Context, volID VolumeID, branch string) (Volume, Commit, error) {
	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		return nil
	})
	if err != nil {
		return Volume{}, Commit{}, err
	}
	return volumeRowToVolume(volRow), commitRowToCommit(commitRow), nil
}

func (s *pgStore) openTempUpperFromCommit(ctx context.Context, vol Volume, base Commit) (*upper, error) {
	cloned, err := s.layers.Clone(ctx, base.LayerID)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return &upper{
		layers:    s.layers,
		volID:     vol.ID,
		layerID:   cloned.ID,
		quota:     vol.Quota,
		usedBytes: base.Usage.Bytes,
		usedFiles: base.Usage.Files,
	}, nil
}

func (s *pgStore) commitTempLayer(
	ctx context.Context,
	volID VolumeID,
	branch string,
	u *upper,
	expectedParent CommitID,
	secondParent CommitID,
	mergedSubpath string,
	message string,
	author string,
) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Commit{}, err
	}
	if u == nil {
		return Commit{}, fmt.Errorf("%w: upper must not be nil", ErrInvalidInput)
	}
	if u.VolumeID() != volID {
		return Commit{}, fmt.Errorf("%w: upper belongs to volume %q, not %q", ErrInvalidInput, u.VolumeID(), volID)
	}
	if expectedParent != "" {
		if err := ValidateCommitID(expectedParent); err != nil {
			return Commit{}, err
		}
	}
	if secondParent != "" {
		if err := ValidateCommitID(secondParent); err != nil {
			return Commit{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return Commit{}, ErrUpperClosed
	}

	var (
		preVol    sqlcgen.VolumeVolume
		preBranch sqlcgen.VolumeBranch
		preParent sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		preVol, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		preBranch, err = q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if expectedParent != "" && preBranch.CommitID != string(expectedParent) {
			return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, preBranch.CommitID, expectedParent)
		}
		preParent, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       preBranch.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		return nil
	})
	if err != nil {
		return Commit{}, err
	}

	commitID, err := GenerateCommitID()
	if err != nil {
		return Commit{}, err
	}

	if _, err := s.layers.Seal(ctx, u.layerID); err != nil {
		u.closed = true
		s.reclaimLayerBestEffort(u.layerID)
		return Commit{}, mapLayerErr(err)
	}

	if _, _, err := s.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       u.layerID,
		ParentLayerID: layer.LayerID(preParent.LayerID),
		DiskSizeBytes: s.diskSizeBytes(preVol.MaxBytes),
	}); err != nil {
		u.closed = true
		s.reclaimLayerBestEffort(u.layerID)
		return Commit{}, mapLayerErr(err)
	}

	var commitRow sqlcgen.VolumeCommit
	now := s.nowNS()
	err = s.withWriteTx(ctx, func(tx pgx.Tx, q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if expectedParent != "" && branchRow.CommitID != string(expectedParent) {
			return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, branchRow.CommitID, expectedParent)
		}

		parentIDs := []string{branchRow.CommitID}
		if secondParent != "" {
			parentIDs = append(parentIDs, string(secondParent))
		}

		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(volID),
			LayerID:       string(u.layerID),
			ParentIds:     parentIDs,
			MergedSubpath: mergedSubpath,
			Message:       message,
			Author:        author,
			SnapshotBytes: u.usedBytes,
			SnapshotFiles: u.usedFiles,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}

		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(volID),
			Name:        branch,
			CommitID:    string(commitID),
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		u.closed = true
		s.reclaimLayerBestEffort(u.layerID)
		return Commit{}, err
	}

	u.closed = true
	return commitRowToCommit(commitRow), nil
}
