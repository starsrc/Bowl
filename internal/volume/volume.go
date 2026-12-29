package volume

import (
	"context"
	"fmt"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type CreateOptions struct {
	ID            VolumeID
	Name          string
	DefaultBranch string
	Quota         Quota
	Message       string
	Author        string
}

type volumeSpec struct {
	id            VolumeID
	name          string
	defaultBranch string
	quota         Quota
}

func (s *Store) CreateVolume(ctx context.Context, opts CreateOptions) (Volume, Commit, error) {
	if ctx == nil {
		return Volume{}, Commit{}, ErrNilContext
	}
	spec, err := s.newVolumeSpec(opts)
	if err != nil {
		return Volume{}, Commit{}, err
	}
	if err := ctx.Err(); err != nil {
		return Volume{}, Commit{}, err
	}
	commitID, err := generateCommitID()
	if err != nil {
		return Volume{}, Commit{}, err
	}

	treeMeta, err := s.trees.Create(ctx)
	if err != nil {
		return Volume{}, Commit{}, mapTreeErr(err)
	}
	committed := false
	defer func() {
		if !committed {
			s.reclaimTreeBestEffort(ctx, treeMeta.ID)
		}
	}()

	if _, err := s.trees.Seal(ctx, treeMeta.ID); err != nil {
		return Volume{}, Commit{}, mapTreeErr(err)
	}

	vol, commit, err := s.insertVolume(ctx, spec, commitID, treeMeta.ID, opts.Message, opts.Author)
	if err != nil {
		return Volume{}, Commit{}, err
	}
	committed = true
	return vol, commit, nil
}

func (s *Store) newVolumeSpec(opts CreateOptions) (volumeSpec, error) {
	if err := validateQuota(opts.Quota); err != nil {
		return volumeSpec{}, err
	}
	spec := volumeSpec{
		id:            opts.ID,
		name:          opts.Name,
		defaultBranch: opts.DefaultBranch,
		quota:         s.normalizeQuota(opts.Quota),
	}
	if spec.id == "" {
		id, err := generateVolumeID()
		if err != nil {
			return volumeSpec{}, err
		}
		spec.id = id
	} else if err := ValidateVolumeID(spec.id); err != nil {
		return volumeSpec{}, err
	}
	if spec.defaultBranch == "" {
		spec.defaultBranch = DefaultBranchName
	} else if err := ValidateRefName(spec.defaultBranch); err != nil {
		return volumeSpec{}, err
	}
	return spec, nil
}

func (s *Store) insertVolume(ctx context.Context, spec volumeSpec, commitID CommitID, treeID fstree.TreeID, message, author string) (Volume, Commit, error) {
	var (
		volRow    sqlcgen.VolumeVolume
		commitRow sqlcgen.VolumeCommit
	)
	now := s.nowUnixNano()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.InsertVolume(ctx, sqlcgen.InsertVolumeParams{
			ID:            string(spec.id),
			Name:          spec.name,
			DefaultBranch: spec.defaultBranch,
			MaxBytes:      spec.quota.MaxBytes,
			MaxFiles:      spec.quota.MaxFiles,
			CreatedAtNs:   now,
			UpdatedAtNs:   now,
		})
		if isUniqueViolation(err) {
			return ErrAlreadyExists
		}
		if err != nil {
			return err
		}
		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(spec.id),
			TreeID:        string(treeID),
			ParentIDs:     []string{},
			Message:       message,
			Author:        author,
			SnapshotBytes: 0,
			SnapshotFiles: 0,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}
		_, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:    string(spec.id),
			Name:        spec.defaultBranch,
			CommitID:    string(commitID),
			CreatedAtNs: now,
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		return Volume{}, Commit{}, err
	}
	return volumeFromRow(volRow), commitFromRow(commitRow), nil
}

func (s *Store) GetVolume(ctx context.Context, id VolumeID) (Volume, error) {
	if ctx == nil {
		return Volume{}, ErrNilContext
	}
	if err := ValidateVolumeID(id); err != nil {
		return Volume{}, err
	}
	if err := ctx.Err(); err != nil {
		return Volume{}, err
	}
	row, err := s.queries.GetVolume(ctx, string(id))
	if err != nil {
		return Volume{}, mapNotFoundErr(err)
	}
	return volumeFromRow(row), nil
}

func (s *Store) ListVolumes(ctx context.Context) ([]Volume, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.queries.ListVolumes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Volume, len(rows))
	for i, row := range rows {
		out[i] = volumeFromRow(row)
	}
	return out, nil
}

func (s *Store) UpdateQuota(ctx context.Context, id VolumeID, quota Quota) (Volume, error) {
	if ctx == nil {
		return Volume{}, ErrNilContext
	}
	if err := ValidateVolumeID(id); err != nil {
		return Volume{}, err
	}
	if err := validateQuota(quota); err != nil {
		return Volume{}, err
	}
	if err := ctx.Err(); err != nil {
		return Volume{}, err
	}
	quota = s.normalizeQuota(quota)

	var row sqlcgen.VolumeVolume
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = q.UpdateVolumeQuota(ctx, sqlcgen.UpdateVolumeQuotaParams{
			ID:          string(id),
			MaxBytes:    quota.MaxBytes,
			MaxFiles:    quota.MaxFiles,
			UpdatedAtNs: s.nowUnixNano(),
		})
		return mapNotFoundErr(err)
	})
	if err != nil {
		return Volume{}, err
	}
	return volumeFromRow(row), nil
}

func (s *Store) DeleteVolume(ctx context.Context, id VolumeID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var reclaimed []string
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(id)); err != nil {
			return mapNotFoundErr(err)
		}
		now := s.nowUnixNano()
		expiredReclaim, err := expireMountsAndCollectUnreferencedTx(ctx, q, now)
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, expiredReclaim...)
		activeMounts, err := q.CountActiveVolumeMounts(ctx, sqlcgen.CountActiveVolumeMountsParams{
			VolumeID: string(id),
			NowNs:    now,
		})
		if err != nil {
			return err
		}
		if activeMounts > 0 {
			return ErrMountActive
		}
		volTrees, err := q.ListVolumeTreesForReclaim(ctx, string(id))
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, volTrees...)
		_, err = q.DeleteVolume(ctx, string(id))
		return err
	})
	if err != nil {
		return err
	}
	s.reclaimTreesBestEffort(ctx, reclaimed)
	return nil
}

func validateQuota(q Quota) error {
	if q.MaxBytes < 0 {
		return fmt.Errorf("%w: MaxBytes must not be negative", ErrInvalidInput)
	}
	if q.MaxFiles < 0 {
		return fmt.Errorf("%w: MaxFiles must not be negative", ErrInvalidInput)
	}
	return nil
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
		CreatedAt: unixNanoTime(row.CreatedAtNs),
		UpdatedAt: unixNanoTime(row.UpdatedAtNs),
	}
}
