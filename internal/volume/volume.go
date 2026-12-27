package volume

import (
	"context"
	"fmt"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type CreateOptions struct {
	ID            VolumeID
	Name          string
	Kind          Kind
	Rootfs        *RootfsSource
	DefaultBranch string
	Quota         Quota
	Message       string
	Author        string
}

type volumeSpec struct {
	id            VolumeID
	name          string
	kind          Kind
	imageRef      string
	parentLayerID layer.LayerID
	initialUsage  Usage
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

	layerMeta, err := s.createInitialLayer(ctx, spec.parentLayerID)
	if err != nil {
		return Volume{}, Commit{}, mapLayerErr(err)
	}
	committed := false
	defer func() {
		if !committed {
			s.reclaimLayerBestEffort(ctx, layerMeta.ID)
		}
	}()

	if _, err := s.layers.Seal(ctx, layerMeta.ID); err != nil {
		return Volume{}, Commit{}, mapLayerErr(err)
	}
	if _, _, err := s.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       layerMeta.ID,
		ParentLayerID: spec.parentLayerID,
		DiskSizeBytes: spec.quota.MaxBytes,
	}); err != nil {
		return Volume{}, Commit{}, mapLayerErr(err)
	}

	vol, commit, err := s.insertVolume(ctx, spec, commitID, layerMeta.ID, opts.Message, opts.Author)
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
		kind:          opts.Kind,
		defaultBranch: opts.DefaultBranch,
		quota:         s.normalizeQuota(opts.Quota),
	}
	if spec.kind == "" {
		spec.kind = KindData
	}
	if err := spec.applySource(opts.Rootfs); err != nil {
		return volumeSpec{}, err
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

func (spec *volumeSpec) applySource(rootfs *RootfsSource) error {
	switch spec.kind {
	case KindData:
		if rootfs != nil {
			return fmt.Errorf("%w: rootfs source is only valid for rootfs volumes", ErrInvalidInput)
		}
		return nil
	case KindRootfs:
		if err := validateRootfsSource(rootfs, spec.quota); err != nil {
			return err
		}
		spec.imageRef = rootfs.ImageRef
		spec.parentLayerID = rootfs.BaseLayerID
		spec.initialUsage = rootfs.BaseUsage
		return nil
	default:
		return fmt.Errorf("%w: invalid volume kind %q", ErrInvalidInput, spec.kind)
	}
}

func validateRootfsSource(rootfs *RootfsSource, quota Quota) error {
	if rootfs == nil {
		return fmt.Errorf("%w: rootfs source is required for rootfs volumes", ErrInvalidInput)
	}
	if err := validateNonEmptyText("image ref", rootfs.ImageRef); err != nil {
		return err
	}
	if err := layer.ValidateLayerID(rootfs.BaseLayerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if rootfs.BaseUsage.Bytes < 0 || rootfs.BaseUsage.Files < 0 {
		return fmt.Errorf("%w: rootfs base usage must not be negative", ErrInvalidInput)
	}
	if quota.MaxBytes > 0 && rootfs.BaseUsage.Bytes > quota.MaxBytes {
		return ErrQuotaExceeded
	}
	if quota.MaxFiles > 0 && rootfs.BaseUsage.Files > quota.MaxFiles {
		return ErrQuotaExceeded
	}
	return nil
}

func (s *Store) createInitialLayer(ctx context.Context, parentLayerID layer.LayerID) (layer.LayerMeta, error) {
	if parentLayerID != "" {
		return s.layers.Clone(ctx, parentLayerID)
	}
	return s.layers.Create(ctx)
}

func (s *Store) insertVolume(ctx context.Context, spec volumeSpec, commitID CommitID, layerID layer.LayerID, message, author string) (Volume, Commit, error) {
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
			Kind:          string(spec.kind),
			ImageRef:      spec.imageRef,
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
			LayerID:       string(layerID),
			ParentIDs:     []string{},
			Message:       message,
			Author:        author,
			SnapshotBytes: spec.initialUsage.Bytes,
			SnapshotFiles: spec.initialUsage.Files,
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
		volLayers, err := q.ListVolumeLayersForReclaim(ctx, string(id))
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, volLayers...)
		_, err = q.DeleteVolume(ctx, string(id))
		return err
	})
	if err != nil {
		return err
	}
	s.reclaimLayersBestEffort(ctx, reclaimed)
	s.removeVolumeDeltaDir(id)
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
		Kind:          Kind(row.Kind),
		ImageRef:      row.ImageRef,
		DefaultBranch: row.DefaultBranch,
		Quota: Quota{
			MaxBytes: row.MaxBytes,
			MaxFiles: row.MaxFiles,
		},
		CreatedAt: unixNanoTime(row.CreatedAtNs),
		UpdatedAt: unixNanoTime(row.UpdatedAtNs),
	}
}
