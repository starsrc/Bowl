package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type CreateOptions struct {
	ID            VolumeID
	Name          string
	Kind          Kind
	Composed      *ComposedSource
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
	layerRefs     []string
	runtimeJSON   []byte
	parentTreeID  fstree.TreeID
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

	treeMeta, err := s.createInitialTree(ctx, spec.parentTreeID)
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
	if _, _, err := s.buildTreeCache(ctx, layerCacheBuildRequest{
		TreeID:        treeMeta.ID,
		ParentTreeID:  spec.parentTreeID,
		DiskSizeBytes: spec.quota.MaxBytes,
	}); err != nil {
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
		kind:          opts.Kind,
		layerRefs:     []string{},
		runtimeJSON:   []byte("{}"),
		defaultBranch: opts.DefaultBranch,
		quota:         s.normalizeQuota(opts.Quota),
	}
	if spec.kind == "" {
		spec.kind = KindData
	}
	if err := spec.applySource(opts.Composed); err != nil {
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

func (spec *volumeSpec) applySource(composed *ComposedSource) error {
	switch spec.kind {
	case KindData:
		if composed == nil {
			return nil
		}
		if err := validateComposedSource(composed, spec.quota, false); err != nil {
			return err
		}
	case KindRootfs:
		if err := validateComposedSource(composed, spec.quota, true); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: invalid volume kind %q", ErrInvalidInput, spec.kind)
	}

	spec.imageRef = composed.ImageRef
	if len(composed.LayerRefs) > 0 {
		spec.layerRefs = slices.Clone(composed.LayerRefs)
	}
	if len(bytes.TrimSpace(composed.RuntimeJSON)) > 0 {
		spec.runtimeJSON = bytes.Clone(bytes.TrimSpace(composed.RuntimeJSON))
	}
	spec.parentTreeID = composed.BaseTreeID
	spec.initialUsage = composed.BaseUsage
	return nil
}

func validateComposedSource(src *ComposedSource, quota Quota, requireRef bool) error {
	if src == nil {
		return fmt.Errorf("%w: composed source is required for rootfs volumes", ErrInvalidInput)
	}
	if requireRef && src.ImageRef == "" && len(src.LayerRefs) == 0 {
		return fmt.Errorf("%w: image ref or layer refs required for rootfs volumes", ErrInvalidInput)
	}
	for i, ref := range src.LayerRefs {
		if err := validateNonEmptyText(fmt.Sprintf("layer ref[%d]", i), ref); err != nil {
			return err
		}
	}
	if trimmed := bytes.TrimSpace(src.RuntimeJSON); len(trimmed) > 0 {
		if !json.Valid(trimmed) {
			return fmt.Errorf("%w: runtime json is not valid JSON", ErrInvalidInput)
		}
	}
	if err := fstree.ValidateTreeID(src.BaseTreeID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if src.BaseUsage.Bytes < 0 || src.BaseUsage.Files < 0 {
		return fmt.Errorf("%w: base usage must not be negative", ErrInvalidInput)
	}
	if quota.MaxBytes > 0 && src.BaseUsage.Bytes > quota.MaxBytes {
		return ErrQuotaExceeded
	}
	if quota.MaxFiles > 0 && src.BaseUsage.Files > quota.MaxFiles {
		return ErrQuotaExceeded
	}
	return nil
}

func (s *Store) createInitialTree(ctx context.Context, parentTreeID fstree.TreeID) (fstree.TreeMeta, error) {
	if parentTreeID != "" {
		return s.trees.Clone(ctx, parentTreeID)
	}
	return s.trees.Create(ctx)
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
			Kind:          string(spec.kind),
			ImageRef:      spec.imageRef,
			LayerRefs:     spec.layerRefs,
			RuntimeJson:   spec.runtimeJSON,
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
		LayerRefs:     slices.Clone(row.LayerRefs),
		RuntimeJSON:   bytes.Clone(row.RuntimeJson),
		DefaultBranch: row.DefaultBranch,
		Quota: Quota{
			MaxBytes: row.MaxBytes,
			MaxFiles: row.MaxFiles,
		},
		CreatedAt: unixNanoTime(row.CreatedAtNs),
		UpdatedAt: unixNanoTime(row.UpdatedAtNs),
	}
}
