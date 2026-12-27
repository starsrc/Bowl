package volume

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const DefaultMountTTL = 60 * time.Second

type AcquireMountOptions struct {
	VolumeID VolumeID
	Branch   string
	CommitID CommitID
	Mode     MountMode
	HolderID string
	TTL      time.Duration
}

type acquiredMountInfo struct {
	mount        Mount
	vol          Volume
	upperLayerID layer.LayerID
}

func pgText(s string) pgtype.Text {
	if s == "" {
		return pgtype.Text{}
	}
	return pgtype.Text{String: s, Valid: true}
}

func (s *Store) ListMounts(ctx context.Context, volID VolumeID) ([]Mount, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var out []Mount
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		rows, err := q.ListActiveVolumeMounts(ctx, sqlcgen.ListActiveVolumeMountsParams{
			VolumeID: string(volID),
			NowNs:    s.nowUnixNano(),
		})
		if err != nil {
			return err
		}
		branchHeads := make(map[string]sqlcgen.VolumeCommit)
		commitCache := make(map[string]sqlcgen.VolumeCommit)
		out = make([]Mount, len(rows))
		for i, row := range rows {
			head, err := resolveMountCommitTx(ctx, q, row, branchHeads, commitCache)
			if err != nil {
				return err
			}
			out[i] = mountFromRow(row, head)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetActiveBranchRWMount(ctx context.Context, volID VolumeID, branch string) (Mount, bool, error) {
	if ctx == nil {
		return Mount{}, false, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Mount{}, false, err
	}
	if branch != "" {
		if err := ValidateRefName(branch); err != nil {
			return Mount{}, false, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Mount{}, false, err
	}

	var (
		mount Mount
		found bool
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		volRow, err := q.GetVolume(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		branchName := branch
		if branchName == "" {
			branchName = volRow.DefaultBranch
		}
		row, err := q.GetActiveBranchRWMount(ctx, sqlcgen.GetActiveBranchRWMountParams{
			VolumeID: string(volID),
			Branch:   pgText(branchName),
			NowNs:    s.nowUnixNano(),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		head, err := loadBranchCommitTx(ctx, q, row.VolumeID, branchName)
		if err != nil {
			return err
		}
		mount = mountFromRow(row, head)
		found = true
		return nil
	})
	if err != nil {
		return Mount{}, false, err
	}
	return mount, found, nil
}

func (s *Store) acquireMount(ctx context.Context, opts AcquireMountOptions) (Mount, error) {
	info, err := s.acquireMountInfo(ctx, opts)
	if err != nil {
		return Mount{}, err
	}
	return info.mount, nil
}

func (s *Store) acquireMountInfo(ctx context.Context, opts AcquireMountOptions) (acquiredMountInfo, error) {
	if ctx == nil {
		return acquiredMountInfo{}, ErrNilContext
	}
	ttl, err := validateAcquireMountOptions(opts)
	if err != nil {
		return acquiredMountInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return acquiredMountInfo{}, err
	}
	mountID, err := generateMountID()
	if err != nil {
		return acquiredMountInfo{}, err
	}

	var (
		volRow         sqlcgen.VolumeVolume
		mountRow       sqlcgen.VolumeMount
		commitRow      sqlcgen.VolumeCommit
		upperLayerID   layer.LayerID
		expiredReclaim []string
	)
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		now := s.nowUnixNano()
		var err error
		volRow, err = q.GetVolumeForUpdate(ctx, string(opts.VolumeID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		expiredReclaim, err = expireMountsAndCollectUnreferencedTx(ctx, q, now)
		if err != nil {
			return err
		}

		var (
			branchArg     pgtype.Text
			commitArg     pgtype.Text
			pinnedLayerID string
		)
		if opts.CommitID != "" {
			commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
				VolumeID: string(opts.VolumeID),
				ID:       string(opts.CommitID),
			})
			if err != nil {
				return mapNotFoundErr(err)
			}
			commitArg = pgText(commitRow.ID)
			pinnedLayerID = commitRow.LayerID
		} else {
			branchName := opts.Branch
			if branchName == "" {
				branchName = volRow.DefaultBranch
			}
			branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
				VolumeID: string(opts.VolumeID),
				Name:     branchName,
			})
			if err != nil {
				return mapNotFoundErr(err)
			}
			commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
				VolumeID: string(opts.VolumeID),
				ID:       branchRow.CommitID,
			})
			if err != nil {
				return mapNotFoundErr(err)
			}
			branchArg = pgText(branchName)
			pinnedLayerID = commitRow.LayerID
			if branchRow.UpperLayerID != "" {
				upperLayerID = layer.LayerID(branchRow.UpperLayerID)
				pinnedLayerID = branchRow.UpperLayerID
			}
		}

		mountRow, err = q.InsertMount(ctx, sqlcgen.InsertMountParams{
			ID:             string(mountID),
			VolumeID:       string(opts.VolumeID),
			Branch:         branchArg,
			Mode:           string(opts.Mode),
			HolderID:       opts.HolderID,
			CreatedAtNs:    now,
			HeartbeatAtNs:  now,
			ExpiresAtNs:    now + ttl.Nanoseconds(),
			CommitID:       commitArg,
			PinnedLayerID:  pinnedLayerID,
			StagingLayerID: "",
		})
		if isUniqueViolation(err) {
			return ErrMountActive
		}
		return err
	})
	if err != nil {
		return acquiredMountInfo{}, err
	}
	s.reclaimLayersBestEffort(ctx, expiredReclaim)
	return acquiredMountInfo{
		mount:        mountFromRow(mountRow, commitRow),
		vol:          volumeFromRow(volRow),
		upperLayerID: upperLayerID,
	}, nil
}

func validateAcquireMountOptions(opts AcquireMountOptions) (time.Duration, error) {
	if err := ValidateVolumeID(opts.VolumeID); err != nil {
		return 0, err
	}
	if opts.Mode != MountModeRO && opts.Mode != MountModeRW {
		return 0, fmt.Errorf("%w: invalid mount mode %q", ErrInvalidInput, opts.Mode)
	}
	if opts.CommitID != "" {
		if opts.Branch != "" {
			return 0, fmt.Errorf("%w: cannot specify both branch and commit_id", ErrInvalidInput)
		}
		if err := validateCommitID(opts.CommitID); err != nil {
			return 0, err
		}
		if opts.Mode != MountModeRO {
			return 0, fmt.Errorf("%w: explicit commit mount must be read-only", ErrReadOnly)
		}
	} else if opts.Branch != "" {
		if err := ValidateRefName(opts.Branch); err != nil {
			return 0, err
		}
	}
	if err := validateNonEmptyText("holder id", opts.HolderID); err != nil {
		return 0, err
	}
	if opts.TTL < 0 {
		return 0, fmt.Errorf("%w: TTL must not be negative", ErrInvalidInput)
	}
	if opts.TTL == 0 {
		return DefaultMountTTL, nil
	}
	return opts.TTL, nil
}

func (s *Store) heartbeatMount(ctx context.Context, id MountID, ttl time.Duration) (Mount, error) {
	if ctx == nil {
		return Mount{}, ErrNilContext
	}
	if err := validateMountID(id); err != nil {
		return Mount{}, err
	}
	if ttl <= 0 {
		return Mount{}, fmt.Errorf("%w: TTL must be positive", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Mount{}, err
	}

	var (
		mountRow  sqlcgen.VolumeMount
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		now := s.nowUnixNano()
		var err error
		mountRow, err = q.HeartbeatMount(ctx, sqlcgen.HeartbeatMountParams{
			ID:          string(id),
			NowNs:       now,
			ExpiresAtNs: now + ttl.Nanoseconds(),
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		commitRow, err = resolveMountCommitTx(ctx, q, mountRow, nil, nil)
		return err
	})
	if err != nil {
		return Mount{}, err
	}
	return mountFromRow(mountRow, commitRow), nil
}

func (s *Store) releaseMount(ctx context.Context, id MountID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := validateMountID(id); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var reclaim []string
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		m, err := q.GetMount(ctx, string(id))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := q.GetVolumeForUpdate(ctx, m.VolumeID); err != nil {
			return mapNotFoundErr(err)
		}
		delRow, err := q.DeleteMount(ctx, string(id))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		reclaim, err = collectUnreferencedLayersTx(ctx, q, []string{delRow.StagingLayerID, delRow.PinnedLayerID}, s.nowUnixNano())
		return err
	})
	if err != nil {
		return err
	}
	s.reclaimLayersBestEffort(ctx, reclaim)
	return nil
}

func expireMountsAndCollectUnreferencedTx(ctx context.Context, q *sqlcgen.Queries, now int64) ([]string, error) {
	rows, err := q.DeleteExpiredMounts(ctx, now)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	candidates := make([]string, 0, len(rows)*2)
	for _, r := range rows {
		if r.StagingLayerID != "" {
			candidates = append(candidates, r.StagingLayerID)
		}
		if r.PinnedLayerID != "" {
			candidates = append(candidates, r.PinnedLayerID)
		}
	}
	return collectUnreferencedLayersTx(ctx, q, candidates, now)
}

func collectUnreferencedLayersTx(ctx context.Context, q *sqlcgen.Queries, candidates []string, now int64) ([]string, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	dedup := make([]string, 0, len(candidates))
	for _, id := range candidates {
		if id != "" {
			dedup = append(dedup, id)
		}
	}
	if len(dedup) == 0 {
		return nil, nil
	}
	slices.Sort(dedup)
	dedup = slices.Compact(dedup)

	var unreferenced []string
	for _, id := range dedup {
		ref, err := q.IsLayerReferenced(ctx, sqlcgen.IsLayerReferencedParams{
			LayerID: id,
			NowNs:   now,
		})
		if err != nil {
			return nil, err
		}
		if !ref {
			unreferenced = append(unreferenced, id)
		}
	}
	return unreferenced, nil
}

func ensureNoActiveBranchRWMountTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, branch string, now int64) error {
	_, err := q.GetActiveBranchRWMount(ctx, sqlcgen.GetActiveBranchRWMountParams{
		VolumeID: string(volID),
		Branch:   pgText(branch),
		NowNs:    now,
	})
	if err == nil {
		return ErrMountActive
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	return err
}

func resolveMountCommitTx(
	ctx context.Context,
	q *sqlcgen.Queries,
	row sqlcgen.VolumeMount,
	branchHeads map[string]sqlcgen.VolumeCommit,
	commitCache map[string]sqlcgen.VolumeCommit,
) (sqlcgen.VolumeCommit, error) {
	if row.CommitID.Valid {
		cid := row.CommitID.String
		if commitCache != nil {
			if c, ok := commitCache[cid]; ok {
				return c, nil
			}
		}
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: row.VolumeID,
			ID:       cid,
		})
		if err != nil {
			return sqlcgen.VolumeCommit{}, mapNotFoundErr(err)
		}
		if commitCache != nil {
			commitCache[cid] = c
		}
		return c, nil
	}
	branchName := row.Branch.String
	if branchHeads != nil {
		if head, ok := branchHeads[branchName]; ok {
			return head, nil
		}
	}
	head, err := loadBranchCommitTx(ctx, q, row.VolumeID, branchName)
	if err != nil {
		return sqlcgen.VolumeCommit{}, err
	}
	if branchHeads != nil {
		branchHeads[branchName] = head
	}
	return head, nil
}

func loadBranchCommitTx(ctx context.Context, q *sqlcgen.Queries, volID, branch string) (sqlcgen.VolumeCommit, error) {
	branchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: volID,
		Name:     branch,
	})
	if err != nil {
		return sqlcgen.VolumeCommit{}, mapNotFoundErr(err)
	}
	commitRow, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: volID,
		ID:       branchRow.CommitID,
	})
	if err != nil {
		return sqlcgen.VolumeCommit{}, mapNotFoundErr(err)
	}
	return commitRow, nil
}

func mountFromRow(row sqlcgen.VolumeMount, head sqlcgen.VolumeCommit) Mount {
	return Mount{
		ID:            MountID(row.ID),
		VolumeID:      VolumeID(row.VolumeID),
		Branch:        row.Branch.String,
		CommitID:      CommitID(head.ID),
		LayerID:       layer.LayerID(head.LayerID),
		PinnedLayerID: layer.LayerID(row.PinnedLayerID),
		Mode:          MountMode(row.Mode),
		HolderID:      row.HolderID,
		CreatedAt:     unixNanoTime(row.CreatedAtNs),
		HeartbeatAt:   unixNanoTime(row.HeartbeatAtNs),
		ExpiresAt:     unixNanoTime(row.ExpiresAtNs),
	}
}
