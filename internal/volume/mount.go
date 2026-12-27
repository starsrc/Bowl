package volume

import (
	"context"
	"fmt"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const DefaultMountTTL = 60 * time.Second

type AcquireMountOptions struct {
	VolumeID VolumeID
	Branch   string
	Mode     MountMode
	HolderID string
	TTL      time.Duration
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
		heads := make(map[string]sqlcgen.VolumeCommit)
		out = make([]Mount, len(rows))
		for i, row := range rows {
			head, ok := heads[row.Branch]
			if !ok {
				head, err = loadBranchCommitTx(ctx, q, row.VolumeID, row.Branch)
				if err != nil {
					return err
				}
				heads[row.Branch] = head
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

func (s *Store) acquireMount(ctx context.Context, opts AcquireMountOptions) (Mount, error) {
	if ctx == nil {
		return Mount{}, ErrNilContext
	}
	ttl, err := validateAcquireMountOptions(opts)
	if err != nil {
		return Mount{}, err
	}
	if err := ctx.Err(); err != nil {
		return Mount{}, err
	}
	mountID, err := generateMountID()
	if err != nil {
		return Mount{}, err
	}

	var (
		mountRow  sqlcgen.VolumeMount
		commitRow sqlcgen.VolumeCommit
	)
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		now := s.nowUnixNano()
		if _, err := q.GetVolumeForUpdate(ctx, string(opts.VolumeID)); err != nil {
			return mapNotFoundErr(err)
		}
		branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(opts.VolumeID),
			Name:     opts.Branch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := q.DeleteExpiredMounts(ctx, now); err != nil {
			return err
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(opts.VolumeID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		mountRow, err = q.InsertMount(ctx, sqlcgen.InsertMountParams{
			ID:            string(mountID),
			VolumeID:      string(opts.VolumeID),
			Branch:        opts.Branch,
			Mode:          string(opts.Mode),
			HolderID:      opts.HolderID,
			CreatedAtNs:   now,
			HeartbeatAtNs: now,
			ExpiresAtNs:   now + ttl.Nanoseconds(),
		})
		if isUniqueViolation(err) {
			return ErrMountActive
		}
		return err
	})
	if err != nil {
		return Mount{}, err
	}
	return mountFromRow(mountRow, commitRow), nil
}

func validateAcquireMountOptions(opts AcquireMountOptions) (time.Duration, error) {
	if err := ValidateVolumeID(opts.VolumeID); err != nil {
		return 0, err
	}
	if err := ValidateRefName(opts.Branch); err != nil {
		return 0, err
	}
	if opts.Mode != MountModeRO && opts.Mode != MountModeRW {
		return 0, fmt.Errorf("%w: invalid mount mode %q", ErrInvalidInput, opts.Mode)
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
		commitRow, err = loadBranchCommitTx(ctx, q, mountRow.VolumeID, mountRow.Branch)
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
	_, err := s.queries.DeleteMount(ctx, string(id))
	return err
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
		ID:          MountID(row.ID),
		VolumeID:    VolumeID(row.VolumeID),
		Branch:      row.Branch,
		CommitID:    CommitID(head.ID),
		LayerID:     layer.LayerID(head.LayerID),
		Mode:        MountMode(row.Mode),
		HolderID:    row.HolderID,
		CreatedAt:   unixNanoTime(row.CreatedAtNs),
		HeartbeatAt: unixNanoTime(row.HeartbeatAtNs),
		ExpiresAt:   unixNanoTime(row.ExpiresAtNs),
	}
}
