package volume

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type Mount struct {
	ID          MountID
	VolumeID    VolumeID
	Branch      string
	CommitID    CommitID
	Mode        MountMode
	Mountpoint  string
	CreatedAt   time.Time
	HeartbeatAt time.Time
	ExpiresAt   time.Time
}

type AcquireMountOptions struct {
	VolumeID   VolumeID
	Branch     string
	CommitID   CommitID
	Mode       MountMode
	Mountpoint string
	TTL        time.Duration
}

func (s *Store) AcquireMount(ctx context.Context, opts AcquireMountOptions) (Mount, error) {
	if err := ValidateVolumeID(opts.VolumeID); err != nil {
		return Mount{}, err
	}
	hasBranch := opts.Branch != ""
	hasCommit := opts.CommitID != ""
	if hasBranch == hasCommit {
		return Mount{}, fmt.Errorf("%w: exactly one of branch or commit_id must be specified", ErrInvalidInput)
	}
	if hasBranch {
		if err := ValidateRefName(opts.Branch); err != nil {
			return Mount{}, err
		}
	}
	mode := opts.Mode
	if mode == "" {
		if hasBranch {
			mode = MountModeRW
		} else {
			mode = MountModeRO
		}
	}
	if mode != MountModeRO && mode != MountModeRW {
		return Mount{}, fmt.Errorf("%w: invalid mount mode %q", ErrInvalidInput, mode)
	}
	if hasCommit && mode != MountModeRO {
		return Mount{}, fmt.Errorf("%w: commit mount must be read-only", ErrInvalidInput)
	}
	ttl := opts.TTL
	if ttl < 0 {
		return Mount{}, fmt.Errorf("%w: TTL must not be negative", ErrInvalidInput)
	}
	if ttl == 0 {
		ttl = DefaultMountTTL
	}

	mountID, err := newUUIDv7()
	if err != nil {
		return Mount{}, err
	}
	now := time.Now().UTC().UnixNano()
	var row sqlcgen.VolumeMount
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if err := q.DeleteExpiredMounts(ctx, now); err != nil {
			return err
		}
		if _, err := q.GetVolumeForShare(ctx, string(opts.VolumeID)); err != nil {
			return mapNotFoundErr(err)
		}
		var (
			branchArg pgtype.Text
			commitArg pgtype.Text
		)
		if hasBranch {
			if _, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
				VolumeID: string(opts.VolumeID),
				Name:     opts.Branch,
			}); err != nil {
				return mapNotFoundErr(err)
			}
			branchArg = pgtype.Text{String: opts.Branch, Valid: true}
		} else {
			if _, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
				VolumeID: string(opts.VolumeID),
				ID:       string(opts.CommitID),
			}); err != nil {
				return mapNotFoundErr(err)
			}
			commitArg = pgtype.Text{String: string(opts.CommitID), Valid: true}
		}
		var err error
		row, err = q.InsertMount(ctx, sqlcgen.InsertMountParams{
			ID:          mountID,
			VolumeID:    string(opts.VolumeID),
			Branch:      branchArg,
			CommitID:    commitArg,
			Mode:        string(mode),
			Mountpoint:  opts.Mountpoint,
			CreatedAtNs: now,
			HeartbeatNs: now,
			ExpiresAtNs: now + ttl.Nanoseconds(),
		})
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
			return ErrMountActive
		}
		return err
	}); err != nil {
		return Mount{}, err
	}
	return mountFromRow(row), nil
}

func (s *Store) HeartbeatMount(ctx context.Context, volID VolumeID, mountID MountID, ttl time.Duration) (Mount, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Mount{}, err
	}
	if mountID == "" {
		return Mount{}, fmt.Errorf("%w: mount id must not be empty", ErrInvalidInput)
	}
	if ttl < 0 {
		return Mount{}, fmt.Errorf("%w: TTL must not be negative", ErrInvalidInput)
	}
	if ttl == 0 {
		ttl = DefaultMountTTL
	}
	now := time.Now().UTC().UnixNano()
	var row sqlcgen.VolumeMount
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).HeartbeatMount(ctx, sqlcgen.HeartbeatMountParams{
			ID:          string(mountID),
			VolumeID:    string(volID),
			HeartbeatNs: now,
			ExpiresAtNs: now + ttl.Nanoseconds(),
		})
		return mapNotFoundErr(err)
	}); err != nil {
		return Mount{}, err
	}
	return mountFromRow(row), nil
}

func (s *Store) ReleaseMount(ctx context.Context, volID VolumeID, mountID MountID) error {
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if mountID == "" {
		return fmt.Errorf("%w: mount id must not be empty", ErrInvalidInput)
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		return sqlcgen.New(tx).DeleteMount(ctx, sqlcgen.DeleteMountParams{
			ID:       string(mountID),
			VolumeID: string(volID),
		})
	})
}

func (s *Store) ListMounts(ctx context.Context, volID VolumeID) ([]Mount, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	now := time.Now().UTC().UnixNano()
	var rows []sqlcgen.VolumeMount
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		var err error
		rows, err = q.ListActiveVolumeMounts(ctx, sqlcgen.ListActiveVolumeMountsParams{
			VolumeID:    string(volID),
			ExpiresAtNs: now,
		})
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]Mount, len(rows))
	for i, row := range rows {
		out[i] = mountFromRow(row)
	}
	return out, nil
}

func assertWriter(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, branch string, mountID MountID, now int64) error {
	if err := q.DeleteExpiredMounts(ctx, now); err != nil {
		return err
	}
	active, err := q.GetActiveBranchRWMount(ctx, sqlcgen.GetActiveBranchRWMountParams{
		VolumeID:    string(volID),
		Branch:      pgtype.Text{String: branch, Valid: true},
		ExpiresAtNs: now,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		if mountID != "" {
			return ErrMountActive
		}
		return nil
	}
	if err != nil {
		return err
	}
	if string(mountID) != active.ID {
		return ErrMountActive
	}
	return nil
}

func mountFromRow(row sqlcgen.VolumeMount) Mount {
	return Mount{
		ID:          MountID(row.ID),
		VolumeID:    VolumeID(row.VolumeID),
		Branch:      row.Branch.String,
		CommitID:    CommitID(row.CommitID.String),
		Mode:        MountMode(row.Mode),
		Mountpoint:  row.Mountpoint,
		CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
		HeartbeatAt: time.Unix(0, row.HeartbeatNs).UTC(),
		ExpiresAt:   time.Unix(0, row.ExpiresAtNs).UTC(),
	}
}
