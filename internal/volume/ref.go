package volume

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const DefaultBranchName = "main"

type ResetBranchOptions struct {
	Prune bool
}

func ValidateRefName(name string) error {
	if len(name) == 0 {
		return fmt.Errorf("%w: ref name must not be empty", ErrInvalidInput)
	}
	if len(name) > maxRefNameLength {
		return fmt.Errorf("%w: ref name length %d exceeds max %d", ErrInvalidInput, len(name), maxRefNameLength)
	}
	if !utf8.ValidString(name) {
		return fmt.Errorf("%w: ref name is not valid UTF-8", ErrInvalidInput)
	}
	if name == "HEAD" {
		return fmt.Errorf("%w: ref name must not be %q", ErrInvalidInput, name)
	}
	if strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") {
		return fmt.Errorf("%w: ref name must not start or end with '/'", ErrInvalidInput)
	}
	if strings.Contains(name, "//") {
		return fmt.Errorf("%w: ref name must not contain '//'", ErrInvalidInput)
	}
	if strings.Contains(name, "..") {
		return fmt.Errorf("%w: ref name must not contain '..'", ErrInvalidInput)
	}
	if strings.ContainsFunc(name, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
		return fmt.Errorf("%w: ref name must not contain control or whitespace characters", ErrInvalidInput)
	}
	for seg := range strings.SplitSeq(name, "/") {
		if seg == "." {
			return fmt.Errorf("%w: ref name must not contain '.' path segment", ErrInvalidInput)
		}
	}
	return nil
}

func validateRefInput(ref string) error {
	return validateNonEmptyText("ref", ref)
}

func (s *Store) ResolveRef(ctx context.Context, volID VolumeID, ref string) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := validateRefInput(ref); err != nil {
		return Commit{}, err
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	var row sqlcgen.VolumeCommit
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = resolveRefTx(ctx, q, volID, ref)
		return err
	})
	if err != nil {
		return Commit{}, err
	}
	return commitFromRow(row), nil
}

func (s *Store) CreateBranch(ctx context.Context, volID VolumeID, name, fromRef string) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if err := validateRefInput(fromRef); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}

	var row sqlcgen.VolumeBranch
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		if srcBranch, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     fromRef,
		}); err == nil {
			if srcBranch.UpperTreeID != "" {
				return fmt.Errorf("%w: branch %q has uncommitted upper changes", ErrUpperDirty, fromRef)
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		target, err := resolveRefTx(ctx, q, volID, fromRef)
		if err != nil {
			return err
		}
		now := s.nowUnixNano()
		row, err = q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
			VolumeID:    string(volID),
			Name:        name,
			CommitID:    target.ID,
			CreatedAtNs: now,
			UpdatedAtNs: now,
		})
		if isUniqueViolation(err) {
			return ErrAlreadyExists
		}
		return err
	})
	if err != nil {
		return Branch{}, err
	}
	return branchFromRow(row), nil
}

func (s *Store) GetBranch(ctx context.Context, volID VolumeID, name string) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}
	row, err := s.queries.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     name,
	})
	if err != nil {
		return Branch{}, mapNotFoundErr(err)
	}
	return branchFromRow(row), nil
}

func (s *Store) ListBranches(ctx context.Context, volID VolumeID) ([]Branch, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var rows []sqlcgen.VolumeBranch
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolume(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		var err error
		rows, err = q.ListBranches(ctx, string(volID))
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]Branch, len(rows))
	for i, row := range rows {
		out[i] = branchFromRow(row)
	}
	return out, nil
}

func (s *Store) ResetBranch(ctx context.Context, volID VolumeID, name, targetRef string, opts ResetBranchOptions) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(name); err != nil {
		return Branch{}, err
	}
	if err := validateRefInput(targetRef); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}

	var (
		row       sqlcgen.VolumeBranch
		reclaimed []string
	)
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		now := s.nowUnixNano()
		prevBranch, expiredReclaim, err := lockUnmountedBranchTx(ctx, q, volID, name, now)
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, expiredReclaim...)
		target, err := resolveRefTx(ctx, q, volID, targetRef)
		if err != nil {
			return err
		}
		row, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(volID),
			Name:        name,
			CommitID:    target.ID,
			UpdatedAtNs: now,
		})
		if err != nil {
			return err
		}
		if prevBranch.UpperTreeID != "" {
			upperReclaim, err := collectUnreferencedTreesTx(ctx, q, []string{prevBranch.UpperTreeID}, now)
			if err != nil {
				return err
			}
			reclaimed = append(reclaimed, upperReclaim...)
		}
		if !opts.Prune {
			return nil
		}
		pruned, err := q.DeleteUnreachableCommits(ctx, string(volID))
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, pruned...)
		return nil
	})
	if err != nil {
		return Branch{}, err
	}
	s.reclaimTreesBestEffort(ctx, reclaimed)
	return branchFromRow(row), nil
}

func (s *Store) DeleteBranch(ctx context.Context, volID VolumeID, name string) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateRefName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var reclaimed []string
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		vol, err := q.GetVolumeForUpdate(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if name == vol.DefaultBranch {
			return ErrProtectedBranch
		}
		now := s.nowUnixNano()
		prevBranch, expiredReclaim, err := lockUnmountedBranchTx(ctx, q, volID, name, now)
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, expiredReclaim...)
		n, err := q.DeleteBranch(ctx, sqlcgen.DeleteBranchParams{
			VolumeID: string(volID),
			Name:     name,
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		if prevBranch.UpperTreeID != "" {
			upperReclaim, err := collectUnreferencedTreesTx(ctx, q, []string{prevBranch.UpperTreeID}, now)
			if err != nil {
				return err
			}
			reclaimed = append(reclaimed, upperReclaim...)
		}
		pruned, err := q.DeleteUnreachableCommits(ctx, string(volID))
		if err != nil {
			return err
		}
		reclaimed = append(reclaimed, pruned...)
		return nil
	})
	if err != nil {
		return err
	}
	s.reclaimTreesBestEffort(ctx, reclaimed)
	return nil
}

func lockUnmountedBranchTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, name string, now int64) (sqlcgen.VolumeBranch, []string, error) {
	branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
		VolumeID: string(volID),
		Name:     name,
	})
	if err != nil {
		return sqlcgen.VolumeBranch{}, nil, mapNotFoundErr(err)
	}
	expiredReclaim, err := expireMountsAndCollectUnreferencedTx(ctx, q, now)
	if err != nil {
		return sqlcgen.VolumeBranch{}, nil, err
	}
	activeMounts, err := q.CountActiveBranchMounts(ctx, sqlcgen.CountActiveBranchMountsParams{
		VolumeID: string(volID),
		Branch:   pgText(name),
		NowNs:    now,
	})
	if err != nil {
		return sqlcgen.VolumeBranch{}, nil, err
	}
	if activeMounts > 0 {
		return sqlcgen.VolumeBranch{}, nil, ErrMountActive
	}
	return branchRow, expiredReclaim, nil
}

func resolveRefTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (sqlcgen.VolumeCommit, error) {
	if err := validateRefInput(ref); err != nil {
		return sqlcgen.VolumeCommit{}, err
	}
	commitID := ref
	b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	})
	switch {
	case err == nil:
		commitID = b.CommitID
	case !errors.Is(err, pgx.ErrNoRows):
		return sqlcgen.VolumeCommit{}, err
	}
	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       commitID,
	})
	if err != nil {
		return sqlcgen.VolumeCommit{}, mapNotFoundErr(err)
	}
	return c, nil
}

func resolveReadableTreeTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (fstree.TreeID, error) {
	if err := validateRefInput(ref); err != nil {
		return "", err
	}
	b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	})
	switch {
	case err == nil:
		if b.UpperTreeID != "" {
			return fstree.TreeID(b.UpperTreeID), nil
		}
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       b.CommitID,
		})
		if err != nil {
			return "", mapNotFoundErr(err)
		}
		return fstree.TreeID(c.TreeID), nil
	case !errors.Is(err, pgx.ErrNoRows):
		return "", err
	}
	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       ref,
	})
	if err != nil {
		return "", mapNotFoundErr(err)
	}
	return fstree.TreeID(c.TreeID), nil
}

func (s *Store) resolveReadableTree(ctx context.Context, volID VolumeID, ref string) (fstree.TreeID, error) {
	var treeID fstree.TreeID
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		treeID, err = resolveReadableTreeTx(ctx, q, volID, ref)
		return err
	})
	return treeID, err
}

func branchFromRow(row sqlcgen.VolumeBranch) Branch {
	return Branch{
		VolumeID:            VolumeID(row.VolumeID),
		Name:                row.Name,
		CommitID:            CommitID(row.CommitID),
		UpperTreeID:        fstree.TreeID(row.UpperTreeID),
		UpperBytes:          row.UpperBytes,
		UpperFiles:          row.UpperFiles,
		HasUncommittedUpper: row.UpperTreeID != "",
		CreatedAt:           unixNanoTime(row.CreatedAtNs),
		UpdatedAt:           unixNanoTime(row.UpdatedAtNs),
	}
}
