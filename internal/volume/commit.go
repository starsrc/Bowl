package volume

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type Commit struct {
	ID        CommitID
	VolumeID  VolumeID
	ParentIDs []CommitID
	Message   string
	Author    string
	Usage     Usage
	CreatedAt time.Time
}

type CommitOptions struct {
	Message        string
	Author         string
	ExpectedParent CommitID
}

type LogOptions struct {
	Limit int
}

func (s *Store) GetCommit(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if commitID == "" {
		return Commit{}, fmt.Errorf("%w: commit id must not be empty", ErrInvalidInput)
	}
	var row sqlcgen.GetCommitRow
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       string(commitID),
		})
		return mapNotFoundErr(err)
	}); err != nil {
		return Commit{}, err
	}
	return commitFromGetRow(row), nil
}

func (s *Store) Log(ctx context.Context, volID VolumeID, ref string, opts LogOptions) ([]Commit, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if ref == "" {
		return nil, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	if opts.Limit < 0 {
		return nil, fmt.Errorf("%w: limit must not be negative", ErrInvalidInput)
	}
	var (
		head sqlcgen.GetCommitRow
		all  []sqlcgen.ListVolumeCommitsRow
	)
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		head, err = resolveCommitTx(ctx, q, volID, ref)
		if err != nil {
			return err
		}
		all, err = q.ListVolumeCommits(ctx, string(volID))
		return err
	}); err != nil {
		return nil, err
	}

	byID := make(map[CommitID]Commit, len(all))
	for _, r := range all {
		c := Commit{
			ID:        CommitID(r.ID),
			VolumeID:  VolumeID(r.VolumeID),
			ParentIDs: toCommitIDs(r.ParentIDs),
			Message:   r.Message,
			Author:    r.Author,
			Usage:     Usage{Bytes: r.SubtreeBytes, Files: r.SubtreeFiles},
			CreatedAt: time.Unix(0, r.CreatedAtNs).UTC(),
		}
		byID[c.ID] = c
	}

	visited := map[CommitID]struct{}{CommitID(head.ID): {}}
	queue := []CommitID{CommitID(head.ID)}
	out := []Commit{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		c, ok := byID[id]
		if !ok {
			continue
		}
		out = append(out, c)
		for _, pid := range c.ParentIDs {
			if _, seen := visited[pid]; !seen {
				visited[pid] = struct{}{}
				queue = append(queue, pid)
			}
		}
	}

	slices.SortFunc(out, func(a, b Commit) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(string(b.ID), string(a.ID))
	})
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (s *Store) CommitBranch(ctx context.Context, volID VolumeID, branch string, opts CommitOptions) (Commit, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if branch != "" {
		if err := ValidateRefName(branch); err != nil {
			return Commit{}, err
		}
	}
	commitID, err := newUUIDv7()
	if err != nil {
		return Commit{}, err
	}
	now := time.Now().UTC().UnixNano()

	var (
		commitRow sqlcgen.VolumeCommit
		rootNode  sqlcgen.VolumeTreeNode
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		vol, err := q.GetVolumeForShare(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		branchName := branch
		if branchName == "" {
			branchName = vol.DefaultBranch
		}
		b, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     branchName,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if opts.ExpectedParent != "" && b.CommitID != string(opts.ExpectedParent) {
			return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branchName, b.CommitID, opts.ExpectedParent)
		}
		if err := q.IncTreeNodeRefs(ctx, []string{b.WorkRootHash}); err != nil {
			return err
		}
		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:          commitID,
			VolumeID:    string(volID),
			RootHash:    b.WorkRootHash,
			ParentIDs:   []string{b.CommitID},
			Message:     opts.Message,
			Author:      opts.Author,
			CreatedAtNs: now,
		})
		if err != nil {
			return err
		}
		if _, err := q.UpdateBranchCommit(ctx, sqlcgen.UpdateBranchCommitParams{
			VolumeID:    string(volID),
			Name:        branchName,
			CommitID:    commitID,
			UpdatedAtNs: now,
		}); err != nil {
			return err
		}
		rootNode, err = q.GetTreeNode(ctx, b.WorkRootHash)
		return err
	}); err != nil {
		return Commit{}, err
	}

	return Commit{
		ID:        CommitID(commitRow.ID),
		VolumeID:  VolumeID(commitRow.VolumeID),
		ParentIDs: toCommitIDs(commitRow.ParentIDs),
		Message:   commitRow.Message,
		Author:    commitRow.Author,
		Usage:     Usage{Bytes: rootNode.SubtreeBytes, Files: rootNode.SubtreeFiles},
		CreatedAt: time.Unix(0, commitRow.CreatedAtNs).UTC(),
	}, nil
}

func toCommitIDs(raw []string) []CommitID {
	out := make([]CommitID, len(raw))
	for i, s := range raw {
		out[i] = CommitID(s)
	}
	return out
}

func commitFromGetRow(row sqlcgen.GetCommitRow) Commit {
	return Commit{
		ID:        CommitID(row.ID),
		VolumeID:  VolumeID(row.VolumeID),
		ParentIDs: toCommitIDs(row.ParentIDs),
		Message:   row.Message,
		Author:    row.Author,
		Usage:     Usage{Bytes: row.SubtreeBytes, Files: row.SubtreeFiles},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
	}
}
