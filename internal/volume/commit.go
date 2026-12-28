package volume

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type LogOptions struct {
	Limit  int
	Offset int
}

type CommitOptions struct {
	ExpectedParent CommitID
	Message        string
	Author         string
}

type commitLayerParams struct {
	volumeID       VolumeID
	branch         string
	upper          *tempUpper
	expectedParent CommitID
	secondParent   CommitID
	mergedSubpath  string
	message        string
	author         string
}

func (s *Store) GetCommit(ctx context.Context, volID VolumeID, commitID CommitID) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if err := validateCommitID(commitID); err != nil {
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
		return Commit{}, mapNotFoundErr(err)
	}
	return commitFromRow(row), nil
}

func (s *Store) Log(ctx context.Context, volID VolumeID, ref string, opts LogOptions) ([]Commit, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(ref); err != nil {
		return nil, err
	}
	if opts.Limit < 0 {
		return nil, fmt.Errorf("%w: log limit must not be negative", ErrInvalidInput)
	}
	if opts.Offset < 0 {
		return nil, fmt.Errorf("%w: log offset must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		headRow sqlcgen.VolumeCommit
		allRows []sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		headRow, err = resolveRefTx(ctx, q, volID, ref)
		if err != nil {
			return err
		}
		allRows, err = q.ListVolumeCommits(ctx, string(volID))
		return err
	})
	if err != nil {
		return nil, err
	}

	graph := indexCommits(allRows)
	reachable := graph.ancestors(CommitID(headRow.ID))
	out := make([]Commit, 0, len(reachable))
	for id := range reachable {
		out = append(out, graph[id])
	}
	slices.SortFunc(out, compareCommitsDesc)

	if opts.Offset >= len(out) {
		return []Commit{}, nil
	}
	out = out[opts.Offset:]
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (s *Store) CommitBranch(ctx context.Context, volID VolumeID, branch string, opts CommitOptions) (Commit, error) {
	start := time.Now()
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Commit{}, err
	}
	if branch != "" {
		if err := ValidateRefName(branch); err != nil {
			return Commit{}, err
		}
	}
	if opts.ExpectedParent != "" {
		if err := validateCommitID(opts.ExpectedParent); err != nil {
			return Commit{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	vol, branchRow, commitRow, err := s.loadBranchState(ctx, volID, branch, true)
	if err != nil {
		return Commit{}, err
	}
	resolvedBranch := branchRow.Name
	if err := checkBranchHead(resolvedBranch, branchRow.CommitID, opts.ExpectedParent); err != nil {
		return Commit{}, err
	}

	commitID, err := generateCommitID()
	if err != nil {
		return Commit{}, err
	}

	var (
		targetLayerID layer.LayerID
		usage         Usage
		ownedLayer    bool
	)
	if branchRow.UpperLayerID != "" {
		targetLayerID = layer.LayerID(branchRow.UpperLayerID)
		usage = Usage{Bytes: branchRow.UpperBytes, Files: branchRow.UpperFiles}
	} else {
		cloned, err := s.layers.Clone(ctx, layer.LayerID(commitRow.LayerID))
		if err != nil {
			return Commit{}, mapLayerErr(err)
		}
		targetLayerID = cloned.ID
		usage = Usage{Bytes: commitRow.SnapshotBytes, Files: commitRow.SnapshotFiles}
		ownedLayer = true
		if _, err := s.layers.Seal(ctx, targetLayerID); err != nil {
			s.reclaimLayerBestEffort(ctx, targetLayerID)
			return Commit{}, mapLayerErr(err)
		}
	}

	committed := false
	defer func() {
		if ownedLayer && !committed {
			s.reclaimLayerBestEffort(ctx, targetLayerID)
		}
	}()

	_, cacheMode, err := s.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       targetLayerID,
		ParentLayerID: layer.LayerID(commitRow.LayerID),
		DiskSizeBytes: s.diskSizeBytes(vol.Quota.MaxBytes),
	})
	if err != nil {
		return Commit{}, mapLayerErr(err)
	}

	var (
		newCommitRow   sqlcgen.VolumeCommit
		expiredReclaim []string
	)
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
			return mapNotFoundErr(err)
		}
		now := s.nowUnixNano()
		var err error
		expiredReclaim, err = expireMountsAndCollectUnreferencedTx(ctx, q, now)
		if err != nil {
			return err
		}
		curBranch, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     resolvedBranch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if err := ensureNoActiveBranchRWMountTx(ctx, q, volID, resolvedBranch, now); err != nil {
			return err
		}
		if curBranch.CommitID != branchRow.CommitID || curBranch.UpperLayerID != branchRow.UpperLayerID {
			return fmt.Errorf("%w: branch %q modified concurrently", ErrConflict, resolvedBranch)
		}
		newCommitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(volID),
			LayerID:       string(targetLayerID),
			ParentIDs:     []string{curBranch.CommitID},
			Message:       opts.Message,
			Author:        opts.Author,
			SnapshotBytes: usage.Bytes,
			SnapshotFiles: usage.Files,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}
		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(volID),
			Name:        resolvedBranch,
			CommitID:    string(commitID),
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		return Commit{}, err
	}
	committed = true
	s.reclaimLayersBestEffort(ctx, expiredReclaim)
	commit := commitFromRow(newCommitRow)
	s.logger.InfoContext(ctx, "volume.commit",
		"volume_id", string(volID),
		"branch", resolvedBranch,
		"commit_id", string(commit.ID),
		"path", "branch",
		"cache_mode", string(cacheMode),
		"duration_ms", time.Since(start).Milliseconds(),
	)
	return commit, nil
}

func (s *Store) loadBranchState(ctx context.Context, volID VolumeID, branch string, requireNoRWMount bool) (Volume, sqlcgen.VolumeBranch, sqlcgen.VolumeCommit, error) {
	var (
		volRow    sqlcgen.VolumeVolume
		branchRow sqlcgen.VolumeBranch
		commitRow sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		branchName := branch
		if branchName == "" {
			branchName = volRow.DefaultBranch
		}
		branchRow, err = q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     branchName,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if requireNoRWMount {
			if err := ensureNoActiveBranchRWMountTx(ctx, q, volID, branchName, s.nowUnixNano()); err != nil {
				return err
			}
		}
		commitRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       branchRow.CommitID,
		})
		return mapNotFoundErr(err)
	})
	if err != nil {
		return Volume{}, sqlcgen.VolumeBranch{}, sqlcgen.VolumeCommit{}, err
	}
	return volumeFromRow(volRow), branchRow, commitRow, nil
}

func effectiveBranchLayerAndUsage(b sqlcgen.VolumeBranch, c sqlcgen.VolumeCommit) (layer.LayerID, Usage) {
	if b.UpperLayerID != "" {
		return layer.LayerID(b.UpperLayerID), Usage{Bytes: b.UpperBytes, Files: b.UpperFiles}
	}
	return layer.LayerID(c.LayerID), Usage{Bytes: c.SnapshotBytes, Files: c.SnapshotFiles}
}

func (s *Store) loadBranchHead(ctx context.Context, volID VolumeID, branch string) (Volume, Commit, error) {
	return s.loadBranchHeadExpecting(ctx, volID, branch, "")
}

func (s *Store) loadBranchHeadExpecting(ctx context.Context, volID VolumeID, branch string, expected CommitID) (Volume, Commit, error) {
	vol, branchRow, commitRow, err := s.loadBranchState(ctx, volID, branch, false)
	if err != nil {
		return Volume{}, Commit{}, err
	}
	if err := checkBranchHead(branchRow.Name, branchRow.CommitID, expected); err != nil {
		return Volume{}, Commit{}, err
	}
	return vol, commitFromRow(commitRow), nil
}

func checkBranchHead(branch, head string, expected CommitID) error {
	if expected != "" && head != string(expected) {
		return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, branch, head, expected)
	}
	return nil
}

func (s *Store) openTempUpper(ctx context.Context, vol Volume, baseLayerID layer.LayerID, baseUsage Usage) (*tempUpper, error) {
	cloned, err := s.layers.Clone(ctx, baseLayerID)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return newTempUpper(s.layers, vol.ID, cloned.ID, vol.Quota, baseUsage), nil
}

func (s *Store) openTempUpperFromCommit(ctx context.Context, vol Volume, base Commit) (*tempUpper, error) {
	return s.openTempUpper(ctx, vol, base.LayerID, base.Usage)
}

func (s *Store) closeTempUpper(ctx context.Context, u *tempUpper) {
	cleanupCtx, cancel := detachedCleanupContext(ctx, reclaimCleanupTimeout)
	defer cancel()
	if err := u.close(cleanupCtx); err != nil {
		s.reclaimLayerBestEffort(ctx, u.layerID)
	}
}

func (s *Store) commitTempLayer(ctx context.Context, p commitLayerParams) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := validateCommitLayerParams(p); err != nil {
		return Commit{}, err
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}

	var commit Commit
	consumed, err := p.upper.commitLocked(func(layerID layer.LayerID, usage Usage) (bool, error) {
		vol, parent, err := s.loadBranchHeadExpecting(ctx, p.volumeID, p.branch, p.expectedParent)
		if err != nil {
			return false, err
		}
		commitID, err := generateCommitID()
		if err != nil {
			return false, err
		}
		if _, err := s.layers.Seal(ctx, layerID); err != nil {
			return true, mapLayerErr(err)
		}
		if _, _, err := s.buildLayerCache(ctx, layerCacheBuildRequest{
			LayerID:       layerID,
			ParentLayerID: parent.LayerID,
			DiskSizeBytes: s.diskSizeBytes(vol.Quota.MaxBytes),
		}); err != nil {
			return true, mapLayerErr(err)
		}
		commit, err = s.insertCommit(ctx, p, commitID, layerID, usage)
		return true, err
	})
	if err != nil {
		if consumed {
			s.reclaimLayerBestEffort(ctx, p.upper.layerID)
		}
		return Commit{}, err
	}
	return commit, nil
}

func validateCommitLayerParams(p commitLayerParams) error {
	if err := ValidateVolumeID(p.volumeID); err != nil {
		return err
	}
	if err := ValidateRefName(p.branch); err != nil {
		return err
	}
	if p.upper == nil {
		return fmt.Errorf("%w: upper must not be nil", ErrInvalidInput)
	}
	if p.upper.volID != p.volumeID {
		return fmt.Errorf("%w: upper belongs to volume %q, not %q", ErrInvalidInput, p.upper.volID, p.volumeID)
	}
	for _, id := range []CommitID{p.expectedParent, p.secondParent} {
		if id == "" {
			continue
		}
		if err := validateCommitID(id); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) insertCommit(ctx context.Context, p commitLayerParams, commitID CommitID, layerID layer.LayerID, usage Usage) (Commit, error) {
	var (
		commitRow      sqlcgen.VolumeCommit
		expiredReclaim []string
	)
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(p.volumeID)); err != nil {
			return mapNotFoundErr(err)
		}
		now := s.nowUnixNano()
		var err error
		expiredReclaim, err = expireMountsAndCollectUnreferencedTx(ctx, q, now)
		if err != nil {
			return err
		}
		branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(p.volumeID),
			Name:     p.branch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if err := ensureNoActiveBranchRWMountTx(ctx, q, p.volumeID, p.branch, now); err != nil {
			return err
		}
		if branchRow.UpperLayerID != "" {
			return fmt.Errorf("%w: branch %q has uncommitted upper changes", ErrUpperDirty, p.branch)
		}
		if err := checkBranchHead(p.branch, branchRow.CommitID, p.expectedParent); err != nil {
			return err
		}
		parentIDs := []string{branchRow.CommitID}
		if p.secondParent != "" {
			parentIDs = append(parentIDs, string(p.secondParent))
		}
		commitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(p.volumeID),
			LayerID:       string(layerID),
			ParentIDs:     parentIDs,
			MergedSubpath: p.mergedSubpath,
			Message:       p.message,
			Author:        p.author,
			SnapshotBytes: usage.Bytes,
			SnapshotFiles: usage.Files,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}
		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(p.volumeID),
			Name:        p.branch,
			CommitID:    string(commitID),
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		return Commit{}, err
	}
	s.reclaimLayersBestEffort(ctx, expiredReclaim)
	return commitFromRow(commitRow), nil
}

func (s *Store) diskSizeBytes(maxBytes int64) int64 {
	if maxBytes > 0 {
		return maxBytes
	}
	return s.defaultMaxBytes
}

func commitFromRow(row sqlcgen.VolumeCommit) Commit {
	parents := make([]CommitID, len(row.ParentIDs))
	for i, p := range row.ParentIDs {
		parents[i] = CommitID(p)
	}
	return Commit{
		ID:            CommitID(row.ID),
		VolumeID:      VolumeID(row.VolumeID),
		LayerID:       layer.LayerID(row.LayerID),
		ParentIDs:     parents,
		MergedSubpath: row.MergedSubpath,
		Message:       row.Message,
		Author:        row.Author,
		Usage: Usage{
			Bytes: row.SnapshotBytes,
			Files: row.SnapshotFiles,
		},
		CreatedAt: unixNanoTime(row.CreatedAtNs),
	}
}

func indexCommits(rows []sqlcgen.VolumeCommit) commitGraph {
	graph := make(commitGraph, len(rows))
	for _, row := range rows {
		c := commitFromRow(row)
		graph[c.ID] = c
	}
	return graph
}

func compareCommitsDesc(a, b Commit) int {
	if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
		return c
	}
	return cmp.Compare(string(b.ID), string(a.ID))
}
