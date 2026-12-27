package volume

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type ConflictStrategy string

const (
	ConflictFail   ConflictStrategy = "fail"
	ConflictOurs   ConflictStrategy = "ours"
	ConflictTheirs ConflictStrategy = "theirs"
)

type ConflictReason string

const (
	ConflictBothModified ConflictReason = "both_modified"
	ConflictBothAdded    ConflictReason = "both_added"
	ConflictModifyDelete ConflictReason = "modify_delete"
	ConflictTypeMismatch ConflictReason = "type_mismatch"
)

const mergeConflictPrefix = "volume: merge conflict"

type Conflict struct {
	Path   string
	Reason ConflictReason
}

type ConflictError struct {
	Conflicts []Conflict
}

func (e *ConflictError) Error() string {
	if e == nil || len(e.Conflicts) == 0 {
		return mergeConflictPrefix
	}
	if len(e.Conflicts) == 1 {
		c := e.Conflicts[0]
		return fmt.Sprintf("%s: %s (%s)", mergeConflictPrefix, c.Path, c.Reason)
	}
	parts := make([]string, len(e.Conflicts))
	for i, c := range e.Conflicts {
		parts[i] = fmt.Sprintf("%s (%s)", c.Path, c.Reason)
	}
	return fmt.Sprintf("%s: %d conflicts: %s", mergeConflictPrefix, len(e.Conflicts), strings.Join(parts, ", "))
}

func (e *ConflictError) Unwrap() error {
	return ErrConflict
}

type MergeOptions struct {
	Strategy      ConflictStrategy
	NoFastForward bool
	Message       string
	Author        string
}

type MergeResult struct {
	Commit          Commit
	FastForward     bool
	AlreadyUpToDate bool
}

type mergeState struct {
	vol          Volume
	targetBranch string
	ours         Commit
	theirs       Commit
	graph        commitGraph
}

func (s *Store) Diff(ctx context.Context, volID VolumeID, baseRef, targetRef, subpath string) ([]layer.DiffEntry, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(baseRef); err != nil {
		return nil, err
	}
	if err := validateRefInput(targetRef); err != nil {
		return nil, err
	}
	normSubpath, err := normalizePath(subpath)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var baseLayerID, targetLayerID layer.LayerID
	err = s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		baseLayerID, err = resolveReadableLayerTx(ctx, q, volID, baseRef)
		if err != nil {
			return err
		}
		targetLayerID, err = resolveReadableLayerTx(ctx, q, volID, targetRef)
		return err
	})
	if err != nil {
		return nil, err
	}
	entries, err := s.layers.Diff(ctx, baseLayerID, targetLayerID, normSubpath)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return entries, nil
}

func (s *Store) Merge(ctx context.Context, volID VolumeID, targetBranch, sourceRef string, opts MergeOptions) (MergeResult, error) {
	strategy, err := normalizeConflictStrategy(opts.Strategy)
	if err != nil {
		return MergeResult{}, err
	}
	opts.Strategy = strategy

	st, err := s.loadMergeState(ctx, volID, targetBranch, sourceRef)
	if err != nil {
		return MergeResult{}, err
	}
	if st.ours.ID == st.theirs.ID || st.graph.isAncestorForScope(st.theirs.ID, st.ours.ID, "/") {
		return MergeResult{Commit: st.ours, AlreadyUpToDate: true}, nil
	}
	if st.graph.isAncestorForScope(st.ours.ID, st.theirs.ID, "/") && !opts.NoFastForward {
		if err := s.fastForward(ctx, st); err != nil {
			return MergeResult{}, err
		}
		return MergeResult{Commit: st.theirs, FastForward: true}, nil
	}
	return s.threeWayMerge(ctx, st, "/", "", opts)
}

func (s *Store) MergeSubpath(ctx context.Context, volID VolumeID, targetBranch, sourceRef, subpath string, opts MergeOptions) (MergeResult, error) {
	if ctx == nil {
		return MergeResult{}, ErrNilContext
	}
	strategy, err := normalizeConflictStrategy(opts.Strategy)
	if err != nil {
		return MergeResult{}, err
	}
	opts.Strategy = strategy

	normSubpath, err := normalizePath(subpath)
	if err != nil {
		return MergeResult{}, err
	}
	if subpath == "" || normSubpath == "/" {
		return MergeResult{}, fmt.Errorf("%w: non-root subpath required", ErrInvalidInput)
	}

	st, err := s.loadMergeState(ctx, volID, targetBranch, sourceRef)
	if err != nil {
		return MergeResult{}, err
	}
	if st.ours.ID == st.theirs.ID || st.graph.isAncestorForScope(st.theirs.ID, st.ours.ID, normSubpath) {
		return MergeResult{Commit: st.ours, AlreadyUpToDate: true}, nil
	}
	return s.threeWayMerge(ctx, st, normSubpath, normSubpath, opts)
}

func normalizeConflictStrategy(strategy ConflictStrategy) (ConflictStrategy, error) {
	switch strategy {
	case "":
		return ConflictFail, nil
	case ConflictFail, ConflictOurs, ConflictTheirs:
		return strategy, nil
	default:
		return "", fmt.Errorf("%w: unknown conflict strategy %q", ErrInvalidInput, strategy)
	}
}

func (s *Store) loadMergeState(ctx context.Context, volID VolumeID, targetBranch, sourceRef string) (mergeState, error) {
	if ctx == nil {
		return mergeState{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return mergeState{}, err
	}
	if err := ValidateRefName(targetBranch); err != nil {
		return mergeState{}, err
	}
	if err := validateRefInput(sourceRef); err != nil {
		return mergeState{}, err
	}
	if err := ctx.Err(); err != nil {
		return mergeState{}, err
	}

	var (
		volRow    sqlcgen.VolumeVolume
		oursRow   sqlcgen.VolumeCommit
		theirsRow sqlcgen.VolumeCommit
		allRows   []sqlcgen.VolumeCommit
	)
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		volRow, err = q.GetVolume(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		targetBranchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     targetBranch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if targetBranchRow.UpperLayerID != "" {
			return fmt.Errorf("%w: target branch %q has uncommitted upper changes", ErrUpperDirty, targetBranch)
		}
		if err := ensureNoActiveBranchRWMountTx(ctx, q, volID, targetBranch, s.nowUnixNano()); err != nil {
			return err
		}
		oursRow, err = q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       targetBranchRow.CommitID,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if srcBranchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(volID),
			Name:     sourceRef,
		}); err == nil {
			if srcBranchRow.UpperLayerID != "" {
				return fmt.Errorf("%w: source branch %q has uncommitted upper changes", ErrUpperDirty, sourceRef)
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		theirsRow, err = resolveRefTx(ctx, q, volID, sourceRef)
		if err != nil {
			return err
		}
		allRows, err = q.ListVolumeCommits(ctx, string(volID))
		return err
	})
	if err != nil {
		return mergeState{}, err
	}
	return mergeState{
		vol:          volumeFromRow(volRow),
		targetBranch: targetBranch,
		ours:         commitFromRow(oursRow),
		theirs:       commitFromRow(theirsRow),
		graph:        indexCommits(allRows),
	}, nil
}

func (s *Store) fastForward(ctx context.Context, st mergeState) error {
	var expiredReclaim []string
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(st.vol.ID)); err != nil {
			return mapNotFoundErr(err)
		}
		now := s.nowUnixNano()
		var err error
		expiredReclaim, err = expireMountsAndCollectUnreferencedTx(ctx, q, now)
		if err != nil {
			return err
		}
		branchRow, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(st.vol.ID),
			Name:     st.targetBranch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if err := ensureNoActiveBranchRWMountTx(ctx, q, st.vol.ID, st.targetBranch, now); err != nil {
			return err
		}
		if branchRow.UpperLayerID != "" {
			return fmt.Errorf("%w: target branch %q has uncommitted upper changes", ErrUpperDirty, st.targetBranch)
		}
		if err := checkBranchHead(st.targetBranch, branchRow.CommitID, st.ours.ID); err != nil {
			return err
		}
		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(st.vol.ID),
			Name:        st.targetBranch,
			CommitID:    string(st.theirs.ID),
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		return err
	}
	s.reclaimLayersBestEffort(ctx, expiredReclaim)
	return nil
}

func (s *Store) threeWayMerge(ctx context.Context, st mergeState, scope, mergedSubpath string, opts MergeOptions) (MergeResult, error) {
	p := newMergePlanner(s.layers, st, scope)
	if err := p.collectChanges(ctx); err != nil {
		return MergeResult{}, err
	}
	if err := p.detectConflicts(ctx); err != nil {
		return MergeResult{}, err
	}
	if len(p.conflicts) > 0 && opts.Strategy == ConflictFail {
		return MergeResult{}, p.conflictError()
	}
	plan, err := p.buildPlan(ctx, opts.Strategy)
	if err != nil {
		return MergeResult{}, err
	}
	if mergedSubpath != "" && len(p.conflicts) == 0 && plan.empty() {
		return MergeResult{Commit: st.ours, AlreadyUpToDate: true}, nil
	}

	u, err := s.openTempUpperFromCommit(ctx, st.vol, st.ours)
	if err != nil {
		return MergeResult{}, err
	}
	defer s.closeTempUpper(ctx, u)

	if err := s.applyMergePlan(ctx, st.theirs.LayerID, u, plan); err != nil {
		return MergeResult{}, err
	}
	commit, err := s.commitTempLayer(ctx, commitLayerParams{
		volumeID:       st.vol.ID,
		branch:         st.targetBranch,
		upper:          u,
		expectedParent: st.ours.ID,
		secondParent:   st.theirs.ID,
		mergedSubpath:  mergedSubpath,
		message:        opts.Message,
		author:         opts.Author,
	})
	if err != nil {
		return MergeResult{}, err
	}
	return MergeResult{Commit: commit}, nil
}

type scopeDiffPair struct {
	scope  string
	ours   map[string]layer.DiffEntry
	theirs map[string]layer.DiffEntry
}

type diffCacheKey struct {
	baseID CommitID
	scope  string
}

type pathChange struct {
	hasOurs   bool
	ours      layer.DiffEntry
	hasTheirs bool
	theirs    layer.DiffEntry
}

type mergePlan struct {
	upserts []string
	deletes []string
}

func (m mergePlan) empty() bool {
	return len(m.upserts) == 0 && len(m.deletes) == 0
}

type mergePlanner struct {
	layers layerStore
	ours   Commit
	theirs Commit
	graph  commitGraph
	scope  string

	diffs  map[diffCacheKey]*scopeDiffPair
	byBase map[CommitID][]*scopeDiffPair

	changes      map[string]pathChange
	changedPaths []string

	conflicts             map[string]ConflictReason
	typeMismatchAncestors map[string]struct{}
	theirsAncestorUpserts map[string]struct{}
}

func newMergePlanner(layers layerStore, st mergeState, scope string) *mergePlanner {
	return &mergePlanner{
		layers:                layers,
		ours:                  st.ours,
		theirs:                st.theirs,
		graph:                 st.graph,
		scope:                 scope,
		diffs:                 make(map[diffCacheKey]*scopeDiffPair),
		byBase:                make(map[CommitID][]*scopeDiffPair),
		conflicts:             make(map[string]ConflictReason),
		typeMismatchAncestors: make(map[string]struct{}),
		theirsAncestorUpserts: make(map[string]struct{}),
	}
}

func (p *mergePlanner) scopeDiff(ctx context.Context, baseID CommitID, scope string) (*scopeDiffPair, error) {
	key := diffCacheKey{baseID: baseID, scope: scope}
	if pair, ok := p.diffs[key]; ok {
		return pair, nil
	}
	base, ok := p.graph[baseID]
	if !ok {
		return nil, fmt.Errorf("%w: base commit %s missing", ErrNotFound, baseID)
	}
	oursEntries, err := p.layers.Diff(ctx, base.LayerID, p.ours.LayerID, scope)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	theirsEntries, err := p.layers.Diff(ctx, base.LayerID, p.theirs.LayerID, scope)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	pair := &scopeDiffPair{
		scope:  scope,
		ours:   indexDiffEntries(oursEntries),
		theirs: indexDiffEntries(theirsEntries),
	}
	p.diffs[key] = pair
	p.byBase[baseID] = append(p.byBase[baseID], pair)
	return pair, nil
}

func (p *mergePlanner) collectChanges(ctx context.Context) error {
	scopes := append([]string{p.scope}, p.graph.subpathMergeScopes(p.ours.ID, p.theirs.ID, p.scope)...)
	candidates := make(map[string]struct{})
	for _, sc := range scopes {
		baseID, err := p.graph.lcaForPath(p.ours.ID, p.theirs.ID, sc)
		if err != nil {
			return err
		}
		pair, err := p.scopeDiff(ctx, baseID, sc)
		if err != nil {
			return err
		}
		for _, entries := range []map[string]layer.DiffEntry{pair.ours, pair.theirs} {
			for path := range entries {
				if pathCoveredByScope(path, p.scope) {
					candidates[path] = struct{}{}
				}
			}
		}
	}

	p.changes = make(map[string]pathChange, len(candidates))
	for _, path := range sortedKeys(candidates) {
		ch, ok, err := p.changeAt(ctx, path)
		if err != nil {
			return err
		}
		if ok {
			p.changes[path] = ch
		}
	}
	p.changedPaths = sortedKeys(p.changes)
	return nil
}

func (p *mergePlanner) changeAt(ctx context.Context, path string) (pathChange, bool, error) {
	baseID, err := p.graph.lcaForPath(p.ours.ID, p.theirs.ID, path)
	if err != nil {
		return pathChange{}, false, err
	}
	var pair *scopeDiffPair
	for _, candidate := range p.byBase[baseID] {
		if pathCoveredByScope(path, candidate.scope) {
			pair = candidate
			break
		}
	}
	if pair == nil {
		if pair, err = p.scopeDiff(ctx, baseID, path); err != nil {
			return pathChange{}, false, err
		}
	}
	oursEntry, hasOurs := pair.ours[path]
	theirsEntry, hasTheirs := pair.theirs[path]
	if !hasOurs && !hasTheirs {
		return pathChange{}, false, nil
	}
	return pathChange{hasOurs: hasOurs, ours: oursEntry, hasTheirs: hasTheirs, theirs: theirsEntry}, true, nil
}

func (p *mergePlanner) detectConflicts(ctx context.Context) error {
	for _, path := range p.changedPaths {
		ch := p.changes[path]
		if !ch.hasOurs || !ch.hasTheirs {
			continue
		}
		reason, conflict, err := p.classifyDualChange(ctx, path, ch.ours, ch.theirs)
		if err != nil {
			return err
		}
		if conflict {
			p.conflicts[path] = reason
			if reason == ConflictTypeMismatch {
				p.typeMismatchAncestors[path] = struct{}{}
			}
		}
	}

	oursNonDir := make(map[string]bool)
	theirsNonDir := make(map[string]bool)
	for _, path := range p.changedPaths {
		ch := p.changes[path]
		if ch.hasTheirs && ch.theirs.Kind != layer.DiffDeleted {
			if err := p.markNonDirAncestors(ctx, p.ours.LayerID, oursNonDir, path, false); err != nil {
				return err
			}
		}
		if ch.hasOurs && ch.ours.Kind != layer.DiffDeleted {
			if err := p.markNonDirAncestors(ctx, p.theirs.LayerID, theirsNonDir, path, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *mergePlanner) markNonDirAncestors(ctx context.Context, layerID layer.LayerID, cache map[string]bool, path string, scoped bool) error {
	for _, anc := range strictAncestors(path) {
		if scoped && !pathCoveredByScope(anc, p.scope) {
			continue
		}
		nonDir, err := p.isNonDir(ctx, layerID, cache, anc)
		if err != nil {
			return err
		}
		if nonDir {
			p.conflicts[anc] = ConflictTypeMismatch
			p.typeMismatchAncestors[anc] = struct{}{}
			p.theirsAncestorUpserts[anc] = struct{}{}
		}
	}
	return nil
}

func (p *mergePlanner) isNonDir(ctx context.Context, layerID layer.LayerID, cache map[string]bool, path string) (bool, error) {
	if v, ok := cache[path]; ok {
		return v, nil
	}
	attr, err := p.layers.ResolvePath(ctx, layerID, path, false)
	if isMissingPathErr(err) {
		cache[path] = false
		return false, nil
	}
	if err != nil {
		return false, mapLayerErr(err)
	}
	v := attr.Kind != layer.KindDir
	cache[path] = v
	return v, nil
}

func (p *mergePlanner) conflictError() *ConflictError {
	conflicts := make([]Conflict, 0, len(p.conflicts))
	for path, reason := range p.conflicts {
		conflicts = append(conflicts, Conflict{Path: path, Reason: reason})
	}
	slices.SortFunc(conflicts, func(a, b Conflict) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return &ConflictError{Conflicts: conflicts}
}

func (p *mergePlanner) underMismatchAncestor(path string) bool {
	for _, anc := range strictAncestors(path) {
		if _, ok := p.typeMismatchAncestors[anc]; ok {
			return true
		}
	}
	return false
}

func (p *mergePlanner) buildPlan(ctx context.Context, strategy ConflictStrategy) (mergePlan, error) {
	upserts := make(map[string]struct{})
	deletes := make(map[string]struct{})
	for _, path := range p.changedPaths {
		ch := p.changes[path]
		_, conflicted := p.conflicts[path]
		if conflicted || p.underMismatchAncestor(path) {
			if strategy == ConflictOurs || !ch.hasTheirs {
				continue
			}
		} else if !ch.hasTheirs || ch.hasOurs {
			continue
		}
		if ch.theirs.Kind == layer.DiffDeleted {
			deletes[path] = struct{}{}
		} else {
			upserts[path] = struct{}{}
		}
	}

	if strategy == ConflictTheirs {
		for anc := range p.theirsAncestorUpserts {
			_, err := p.layers.ResolvePath(ctx, p.theirs.LayerID, anc, false)
			if isMissingPathErr(err) {
				continue
			}
			if err != nil {
				return mergePlan{}, mapLayerErr(err)
			}
			upserts[anc] = struct{}{}
			delete(deletes, anc)
		}
	}

	plan := mergePlan{upserts: sortedKeys(upserts), deletes: sortedKeys(deletes)}
	slices.SortFunc(plan.deletes, func(a, b string) int {
		if da, db := pathDepth(a), pathDepth(b); da != db {
			return cmp.Compare(db, da)
		}
		return cmp.Compare(b, a)
	})
	slices.SortFunc(plan.upserts, func(a, b string) int {
		if da, db := pathDepth(a), pathDepth(b); da != db {
			return cmp.Compare(da, db)
		}
		return cmp.Compare(a, b)
	})
	return plan, nil
}

func (p *mergePlanner) classifyDualChange(ctx context.Context, path string, oursEntry, theirsEntry layer.DiffEntry) (ConflictReason, bool, error) {
	if oursEntry.Kind == layer.DiffDeleted && theirsEntry.Kind == layer.DiffDeleted {
		return "", false, nil
	}
	if oursEntry.Kind == layer.DiffDeleted || theirsEntry.Kind == layer.DiffDeleted {
		return ConflictModifyDelete, true, nil
	}
	if oursEntry.NewKind != theirsEntry.NewKind {
		return ConflictTypeMismatch, true, nil
	}
	same, err := entriesIdenticalAtPath(ctx, p.layers, p.ours.LayerID, p.theirs.LayerID, path, oursEntry.NewKind)
	if err != nil {
		return "", false, err
	}
	if same {
		return "", false, nil
	}
	if oursEntry.Kind == layer.DiffAdded && theirsEntry.Kind == layer.DiffAdded {
		return ConflictBothAdded, true, nil
	}
	return ConflictBothModified, true, nil
}

func isMissingPathErr(err error) bool {
	return errors.Is(err, layer.ErrNotFound) || errors.Is(err, layer.ErrNotDir)
}

func indexDiffEntries(entries []layer.DiffEntry) map[string]layer.DiffEntry {
	out := make(map[string]layer.DiffEntry, len(entries))
	for _, e := range entries {
		out[e.Path] = e
	}
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func strictAncestors(p string) []string {
	if p == "" || p == "/" {
		return nil
	}
	parts := strings.Split(p[1:], "/")
	if len(parts) <= 1 {
		return nil
	}
	out := make([]string, 0, len(parts)-1)
	var cur strings.Builder
	for _, part := range parts[:len(parts)-1] {
		cur.WriteString("/" + part)
		out = append(out, cur.String())
	}
	return out
}

func pathDepth(p string) int {
	if p == "" || p == "/" {
		return 0
	}
	return strings.Count(p, "/")
}
