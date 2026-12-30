package volume

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

type DiffKind string

const (
	DiffAdd    DiffKind = "add"
	DiffModify DiffKind = "modify"
	DiffDelete DiffKind = "delete"
)

type DiffEntry struct {
	Path    string
	Kind    DiffKind
	OldKind Kind
	NewKind Kind
}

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

type Conflict struct {
	Path   string
	Reason ConflictReason
}

type ConflictError struct {
	Conflicts []Conflict
}

func (e *ConflictError) Error() string {
	if len(e.Conflicts) == 0 {
		return ErrConflict.Error()
	}
	parts := make([]string, len(e.Conflicts))
	for i, c := range e.Conflicts {
		parts[i] = fmt.Sprintf("%s (%s)", c.Path, c.Reason)
	}
	return fmt.Sprintf("%s: %s", ErrConflict.Error(), strings.Join(parts, ", "))
}

func (e *ConflictError) Unwrap() error {
	return ErrConflict
}

type MergeOptions struct {
	Strategy      ConflictStrategy
	Message       string
	Author        string
	NoFastForward bool
}

type MergeResult struct {
	Commit          Commit
	FastForward     bool
	AlreadyUpToDate bool
}

func (s *Store) Diff(ctx context.Context, volID VolumeID, baseRef, targetRef, subpath string) ([]DiffEntry, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if baseRef == "" || targetRef == "" {
		return nil, fmt.Errorf("%w: refs must not be empty", ErrInvalidInput)
	}
	cleanSub, segs, err := normalizePath(subpath)
	if err != nil {
		return nil, err
	}

	out := []DiffEntry{}
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		baseRoot, err := resolveReadableRootTx(ctx, q, volID, baseRef)
		if err != nil {
			return err
		}
		targetRoot, err := resolveReadableRootTx(ctx, q, volID, targetRef)
		if err != nil {
			return err
		}
		if baseRoot == targetRoot {
			return nil
		}
		cache := make(map[string]treeNode)
		if cleanSub == "/" {
			return diffNodes(ctx, q, baseRoot, targetRoot, "/", cache, &out)
		}
		entryA, errA := lookupPath(ctx, q, baseRoot, segs, cache)
		okA := errA == nil
		if errA != nil && !errors.Is(errA, ErrNotFound) && !errors.Is(errA, ErrInvalidInput) {
			return errA
		}
		entryB, errB := lookupPath(ctx, q, targetRoot, segs, cache)
		okB := errB == nil
		if errB != nil && !errors.Is(errB, ErrNotFound) && !errors.Is(errB, ErrInvalidInput) {
			return errB
		}
		if !okA && !okB {
			return nil
		}
		if !okA {
			return emitSubtreeDiff(ctx, q, entryB, cleanSub, DiffAdd, cache, &out)
		}
		if !okB {
			return emitSubtreeDiff(ctx, q, entryA, cleanSub, DiffDelete, cache, &out)
		}
		return diffEntries(ctx, q, entryA, entryB, cleanSub, cache, &out)
	}); err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b DiffEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return out, nil
}

func (s *Store) Merge(ctx context.Context, volID VolumeID, targetBranch, sourceRef string, opts MergeOptions) (MergeResult, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return MergeResult{}, err
	}
	if err := ValidateRefName(targetBranch); err != nil {
		return MergeResult{}, err
	}
	if sourceRef == "" {
		return MergeResult{}, fmt.Errorf("%w: sourceRef must not be empty", ErrInvalidInput)
	}
	strategy := opts.Strategy
	if strategy == "" {
		strategy = ConflictFail
	}
	if strategy != ConflictFail && strategy != ConflictOurs && strategy != ConflictTheirs {
		return MergeResult{}, fmt.Errorf("%w: invalid conflict strategy %q", ErrInvalidInput, strategy)
	}

	commitID, err := newUUIDv7()
	if err != nil {
		return MergeResult{}, err
	}
	now := time.Now().UTC().UnixNano()

	var (
		res       MergeResult
		freedKeys []string
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		vol, err := q.GetVolumeForShare(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if err := assertWriter(ctx, q, volID, targetBranch, "", now); err != nil {
			return err
		}
		b, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     targetBranch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		oursRow, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       b.CommitID,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if b.WorkRootHash != oursRow.RootHash {
			return ErrDirtyWorkingTree
		}
		theirsRow, err := resolveCommitTx(ctx, q, volID, sourceRef)
		if err != nil {
			return err
		}

		allRows, err := q.ListVolumeCommits(ctx, string(volID))
		if err != nil {
			return err
		}
		byID := make(map[CommitID]sqlcgen.ListVolumeCommitsRow, len(allRows))
		for _, r := range allRows {
			byID[CommitID(r.ID)] = r
		}

		oursID := CommitID(oursRow.ID)
		theirsID := CommitID(theirsRow.ID)
		oursAnc := ancestorsOf(byID, oursID)
		if _, ok := oursAnc[theirsID]; oursID == theirsID || ok {
			res = MergeResult{Commit: commitFromGetRow(oursRow), AlreadyUpToDate: true}
			return nil
		}

		theirsAnc := ancestorsOf(byID, theirsID)
		if _, ok := theirsAnc[oursID]; ok && !opts.NoFastForward {
			if err := checkQuota(vol.MaxBytes, vol.MaxFiles, theirsRow.SubtreeBytes, theirsRow.SubtreeFiles); err != nil {
				return err
			}
			if err := q.IncTreeNodeRefs(ctx, []string{theirsRow.RootHash}); err != nil {
				return err
			}
			if _, err := q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
				VolumeID:     string(volID),
				Name:         targetBranch,
				CommitID:     theirsRow.ID,
				WorkRootHash: theirsRow.RootHash,
				UpdatedAtNs:  now,
			}); err != nil {
				return err
			}
			freedKeys, err = decTreeNodes(ctx, q, []string{b.WorkRootHash})
			if err != nil {
				return err
			}
			res = MergeResult{Commit: commitFromGetRow(theirsRow), FastForward: true}
			return nil
		}

		common := make(map[CommitID]struct{})
		for id := range oursAnc {
			if _, ok := theirsAnc[id]; ok {
				common[id] = struct{}{}
			}
		}
		if len(common) == 0 {
			return fmt.Errorf("%w: no common ancestor", ErrNotFound)
		}
		dominated := make(map[CommitID]struct{})
		for y := range common {
			for x := range ancestorsOf(byID, y) {
				if _, inCommon := common[x]; inCommon && x != y {
					dominated[x] = struct{}{}
				}
			}
		}
		var baseRow sqlcgen.ListVolumeCommitsRow
		hasBase := false
		for id := range common {
			if _, dom := dominated[id]; dom {
				continue
			}
			cand := byID[id]
			if !hasBase || cand.CreatedAtNs > baseRow.CreatedAtNs || (cand.CreatedAtNs == baseRow.CreatedAtNs && cand.ID > baseRow.ID) {
				baseRow = cand
				hasBase = true
			}
		}

		cache := make(map[string]treeNode)
		newNodes := make(map[string]treeNode)
		var conflicts []Conflict
		mergedHash, err := mergeTreeNodes(ctx, q, baseRow.RootHash, oursRow.RootHash, theirsRow.RootHash, "/", strategy, cache, newNodes, &conflicts)
		if err != nil {
			return err
		}
		if len(conflicts) > 0 && strategy == ConflictFail {
			slices.SortFunc(conflicts, func(a, b Conflict) int {
				return cmp.Compare(a.Path, b.Path)
			})
			return &ConflictError{Conflicts: conflicts}
		}

		mergedRoot, err := loadTreeNode(ctx, q, mergedHash, cache)
		if err != nil {
			return err
		}
		if err := checkQuota(vol.MaxBytes, vol.MaxFiles, mergedRoot.SubtreeBytes, mergedRoot.SubtreeFiles); err != nil {
			return err
		}
		if err := upsertTree(ctx, q, mergedHash, newNodes); err != nil {
			return err
		}
		if err := q.IncTreeNodeRefs(ctx, []string{mergedHash}); err != nil {
			return err
		}
		commitRow, err := q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:          commitID,
			VolumeID:    string(volID),
			RootHash:    mergedHash,
			ParentIDs:   []string{oursRow.ID, theirsRow.ID},
			Message:     opts.Message,
			Author:      opts.Author,
			CreatedAtNs: now,
		})
		if err != nil {
			return err
		}
		if _, err := q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:     string(volID),
			Name:         targetBranch,
			CommitID:     commitID,
			WorkRootHash: mergedHash,
			UpdatedAtNs:  now,
		}); err != nil {
			return err
		}
		freedKeys, err = decTreeNodes(ctx, q, []string{b.WorkRootHash})
		if err != nil {
			return err
		}
		res = MergeResult{
			Commit: Commit{
				ID:        CommitID(commitRow.ID),
				VolumeID:  VolumeID(commitRow.VolumeID),
				ParentIDs: toCommitIDs(commitRow.ParentIDs),
				Message:   commitRow.Message,
				Author:    commitRow.Author,
				Usage:     Usage{Bytes: mergedRoot.SubtreeBytes, Files: mergedRoot.SubtreeFiles},
				CreatedAt: time.Unix(0, commitRow.CreatedAtNs).UTC(),
			},
		}
		return nil
	}); err != nil {
		return MergeResult{}, err
	}
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return MergeResult{}, err
	}
	return res, nil
}

func diffNodes(ctx context.Context, q *sqlcgen.Queries, hashA, hashB, prefix string, cache map[string]treeNode, out *[]DiffEntry) error {
	if hashA == hashB {
		return nil
	}
	nodeA, err := loadTreeNode(ctx, q, hashA, cache)
	if err != nil {
		return err
	}
	nodeB, err := loadTreeNode(ctx, q, hashB, cache)
	if err != nil {
		return err
	}
	i, j := 0, 0
	for i < len(nodeA.Entries) || j < len(nodeB.Entries) {
		switch {
		case j >= len(nodeB.Entries) || (i < len(nodeA.Entries) && nodeA.Entries[i].Name < nodeB.Entries[j].Name):
			e := nodeA.Entries[i]
			if err := emitSubtreeDiff(ctx, q, e, joinPath(prefix, e.Name), DiffDelete, cache, out); err != nil {
				return err
			}
			i++
		case i >= len(nodeA.Entries) || nodeB.Entries[j].Name < nodeA.Entries[i].Name:
			e := nodeB.Entries[j]
			if err := emitSubtreeDiff(ctx, q, e, joinPath(prefix, e.Name), DiffAdd, cache, out); err != nil {
				return err
			}
			j++
		default:
			a, b := nodeA.Entries[i], nodeB.Entries[j]
			if err := diffEntries(ctx, q, a, b, joinPath(prefix, a.Name), cache, out); err != nil {
				return err
			}
			i++
			j++
		}
	}
	return nil
}

func diffEntries(ctx context.Context, q *sqlcgen.Queries, a, b Entry, p string, cache map[string]treeNode, out *[]DiffEntry) error {
	if a.Kind != b.Kind {
		*out = append(*out, DiffEntry{Path: p, Kind: DiffModify, OldKind: a.Kind, NewKind: b.Kind})
		if a.Kind == KindDir {
			if err := emitDirChildrenDiff(ctx, q, a.NodeHash, p, DiffDelete, cache, out); err != nil {
				return err
			}
		}
		if b.Kind == KindDir {
			if err := emitDirChildrenDiff(ctx, q, b.NodeHash, p, DiffAdd, cache, out); err != nil {
				return err
			}
		}
		return nil
	}
	if a.Kind == KindDir {
		if a.Mode != b.Mode || a.UID != b.UID || a.GID != b.GID {
			*out = append(*out, DiffEntry{Path: p, Kind: DiffModify, OldKind: KindDir, NewKind: KindDir})
		}
		return diffNodes(ctx, q, a.NodeHash, b.NodeHash, p, cache, out)
	}
	if !entrySemanticEqual(a, b) {
		*out = append(*out, DiffEntry{Path: p, Kind: DiffModify, OldKind: a.Kind, NewKind: b.Kind})
	}
	return nil
}

func emitSubtreeDiff(ctx context.Context, q *sqlcgen.Queries, e Entry, p string, kind DiffKind, cache map[string]treeNode, out *[]DiffEntry) error {
	de := DiffEntry{Path: p, Kind: kind}
	if kind == DiffAdd {
		de.NewKind = e.Kind
	} else {
		de.OldKind = e.Kind
	}
	*out = append(*out, de)
	if e.Kind == KindDir {
		return emitDirChildrenDiff(ctx, q, e.NodeHash, p, kind, cache, out)
	}
	return nil
}

func emitDirChildrenDiff(ctx context.Context, q *sqlcgen.Queries, nodeHash, prefix string, kind DiffKind, cache map[string]treeNode, out *[]DiffEntry) error {
	n, err := loadTreeNode(ctx, q, nodeHash, cache)
	if err != nil {
		return err
	}
	for _, e := range n.Entries {
		if err := emitSubtreeDiff(ctx, q, e, joinPath(prefix, e.Name), kind, cache, out); err != nil {
			return err
		}
	}
	return nil
}

func mergeTreeNodes(
	ctx context.Context,
	q *sqlcgen.Queries,
	baseHash, oursHash, theirsHash, prefix string,
	strategy ConflictStrategy,
	cache map[string]treeNode,
	newNodes map[string]treeNode,
	conflicts *[]Conflict,
) (string, error) {
	if oursHash == theirsHash {
		return oursHash, nil
	}
	if baseHash == oursHash {
		return theirsHash, nil
	}
	if baseHash == theirsHash {
		return oursHash, nil
	}

	baseNode, err := loadTreeNode(ctx, q, baseHash, cache)
	if err != nil {
		return "", err
	}
	oursNode, err := loadTreeNode(ctx, q, oursHash, cache)
	if err != nil {
		return "", err
	}
	theirsNode, err := loadTreeNode(ctx, q, theirsHash, cache)
	if err != nil {
		return "", err
	}

	baseMap := make(map[string]Entry, len(baseNode.Entries))
	oursMap := make(map[string]Entry, len(oursNode.Entries))
	theirsMap := make(map[string]Entry, len(theirsNode.Entries))
	nameSet := make(map[string]struct{}, len(baseNode.Entries)+len(oursNode.Entries)+len(theirsNode.Entries))
	for _, e := range baseNode.Entries {
		baseMap[e.Name] = e
		nameSet[e.Name] = struct{}{}
	}
	for _, e := range oursNode.Entries {
		oursMap[e.Name] = e
		nameSet[e.Name] = struct{}{}
	}
	for _, e := range theirsNode.Entries {
		theirsMap[e.Name] = e
		nameSet[e.Name] = struct{}{}
	}

	var mergedEntries []Entry
	for _, name := range slices.Sorted(maps.Keys(nameSet)) {
		childPath := joinPath(prefix, name)
		b, hasB := baseMap[name]
		o, hasO := oursMap[name]
		t, hasT := theirsMap[name]

		if !hasO && !hasT {
			continue
		}
		if hasO && hasT && entrySemanticEqual(o, t) {
			mergedEntries = append(mergedEntries, o)
			continue
		}
		if hasO && hasT && o.Kind == KindDir && t.Kind == KindDir {
			bDirHash := emptyTreeNode.Hash
			if hasB && b.Kind == KindDir {
				bDirHash = b.NodeHash
			}
			chosen := o
			if hasB && b.Kind == KindDir {
				oMetaSame := o.Mode == b.Mode && o.UID == b.UID && o.GID == b.GID
				tMetaSame := t.Mode == b.Mode && t.UID == b.UID && t.GID == b.GID
				if oMetaSame && !tMetaSame {
					chosen = t
				} else if !oMetaSame && !tMetaSame && (o.Mode != t.Mode || o.UID != t.UID || o.GID != t.GID) {
					*conflicts = append(*conflicts, Conflict{Path: childPath, Reason: ConflictBothModified})
					if strategy == ConflictTheirs {
						chosen = t
					}
				}
			} else if o.Mode != t.Mode || o.UID != t.UID || o.GID != t.GID {
				*conflicts = append(*conflicts, Conflict{Path: childPath, Reason: ConflictBothAdded})
				if strategy == ConflictTheirs {
					chosen = t
				}
			}
			subHash, err := mergeTreeNodes(ctx, q, bDirHash, o.NodeHash, t.NodeHash, childPath, strategy, cache, newNodes, conflicts)
			if err != nil {
				return "", err
			}
			chosen.NodeHash = subHash
			mergedEntries = append(mergedEntries, chosen)
			continue
		}

		oursUnchanged := (!hasB && !hasO) || (hasB && hasO && entrySemanticEqual(b, o))
		theirsUnchanged := (!hasB && !hasT) || (hasB && hasT && entrySemanticEqual(b, t))
		if oursUnchanged {
			if hasT {
				mergedEntries = append(mergedEntries, t)
			}
			continue
		}
		if theirsUnchanged {
			if hasO {
				mergedEntries = append(mergedEntries, o)
			}
			continue
		}

		var reason ConflictReason
		switch {
		case !hasO || !hasT:
			reason = ConflictModifyDelete
		case o.Kind != t.Kind:
			reason = ConflictTypeMismatch
		case !hasB:
			reason = ConflictBothAdded
		default:
			reason = ConflictBothModified
		}
		*conflicts = append(*conflicts, Conflict{Path: childPath, Reason: reason})
		if strategy == ConflictTheirs {
			if hasT {
				mergedEntries = append(mergedEntries, t)
			}
		} else if hasO {
			mergedEntries = append(mergedEntries, o)
		}
	}

	if err := loadChildNodes(ctx, q, mergedEntries, cache); err != nil {
		return "", err
	}
	node, err := buildTreeNode(mergedEntries, cache)
	if err != nil {
		return "", err
	}
	cache[node.Hash] = node
	newNodes[node.Hash] = node
	return node.Hash, nil
}

func entrySemanticEqual(a, b Entry) bool {
	if a.Kind != b.Kind || a.Mode != b.Mode || a.UID != b.UID || a.GID != b.GID {
		return false
	}
	switch a.Kind {
	case KindDir:
		return a.NodeHash == b.NodeHash
	case KindRegular:
		return a.ContentHash == b.ContentHash
	case KindSymlink:
		return a.SymlinkTarget == b.SymlinkTarget
	default:
		return true
	}
}

func ancestorsOf(byID map[CommitID]sqlcgen.ListVolumeCommitsRow, start CommitID) map[CommitID]struct{} {
	visited := map[CommitID]struct{}{start: {}}
	queue := []CommitID{start}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		row, ok := byID[id]
		if !ok {
			continue
		}
		for _, raw := range row.ParentIDs {
			pid := CommitID(raw)
			if _, seen := visited[pid]; !seen {
				visited[pid] = struct{}{}
				queue = append(queue, pid)
			}
		}
	}
	return visited
}

func joinPath(prefix, name string) string {
	if prefix == "/" {
		return "/" + name
	}
	return prefix + "/" + name
}
