package volume

import (
	"fmt"
	"slices"
)

type commitGraph map[CommitID]Commit

func (g commitGraph) ancestors(start CommitID) map[CommitID]struct{} {
	return g.walk(start, func(c Commit) []CommitID { return c.ParentIDs })
}

func (g commitGraph) ancestorsForPath(start CommitID, p string) map[CommitID]struct{} {
	return g.walk(start, func(c Commit) []CommitID {
		if len(c.ParentIDs) > 1 && (c.MergedSubpath == "" || pathCoveredByScope(p, c.MergedSubpath)) {
			return c.ParentIDs
		}
		if len(c.ParentIDs) > 0 && c.ParentIDs[0] != "" {
			return c.ParentIDs[:1]
		}
		return nil
	})
}

func (g commitGraph) walk(start CommitID, parents func(Commit) []CommitID) map[CommitID]struct{} {
	visited := make(map[CommitID]struct{})
	if _, ok := g[start]; !ok {
		return visited
	}
	queue := []CommitID{start}
	visited[start] = struct{}{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, pid := range parents(g[id]) {
			if _, seen := visited[pid]; seen {
				continue
			}
			if _, exists := g[pid]; !exists {
				continue
			}
			visited[pid] = struct{}{}
			queue = append(queue, pid)
		}
	}
	return visited
}

func (g commitGraph) isAncestorForScope(ancestorID, descendantID CommitID, scope string) bool {
	_, ok := g.ancestorsForPath(descendantID, scope)[ancestorID]
	return ok
}

func (g commitGraph) lcaForPath(aID, bID CommitID, p string) (CommitID, error) {
	ancA := g.ancestorsForPath(aID, p)
	ancB := g.ancestorsForPath(bID, p)

	common := make(map[CommitID]struct{})
	for id := range ancA {
		if _, ok := ancB[id]; ok {
			common[id] = struct{}{}
		}
	}
	if len(common) == 0 {
		return "", fmt.Errorf("%w: no common ancestor between %s and %s", ErrNotFound, aID, bID)
	}

	dominated := make(map[CommitID]struct{})
	for y := range common {
		for x := range g.ancestorsForPath(y, p) {
			if _, inCommon := common[x]; inCommon && x != y {
				dominated[x] = struct{}{}
			}
		}
	}

	maximal := make([]Commit, 0, len(common))
	for id := range common {
		if _, isDom := dominated[id]; !isDom {
			maximal = append(maximal, g[id])
		}
	}
	if len(maximal) == 0 {
		return "", fmt.Errorf("%w: commit graph cycle between %s and %s", ErrIntegrityMismatch, aID, bID)
	}
	slices.SortFunc(maximal, compareCommitsDesc)
	return maximal[0].ID, nil
}

func (g commitGraph) subpathMergeScopes(oursID, theirsID CommitID, scope string) []string {
	seen := make(map[string]struct{})
	for _, start := range []CommitID{oursID, theirsID} {
		for id := range g.ancestors(start) {
			mp := g[id].MergedSubpath
			if mp == "" || mp == scope {
				continue
			}
			if pathCoveredByScope(mp, scope) {
				seen[mp] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for sc := range seen {
		out = append(out, sc)
	}
	slices.Sort(out)
	return out
}
