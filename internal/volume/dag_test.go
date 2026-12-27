package volume

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func graphOf(commits ...Commit) commitGraph {
	g := make(commitGraph, len(commits))
	for _, c := range commits {
		g[c.ID] = c
	}
	return g
}

func commitAt(id CommitID, sec int64, parents ...CommitID) Commit {
	return Commit{ID: id, ParentIDs: parents, CreatedAt: time.Unix(sec, 0).UTC()}
}

func TestCommitGraphAncestors(t *testing.T) {
	g := graphOf(
		commitAt("root", 1),
		commitAt("a", 2, "root"),
		commitAt("b", 3, "root"),
		commitAt("m", 4, "a", "b"),
	)
	tests := []struct {
		name  string
		start CommitID
		want  []CommitID
	}{
		{name: "merge", start: "m", want: []CommitID{"a", "b", "m", "root"}},
		{name: "branch", start: "a", want: []CommitID{"a", "root"}},
		{name: "missing", start: "nope", want: []CommitID{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := sortedIDs(g.ancestors(tt.start))
			if !slices.Equal(got, tt.want) {
				t.Errorf("ancestors(%s) = %v, want %v", tt.start, got, tt.want)
			}
		})
	}
}

func TestCommitGraphAncestorsForPathFollowsScopedMergeParents(t *testing.T) {
	merge := commitAt("m", 4, "a", "b")
	merge.MergedSubpath = "/src"
	g := graphOf(
		commitAt("root", 1),
		commitAt("a", 2, "root"),
		commitAt("b", 3, "root"),
		merge,
	)
	tests := []struct {
		path string
		want []CommitID
	}{
		{path: "/src/main.go", want: []CommitID{"a", "b", "m", "root"}},
		{path: "/docs/readme", want: []CommitID{"a", "m", "root"}},
		{path: "/src", want: []CommitID{"a", "b", "m", "root"}},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			got := sortedIDs(g.ancestorsForPath("m", tt.path))
			if !slices.Equal(got, tt.want) {
				t.Errorf("ancestorsForPath(m, %s) = %v, want %v", tt.path, got, tt.want)
			}
		})
	}
	if !g.isAncestorForScope("b", "m", "/src/x") {
		t.Errorf("isAncestorForScope(b, m, /src/x) = false, want true")
	}
	if g.isAncestorForScope("b", "m", "/docs") {
		t.Errorf("isAncestorForScope(b, m, /docs) = true, want false")
	}
}

func TestCommitGraphLCAForPath(t *testing.T) {
	t.Run("linear", func(t *testing.T) {
		g := graphOf(commitAt("root", 1), commitAt("a", 2, "root"), commitAt("b", 3, "a"))
		got, err := g.lcaForPath("b", "a", "/")
		if err != nil {
			t.Fatalf("lcaForPath() error = %v", err)
		}
		if got != "a" {
			t.Errorf("lcaForPath(b, a) = %s, want a", got)
		}
	})

	t.Run("criss-cross picks newest maximal ancestor", func(t *testing.T) {
		g := graphOf(
			commitAt("root", 1),
			commitAt("x", 2, "root"),
			commitAt("y", 3, "root"),
			commitAt("p", 4, "x", "y"),
			commitAt("q", 5, "y", "x"),
		)
		got, err := g.lcaForPath("p", "q", "/")
		if err != nil {
			t.Fatalf("lcaForPath() error = %v", err)
		}
		if got != "y" {
			t.Errorf("lcaForPath(p, q) = %s, want y", got)
		}
	})

	t.Run("disjoint histories", func(t *testing.T) {
		g := graphOf(commitAt("a", 1), commitAt("b", 2))
		if _, err := g.lcaForPath("a", "b", "/"); !errors.Is(err, ErrNotFound) {
			t.Errorf("lcaForPath(disjoint) error = %v, want ErrNotFound", err)
		}
	})

	t.Run("cycle guard", func(t *testing.T) {
		g := graphOf(commitAt("a", 1, "b"), commitAt("b", 1, "a"))
		if _, err := g.lcaForPath("a", "b", "/"); !errors.Is(err, ErrIntegrityMismatch) {
			t.Errorf("lcaForPath(cycle) error = %v, want ErrIntegrityMismatch", err)
		}
	})
}

func TestCommitGraphSubpathMergeScopes(t *testing.T) {
	m1 := commitAt("m1", 3, "a", "b")
	m1.MergedSubpath = "/src/pkg"
	m2 := commitAt("m2", 4, "m1", "b")
	m2.MergedSubpath = "/docs"
	m3 := commitAt("m3", 5, "m2", "b")
	m3.MergedSubpath = "/src"
	g := graphOf(commitAt("a", 1), commitAt("b", 2), m1, m2, m3)

	tests := []struct {
		scope string
		want  []string
	}{
		{scope: "/", want: []string{"/docs", "/src", "/src/pkg"}},
		{scope: "/src", want: []string{"/src/pkg"}},
		{scope: "/other", want: []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.scope, func(t *testing.T) {
			got := g.subpathMergeScopes("m3", "b", tt.scope)
			if !slices.Equal(got, tt.want) {
				t.Errorf("subpathMergeScopes(%s) = %v, want %v", tt.scope, got, tt.want)
			}
		})
	}
}

func TestPathCoveredByScope(t *testing.T) {
	tests := []struct {
		path, scope string
		want        bool
	}{
		{"/a/b", "", true},
		{"/a/b", "/", true},
		{"/a", "/a", true},
		{"/a/b", "/a", true},
		{"/ab", "/a", false},
		{"/b", "/a", false},
	}
	for _, tt := range tests {
		if got := pathCoveredByScope(tt.path, tt.scope); got != tt.want {
			t.Errorf("pathCoveredByScope(%q, %q) = %v, want %v", tt.path, tt.scope, got, tt.want)
		}
	}
}

func TestStrictAncestorsAndPathDepth(t *testing.T) {
	if got, want := strictAncestors("/a/b/c"), []string{"/a", "/a/b"}; !slices.Equal(got, want) {
		t.Errorf("strictAncestors(/a/b/c) = %v, want %v", got, want)
	}
	if got := strictAncestors("/a"); len(got) != 0 {
		t.Errorf("strictAncestors(/a) = %v, want empty", got)
	}
	if got := pathDepth("/a/b/c"); got != 3 {
		t.Errorf("pathDepth(/a/b/c) = %d, want 3", got)
	}
	if got := pathDepth("/"); got != 0 {
		t.Errorf("pathDepth(/) = %d, want 0", got)
	}
}

func sortedIDs(set map[CommitID]struct{}) []CommitID {
	out := make([]CommitID, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}
