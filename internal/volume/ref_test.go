package volume

import (
	"errors"
	"testing"

	"github.com/starsrc/bowl/internal/layer"
)

func TestBranchesResolveRefAndSyncReclaim(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "refs"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/a.txt", []byte("v1"), WritePathOptions{Message: "c1"})

	if err := env.store.DeleteBranch(ctx, vol.ID, "main"); !errors.Is(err, ErrProtectedBranch) {
		t.Errorf("DeleteBranch(main) error = %v, want ErrProtectedBranch", err)
	}

	feat, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main")
	if err != nil {
		t.Fatalf("CreateBranch(feature) error = %v", err)
	}
	if feat.CommitID != c1.ID {
		t.Errorf("CreateBranch(feature).CommitID = %s, want %s", feat.CommitID, c1.ID)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); !errors.Is(err, ErrAlreadyExists) {
		t.Errorf("CreateBranch(feature) again error = %v, want ErrAlreadyExists", err)
	}

	f1 := env.mustWriteFile(t, vol.ID, "feature", "/f.txt", []byte("feat1"), WritePathOptions{Message: "f1"})
	f2 := env.mustWriteFile(t, vol.ID, "feature", "/f.txt", []byte("feat2"), WritePathOptions{Message: "f2"})

	gotBranch, err := env.store.GetBranch(ctx, vol.ID, "feature")
	if err != nil || gotBranch.CommitID != f2.ID {
		t.Errorf("GetBranch(feature) = (%s, %v), want (%s, nil)", gotBranch.CommitID, err, f2.ID)
	}
	branches, err := env.store.ListBranches(ctx, vol.ID)
	if err != nil {
		t.Fatalf("ListBranches() error = %v", err)
	}
	if len(branches) != 2 || branches[0].Name != "feature" || branches[1].Name != "main" {
		t.Errorf("ListBranches() = %+v, want [feature main]", branches)
	}

	t.Run("ResetWithoutPruneKeepsCommits", func(t *testing.T) {
		ctx := t.Context()
		resetB, err := env.store.ResetBranch(ctx, vol.ID, "feature", string(f1.ID), ResetBranchOptions{Prune: false})
		if err != nil || resetB.CommitID != f1.ID {
			t.Fatalf("ResetBranch(feature, f1, Prune=false) = (%s, %v), want (%s, nil)", resetB.CommitID, err, f1.ID)
		}
		if got, err := env.store.GetCommit(ctx, vol.ID, f2.ID); err != nil || got.ID != f2.ID {
			t.Errorf("GetCommit(f2) = (%s, %v), want (%s, nil)", got.ID, err, f2.ID)
		}
		env.assertLayerExists(t, f2.LayerID)
		env.assertCacheExists(t, f2.LayerID)
	})

	t.Run("ResetWithPruneReclaims", func(t *testing.T) {
		ctx := t.Context()
		resetB, err := env.store.ResetBranch(ctx, vol.ID, "feature", "main", ResetBranchOptions{Prune: true})
		if err != nil || resetB.CommitID != c1.ID {
			t.Fatalf("ResetBranch(feature, main, Prune=true) = (%s, %v), want (%s, nil)", resetB.CommitID, err, c1.ID)
		}
		for _, c := range []Commit{f2, f1} {
			if _, err := env.store.GetCommit(ctx, vol.ID, c.ID); !errors.Is(err, ErrNotFound) {
				t.Errorf("GetCommit(%s) after prune error = %v, want ErrNotFound", c.Message, err)
			}
			env.assertLayerMissing(t, c.LayerID)
			env.assertCacheMissing(t, c.LayerID)
		}
		env.assertLayerExists(t, c1.LayerID)
		env.assertLayerExists(t, c0.LayerID)
	})

	t.Run("DeleteBranchReclaims", func(t *testing.T) {
		ctx := t.Context()
		f3 := env.mustWriteFile(t, vol.ID, "feature", "/only-feat.txt", []byte("bye"), WritePathOptions{})
		if err := env.store.DeleteBranch(ctx, vol.ID, "feature"); err != nil {
			t.Fatalf("DeleteBranch(feature) error = %v", err)
		}
		env.assertLayerMissing(t, f3.LayerID)
		env.assertCacheMissing(t, f3.LayerID)
		for _, id := range []layer.LayerID{c1.LayerID, c0.LayerID} {
			env.assertLayerExists(t, id)
		}
	})

	t.Run("ResolveRef", func(t *testing.T) {
		ctx := t.Context()
		if _, err := env.store.CreateBranch(ctx, vol.ID, "resolve-branch", string(c1.ID)); err != nil {
			t.Fatalf("CreateBranch(resolve-branch) error = %v", err)
		}
		if got, err := env.store.ResolveRef(ctx, vol.ID, "resolve-branch"); err != nil || got.ID != c1.ID {
			t.Errorf("ResolveRef(resolve-branch) = (%s, %v), want (%s, nil)", got.ID, err, c1.ID)
		}
		if err := env.store.DeleteBranch(ctx, vol.ID, "resolve-branch"); err != nil {
			t.Fatalf("DeleteBranch(resolve-branch) error = %v", err)
		}
		if _, err := env.store.ResolveRef(ctx, vol.ID, "resolve-branch"); !errors.Is(err, ErrNotFound) {
			t.Errorf("ResolveRef(deleted resolve-branch) error = %v, want ErrNotFound", err)
		}
		if got, err := env.store.ResolveRef(ctx, vol.ID, string(c1.ID)); err != nil || got.ID != c1.ID {
			t.Errorf("ResolveRef(%s) = (%s, %v), want (%s, nil)", c1.ID, got.ID, err, c1.ID)
		}
		if _, err := env.store.ResolveRef(ctx, vol.ID, "does-not-exist"); !errors.Is(err, ErrNotFound) {
			t.Errorf("ResolveRef(does-not-exist) error = %v, want ErrNotFound", err)
		}
	})
}
