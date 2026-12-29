package volume

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestExplicitCommitROAndGCProtection(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "explicit-commit-ro"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/v1.txt", []byte("commit-1"), WritePathOptions{})
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/dirty.txt", []byte("uncommitted"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(dirty) error = %v", err)
	}

	if _, err := env.store.acquireMountInfo(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		CommitID: c1.ID,
		Mode:     MountModeRW,
		HolderID: "sb-rw-commit",
	}); !errors.Is(err, ErrReadOnly) {
		t.Errorf("acquireMountInfo(CommitID, RW) error = %v, want ErrReadOnly", err)
	}
	if _, err := env.store.acquireMountInfo(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		CommitID: c1.ID,
		Mode:     MountModeRO,
		HolderID: "sb-both",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("acquireMountInfo(Branch+CommitID) error = %v, want ErrInvalidInput", err)
	}

	info, err := env.store.acquireMountInfo(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		CommitID: c1.ID,
		Mode:     MountModeRO,
		HolderID: "sb-ro-c1",
		TTL:      30 * time.Second,
	})
	if err != nil {
		t.Fatalf("acquireMountInfo(CommitID, RO) error = %v", err)
	}
	if info.mount.Mode != MountModeRO || info.mount.Branch != "" || info.mount.CommitID != c1.ID || info.mount.PinnedTreeID != c1.TreeID {
		t.Errorf("explicit commit mount = %+v, want RO, Branch=\"\", CommitID=%s, PinnedTreeID=%s", info.mount, c1.ID, c1.TreeID)
	}
	if _, err := env.store.heartbeatMount(ctx, info.mount.ID, 40*time.Second); err != nil {
		t.Errorf("heartbeatMount() error = %v", err)
	}
	mounts, err := env.store.ListMounts(ctx, vol.ID)
	if err != nil || len(mounts) != 1 || mounts[0].CommitID != c1.ID || mounts[0].Branch != "" {
		t.Errorf("ListMounts() = (%+v, %v), want 1 commit mount on %s", mounts, err, c1.ID)
	}

	if _, err := env.store.ResetBranch(ctx, vol.ID, "main", string(c0.ID), ResetBranchOptions{Prune: true}); err != nil {
		t.Fatalf("ResetBranch(main, c0, Prune=true) with mounted c1 error = %v", err)
	}
	if _, err := env.store.GetCommit(ctx, vol.ID, c1.ID); err != nil {
		t.Errorf("GetCommit(c1) while mounted RO error = %v, want GC protection", err)
	}
	env.assertLayerExists(t, c1.TreeID)

	if err := env.store.releaseMount(ctx, info.mount.ID); err != nil {
		t.Fatalf("releaseMount() error = %v", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "main", string(c0.ID), ResetBranchOptions{Prune: true}); err != nil {
		t.Fatalf("ResetBranch(main, c0, Prune=true) after release error = %v", err)
	}
	if _, err := env.store.GetCommit(ctx, vol.ID, c1.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetCommit(c1) after release+prune error = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, c1.TreeID)
}

func TestWriteFileDeletePathRWMountGuardAndCommitBranch(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "vol-commit-branch"})

	rwInfo, err := env.store.acquireMountInfo(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-rw-guard",
		TTL:      30 * time.Second,
	})
	if err != nil {
		t.Fatalf("acquireMountInfo(rw) error = %v", err)
	}
	activeMount, found, err := env.store.GetActiveBranchRWMount(ctx, vol.ID, "")
	if err != nil || !found || activeMount.ID != rwInfo.mount.ID {
		t.Fatalf("GetActiveBranchRWMount(\"\") = (%+v, %v, %v), want found %s", activeMount, found, err, rwInfo.mount.ID)
	}
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/x.txt", []byte("blocked"), WritePathOptions{}); !errors.Is(err, ErrMountActive) {
		t.Errorf("WriteFile while RW mounted error = %v, want ErrMountActive", err)
	}
	if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/x.txt"); !errors.Is(err, ErrMountActive) {
		t.Errorf("DeletePath while RW mounted error = %v, want ErrMountActive", err)
	}
	if _, err := env.store.CommitBranch(ctx, vol.ID, "main", CommitOptions{Message: "blocked"}); !errors.Is(err, ErrMountActive) {
		t.Errorf("CommitBranch while RW mounted error = %v, want ErrMountActive", err)
	}

	if err := env.store.releaseMount(ctx, rwInfo.mount.ID); err != nil {
		t.Fatalf("releaseMount() error = %v", err)
	}
	if _, found, err := env.store.GetActiveBranchRWMount(ctx, vol.ID, "main"); err != nil || found {
		t.Errorf("GetActiveBranchRWMount after release = (%v, %v), want (false, nil)", found, err)
	}

	cEmpty, err := env.store.CommitBranch(ctx, vol.ID, "", CommitOptions{Message: "clean-empty"})
	if err != nil {
		t.Fatalf("CommitBranch(clean default branch) error = %v", err)
	}
	if !slices.Equal(cEmpty.ParentIDs, []CommitID{c0.ID}) || cEmpty.ID == c0.ID {
		t.Errorf("cEmpty = %+v, want parent %s", cEmpty, c0.ID)
	}

	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/u.txt", []byte("upper-only"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(/u.txt) error = %v", err)
	}
	cUpper, err := env.store.CommitBranch(ctx, vol.ID, "", CommitOptions{Message: "seal-upper", Author: "dev"})
	if err != nil {
		t.Fatalf("CommitBranch(dirty default branch) error = %v", err)
	}
	env.assertFileContent(t, vol.ID, string(cUpper.ID), "/u.txt", "upper-only")
}

func TestDirtyUpperBlocksMergeAndCreateBranchAndResetReclaims(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "vol-dirty-guards"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/base.txt", []byte("base"), WritePathOptions{})
	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	env.mustWriteFile(t, vol.ID, "feat", "/feat.txt", []byte("feat"), WritePathOptions{})

	brDirty, err := env.store.WriteFile(ctx, vol.ID, "main", "/dirty.txt", []byte("dirty"), WritePathOptions{})
	if err != nil {
		t.Fatalf("WriteFile(main dirty) error = %v", err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "from-dirty", "main"); !errors.Is(err, ErrUpperDirty) {
		t.Errorf("CreateBranch(from dirty branch) error = %v, want ErrUpperDirty", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "from-commit", string(c1.ID)); err != nil {
		t.Errorf("CreateBranch(from commit id) error = %v, want nil", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{}); !errors.Is(err, ErrUpperDirty) {
		t.Errorf("Merge(dirty target) error = %v, want ErrUpperDirty", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "feat", "main", MergeOptions{}); !errors.Is(err, ErrUpperDirty) {
		t.Errorf("Merge(dirty source) error = %v, want ErrUpperDirty", err)
	}
	if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feat", "/feat.txt", MergeOptions{}); !errors.Is(err, ErrUpperDirty) {
		t.Errorf("MergeSubpath(dirty target) error = %v, want ErrUpperDirty", err)
	}

	brReset, err := env.store.ResetBranch(ctx, vol.ID, "main", "main", ResetBranchOptions{})
	if err != nil {
		t.Fatalf("ResetBranch(main, main) error = %v", err)
	}
	if brReset.HasUncommittedUpper || brReset.UpperTreeID != "" || brReset.CommitID != c1.ID {
		t.Errorf("ResetBranch(main, main) = %+v, want clean commit %s", brReset, c1.ID)
	}
	env.assertLayerMissing(t, brDirty.UpperTreeID)
	env.assertNotExist(t, vol.ID, "main", "/dirty.txt")

	brFeatDirty, err := env.store.WriteFile(ctx, vol.ID, "feat", "/feat-dirty.txt", []byte("fd"), WritePathOptions{})
	if err != nil {
		t.Fatalf("WriteFile(feat dirty) error = %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); err != nil {
		t.Fatalf("DeleteBranch(dirty feat) error = %v", err)
	}
	env.assertLayerMissing(t, brFeatDirty.UpperTreeID)

	rwInfo, err := env.store.acquireMountInfo(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-merge-guard",
		TTL:      30 * time.Second,
	})
	if err != nil {
		t.Fatalf("acquireMountInfo(rw) error = %v", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "main", string(c0.ID), MergeOptions{}); !errors.Is(err, ErrMountActive) {
		t.Errorf("Merge(RW mounted target) error = %v, want ErrMountActive", err)
	}
	if err := env.store.releaseMount(ctx, rwInfo.mount.ID); err != nil {
		t.Fatalf("releaseMount() error = %v", err)
	}
}
