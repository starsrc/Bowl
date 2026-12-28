package volume

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestBlockMountFlushSnapshotVisibleAndDynamicSynthesis(t *testing.T) {
	const diskSize = int64(128 << 20)
	env := newBlockTestEnv(t, diskSize)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "blk-upper-flush"})

	bm1 := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Mode:     MountModeRW,
		HolderID: "sb-flush-1",
		TTL:      30 * time.Second,
	})
	if bm1.Mount().Branch != "main" {
		t.Fatalf("OpenBlockMount(Branch=\"\") resolved branch = %q, want %q", bm1.Mount().Branch, "main")
	}

	emptySnap := mustBlockSnapshot(t, bm1)
	if err := bm1.FlushSnapshot(ctx, emptySnap); err != nil {
		t.Fatalf("FlushSnapshot(empty) error = %v", err)
	}
	brClean, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) error = %v", err)
	}
	if brClean.HasUncommittedUpper || brClean.UpperLayerID != "" {
		t.Errorf("branch after empty FlushSnapshot = %+v, want clean upper", brClean)
	}

	writeSyntheticExt4ToBlockMount(t, bm1, map[string][]byte{
		"alpha.txt": []byte("alpha-v1"),
		"beta.txt":  []byte("beta-v1"),
	})
	if err := bm1.FlushSnapshot(ctx, mustBlockSnapshot(t, bm1)); err != nil {
		t.Fatalf("FlushSnapshot(1) error = %v", err)
	}

	br1, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) after flush 1 error = %v", err)
	}
	if !br1.HasUncommittedUpper || br1.UpperLayerID == "" || br1.CommitID != c0.ID {
		t.Fatalf("branch after flush 1 = %+v, want dirty upper on commit %s", br1, c0.ID)
	}
	if br1.UpperBytes != int64(len("alpha-v1")+len("beta-v1")) || br1.UpperFiles != 2 {
		t.Errorf("br1 upper usage = (bytes=%d, files=%d), want (15, 2)", br1.UpperBytes, br1.UpperFiles)
	}
	env.assertCacheMissing(t, br1.UpperLayerID)

	env.assertFileContent(t, vol.ID, "main", "/alpha.txt", "alpha-v1")
	env.assertFileContent(t, vol.ID, "main", "/beta.txt", "beta-v1")
	env.assertNotExist(t, vol.ID, string(c0.ID), "/alpha.txt")

	entries, err := env.store.ReadDir(ctx, vol.ID, "main", "/")
	if err != nil || len(entries) != 2 {
		t.Errorf("ReadDir(main, /) = (%+v, %v), want 2 entries", entries, err)
	}
	diffs, err := env.store.Diff(ctx, vol.ID, string(c0.ID), "main", "/")
	if err != nil || len(diffs) != 2 {
		t.Errorf("Diff(c0, main) = (%+v, %v), want 2 diffs", diffs, err)
	}

	writeSyntheticExt4ToBlockMount(t, bm1, map[string][]byte{
		"alpha.txt": []byte("alpha-v2"),
		"beta.txt":  []byte("beta-v1"),
		"gamma.txt": []byte("gamma-v1"),
	})
	if err := bm1.FlushSnapshot(ctx, mustBlockSnapshot(t, bm1)); err != nil {
		t.Fatalf("FlushSnapshot(2) error = %v", err)
	}
	br2, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) after flush 2 error = %v", err)
	}
	if br2.UpperLayerID == br1.UpperLayerID {
		t.Errorf("second flush kept same UpperLayerID %s", br2.UpperLayerID)
	}
	env.assertLayerMissing(t, br1.UpperLayerID)
	env.assertFileContent(t, vol.ID, "main", "/alpha.txt", "alpha-v2")
	env.assertFileContent(t, vol.ID, "main", "/gamma.txt", "gamma-v1")

	if err := bm1.Close(ctx); err != nil {
		t.Fatalf("bm1.Close() error = %v", err)
	}

	imgTotalBefore, _ := env.store.imgCache.Stats()
	bm2 := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Mode:     MountModeRW,
		HolderID: "sb-flush-2",
		TTL:      30 * time.Second,
	})
	imgTotalAfter, _ := env.store.imgCache.Stats()
	if imgTotalAfter != imgTotalBefore {
		t.Errorf("ImageCache total changed on transient mount: %d -> %d", imgTotalBefore, imgTotalAfter)
	}
	assertBlockFSPaths(t, "bm2-transient-synth", bm2, []string{"/alpha.txt", "/beta.txt", "/gamma.txt"}, nil)

	writeSyntheticExt4ToBlockMount(t, bm2, map[string][]byte{
		"alpha.txt": []byte("alpha-v2"),
		"beta.txt":  []byte("beta-v1"),
		"gamma.txt": []byte("gamma-v1"),
		"delta.txt": []byte("delta-v1"),
	})
	c1, err := bm2.Commit(ctx, mustBlockSnapshot(t, bm2), CommitOptions{Message: "commit-synthesized", Author: "tester"})
	if err != nil {
		t.Fatalf("bm2.Commit() error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) {
		t.Errorf("c1.ParentIDs = %v, want [%s]", c1.ParentIDs, c0.ID)
	}
	env.assertCacheExists(t, c1.LayerID)
	brCommitted, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) after commit error = %v", err)
	}
	if brCommitted.HasUncommittedUpper || brCommitted.UpperLayerID != "" || brCommitted.CommitID != c1.ID {
		t.Errorf("branch after commit = %+v, want clean commit %s", brCommitted, c1.ID)
	}
	if err := bm2.Close(ctx); err != nil {
		t.Fatalf("bm2.Close() error = %v", err)
	}

	env.assertLayerMissing(t, br2.UpperLayerID)
	if got := env.countLayers(t); got != 2 {
		t.Errorf("countLayers() after close = %d, want 2 (c0 + c1)", got)
	}
	env.assertFileContent(t, vol.ID, string(c1.ID), "/delta.txt", "delta-v1")
}

func TestBlockMountExplicitCommitROAndGCProtection(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "blk-explicit-commit"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/v1.txt", []byte("commit-1"), WritePathOptions{})
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/dirty.txt", []byte("uncommitted"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(dirty) error = %v", err)
	}

	if _, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		CommitID: c1.ID,
		Mode:     MountModeRW,
		HolderID: "sb-rw-commit",
	}); !errors.Is(err, ErrReadOnly) {
		t.Errorf("OpenBlockMount(CommitID, RW) error = %v, want ErrReadOnly", err)
	}
	if _, err := env.store.OpenBlockMount(ctx, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		CommitID: c1.ID,
		Mode:     MountModeRO,
		HolderID: "sb-both",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("OpenBlockMount(Branch+CommitID) error = %v, want ErrInvalidInput", err)
	}

	bmCommit := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		CommitID: c1.ID,
		Mode:     MountModeRO,
		HolderID: "sb-ro-c1",
		TTL:      30 * time.Second,
	})
	if !bmCommit.ReadOnly() || bmCommit.Mount().Branch != "" || bmCommit.Mount().CommitID != c1.ID || bmCommit.Mount().PinnedLayerID != c1.LayerID {
		t.Errorf("explicit commit mount = %+v, want RO, Branch=\"\", CommitID=%s, PinnedLayerID=%s", bmCommit.Mount(), c1.ID, c1.LayerID)
	}
	assertBlockFSPaths(t, "bmCommit", bmCommit, []string{"/v1.txt"}, []string{"/dirty.txt"})
	if _, err := bmCommit.Heartbeat(ctx, 40*time.Second); err != nil {
		t.Errorf("bmCommit.Heartbeat() error = %v", err)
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
	env.assertLayerExists(t, c1.LayerID)

	if err := bmCommit.Close(ctx); err != nil {
		t.Fatalf("bmCommit.Close() error = %v", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "main", string(c0.ID), ResetBranchOptions{Prune: true}); err != nil {
		t.Fatalf("ResetBranch(main, c0, Prune=true) after close error = %v", err)
	}
	if _, err := env.store.GetCommit(ctx, vol.ID, c1.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetCommit(c1) after close+prune error = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, c1.LayerID)
}

func TestConcurrentROLatestPinningOldUpperDuringRWFlush(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-ro-pin-upper"})

	bmRW := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-rw",
		TTL:      30 * time.Second,
	})
	writeSyntheticExt4ToBlockMount(t, bmRW, map[string][]byte{"v1.txt": []byte("pinned-v1-content")})
	if err := bmRW.FlushSnapshot(ctx, mustBlockSnapshot(t, bmRW)); err != nil {
		t.Fatalf("FlushSnapshot(U1) error = %v", err)
	}
	br1, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(U1) error = %v", err)
	}
	u1 := br1.UpperLayerID

	bmRO := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRO,
		HolderID: "sb-ro-latest",
		TTL:      30 * time.Second,
	})
	if bmRO.Mount().PinnedLayerID != u1 {
		t.Fatalf("bmRO.PinnedLayerID = %s, want %s", bmRO.Mount().PinnedLayerID, u1)
	}
	assertBlockFSPaths(t, "bmRO-before-swap", bmRO, []string{"/v1.txt"}, nil)

	writeSyntheticExt4ToBlockMount(t, bmRW, map[string][]byte{"v2.txt": []byte("swapped-v2")})
	if err := bmRW.FlushSnapshot(ctx, mustBlockSnapshot(t, bmRW)); err != nil {
		t.Fatalf("FlushSnapshot(U2) error = %v", err)
	}
	br2, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(U2) error = %v", err)
	}
	u2 := br2.UpperLayerID

	writeSyntheticExt4ToBlockMount(t, bmRW, map[string][]byte{"v3.txt": []byte("swapped-v3")})
	if err := bmRW.FlushSnapshot(ctx, mustBlockSnapshot(t, bmRW)); err != nil {
		t.Fatalf("FlushSnapshot(U3) error = %v", err)
	}

	env.assertLayerExists(t, u1)
	env.assertLayerMissing(t, u2)
	assertBlockFSPaths(t, "bmRO-after-swaps", bmRO, []string{"/v1.txt"}, []string{"/v2.txt", "/v3.txt"})

	if err := bmRO.Close(ctx); err != nil {
		t.Fatalf("bmRO.Close() error = %v", err)
	}
	env.assertLayerMissing(t, u1)

	if err := bmRW.Close(ctx); err != nil {
		t.Fatalf("bmRW.Close() error = %v", err)
	}
}

func TestFlushSnapshotMidFailureZeroPollutionAndRetryable(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-flush-fail"})
	bm := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-flush-fail",
		TTL:      30 * time.Second,
	})

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{"good.txt": []byte("good-v1")})
	if err := bm.FlushSnapshot(ctx, mustBlockSnapshot(t, bm)); err != nil {
		t.Fatalf("FlushSnapshot(good) error = %v", err)
	}
	brGood, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(good) error = %v", err)
	}
	manifestFile := filepath.Join(env.store.mountDeltaDir(vol.ID, bm.Mount().ID), lastManifestFileName)
	goodManifestBytes, err := os.ReadFile(manifestFile)
	if err != nil {
		t.Fatalf("ReadFile(last.manifest.zst) error = %v", err)
	}

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"good.txt":  []byte("good-v1"),
		"retry.txt": []byte("retry-payload"),
	})

	injectedErr := errors.New("injected flush batch error")
	wrapped := &midReplayFailLayerStore{Store: env.layers, err: injectedErr}
	wrapped.failAfter.Store(1)
	env.store.layers = wrapped
	t.Cleanup(func() { env.store.layers = env.layers })

	layersBefore := env.countLayers(t)
	if err := bm.FlushSnapshot(ctx, mustBlockSnapshot(t, bm)); !errors.Is(err, injectedErr) {
		t.Fatalf("FlushSnapshot(injected fail) error = %v, want %v", err, injectedErr)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Errorf("countLayers() after failed FlushSnapshot = %d, want %d", got, layersBefore)
	}
	brAfterFail, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(after fail) error = %v", err)
	}
	if brAfterFail.UpperLayerID != brGood.UpperLayerID {
		t.Errorf("UpperLayerID changed on failed flush: %s -> %s", brGood.UpperLayerID, brAfterFail.UpperLayerID)
	}
	afterManifestBytes, err := os.ReadFile(manifestFile)
	if err != nil {
		t.Fatalf("ReadFile(manifest after fail) error = %v", err)
	}
	assertBytesEqual(t, "last.manifest.zst unchanged", afterManifestBytes, goodManifestBytes)

	mRow, err := env.store.queries.GetMount(ctx, string(bm.Mount().ID))
	if err != nil {
		t.Fatalf("GetMount() error = %v", err)
	}
	if mRow.StagingLayerID != "" {
		t.Errorf("mount.StagingLayerID after failed flush = %q, want empty", mRow.StagingLayerID)
	}

	wrapped.failAfter.Store(0)
	if err := bm.FlushSnapshot(ctx, mustBlockSnapshot(t, bm)); err != nil {
		t.Fatalf("FlushSnapshot(retry) error = %v", err)
	}
	env.assertFileContent(t, vol.ID, "main", "/good.txt", "good-v1")
	env.assertFileContent(t, vol.ID, "main", "/retry.txt", "retry-payload")
}

func TestFlushSnapshotLeaseExpiryFencingAndOrphanStagingReclaim(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	env.store.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		curTime = curTime.Add(d)
	}

	vol, c0 := env.createVolume(t, CreateOptions{Name: "blk-lease-fencing"})
	bm := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-fenced",
		TTL:      10 * time.Second,
	})
	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{"stale.txt": []byte("should-fail")})

	advance(20 * time.Second)
	layersBefore := env.countLayers(t)
	if err := bm.FlushSnapshot(ctx, mustBlockSnapshot(t, bm)); !errors.Is(err, ErrNotFound) {
		t.Errorf("FlushSnapshot(expired lease) error = %v, want ErrNotFound", err)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Errorf("countLayers() after fenced flush = %d, want %d", got, layersBefore)
	}
	env.assertNotExist(t, vol.ID, "main", "/stale.txt")

	orphanLayer, err := env.layers.Clone(ctx, c0.LayerID)
	if err != nil {
		t.Fatalf("layers.Clone(orphan) error = %v", err)
	}
	if _, err := env.pool.Exec(ctx, `UPDATE volume.mounts SET staging_layer_id = $1 WHERE id = $2`, string(orphanLayer.ID), string(bm.Mount().ID)); err != nil {
		t.Fatalf("inject crash orphan staging_layer_id: %v", err)
	}

	bmNew := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-replacement",
		TTL:      30 * time.Second,
	})
	env.assertLayerMissing(t, orphanLayer.ID)
	if err := bmNew.Close(ctx); err != nil {
		t.Fatalf("bmNew.Close() error = %v", err)
	}
	if err := bm.Close(ctx); err != nil {
		t.Fatalf("bm.Close() error = %v", err)
	}
}

func TestWriteFileDeletePathRWMountGuardAndCommitBranch(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "vol-commit-branch"})

	bm := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-rw-guard",
		TTL:      30 * time.Second,
	})
	activeMount, found, err := env.store.GetActiveBranchRWMount(ctx, vol.ID, "")
	if err != nil || !found || activeMount.ID != bm.Mount().ID {
		t.Fatalf("GetActiveBranchRWMount(\"\") = (%+v, %v, %v), want found %s", activeMount, found, err, bm.Mount().ID)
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

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{"flushed.txt": []byte("already-flushed")})
	if err := bm.FlushSnapshot(ctx, mustBlockSnapshot(t, bm)); err != nil {
		t.Fatalf("FlushSnapshot error = %v", err)
	}
	cNilSnap, err := bm.Commit(ctx, nil, CommitOptions{Message: "commit-without-new-snap"})
	if err != nil {
		t.Fatalf("bm.Commit(nil snap) error = %v", err)
	}
	env.assertFileContent(t, vol.ID, string(cNilSnap.ID), "/flushed.txt", "already-flushed")

	if err := bm.Close(ctx); err != nil {
		t.Fatalf("bm.Close() error = %v", err)
	}
	if _, found, err := env.store.GetActiveBranchRWMount(ctx, vol.ID, "main"); err != nil || found {
		t.Errorf("GetActiveBranchRWMount after close = (%v, %v), want (false, nil)", found, err)
	}

	cEmpty, err := env.store.CommitBranch(ctx, vol.ID, "", CommitOptions{Message: "clean-empty"})
	if err != nil {
		t.Fatalf("CommitBranch(clean default branch) error = %v", err)
	}
	if !slices.Equal(cEmpty.ParentIDs, []CommitID{cNilSnap.ID}) || cEmpty.ID == c0.ID {
		t.Errorf("cEmpty = %+v, want parent %s", cEmpty, cNilSnap.ID)
	}

	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/u.txt", []byte("upper-only"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(/u.txt) error = %v", err)
	}
	cUpper, err := env.store.CommitBranch(ctx, vol.ID, "", CommitOptions{Message: "seal-upper", Author: "dev"})
	if err != nil {
		t.Fatalf("CommitBranch(dirty default branch) error = %v", err)
	}
	env.assertFileContent(t, vol.ID, string(cUpper.ID), "/u.txt", "upper-only")
	env.assertCacheExists(t, cUpper.LayerID)
}

func TestDirtyUpperBlocksMergeAndCreateBranchAndResetReclaims(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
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
	if brReset.HasUncommittedUpper || brReset.UpperLayerID != "" || brReset.CommitID != c1.ID {
		t.Errorf("ResetBranch(main, main) = %+v, want clean commit %s", brReset, c1.ID)
	}
	env.assertLayerMissing(t, brDirty.UpperLayerID)
	env.assertNotExist(t, vol.ID, "main", "/dirty.txt")

	brFeatDirty, err := env.store.WriteFile(ctx, vol.ID, "feat", "/feat-dirty.txt", []byte("fd"), WritePathOptions{})
	if err != nil {
		t.Fatalf("WriteFile(feat dirty) error = %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); err != nil {
		t.Fatalf("DeleteBranch(dirty feat) error = %v", err)
	}
	env.assertLayerMissing(t, brFeatDirty.UpperLayerID)

	bmRW := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-merge-guard",
		TTL:      30 * time.Second,
	})
	if _, err := env.store.Merge(ctx, vol.ID, "main", string(c0.ID), MergeOptions{}); !errors.Is(err, ErrMountActive) {
		t.Errorf("Merge(RW mounted target) error = %v, want ErrMountActive", err)
	}
	if err := bmRW.Close(ctx); err != nil {
		t.Fatalf("bmRW.Close() error = %v", err)
	}
}

func TestBlockMountActiveDirtyBytesAndThresholdCallback(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-dirty-cb"})
	bm := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-dirty-cb",
		TTL:      30 * time.Second,
	})

	if got := bm.ActiveDirtyBytes(); got != 0 {
		t.Fatalf("initial ActiveDirtyBytes() = %d, want 0", got)
	}
	var fired atomic.Int32
	bm.SetDirtyThresholdCallback(8192, func() {
		fired.Add(1)
	})
	buf := make([]byte, 4096)
	if _, err := bm.WriteAt(buf, 0); err != nil {
		t.Fatalf("WriteAt(0) error = %v", err)
	}
	if got := bm.ActiveDirtyBytes(); got != 4096 {
		t.Errorf("ActiveDirtyBytes() after 1 block = %d, want 4096", got)
	}
	if fired.Load() != 0 {
		t.Errorf("callback fired below threshold")
	}
	if _, err := bm.WriteAt(buf, 4096); err != nil {
		t.Fatalf("WriteAt(4096) error = %v", err)
	}
	if got := bm.ActiveDirtyBytes(); got != 8192 {
		t.Errorf("ActiveDirtyBytes() after 2 blocks = %d, want 8192", got)
	}
	if fired.Load() == 0 {
		t.Errorf("callback did not fire at threshold")
	}
	snap := mustBlockSnapshot(t, bm)
	if got := bm.ActiveDirtyBytes(); got != 0 {
		t.Errorf("ActiveDirtyBytes() after Snapshot = %d, want 0", got)
	}
	if err := bm.AbortSnapshot(snap); err != nil {
		t.Fatalf("AbortSnapshot error = %v", err)
	}
	if got := bm.ActiveDirtyBytes(); got != 8192 {
		t.Errorf("ActiveDirtyBytes() after AbortSnapshot = %d, want 8192", got)
	}
}

func TestBlockMountNoOpFlushAfterCommitDoesNotCreatePhantomUpper(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-noop-flush-after-commit"})
	bm := env.openBlockMount(t, AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-noop-flush",
		TTL:      30 * time.Second,
	})

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"hello.txt": []byte("world"),
	})
	c1, err := bm.Commit(ctx, mustBlockSnapshot(t, bm), CommitOptions{Message: "c1", Author: "tester"})
	if err != nil {
		t.Fatalf("bm.Commit() error = %v", err)
	}

	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := bm.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("bm.ReadAt(superblock) error = %v", err)
	}
	binary.LittleEndian.PutUint32(sbBuf[48:52], binary.LittleEndian.Uint32(sbBuf[48:52])+1)
	if _, err := bm.WriteAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("bm.WriteAt(superblock) error = %v", err)
	}

	snap := mustBlockSnapshot(t, bm)
	if snap.DirtyLBACount() == 0 {
		t.Fatalf("expected DirtyLBACount() > 0 after superblock write")
	}
	if err := bm.FlushSnapshot(ctx, snap); err != nil {
		t.Fatalf("bm.FlushSnapshot(noop superblock) error = %v", err)
	}

	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) error = %v", err)
	}
	if br.HasUncommittedUpper || br.UpperLayerID != "" || br.CommitID != c1.ID {
		t.Fatalf("branch after no-op FlushSnapshot = %+v, want clean upper on commit %s", br, c1.ID)
	}
	if got := env.countLayers(t); got != 2 {
		t.Errorf("countLayers() = %d, want 2 (c0 + c1; unused staging layer must be reclaimed)", got)
	}

	if err := bm.Close(ctx); err != nil {
		t.Fatalf("bm.Close() error = %v", err)
	}

	childBr, err := env.store.CreateBranch(ctx, vol.ID, "child-after-commit", "main")
	if err != nil {
		t.Fatalf("CreateBranch(main -> child-after-commit) error = %v, want nil (no ErrUpperDirty)", err)
	}
	if childBr.CommitID != c1.ID || childBr.HasUncommittedUpper {
		t.Errorf("child branch = %+v, want clean commit %s", childBr, c1.ID)
	}
	env.assertFileContent(t, vol.ID, "child-after-commit", "/hello.txt", "world")
}
