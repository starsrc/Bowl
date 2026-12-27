package volume

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

func TestOpenBlockMountRequiresConfiguration(t *testing.T) {
	env := newTestEnv(t)
	vol, _ := env.createVolume(t, CreateOptions{Name: "no-block-cfg"})

	_, err := env.store.OpenBlockMount(t.Context(), AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     MountModeRW,
		HolderID: "sb-1",
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Errorf("OpenBlockMount() without BlockDataDir error = %v, want ErrInvalidInput", err)
	}
}

func assertBlockFSPaths(t *testing.T, label string, dev io.ReaderAt, present, absent []string) {
	t.Helper()
	parsed, err := ext4blk.ReadFS(dev)
	if err != nil {
		t.Fatalf("ReadFS(%s) error = %v", label, err)
	}
	for _, p := range present {
		if _, ok := parsed.ByPath[p]; !ok {
			t.Errorf("ReadFS(%s).ByPath[%q] missing, want present", label, p)
		}
	}
	for _, p := range absent {
		if _, ok := parsed.ByPath[p]; ok {
			t.Errorf("ReadFS(%s).ByPath[%q] present, want absent", label, p)
		}
	}
}

func assertBlockDirRemoved(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%s) error = %v, want os.ErrNotExist", dir, err)
	}
}

func assertBlockBranchHead(t *testing.T, env *testEnv, volID VolumeID, want CommitID) {
	t.Helper()
	br, err := env.store.GetBranch(t.Context(), volID, "main")
	if err != nil {
		t.Fatalf("GetBranch(main) error = %v", err)
	}
	if br.CommitID != want {
		t.Errorf("GetBranch(main).CommitID = %s, want %s", br.CommitID, want)
	}
}

func mustBlockSnapshot(t *testing.T, bm *BlockMount) *BlockSnapshot {
	t.Helper()
	snap, err := bm.Snapshot()
	if err != nil {
		t.Fatalf("BlockMount.Snapshot() error = %v", err)
	}
	return snap
}

func TestBlockMountEphemeralCloseROCommitAndQuota(t *testing.T) {
	const diskSize = int64(128 << 20)
	env := newBlockTestEnv(t, diskSize)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "blk-ephemeral"})
	if vol.Quota.MaxBytes != diskSize {
		t.Fatalf("vol.Quota.MaxBytes = %d, want %d", vol.Quota.MaxBytes, diskSize)
	}

	bm1 := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRW, HolderID: "sb-1", TTL: 30 * time.Second})
	if bm1.ReadOnly() {
		t.Errorf("bm1.ReadOnly() = true, want false")
	}
	if got := bm1.BaseCommitID(); got != c0.ID {
		t.Errorf("bm1.BaseCommitID() = %s, want %s", got, c0.ID)
	}
	if got := bm1.BaseLayerID(); got != c0.LayerID {
		t.Errorf("bm1.BaseLayerID() = %s, want %s", got, c0.LayerID)
	}
	if got := bm1.ID(); got != "sb-1" {
		t.Errorf("bm1.ID() = %q, want %q", got, "sb-1")
	}
	bm1DeltaDir := env.store.mountDeltaDir(vol.ID, bm1.Mount().ID)
	if _, err := os.Stat(bm1DeltaDir); err != nil {
		t.Fatalf("os.Stat(%s) for active RW mount error = %v, want nil", bm1DeltaDir, err)
	}

	sbOrig := make([]byte, 4096)
	if _, err := bm1.ReadAt(sbOrig, 0); err != nil {
		t.Fatalf("bm1.ReadAt(0) error = %v", err)
	}
	writeSyntheticExt4ToBlockMount(t, bm1, map[string][]byte{"a.txt": []byte("hello-a")})
	if err := bm1.Close(ctx); err != nil {
		t.Fatalf("bm1.Close() error = %v", err)
	}
	if err := bm1.Close(ctx); err != nil {
		t.Errorf("second bm1.Close() error = %v, want nil", err)
	}
	assertBlockDirRemoved(t, bm1DeltaDir)
	assertBlockBranchHead(t, env, vol.ID, c0.ID)

	bmRO := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRO, HolderID: "sb-ro", TTL: 30 * time.Second})
	if !bmRO.ReadOnly() {
		t.Errorf("bmRO.ReadOnly() = false, want true")
	}
	assertBlockDirRemoved(t, env.store.mountDeltaDir(vol.ID, bmRO.Mount().ID))
	sbRO := make([]byte, 4096)
	if _, err := bmRO.ReadAt(sbRO, 0); err != nil {
		t.Fatalf("bmRO.ReadAt(0) error = %v", err)
	}
	if !bytes.Equal(sbRO, sbOrig) {
		t.Errorf("bmRO.ReadAt(0) sees discarded writes from closed RW mount")
	}
	assertBlockFSPaths(t, "bmRO", bmRO, nil, []string{"/a.txt"})
	if _, err := bmRO.WriteAt([]byte("x"), 0); !errors.Is(err, ErrReadOnly) {
		t.Errorf("bmRO.WriteAt() error = %v, want ErrReadOnly", err)
	}
	if err := bmRO.Discard(0, 4096); !errors.Is(err, ErrReadOnly) {
		t.Errorf("bmRO.Discard() error = %v, want ErrReadOnly", err)
	}
	if _, err := bmRO.Snapshot(); !errors.Is(err, ErrReadOnly) {
		t.Errorf("bmRO.Snapshot() error = %v, want ErrReadOnly", err)
	}
	if err := bmRO.Close(ctx); err != nil {
		t.Fatalf("bmRO.Close() error = %v", err)
	}

	bm2 := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRW, HolderID: "sb-2", TTL: 30 * time.Second})
	bm2DeltaDir := env.store.mountDeltaDir(vol.ID, bm2.Mount().ID)
	assertBlockFSPaths(t, "bm2", bm2, nil, []string{"/a.txt"})
	if _, err := bm2.Heartbeat(ctx, 45*time.Second); err != nil {
		t.Fatalf("bm2.Heartbeat() error = %v", err)
	}

	writeSyntheticExt4ToBlockMount(t, bm2, map[string][]byte{
		"a.txt": []byte("hello-a"),
		"b.txt": []byte("hello-b"),
	})
	c1, err := bm2.Commit(ctx, mustBlockSnapshot(t, bm2), CommitOptions{Message: "commit a+b", Author: "vm"})
	if err != nil {
		t.Fatalf("bm2.Commit(a+b) error = %v", err)
	}
	if got := bm2.BaseCommitID(); got != c1.ID {
		t.Errorf("bm2.BaseCommitID() after Commit = %s, want %s", got, c1.ID)
	}
	if got := bm2.BaseLayerID(); got != c1.LayerID {
		t.Errorf("bm2.BaseLayerID() after Commit = %s, want %s", got, c1.LayerID)
	}
	env.assertFileContent(t, vol.ID, "main", "/a.txt", "hello-a")
	env.assertFileContent(t, vol.ID, "main", "/b.txt", "hello-b")

	writeSyntheticExt4ToBlockMount(t, bm2, map[string][]byte{
		"a.txt": []byte("hello-a"),
		"b.txt": []byte("hello-b"),
		"c.txt": []byte("hello-c"),
	})
	if _, err := env.store.UpdateQuota(ctx, vol.ID, Quota{MaxBytes: diskSize, MaxFiles: 2}); err != nil {
		t.Fatalf("UpdateQuota(MaxFiles=2) error = %v", err)
	}
	snapQuota := mustBlockSnapshot(t, bm2)
	if _, err := bm2.Commit(ctx, snapQuota, CommitOptions{Message: "over quota"}); !errors.Is(err, ErrQuotaExceeded) {
		t.Errorf("bm2.Commit(over quota) error = %v, want ErrQuotaExceeded", err)
	}
	if err := bm2.AbortSnapshot(snapQuota); err != nil {
		t.Fatalf("bm2.AbortSnapshot(quota) error = %v", err)
	}

	if _, err := env.store.UpdateQuota(ctx, vol.ID, Quota{MaxBytes: diskSize, MaxFiles: 100}); err != nil {
		t.Fatalf("UpdateQuota(restore) error = %v", err)
	}
	c2, err := bm2.Commit(ctx, mustBlockSnapshot(t, bm2), CommitOptions{Message: "commit c2"})
	if err != nil {
		t.Fatalf("bm2.Commit(c2) error = %v", err)
	}
	env.assertFileContent(t, vol.ID, string(c2.ID), "/a.txt", "hello-a")
	env.assertFileContent(t, vol.ID, string(c2.ID), "/b.txt", "hello-b")
	env.assertFileContent(t, vol.ID, string(c2.ID), "/c.txt", "hello-c")

	writeSyntheticExt4ToBlockMount(t, bm2, map[string][]byte{
		"a.txt": []byte("hello-a"),
		"b.txt": []byte("hello-b"),
		"c.txt": []byte("hello-c"),
		"d.txt": []byte("uncommitted-d"),
	})
	if err := bm2.Close(ctx); err != nil {
		t.Fatalf("bm2.Close() error = %v", err)
	}
	assertBlockDirRemoved(t, bm2DeltaDir)
	assertBlockBranchHead(t, env, vol.ID, c2.ID)
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/d.txt"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ReadFile(main, /d.txt) error = %v, want ErrNotFound", err)
	}

	bmRO2 := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRO, HolderID: "sb-ro-2", TTL: 30 * time.Second})
	assertBlockFSPaths(t, "bmRO2", bmRO2, []string{"/a.txt", "/b.txt", "/c.txt"}, []string{"/d.txt"})
}

type midReplayFailLayerStore struct {
	*layer.Store
	failAfter atomic.Int32
	creates   atomic.Int32
	err       error
}

func (m *midReplayFailLayerStore) CreateFile(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error) {
	if limit := m.failAfter.Load(); limit > 0 {
		if m.creates.Add(1) > limit {
			return layer.Attr{}, m.err
		}
	}
	return m.Store.CreateFile(ctx, id, dirIno, name, meta)
}

func TestBlockMountCommitReplayFailureLeavesBranchCleanAndRetryable(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "blk-issue-340"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/base.txt", []byte("base-v1"), WritePathOptions{Message: "seed base"})

	bm := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRW, HolderID: "sb-340-1", TTL: 30 * time.Second})
	workDir := env.store.mountDeltaDir(vol.ID, bm.Mount().ID)
	assertBlockFSPaths(t, "bm", bm, []string{"/base.txt"}, nil)

	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
		"base.txt":  []byte("base-v1"),
		"file1.txt": []byte("one"),
		"file2.txt": []byte("two"),
		"file3.txt": []byte("three"),
	})

	injectedErr := errors.New("injected mid-replay failure")
	wrapped := &midReplayFailLayerStore{Store: env.layers, err: injectedErr}
	wrapped.failAfter.Store(1)
	env.store.layers = wrapped
	t.Cleanup(func() { env.store.layers = env.layers })

	ok := t.Run("mid-replay failure leaves branch clean", func(t *testing.T) {
		layersBefore := env.countLayers(t)
		snap := mustBlockSnapshot(t, bm)
		if _, err := bm.Commit(ctx, snap, CommitOptions{Message: "will-fail-mid-replay"}); !errors.Is(err, injectedErr) {
			t.Errorf("Commit(mid-replay fail) error = %v, want %v", err, injectedErr)
		}
		if err := bm.AbortSnapshot(snap); err != nil {
			t.Fatalf("AbortSnapshot(mid-replay fail) error = %v", err)
		}
		if got := wrapped.creates.Load(); got < 2 {
			t.Errorf("CreateFile calls = %d, want >= 2 (replay must fail mid-way)", got)
		}
		assertBlockBranchHead(t, env, vol.ID, c1.ID)
		if got := bm.BaseCommitID(); got != c1.ID {
			t.Errorf("bm.BaseCommitID() = %s, want %s", got, c1.ID)
		}
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("countLayers() after mid-replay fail = %d, want %d (leaked temp layer)", got, layersBefore)
		}
		for _, p := range []string{"/file1.txt", "/file2.txt", "/file3.txt"} {
			env.assertNotExist(t, vol.ID, "main", p)
		}
	})
	ok = ok && t.Run("retry succeeds", func(t *testing.T) {
		wrapped.failAfter.Store(0)
		snap := mustBlockSnapshot(t, bm)
		c2, err := bm.Commit(ctx, snap, CommitOptions{Message: "retry-succeeds"})
		if err != nil {
			_ = bm.AbortSnapshot(snap)
			t.Fatalf("Commit(retry) error = %v", err)
		}
		if got := bm.BaseCommitID(); got != c2.ID {
			t.Errorf("bm.BaseCommitID() after retry = %s, want %s", got, c2.ID)
		}
		for _, f := range []struct{ path, want string }{
			{"/base.txt", "base-v1"},
			{"/file1.txt", "one"},
			{"/file2.txt", "two"},
			{"/file3.txt", "three"},
		} {
			env.assertFileContent(t, vol.ID, "main", f.path, f.want)
		}
	})
	ok = ok && t.Run("failure before close then remount", func(t *testing.T) {
		writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{
			"base.txt":  []byte("base-v1"),
			"file1.txt": []byte("one"),
			"file2.txt": []byte("two"),
			"file3.txt": []byte("three"),
			"file4.txt": []byte("four"),
			"file5.txt": []byte("five"),
		})
		wrapped.creates.Store(0)
		wrapped.failAfter.Store(1)
		layersBefore := env.countLayers(t)
		snap := mustBlockSnapshot(t, bm)
		if _, err := bm.Commit(ctx, snap, CommitOptions{Message: "fail-before-destroy"}); !errors.Is(err, injectedErr) {
			t.Errorf("Commit(fail #2) error = %v, want %v", err, injectedErr)
		}
		if err := bm.AbortSnapshot(snap); err != nil {
			t.Fatalf("AbortSnapshot(fail #2) error = %v", err)
		}
		wrapped.failAfter.Store(0)
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("countLayers() after fail #2 = %d, want %d", got, layersBefore)
		}
		if err := bm.Close(ctx); err != nil {
			t.Fatalf("bm.Close() after fail #2 error = %v", err)
		}
		assertBlockDirRemoved(t, workDir)

		bmRemount := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRW, HolderID: "sb-340-remount", TTL: 30 * time.Second})
		assertBlockFSPaths(t, "bmRemount", bmRemount,
			[]string{"/base.txt", "/file1.txt", "/file2.txt", "/file3.txt"},
			[]string{"/file4.txt", "/file5.txt"})

		env.mustWriteFile(t, vol.ID, "main", "/concurrent.txt", []byte("moved"), WritePathOptions{})
		writeSyntheticExt4ToBlockMount(t, bmRemount, map[string][]byte{
			"base.txt":  []byte("base-v1"),
			"file1.txt": []byte("one"),
			"file2.txt": []byte("two"),
			"file3.txt": []byte("three"),
			"stale.txt": []byte("should-not-replay"),
		})
		layersBeforeConflict := env.countLayers(t)
		snapConflict := mustBlockSnapshot(t, bmRemount)
		if _, err := bmRemount.Commit(ctx, snapConflict, CommitOptions{Message: "stale-head"}); !errors.Is(err, ErrConflict) {
			t.Errorf("Commit(stale branch head) error = %v, want ErrConflict", err)
		}
		if err := bmRemount.AbortSnapshot(snapConflict); err != nil {
			t.Fatalf("AbortSnapshot(conflict) error = %v", err)
		}
		if got := env.countLayers(t); got != layersBeforeConflict {
			t.Errorf("countLayers() after fail-fast ErrConflict = %d, want %d", got, layersBeforeConflict)
		}
		if err := bmRemount.Close(ctx); err != nil {
			t.Fatalf("bmRemount.Close() error = %v", err)
		}
	})
	if !ok {
		return
	}
	t.Run("DeleteVolume removes delta dir", func(t *testing.T) {
		volDeltaDir := env.store.volumeDeltaDir(vol.ID)
		if err := os.MkdirAll(filepath.Join(volDeltaDir, "mnt-crash-remnant"), 0o755); err != nil {
			t.Fatalf("MkdirAll(remnant) error = %v", err)
		}
		if err := env.store.DeleteVolume(ctx, vol.ID); err != nil {
			t.Fatalf("DeleteVolume() error = %v", err)
		}
		assertBlockDirRemoved(t, volDeltaDir)
	})
}

func TestBlockMountCloseRacesCommitAndHeartbeat(t *testing.T) {
	env := newBlockTestEnv(t, 128<<20)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "blk-close-race"})
	bm := env.openBlockMount(t, AcquireMountOptions{VolumeID: vol.ID, Branch: "main", Mode: MountModeRW, HolderID: "sb-close-race", TTL: 30 * time.Second})
	workDir := env.store.mountDeltaDir(vol.ID, bm.Mount().ID)
	writeSyntheticExt4ToBlockMount(t, bm, map[string][]byte{"a.txt": []byte("race-a")})
	snap := mustBlockSnapshot(t, bm)

	var (
		wg           sync.WaitGroup
		commit       Commit
		commitErr    error
		heartbeatErr error
	)
	heartbeating := make(chan struct{})
	wg.Go(func() {
		commit, commitErr = bm.Commit(ctx, snap, CommitOptions{Message: "racing commit"})
	})
	wg.Go(func() {
		for first := true; ; first = false {
			_, err := bm.Heartbeat(ctx, 30*time.Second)
			if first {
				close(heartbeating)
			}
			if err != nil {
				heartbeatErr = err
				return
			}
		}
	})
	<-heartbeating
	closeErr := bm.Close(ctx)
	wg.Wait()

	if closeErr != nil {
		t.Errorf("Close() racing Commit/Heartbeat error = %v, want nil", closeErr)
	}
	if !errors.Is(heartbeatErr, ErrNotFound) {
		t.Errorf("Heartbeat() loop terminal error = %v, want ErrNotFound", heartbeatErr)
	}
	switch {
	case commitErr == nil:
		if commit.ID == "" || commit.ID == c0.ID {
			t.Errorf("Commit() racing Close = %+v, want a new commit", commit)
		}
		if got := bm.BaseCommitID(); got != commit.ID {
			t.Errorf("BaseCommitID() = %s, want %s", got, commit.ID)
		}
		assertBlockBranchHead(t, env, vol.ID, commit.ID)
		env.assertFileContent(t, vol.ID, string(commit.ID), "/a.txt", "race-a")
	case errors.Is(commitErr, ErrUpperClosed):
		assertBlockBranchHead(t, env, vol.ID, c0.ID)
	default:
		t.Errorf("Commit() racing Close error = %v, want nil or ErrUpperClosed", commitErr)
	}

	if _, err := bm.Heartbeat(ctx, 30*time.Second); !errors.Is(err, ErrNotFound) {
		t.Errorf("Heartbeat() after Close error = %v, want ErrNotFound", err)
	}
	assertBlockDirRemoved(t, workDir)
	if err := bm.Close(ctx); err != nil {
		t.Errorf("second Close() error = %v, want nil", err)
	}
	if _, err := bm.Commit(ctx, snap, CommitOptions{Message: "after close"}); !errors.Is(err, ErrUpperClosed) {
		t.Errorf("Commit() after Close error = %v, want ErrUpperClosed", err)
	}
}
