package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func newLayerCacheTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnv(t, withDefaultMaxBytes(128<<20))
}

func (e *testEnv) mustBuildLayerCache(t *testing.T, req layerCacheBuildRequest) (layerCacheEntry, layerCacheBuildMode) {
	t.Helper()
	entry, mode, err := e.store.buildLayerCache(t.Context(), req)
	if err != nil {
		t.Fatalf("buildLayerCache(%+v) error = %v", req, err)
	}
	return entry, mode
}

func (e *testEnv) mustCloneSealed(t *testing.T, parent layer.LayerID, mutate func(child layer.LayerID)) layer.LayerID {
	t.Helper()
	ctx := t.Context()
	child, err := e.layers.Clone(ctx, parent)
	if err != nil {
		t.Fatalf("Clone(%s) error = %v", parent, err)
	}
	if mutate != nil {
		mutate(child.ID)
	}
	if _, err := e.layers.Seal(ctx, child.ID); err != nil {
		t.Fatalf("Seal(%s) error = %v", child.ID, err)
	}
	return child.ID
}

func (e *testEnv) assertObjectDeleted(t *testing.T, label string, key objectstore.ObjectKey) {
	t.Helper()
	if _, err := e.objects.ReadAt(t.Context(), key, nil, 0); !errors.Is(err, objectstore.ErrNotFound) {
		t.Errorf("ReadAt(%s object %s) error = %v, want objectstore.ErrNotFound", label, key, err)
	}
}

func (e *testEnv) assertNoLayerCacheRows(t *testing.T) {
	t.Helper()
	for _, table := range []string{"volume.layer_cache_object_refs", "volume.layer_cache_pending_object_deletes"} {
		if n := e.countRows(t, table); n != 0 {
			t.Errorf("count(%s) = %d, want 0", table, n)
		}
	}
}

func writeLayerCacheExt4Image(t *testing.T, bundle *ext4meta.Bundle) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cached.ext4")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("os.Create(%s) error = %v", path, err)
	}
	defer f.Close()
	if err := f.Truncate(bundle.DiskSizeBytes); err != nil {
		t.Fatalf("Truncate(%d) error = %v", bundle.DiskSizeBytes, err)
	}
	for _, mb := range bundle.MetaBlocks {
		if _, err := f.WriteAt(mb.Data, int64(mb.LBA)*ext4meta.BlockSize); err != nil {
			t.Fatalf("WriteAt(meta lba=%d) error = %v", mb.LBA, err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(%s) error = %v", path, err)
	}
	return path
}

func TestLayerCacheBuildRejectsInvalidRequests(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	unsealed, err := env.layers.Create(t.Context())
	if err != nil {
		t.Fatalf("layers.Create() error = %v", err)
	}

	var nilCtx context.Context
	tests := []struct {
		name    string
		ctx     context.Context
		layerID layer.LayerID
		wantErr error
	}{
		{name: "nil context", ctx: nilCtx, layerID: "l1", wantErr: ErrNilContext},
		{name: "empty layer", ctx: t.Context(), layerID: "", wantErr: ErrInvalidInput},
		{name: "missing layer", ctx: t.Context(), layerID: "missing-layer", wantErr: layer.ErrNotFound},
		{name: "unsealed layer", ctx: t.Context(), layerID: unsealed.ID, wantErr: layer.ErrNotSealed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := env.store.buildLayerCache(tt.ctx, layerCacheBuildRequest{LayerID: tt.layerID}); !errors.Is(err, tt.wantErr) {
				t.Errorf("buildLayerCache(%q) error = %v, want %v", tt.layerID, err, tt.wantErr)
			}
		})
	}
}

func TestLayerCacheBuildFullHitAndLoad(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()

	baseID := env.createBaseLayer(t)
	entry, mode := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: baseID})
	if mode != layerCacheBuildModeFull {
		t.Errorf("buildLayerCache(base) mode = %q, want %q", mode, layerCacheBuildModeFull)
	}
	if entry.LayerID != baseID {
		t.Errorf("entry.LayerID = %q, want %q", entry.LayerID, baseID)
	}
	if entry.Ext4DiskSizeBytes != 128<<20 {
		t.Errorf("entry.Ext4DiskSizeBytes = %d, want %d", entry.Ext4DiskSizeBytes, 128<<20)
	}
	if entry.InodeCount == 0 {
		t.Errorf("entry.InodeCount = 0, want > 0")
	}

	gotEntry, err := env.store.loadLayerCache(ctx, baseID)
	if err != nil {
		t.Fatalf("loadLayerCache(base) error = %v", err)
	}
	if gotEntry.LayerID != entry.LayerID || gotEntry.RawMetaBytes != entry.RawMetaBytes {
		t.Errorf("loadLayerCache(base) = %+v, want %+v", gotEntry, entry)
	}

	hitEntry, hitMode := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: baseID})
	if hitMode != layerCacheBuildModeHit {
		t.Errorf("buildLayerCache(base again) mode = %q, want %q", hitMode, layerCacheBuildModeHit)
	}
	if !slices.Equal(hitEntry.RawMetaExtents, entry.RawMetaExtents) {
		t.Errorf("buildLayerCache(base again) RawMetaExtents = %v, want %v", hitEntry.RawMetaExtents, entry.RawMetaExtents)
	}

	wantTree, err := env.layers.ExportTree(ctx, baseID)
	if err != nil {
		t.Fatalf("ExportTree(base) error = %v", err)
	}
	if gotTree := env.loadRawTree(t, baseID); !reflect.DeepEqual(gotTree, wantTree) {
		t.Errorf("loadRawTree(base) = %+v, want %+v", gotTree, wantTree)
	}

	bundle, err := env.store.loadExt4Meta(ctx, baseID)
	if err != nil {
		t.Fatalf("loadExt4Meta(base) error = %v", err)
	}
	if bundle.DiskSizeBytes != 128<<20 {
		t.Errorf("bundle.DiskSizeBytes = %d, want %d", bundle.DiskSizeBytes, 128<<20)
	}
	if len(bundle.DataRuns) == 0 {
		t.Fatalf("len(bundle.DataRuns) = 0, want > 0")
	}

	buf := make([]byte, bundle.DataRuns[0].ValidBytes)
	n, err := env.layers.ReadExtent(ctx, bundle.DataRuns[0].Extent, buf, 0)
	if err != nil {
		t.Fatalf("ReadExtent(DataRuns[0]) error = %v", err)
	}
	if n != len(buf) {
		t.Errorf("ReadExtent(DataRuns[0]) n = %d, want %d", n, len(buf))
	}
	if want := "hello-bowl-config"; string(buf) != want {
		t.Errorf("ReadExtent(DataRuns[0]) data = %q, want %q", buf, want)
	}

	t.Run("fsck", func(t *testing.T) {
		fsckBin, err := exec.LookPath("fsck.ext4")
		if err != nil {
			t.Skipf("fsck.ext4 not available: %v", err)
		}
		imgPath := writeLayerCacheExt4Image(t, bundle)
		if out, err := exec.CommandContext(t.Context(), fsckBin, "-fn", imgPath).CombinedOutput(); err != nil {
			t.Errorf("fsck.ext4 -fn %s error = %v, output:\n%s", imgPath, err, out)
		}
	})
}

func TestLayerCacheBuildSameTreeFullSharePartialShareAndDeleteGC(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()

	layerA := env.createBaseLayer(t)
	entryA, modeA := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: layerA, DiskSizeBytes: 128 << 20})
	if modeA != layerCacheBuildModeFull {
		t.Fatalf("buildLayerCache(A) mode = %q, want %q", modeA, layerCacheBuildModeFull)
	}

	layerB := env.mustCloneSealed(t, layerA, nil)
	entryB, modeB := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: layerB, ParentLayerID: layerA, DiskSizeBytes: 128 << 20})
	if modeB != layerCacheBuildModeShared {
		t.Errorf("buildLayerCache(B) mode = %q, want %q", modeB, layerCacheBuildModeShared)
	}
	if !slices.Equal(entryB.RawMetaExtents, entryA.RawMetaExtents) {
		t.Errorf("entryB.RawMetaExtents = %v, want %v (shared with A)", entryB.RawMetaExtents, entryA.RawMetaExtents)
	}
	if !slices.Equal(entryB.Ext4MetaExtents, entryA.Ext4MetaExtents) {
		t.Errorf("entryB.Ext4MetaExtents = %v, want %v (shared with A)", entryB.Ext4MetaExtents, entryA.Ext4MetaExtents)
	}

	if err := env.store.deleteLayerCache(ctx, layerA); err != nil {
		t.Fatalf("deleteLayerCache(A) error = %v", err)
	}
	env.assertCacheMissing(t, layerA)
	env.loadRawTree(t, layerB)
	if _, err := env.store.loadExt4Meta(ctx, layerB); err != nil {
		t.Errorf("loadExt4Meta(B) after deleteLayerCache(A) error = %v", err)
	}

	layerC := env.mustCloneSealed(t, layerB, nil)
	entryC, modeC := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: layerC, ParentLayerID: layerB, DiskSizeBytes: 256 << 20})
	if modeC != layerCacheBuildModeSharedRaw {
		t.Errorf("buildLayerCache(C) mode = %q, want %q", modeC, layerCacheBuildModeSharedRaw)
	}
	if !slices.Equal(entryC.RawMetaExtents, entryB.RawMetaExtents) {
		t.Errorf("entryC.RawMetaExtents = %v, want %v (shared with B)", entryC.RawMetaExtents, entryB.RawMetaExtents)
	}
	if slices.Equal(entryC.Ext4MetaExtents, entryB.Ext4MetaExtents) {
		t.Errorf("entryC.Ext4MetaExtents = %v, want new extents distinct from B for 256MiB", entryC.Ext4MetaExtents)
	}
	if entryC.Ext4DiskSizeBytes != 256<<20 {
		t.Errorf("entryC.Ext4DiskSizeBytes = %d, want %d", entryC.Ext4DiskSizeBytes, 256<<20)
	}

	if err := env.store.deleteLayerCache(ctx, layerB); err != nil {
		t.Fatalf("deleteLayerCache(B) error = %v", err)
	}
	env.assertObjectDeleted(t, "B unshared ext4", entryB.Ext4MetaExtents[0].Key)
	env.loadRawTree(t, layerC)

	if err := env.store.deleteLayerCache(ctx, layerC); err != nil {
		t.Fatalf("deleteLayerCache(C) error = %v", err)
	}
	if err := env.store.deleteLayerCache(ctx, layerC); err != nil {
		t.Errorf("deleteLayerCache(C) second call error = %v, want nil", err)
	}
	env.assertObjectDeleted(t, "shared raw", entryC.RawMetaExtents[0].Key)
	env.assertObjectDeleted(t, "C ext4", entryC.Ext4MetaExtents[0].Key)
	env.assertNoLayerCacheRows(t)
}

func TestLayerCacheBuildIncrementalDeltaAndParentObjectMissingFallback(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()

	layerA := env.createBaseLayer(t)
	entryA, _ := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: layerA})

	layerB := env.mustCloneSealed(t, layerA, func(id layer.LayerID) {
		etcAttr, err := env.layers.Lookup(ctx, id, layer.RootIno, "etc")
		if err != nil {
			t.Fatalf("Lookup(etc) error = %v", err)
		}
		cfgAttr, err := env.layers.Lookup(ctx, id, etcAttr.Ino, "config.txt")
		if err != nil {
			t.Fatalf("Lookup(config.txt) error = %v", err)
		}
		if _, err := env.layers.WriteFile(ctx, id, cfgAttr.Ino, bytes.NewReader([]byte("updated-in-B-content"))); err != nil {
			t.Fatalf("WriteFile(config.txt) error = %v", err)
		}
		if err := env.layers.SetXattr(ctx, id, cfgAttr.Ino, "user.ver", []byte("2")); err != nil {
			t.Fatalf("SetXattr(config.txt) error = %v", err)
		}
		if err := env.layers.Unlink(ctx, id, layer.RootIno, "fifo0"); err != nil {
			t.Fatalf("Unlink(fifo0) error = %v", err)
		}
		varDir, err := env.layers.Mkdir(ctx, id, layer.RootIno, "var", layer.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir(var) error = %v", err)
		}
		logFile, err := env.layers.CreateFile(ctx, id, varDir.Ino, "app.log", layer.CreateMeta{Mode: 0o600})
		if err != nil {
			t.Fatalf("CreateFile(app.log) error = %v", err)
		}
		if _, err := env.layers.WriteFile(ctx, id, logFile.Ino, bytes.NewReader([]byte("log-line-1\n"))); err != nil {
			t.Fatalf("WriteFile(app.log) error = %v", err)
		}
	})

	_, modeB := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: layerB, ParentLayerID: layerA})
	if modeB != layerCacheBuildModeIncremental {
		t.Errorf("buildLayerCache(B) mode = %q, want %q", modeB, layerCacheBuildModeIncremental)
	}
	wantB, err := env.layers.ExportTree(ctx, layerB)
	if err != nil {
		t.Fatalf("ExportTree(B) error = %v", err)
	}
	if gotB := env.loadRawTree(t, layerB); !reflect.DeepEqual(gotB, wantB) {
		t.Errorf("loadRawTree(B) = %+v, want %+v", gotB, wantB)
	}
	bundleB, err := env.store.loadExt4Meta(ctx, layerB)
	if err != nil {
		t.Fatalf("loadExt4Meta(B) error = %v", err)
	}
	bPaths := bundleB.BaseManifest.ByPath()
	if bPaths["/var/app.log"] == nil {
		t.Errorf("BaseManifest(B)[/var/app.log] = nil, want entry")
	}
	if bPaths["/fifo0"] != nil {
		t.Errorf("BaseManifest(B)[/fifo0] = %+v, want nil", bPaths["/fifo0"])
	}

	if err := env.objects.Delete(ctx, entryA.RawMetaExtents[0].Key); err != nil {
		t.Fatalf("objects.Delete(A raw meta) error = %v", err)
	}
	layerC := env.mustCloneSealed(t, layerA, func(id layer.LayerID) {
		if _, err := env.layers.CreateFile(ctx, id, layer.RootIno, "fallback.txt", layer.CreateMeta{Mode: 0o644}); err != nil {
			t.Fatalf("CreateFile(fallback.txt) error = %v", err)
		}
	})
	if _, modeC := env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: layerC, ParentLayerID: layerA}); modeC != layerCacheBuildModeFull {
		t.Errorf("buildLayerCache(C) mode = %q, want %q", modeC, layerCacheBuildModeFull)
	}
}

func TestLayerCacheConcurrentDeleteParentAndBuildChildNoUAF(t *testing.T) {
	env := newLayerCacheTestEnv(t)

	for iter := range 12 {
		t.Run(fmt.Sprintf("iter%d", iter), func(t *testing.T) {
			ctx := t.Context()
			parentID := env.createBaseLayer(t)
			env.mustBuildLayerCache(t, layerCacheBuildRequest{LayerID: parentID, DiskSizeBytes: 128 << 20})
			childID := env.mustCloneSealed(t, parentID, func(id layer.LayerID) {
				if iter%2 == 0 {
					return
				}
				if _, err := env.layers.CreateFile(ctx, id, layer.RootIno, fmt.Sprintf("f_%d", iter), layer.CreateMeta{Mode: 0o644}); err != nil {
					t.Fatalf("CreateFile(f_%d) error = %v", iter, err)
				}
			})

			start := make(chan struct{})
			delErr := make(chan error, 1)
			buildErr := make(chan error, 1)
			var wg sync.WaitGroup
			t.Cleanup(wg.Wait)
			wg.Go(func() {
				<-start
				delErr <- env.store.deleteLayerCache(ctx, parentID)
			})
			wg.Go(func() {
				<-start
				_, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: childID, ParentLayerID: parentID, DiskSizeBytes: 128 << 20})
				buildErr <- err
			})
			close(start)
			wg.Wait()

			if err := <-delErr; err != nil {
				t.Errorf("deleteLayerCache(parent) error = %v", err)
			}
			if err := <-buildErr; err != nil {
				t.Fatalf("buildLayerCache(child) error = %v", err)
			}
			env.loadRawTree(t, childID)
			if _, err := env.store.loadExt4Meta(ctx, childID); err != nil {
				t.Errorf("loadExt4Meta(child) error = %v", err)
			}
			if err := env.store.deleteLayerCache(ctx, childID); err != nil {
				t.Errorf("deleteLayerCache(child) error = %v", err)
			}
		})
	}

	env.assertNoLayerCacheRows(t)
}

func TestLayerCacheConcurrentSingleflightSameLayer(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()
	layerID := env.createBaseLayer(t)

	type result struct {
		entry layerCacheEntry
		err   error
	}
	const workers = 8
	start := make(chan struct{})
	results := make(chan result, workers)
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	for range workers {
		wg.Go(func() {
			<-start
			e, _, err := env.store.buildLayerCache(ctx, layerCacheBuildRequest{LayerID: layerID})
			results <- result{entry: e, err: err}
		})
	}
	close(start)
	wg.Wait()
	close(results)

	var first []objectstore.Extent
	i := 0
	for r := range results {
		switch {
		case r.err != nil:
			t.Errorf("worker result %d: buildLayerCache() error = %v", i, r.err)
		case first == nil:
			first = r.entry.RawMetaExtents
		case !slices.Equal(r.entry.RawMetaExtents, first):
			t.Errorf("worker result %d: RawMetaExtents = %v, want %v", i, r.entry.RawMetaExtents, first)
		}
		i++
	}
	if err := env.store.deleteLayerCache(ctx, layerID); err != nil {
		t.Fatalf("deleteLayerCache() error = %v", err)
	}
	if n := env.countRows(t, "volume.layer_cache_object_refs"); n != 0 {
		t.Errorf("count(volume.layer_cache_object_refs) = %d, want 0", n)
	}
}

func TestSyncLayerCacheChainAndIncrementalBuild(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "sync-cache-chain"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/f1.txt", []byte("one"), WritePathOptions{})
	c2 := env.mustWriteFile(t, vol.ID, "main", "/f2.txt", []byte("two"), WritePathOptions{})

	tests := []struct {
		name       string
		commit     Commit
		wantParent layer.LayerID
	}{
		{name: "c0", commit: c0, wantParent: ""},
		{name: "c1", commit: c1, wantParent: c0.LayerID},
		{name: "c2", commit: c2, wantParent: c1.LayerID},
	}
	for _, tt := range tests {
		lc, err := env.store.loadLayerCache(ctx, tt.commit.LayerID)
		if err != nil {
			t.Errorf("loadLayerCache(%s) error = %v", tt.name, err)
			continue
		}
		if lc.ParentLayerID != tt.wantParent {
			t.Errorf("loadLayerCache(%s).ParentLayerID = %q, want %q", tt.name, lc.ParentLayerID, tt.wantParent)
		}
	}

	bundle, err := env.store.loadExt4Meta(ctx, c2.LayerID)
	if err != nil {
		t.Fatalf("loadExt4Meta(c2) error = %v", err)
	}
	c2Paths := bundle.BaseManifest.ByPath()
	for _, p := range []string{"/f1.txt", "/f2.txt"} {
		if c2Paths[p] == nil {
			t.Errorf("BaseManifest(c2)[%s] = nil, want entry", p)
		}
	}
}

func TestKeyedLocker(t *testing.T) {
	t.Run("zero value usable and entry deleted after unlock", func(t *testing.T) {
		var l keyedLocker[string]
		unlock := l.lock("a")
		if got := len(l.locks); got != 1 {
			t.Errorf("len(locks) while held = %d, want 1", got)
		}
		unlock()
		if got := len(l.locks); got != 0 {
			t.Errorf("len(locks) after unlock = %d, want 0", got)
		}
	})

	t.Run("different keys do not block", func(t *testing.T) {
		var l keyedLocker[string]
		unlockA := l.lock("a")
		unlockB := l.lock("b")
		if got := len(l.locks); got != 2 {
			t.Errorf("len(locks) = %d, want 2", got)
		}
		unlockB()
		unlockA()
		if got := len(l.locks); got != 0 {
			t.Errorf("len(locks) after unlocks = %d, want 0", got)
		}
	})

	t.Run("same key serializes", func(t *testing.T) {
		var l keyedLocker[string]
		refs := func() int {
			l.mu.Lock()
			defer l.mu.Unlock()
			if e, ok := l.locks["a"]; ok {
				return e.refs
			}
			return 0
		}

		unlock := l.lock("a")
		acquired := make(chan struct{})
		release := make(chan struct{})
		var wg sync.WaitGroup
		t.Cleanup(wg.Wait)
		t.Cleanup(func() {
			select {
			case <-release:
			default:
				close(release)
			}
		})
		wg.Go(func() {
			u := l.lock("a")
			close(acquired)
			<-release
			u()
		})

		for refs() != 2 {
			runtime.Gosched()
		}
		select {
		case <-acquired:
			t.Fatalf("second lock(a) acquired while first is held")
		default:
		}

		unlock()
		<-acquired
		if got := refs(); got != 1 {
			t.Errorf("refs after first unlock = %d, want 1", got)
		}
		close(release)
		wg.Wait()
		if got := len(l.locks); got != 0 {
			t.Errorf("len(locks) after last unlock = %d, want 0", got)
		}
	})

	t.Run("same key mutual exclusion under contention", func(t *testing.T) {
		var l keyedLocker[int]
		counter := 0
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				for range 100 {
					unlock := l.lock(1)
					counter++
					unlock()
				}
			})
		}
		wg.Wait()
		if counter != 1600 {
			t.Errorf("counter = %d, want 1600", counter)
		}
		if got := len(l.locks); got != 0 {
			t.Errorf("len(locks) after contention = %d, want 0", got)
		}
	})
}
