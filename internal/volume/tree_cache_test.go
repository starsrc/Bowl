package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func newLayerCacheTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnv(t, withDefaultMaxBytes(128<<20))
}

func (e *testEnv) mustBuildLayerCache(t *testing.T, req layerCacheBuildRequest) (treeCacheEntry, layerCacheBuildMode) {
	t.Helper()
	entry, mode, err := e.store.buildTreeCache(t.Context(), req)
	if err != nil {
		t.Fatalf("buildTreeCache(%+v) error = %v", req, err)
	}
	return entry, mode
}

func (e *testEnv) mustCloneSealed(t *testing.T, parent fstree.TreeID, mutate func(child fstree.TreeID)) fstree.TreeID {
	t.Helper()
	ctx := t.Context()
	child, err := e.trees.Clone(ctx, parent)
	if err != nil {
		t.Fatalf("Clone(%s) error = %v", parent, err)
	}
	if mutate != nil {
		mutate(child.ID)
	}
	if _, err := e.trees.Seal(ctx, child.ID); err != nil {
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
	for _, table := range []string{"volume.tree_cache_object_refs", "volume.tree_cache_pending_object_deletes"} {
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
	unsealed, err := env.trees.Create(t.Context())
	if err != nil {
		t.Fatalf("layers.Create() error = %v", err)
	}

	var nilCtx context.Context
	tests := []struct {
		name    string
		ctx     context.Context
		treeID fstree.TreeID
		wantErr error
	}{
		{name: "nil context", ctx: nilCtx, treeID: "l1", wantErr: ErrNilContext},
		{name: "empty layer", ctx: t.Context(), treeID: "", wantErr: ErrInvalidInput},
		{name: "missing layer", ctx: t.Context(), treeID: "missing-layer", wantErr: fstree.ErrNotFound},
		{name: "unsealed layer", ctx: t.Context(), treeID: unsealed.ID, wantErr: fstree.ErrNotSealed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := env.store.buildTreeCache(tt.ctx, layerCacheBuildRequest{TreeID: tt.treeID}); !errors.Is(err, tt.wantErr) {
				t.Errorf("buildTreeCache(%q) error = %v, want %v", tt.treeID, err, tt.wantErr)
			}
		})
	}
}

func TestLayerCacheBuildFullHitAndLoad(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()

	baseID := env.createBaseLayer(t)
	entry, mode := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: baseID})
	if mode != layerCacheBuildModeFull {
		t.Errorf("buildTreeCache(base) mode = %q, want %q", mode, layerCacheBuildModeFull)
	}
	if entry.TreeID != baseID {
		t.Errorf("entry.TreeID = %q, want %q", entry.TreeID, baseID)
	}
	if entry.Ext4DiskSizeBytes != 128<<20 {
		t.Errorf("entry.Ext4DiskSizeBytes = %d, want %d", entry.Ext4DiskSizeBytes, 128<<20)
	}
	if entry.InodeCount == 0 {
		t.Errorf("entry.InodeCount = 0, want > 0")
	}

	gotEntry, err := env.store.loadTreeCache(ctx, baseID)
	if err != nil {
		t.Fatalf("loadTreeCache(base) error = %v", err)
	}
	if gotEntry.TreeID != entry.TreeID || gotEntry.RawMetaBytes != entry.RawMetaBytes {
		t.Errorf("loadTreeCache(base) = %+v, want %+v", gotEntry, entry)
	}

	hitEntry, hitMode := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: baseID})
	if hitMode != layerCacheBuildModeHit {
		t.Errorf("buildTreeCache(base again) mode = %q, want %q", hitMode, layerCacheBuildModeHit)
	}
	if !slices.Equal(hitEntry.RawMetaExtents, entry.RawMetaExtents) {
		t.Errorf("buildTreeCache(base again) RawMetaExtents = %v, want %v", hitEntry.RawMetaExtents, entry.RawMetaExtents)
	}

	wantTree, err := env.trees.ExportTree(ctx, baseID)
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
	n, err := env.trees.ReadExtent(ctx, bundle.DataRuns[0].Extent, buf, 0)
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
	entryA, modeA := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: layerA, DiskSizeBytes: 128 << 20})
	if modeA != layerCacheBuildModeFull {
		t.Fatalf("buildTreeCache(A) mode = %q, want %q", modeA, layerCacheBuildModeFull)
	}

	layerB := env.mustCloneSealed(t, layerA, nil)
	entryB, modeB := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: layerB, ParentTreeID: layerA, DiskSizeBytes: 128 << 20})
	if modeB != layerCacheBuildModeShared {
		t.Errorf("buildTreeCache(B) mode = %q, want %q", modeB, layerCacheBuildModeShared)
	}
	if !slices.Equal(entryB.RawMetaExtents, entryA.RawMetaExtents) {
		t.Errorf("entryB.RawMetaExtents = %v, want %v (shared with A)", entryB.RawMetaExtents, entryA.RawMetaExtents)
	}
	if !slices.Equal(entryB.Ext4MetaExtents, entryA.Ext4MetaExtents) {
		t.Errorf("entryB.Ext4MetaExtents = %v, want %v (shared with A)", entryB.Ext4MetaExtents, entryA.Ext4MetaExtents)
	}

	if err := env.store.deleteTreeCache(ctx, layerA); err != nil {
		t.Fatalf("deleteTreeCache(A) error = %v", err)
	}
	env.assertCacheMissing(t, layerA)
	env.loadRawTree(t, layerB)
	if _, err := env.store.loadExt4Meta(ctx, layerB); err != nil {
		t.Errorf("loadExt4Meta(B) after deleteTreeCache(A) error = %v", err)
	}

	layerC := env.mustCloneSealed(t, layerB, nil)
	entryC, modeC := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: layerC, ParentTreeID: layerB, DiskSizeBytes: 256 << 20})
	if modeC != layerCacheBuildModeSharedRaw {
		t.Errorf("buildTreeCache(C) mode = %q, want %q", modeC, layerCacheBuildModeSharedRaw)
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

	if err := env.store.deleteTreeCache(ctx, layerB); err != nil {
		t.Fatalf("deleteTreeCache(B) error = %v", err)
	}
	env.assertObjectDeleted(t, "B unshared ext4", entryB.Ext4MetaExtents[0].Key)
	env.loadRawTree(t, layerC)

	if err := env.store.deleteTreeCache(ctx, layerC); err != nil {
		t.Fatalf("deleteTreeCache(C) error = %v", err)
	}
	if err := env.store.deleteTreeCache(ctx, layerC); err != nil {
		t.Errorf("deleteTreeCache(C) second call error = %v, want nil", err)
	}
	env.assertObjectDeleted(t, "shared raw", entryC.RawMetaExtents[0].Key)
	env.assertObjectDeleted(t, "C ext4", entryC.Ext4MetaExtents[0].Key)
	env.assertNoLayerCacheRows(t)
}

func TestLayerCacheBuildIncrementalDeltaAndParentObjectMissingFallback(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()

	layerA := env.createBaseLayer(t)
	entryA, _ := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: layerA})

	layerB := env.mustCloneSealed(t, layerA, func(id fstree.TreeID) {
		etcAttr, err := env.trees.Lookup(ctx, id, fstree.RootIno, "etc")
		if err != nil {
			t.Fatalf("Lookup(etc) error = %v", err)
		}
		cfgAttr, err := env.trees.Lookup(ctx, id, etcAttr.Ino, "config.txt")
		if err != nil {
			t.Fatalf("Lookup(config.txt) error = %v", err)
		}
		if _, err := env.trees.WriteFile(ctx, id, cfgAttr.Ino, bytes.NewReader([]byte("updated-in-B-content"))); err != nil {
			t.Fatalf("WriteFile(config.txt) error = %v", err)
		}
		if err := env.trees.SetXattr(ctx, id, cfgAttr.Ino, "user.ver", []byte("2")); err != nil {
			t.Fatalf("SetXattr(config.txt) error = %v", err)
		}
		if err := env.trees.Unlink(ctx, id, fstree.RootIno, "fifo0"); err != nil {
			t.Fatalf("Unlink(fifo0) error = %v", err)
		}
		varDir, err := env.trees.Mkdir(ctx, id, fstree.RootIno, "var", fstree.CreateMeta{Mode: 0o755})
		if err != nil {
			t.Fatalf("Mkdir(var) error = %v", err)
		}
		logFile, err := env.trees.CreateFile(ctx, id, varDir.Ino, "app.log", fstree.CreateMeta{Mode: 0o600})
		if err != nil {
			t.Fatalf("CreateFile(app.log) error = %v", err)
		}
		if _, err := env.trees.WriteFile(ctx, id, logFile.Ino, bytes.NewReader([]byte("log-line-1\n"))); err != nil {
			t.Fatalf("WriteFile(app.log) error = %v", err)
		}
	})

	_, modeB := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: layerB, ParentTreeID: layerA})
	if modeB != layerCacheBuildModeIncremental {
		t.Errorf("buildTreeCache(B) mode = %q, want %q", modeB, layerCacheBuildModeIncremental)
	}
	wantB, err := env.trees.ExportTree(ctx, layerB)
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
	layerC := env.mustCloneSealed(t, layerA, func(id fstree.TreeID) {
		if _, err := env.trees.CreateFile(ctx, id, fstree.RootIno, "fallback.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
			t.Fatalf("CreateFile(fallback.txt) error = %v", err)
		}
	})
	if _, modeC := env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: layerC, ParentTreeID: layerA}); modeC != layerCacheBuildModeFull {
		t.Errorf("buildTreeCache(C) mode = %q, want %q", modeC, layerCacheBuildModeFull)
	}
}

func TestLayerCacheConcurrentDeleteParentAndBuildChildNoUAF(t *testing.T) {
	env := newLayerCacheTestEnv(t)

	for iter := range 12 {
		t.Run(fmt.Sprintf("iter%d", iter), func(t *testing.T) {
			ctx := t.Context()
			parentID := env.createBaseLayer(t)
			env.mustBuildLayerCache(t, layerCacheBuildRequest{TreeID: parentID, DiskSizeBytes: 128 << 20})
			childID := env.mustCloneSealed(t, parentID, func(id fstree.TreeID) {
				if iter%2 == 0 {
					return
				}
				if _, err := env.trees.CreateFile(ctx, id, fstree.RootIno, fmt.Sprintf("f_%d", iter), fstree.CreateMeta{Mode: 0o644}); err != nil {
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
				delErr <- env.store.deleteTreeCache(ctx, parentID)
			})
			wg.Go(func() {
				<-start
				_, _, err := env.store.buildTreeCache(ctx, layerCacheBuildRequest{TreeID: childID, ParentTreeID: parentID, DiskSizeBytes: 128 << 20})
				buildErr <- err
			})
			close(start)
			wg.Wait()

			if err := <-delErr; err != nil {
				t.Errorf("deleteTreeCache(parent) error = %v", err)
			}
			if err := <-buildErr; err != nil {
				t.Fatalf("buildTreeCache(child) error = %v", err)
			}
			env.loadRawTree(t, childID)
			if _, err := env.store.loadExt4Meta(ctx, childID); err != nil {
				t.Errorf("loadExt4Meta(child) error = %v", err)
			}
			if err := env.store.deleteTreeCache(ctx, childID); err != nil {
				t.Errorf("deleteTreeCache(child) error = %v", err)
			}
		})
	}

	env.assertNoLayerCacheRows(t)
}

func TestLayerCacheConcurrentSingleflightSameLayer(t *testing.T) {
	env := newLayerCacheTestEnv(t)
	ctx := t.Context()
	treeID := env.createBaseLayer(t)

	type result struct {
		entry treeCacheEntry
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
			e, _, err := env.store.buildTreeCache(ctx, layerCacheBuildRequest{TreeID: treeID})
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
			t.Errorf("worker result %d: buildTreeCache() error = %v", i, r.err)
		case first == nil:
			first = r.entry.RawMetaExtents
		case !slices.Equal(r.entry.RawMetaExtents, first):
			t.Errorf("worker result %d: RawMetaExtents = %v, want %v", i, r.entry.RawMetaExtents, first)
		}
		i++
	}
	if err := env.store.deleteTreeCache(ctx, treeID); err != nil {
		t.Fatalf("deleteTreeCache() error = %v", err)
	}
	if n := env.countRows(t, "volume.tree_cache_object_refs"); n != 0 {
		t.Errorf("count(volume.tree_cache_object_refs) = %d, want 0", n)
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
		wantParent fstree.TreeID
	}{
		{name: "c0", commit: c0, wantParent: ""},
		{name: "c1", commit: c1, wantParent: c0.TreeID},
		{name: "c2", commit: c2, wantParent: c1.TreeID},
	}
	for _, tt := range tests {
		lc, err := env.store.loadTreeCache(ctx, tt.commit.TreeID)
		if err != nil {
			t.Errorf("loadTreeCache(%s) error = %v", tt.name, err)
			continue
		}
		if lc.ParentTreeID != tt.wantParent {
			t.Errorf("loadTreeCache(%s).ParentTreeID = %q, want %q", tt.name, lc.ParentTreeID, tt.wantParent)
		}
	}

	bundle, err := env.store.loadExt4Meta(ctx, c2.TreeID)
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

type stubObjectReader struct {
	objects             map[objectstore.ObjectKey][]byte
	maxReadChunk        int
	returnEOFAtExactEnd bool
	readAtCalls         int
	errOnKey            map[objectstore.ObjectKey]error
	onReadAt            func(call int, key objectstore.ObjectKey, off int64)
}

func (s *stubObjectReader) ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, objectstore.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.readAtCalls++
	if s.onReadAt != nil {
		s.onReadAt(s.readAtCalls, key, off)
	}
	if err := s.errOnKey[key]; err != nil {
		return 0, err
	}
	data, ok := s.objects[key]
	if !ok {
		return 0, objectstore.ErrNotFound
	}
	if off < 0 {
		return 0, objectstore.ErrOutOfRange
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	avail := len(data) - int(off)
	want := len(dst)
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}
	if s.maxReadChunk > 0 && want > s.maxReadChunk {
		want = s.maxReadChunk
		hitEOF = false
	}
	n := copy(dst[:want], data[off:off+int64(want)])
	if hitEOF || (s.returnEOFAtExactEnd && int(off)+n == len(data)) {
		return n, io.EOF
	}
	return n, nil
}

func TestExtentStreamReaderAndDecodeFromExtents(t *testing.T) {
	ctx := t.Context()

	t.Run("multi_extent_sequential_and_short_reads", func(t *testing.T) {
		objA := []byte("prefix-AAAAAAAAAA-tail")
		objB := []byte("xxBBBBBBBBBBBBBBBB")
		objC := []byte("0123456789CCCCC")
		stub := &stubObjectReader{
			objects: map[objectstore.ObjectKey][]byte{
				"obj-a": objA,
				"obj-b": objB,
				"obj-c": objC,
			},
			maxReadChunk:        3,
			returnEOFAtExactEnd: true,
		}
		extents := []objectstore.Extent{
			{Key: "obj-a", Offset: 0, Length: 0},
			{Key: "obj-a", Offset: 7, Length: 10},
			{Key: "obj-b", Offset: 0, Length: 0},
			{Key: "obj-b", Offset: 2, Length: 16},
			{Key: "obj-c", Offset: 10, Length: 5},
			{Key: "obj-c", Offset: 0, Length: 0},
		}
		want := append(append([]byte("AAAAAAAAAA"), []byte("BBBBBBBBBBBBBBBB")...), []byte("CCCCC")...)

		r1, err := newExtentStreamReader(ctx, stub, extents)
		if err != nil {
			t.Fatalf("newExtentStreamReader() error = %v", err)
		}
		got1, err := io.ReadAll(r1)
		if err != nil {
			t.Fatalf("io.ReadAll() error = %v", err)
		}
		if !bytes.Equal(got1, want) {
			t.Fatalf("io.ReadAll() = %q, want %q", got1, want)
		}

		r2, err := newExtentStreamReader(ctx, stub, extents)
		if err != nil {
			t.Fatalf("newExtentStreamReader() error = %v", err)
		}
		var got2 []byte
		buf := make([]byte, 7)
		for {
			n, readErr := r2.Read(buf)
			got2 = append(got2, buf[:n]...)
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				t.Fatalf("Read(7) error = %v", readErr)
			}
		}
		if !bytes.Equal(got2, want) {
			t.Fatalf("small-buf Read() = %q, want %q", got2, want)
		}
	})

	t.Run("empty_and_zero_length_extents", func(t *testing.T) {
		stub := &stubObjectReader{objects: map[objectstore.ObjectKey][]byte{"obj-a": []byte("abc")}}
		cases := []struct {
			name    string
			extents []objectstore.Extent
		}{
			{name: "nil", extents: nil},
			{name: "empty", extents: []objectstore.Extent{}},
			{name: "all_zero", extents: []objectstore.Extent{
				{Key: "obj-a", Offset: 0, Length: 0},
				{Key: "obj-a", Offset: 2, Length: 0},
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				r, err := newExtentStreamReader(ctx, stub, tc.extents)
				if err != nil {
					t.Fatalf("newExtentStreamReader(%s) error = %v", tc.name, err)
				}
				if n, err := r.Read(make([]byte, 8)); n != 0 || !errors.Is(err, io.EOF) {
					t.Fatalf("Read(%s) = (%d, %v), want (0, io.EOF)", tc.name, n, err)
				}
				if _, err := decodeFromExtents(ctx, stub, tc.extents, ext4meta.DecodeRawTree); !errors.Is(err, ErrIntegrityMismatch) {
					t.Fatalf("decodeFromExtents(%s) error = %v, want ErrIntegrityMismatch", tc.name, err)
				}
			})
		}
	})

	t.Run("zero_length_buffer_no_io", func(t *testing.T) {
		stub := &stubObjectReader{objects: map[objectstore.ObjectKey][]byte{"obj-a": []byte("abcdef")}}
		r, err := newExtentStreamReader(ctx, stub, []objectstore.Extent{{Key: "obj-a", Offset: 0, Length: 6}})
		if err != nil {
			t.Fatalf("newExtentStreamReader() error = %v", err)
		}
		if n, err := r.Read(nil); n != 0 || err != nil {
			t.Fatalf("Read(nil) = (%d, %v), want (0, nil)", n, err)
		}
		if n, err := r.Read([]byte{}); n != 0 || err != nil {
			t.Fatalf("Read(empty) = (%d, %v), want (0, nil)", n, err)
		}
		if stub.readAtCalls != 0 {
			t.Fatalf("readAtCalls after zero-len reads = %d, want 0", stub.readAtCalls)
		}
	})

	t.Run("validation_and_sticky_error", func(t *testing.T) {
		stub := &stubObjectReader{objects: map[objectstore.ObjectKey][]byte{"obj-a": []byte("abcdef")}}

		var nilCtx context.Context
		if _, err := newExtentStreamReader(nilCtx, stub, nil); !errors.Is(err, ErrNilContext) {
			t.Fatalf("newExtentStreamReader(nil ctx) error = %v, want ErrNilContext", err)
		}
		if _, err := newExtentStreamReader(ctx, nil, nil); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("newExtentStreamReader(nil store) error = %v, want ErrInvalidInput", err)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := newExtentStreamReader(canceledCtx, stub, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("newExtentStreamReader(canceled) error = %v, want context.Canceled", err)
		}

		badExtents := []struct {
			name        string
			extents     []objectstore.Extent
			alsoInvalid bool
		}{
			{name: "empty_key", extents: []objectstore.Extent{{Key: "", Offset: 0, Length: 1}}, alsoInvalid: true},
			{name: "bad_key", extents: []objectstore.Extent{{Key: "bad/key", Offset: 0, Length: 1}}, alsoInvalid: true},
			{name: "neg_offset", extents: []objectstore.Extent{{Key: "obj-a", Offset: -1, Length: 1}}},
			{name: "neg_length", extents: []objectstore.Extent{{Key: "obj-a", Offset: 0, Length: -1}}},
			{name: "range_overflow", extents: []objectstore.Extent{{Key: "obj-a", Offset: math.MaxInt64 - 3, Length: 10}}},
		}
		for _, tc := range badExtents {
			_, err := newExtentStreamReader(ctx, stub, tc.extents)
			if !errors.Is(err, ErrIntegrityMismatch) {
				t.Errorf("newExtentStreamReader(%s) error = %v, want ErrIntegrityMismatch", tc.name, err)
			}
			if tc.alsoInvalid && !errors.Is(err, objectstore.ErrInvalidInput) {
				t.Errorf("newExtentStreamReader(%s) error = %v, want wrapped objectstore.ErrInvalidInput", tc.name, err)
			}
		}

		missingStub := &stubObjectReader{objects: map[objectstore.ObjectKey][]byte{}}
		r, err := newExtentStreamReader(ctx, missingStub, []objectstore.Extent{{Key: "missing", Offset: 0, Length: 4}})
		if err != nil {
			t.Fatalf("newExtentStreamReader() error = %v", err)
		}
		if _, err := r.Read(make([]byte, 4)); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("first Read() error = %v, want ErrNotFound", err)
		}
		callsAfterFirst := missingStub.readAtCalls
		if _, err := r.Read(make([]byte, 4)); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("second Read() error = %v, want ErrNotFound", err)
		}
		if missingStub.readAtCalls != callsAfterFirst {
			t.Fatalf("second Read() issued extra ReadAt calls: got %d, want %d", missingStub.readAtCalls, callsAfterFirst)
		}
	})

	t.Run("decode_from_extents_zstd_and_errors", func(t *testing.T) {
		now := time.Unix(1700000100, 0).UTC()
		inodes := []fstree.ExportedInode{
			{
				Attr: fstree.Attr{
					Ino:   fstree.RootIno,
					Kind:  fstree.KindDir,
					Mode:  0o755,
					Nlink: 2,
					Atime: now,
					Mtime: now,
					Ctime: now,
				},
				ParentIno: fstree.RootIno,
				Entries: []fstree.DirEntry{
					{Name: "hello.txt", Ino: 2, Kind: fstree.KindRegular},
				},
			},
			{
				Attr: fstree.Attr{
					Ino:   2,
					Kind:  fstree.KindRegular,
					Mode:  0o644,
					Nlink: 1,
					Size:  12,
					Atime: now,
					Mtime: now,
					Ctime: now,
				},
				ParentIno: fstree.RootIno,
				Extents: []fstree.FileExtent{
					{FileOffset: 0, Length: 12, Key: "data-obj-1", ObjectOffset: 0},
				},
			},
		}

		rawCompressed, _, err := ext4meta.EncodeRawTree(inodes)
		if err != nil {
			t.Fatalf("EncodeRawTree() error = %v", err)
		}
		bundle, err := ext4meta.SynthesizeBundle(inodes, 128<<20)
		if err != nil {
			t.Fatalf("SynthesizeBundle() error = %v", err)
		}
		bundleCompressed, _, err := ext4meta.EncodeBundle(bundle)
		if err != nil {
			t.Fatalf("EncodeBundle() error = %v", err)
		}

		splitIntoExtents := func(prefix string, payload []byte) (map[objectstore.ObjectKey][]byte, []objectstore.Extent) {
			cut1 := len(payload) / 3
			cut2 := (2 * len(payload)) / 3
			k1 := objectstore.ObjectKey(prefix + "-1")
			k2 := objectstore.ObjectKey(prefix + "-2")
			k3 := objectstore.ObjectKey(prefix + "-3")
			objs := map[objectstore.ObjectKey][]byte{
				k1: append([]byte("pad"), payload[:cut1]...),
				k2: payload[cut1:cut2],
				k3: append(append([]byte(nil), payload[cut2:]...), []byte("end")...),
			}
			exts := []objectstore.Extent{
				{Key: k1, Offset: 3, Length: int64(cut1)},
				{Key: k2, Offset: 0, Length: 0},
				{Key: k2, Offset: 0, Length: int64(cut2 - cut1)},
				{Key: k3, Offset: 0, Length: int64(len(payload) - cut2)},
			}
			return objs, exts
		}

		rawObjs, rawExts := splitIntoExtents("raw", rawCompressed)
		rawStub := &stubObjectReader{objects: rawObjs, maxReadChunk: 5, returnEOFAtExactEnd: true}
		gotInodes, err := decodeFromExtents(ctx, rawStub, rawExts, ext4meta.DecodeRawTree)
		if err != nil {
			t.Fatalf("decodeFromExtents(DecodeRawTree) error = %v", err)
		}
		if !reflect.DeepEqual(gotInodes, inodes) {
			t.Fatalf("decodeFromExtents(DecodeRawTree) = %+v, want %+v", gotInodes, inodes)
		}

		bundleObjs, bundleExts := splitIntoExtents("bundle", bundleCompressed)
		bundleStub := &stubObjectReader{objects: bundleObjs, maxReadChunk: 19, returnEOFAtExactEnd: true}
		gotBundle, err := decodeFromExtents(ctx, bundleStub, bundleExts, ext4meta.DecodeBundle)
		if err != nil {
			t.Fatalf("decodeFromExtents(DecodeBundle) error = %v", err)
		}
		if !reflect.DeepEqual(gotBundle, bundle) {
			t.Fatalf("decodeFromExtents(DecodeBundle) mismatch")
		}

		missingFirstObjs, missingFirstExts := splitIntoExtents("mf", rawCompressed)
		delete(missingFirstObjs, "mf-1")
		if _, err := decodeFromExtents(ctx, &stubObjectReader{objects: missingFirstObjs}, missingFirstExts, ext4meta.DecodeRawTree); !errors.Is(err, objectstore.ErrNotFound) {
			t.Errorf("decodeFromExtents(missing first) error = %v, want objectstore.ErrNotFound", err)
		}

		missingSecondObjs, missingSecondExts := splitIntoExtents("ms", rawCompressed)
		delete(missingSecondObjs, "ms-2")
		if _, err := decodeFromExtents(ctx, &stubObjectReader{objects: missingSecondObjs}, missingSecondExts, ext4meta.DecodeRawTree); !errors.Is(err, objectstore.ErrNotFound) {
			t.Errorf("decodeFromExtents(missing second) error = %v, want objectstore.ErrNotFound", err)
		}

		truncObjs, truncExts := splitIntoExtents("tr", rawCompressed)
		truncObjs["tr-2"] = truncObjs["tr-2"][:len(truncObjs["tr-2"])/2]
		_, err = decodeFromExtents(ctx, &stubObjectReader{objects: truncObjs}, truncExts, ext4meta.DecodeRawTree)
		if !errors.Is(err, ErrIntegrityMismatch) || !errors.Is(err, objectstore.ErrIntegrityMismatch) {
			t.Errorf("decodeFromExtents(truncated) error = %v, want both volume and objectstore ErrIntegrityMismatch", err)
		}

		midCtx, midCancel := context.WithCancel(ctx)
		cancelObjs, cancelExts := splitIntoExtents("cc", rawCompressed)
		cancelStub := &stubObjectReader{
			objects: cancelObjs,
			onReadAt: func(call int, _ objectstore.ObjectKey, _ int64) {
				if call == 1 {
					midCancel()
				}
			},
		}
		_, err = decodeFromExtents(midCtx, cancelStub, cancelExts, ext4meta.DecodeRawTree)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("decodeFromExtents(mid-stream cancel) error = %v, want context.Canceled", err)
		}
		if errors.Is(err, ErrIntegrityMismatch) {
			t.Errorf("decodeFromExtents(mid-stream cancel) error = %v, must not match ErrIntegrityMismatch", err)
		}

		errDiskIO := errors.New("disk I/O failure")
		ioErrObjs, ioErrExts := splitIntoExtents("ioe", rawCompressed)
		ioErrStub := &stubObjectReader{
			objects:  ioErrObjs,
			errOnKey: map[objectstore.ObjectKey]error{"ioe-2": errDiskIO},
		}
		_, err = decodeFromExtents(ctx, ioErrStub, ioErrExts, ext4meta.DecodeRawTree)
		if !errors.Is(err, errDiskIO) {
			t.Errorf("decodeFromExtents(io err) error = %v, want %v", err, errDiskIO)
		}
		if errors.Is(err, ErrIntegrityMismatch) {
			t.Errorf("decodeFromExtents(io err) error = %v, must not match ErrIntegrityMismatch", err)
		}

		corruptStub := &stubObjectReader{
			objects: map[objectstore.ObjectKey][]byte{"bad-zstd": []byte("not-a-valid-zstd-frame")},
		}
		_, err = decodeFromExtents(ctx, corruptStub, []objectstore.Extent{{Key: "bad-zstd", Offset: 0, Length: 22}}, ext4meta.DecodeRawTree)
		if !errors.Is(err, ErrIntegrityMismatch) || !errors.Is(err, ext4meta.ErrInvalidFormat) {
			t.Errorf("decodeFromExtents(corrupt zstd) error = %v, want both volume.ErrIntegrityMismatch and ext4meta.ErrInvalidFormat", err)
		}
	})
}
