package volume

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

type testEnv struct {
	pool         *pgxpool.Pool
	objects      *objectstore.Store
	objectsDir   string
	layers       *layer.Store
	store        *Store
	blockDataDir string
}

type testEnvOption func(*Options)

func withDefaultMaxBytes(n int64) testEnvOption {
	return func(o *Options) { o.DefaultMaxBytes = n }
}

func withBlockDataDir(dir string) testEnvOption {
	return func(o *Options) {
		o.BlockDataDir = dir
		o.MaxCachedImages = 4
	}
}

func newTestEnv(t *testing.T, opts ...testEnvOption) *testEnv {
	t.Helper()
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	objectsDir := filepath.Join(t.TempDir(), "objects")
	objects, err := objectstore.New(ctx, objectstore.Options{DataDir: objectsDir})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	layers, err := layer.New(ctx, layer.Options{DB: pool, Objects: objects})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}
	storeOpts := Options{DB: pool, Layers: layers, Objects: objects}
	for _, opt := range opts {
		opt(&storeOpts)
	}
	store, err := New(ctx, storeOpts)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Store.Close() error = %v", err)
		}
	})
	return &testEnv{
		pool:         pool,
		objects:      objects,
		objectsDir:   objectsDir,
		layers:       layers,
		store:        store,
		blockDataDir: storeOpts.BlockDataDir,
	}
}

func newBlockTestEnv(t *testing.T, defaultMaxBytes int64) *testEnv {
	t.Helper()
	return newTestEnv(t, withDefaultMaxBytes(defaultMaxBytes), withBlockDataDir(filepath.Join(t.TempDir(), "block-data")))
}

func (e *testEnv) createVolume(t *testing.T, opts CreateOptions) (Volume, Commit) {
	t.Helper()
	vol, c, err := e.store.CreateVolume(t.Context(), opts)
	if err != nil {
		t.Fatalf("CreateVolume(%q) error = %v", opts.Name, err)
	}
	return vol, c
}

func (e *testEnv) openTempUpper(t *testing.T, vol Volume, base Commit) *tempUpper {
	t.Helper()
	u, err := e.store.openTempUpperFromCommit(t.Context(), vol, base)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit() error = %v", err)
	}
	t.Cleanup(func() {
		if err := u.close(context.Background()); err != nil {
			t.Errorf("tempUpper.close() error = %v", err)
		}
	})
	return u
}

func (e *testEnv) openBlockMount(t *testing.T, opts AcquireMountOptions) *BlockMount {
	t.Helper()
	bm, err := e.store.OpenBlockMount(t.Context(), opts)
	if err != nil {
		t.Fatalf("OpenBlockMount(%s, %s) error = %v", opts.Branch, opts.Mode, err)
	}
	t.Cleanup(func() {
		if err := bm.Close(context.Background()); err != nil {
			t.Errorf("BlockMount.Close() error = %v", err)
		}
	})
	return bm
}

func (e *testEnv) countLayers(t *testing.T) int64 {
	t.Helper()
	return e.countRows(t, "layer.layers")
}

func (e *testEnv) countRows(t *testing.T, table string) int64 {
	t.Helper()
	var n int64
	if err := e.pool.QueryRow(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func (e *testEnv) assertLayerMissing(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.layers.GetAttr(t.Context(), id, layer.RootIno); !errors.Is(err, layer.ErrNotFound) {
		t.Errorf("GetAttr(%s, root) error = %v, want layer.ErrNotFound", id, err)
	}
}

func (e *testEnv) assertLayerExists(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.layers.GetAttr(t.Context(), id, layer.RootIno); err != nil {
		t.Errorf("GetAttr(%s, root) error = %v, want nil", id, err)
	}
}

func (e *testEnv) assertCacheExists(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.store.loadLayerCache(t.Context(), id); err != nil {
		t.Errorf("loadLayerCache(%s) error = %v, want nil", id, err)
	}
}

func (e *testEnv) assertCacheMissing(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.store.loadLayerCache(t.Context(), id); !errors.Is(err, ErrNotFound) {
		t.Errorf("loadLayerCache(%s) error = %v, want ErrNotFound", id, err)
	}
}

func (e *testEnv) mustReadFile(t *testing.T, volID VolumeID, ref, path string) string {
	t.Helper()
	got, err := e.store.ReadFile(t.Context(), volID, ref, path)
	if err != nil {
		t.Fatalf("ReadFile(%s, %s) error = %v", ref, path, err)
	}
	return string(got)
}

func (e *testEnv) assertFileContent(t *testing.T, volID VolumeID, ref, path, want string) {
	t.Helper()
	got, err := e.store.ReadFile(t.Context(), volID, ref, path)
	if err != nil {
		t.Errorf("ReadFile(%s, %s) error = %v", ref, path, err)
		return
	}
	if string(got) != want {
		t.Errorf("ReadFile(%s, %s) = %q, want %q", ref, path, got, want)
	}
}

func (e *testEnv) assertNotExist(t *testing.T, volID VolumeID, ref, path string) {
	t.Helper()
	if _, err := e.store.StatPath(t.Context(), volID, ref, path); !errors.Is(err, ErrNotFound) {
		t.Errorf("StatPath(%s, %s) error = %v, want ErrNotFound", ref, path, err)
	}
}

func (e *testEnv) mustWriteFile(t *testing.T, volID VolumeID, branch, path string, data []byte, opts WritePathOptions) Commit {
	t.Helper()
	if _, err := e.store.WriteFile(t.Context(), volID, branch, path, data, opts); err != nil {
		t.Fatalf("WriteFile(%s, %s) error = %v", branch, path, err)
	}
	c, err := e.store.CommitBranch(t.Context(), volID, branch, CommitOptions{})
	if err != nil {
		t.Fatalf("CommitBranch(%s) after WriteFile(%s) error = %v", branch, path, err)
	}
	return c
}

func (e *testEnv) mustDeletePath(t *testing.T, volID VolumeID, branch, path string) Commit {
	t.Helper()
	if _, err := e.store.DeletePath(t.Context(), volID, branch, path); err != nil {
		t.Fatalf("DeletePath(%s, %s) error = %v", branch, path, err)
	}
	c, err := e.store.CommitBranch(t.Context(), volID, branch, CommitOptions{})
	if err != nil {
		t.Fatalf("CommitBranch(%s) after DeletePath(%s) error = %v", branch, path, err)
	}
	return c
}

func (e *testEnv) createBaseLayer(t *testing.T) layer.LayerID {
	t.Helper()
	ctx := t.Context()
	lm, err := e.layers.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create() error = %v", err)
	}
	dir, err := e.layers.Mkdir(ctx, lm.ID, layer.RootIno, "etc", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(etc) error = %v", err)
	}
	f, err := e.layers.CreateFile(ctx, lm.ID, dir.Ino, "config.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(config.txt) error = %v", err)
	}
	if _, err := e.layers.WriteFile(ctx, lm.ID, f.Ino, bytes.NewReader([]byte("hello-bowl-config"))); err != nil {
		t.Fatalf("WriteFile(config.txt) error = %v", err)
	}
	if err := e.layers.SetXattr(ctx, lm.ID, f.Ino, "user.role", []byte("cfg")); err != nil {
		t.Fatalf("SetXattr(config.txt) error = %v", err)
	}
	if _, err := e.layers.Link(ctx, lm.ID, dir.Ino, "config-link.txt", f.Ino); err != nil {
		t.Fatalf("Link(config-link.txt) error = %v", err)
	}
	if _, err := e.layers.Symlink(ctx, lm.ID, layer.RootIno, "cfg.lnk", "etc/config.txt", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(cfg.lnk) error = %v", err)
	}
	if _, err := e.layers.Mknod(ctx, lm.ID, layer.RootIno, "fifo0", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod(fifo0) error = %v", err)
	}
	if _, err := e.layers.Seal(ctx, lm.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}
	return lm.ID
}

func (e *testEnv) loadRawTree(t *testing.T, layerID layer.LayerID) []layer.ExportedInode {
	t.Helper()
	entry, err := e.store.loadLayerCache(t.Context(), layerID)
	if err != nil {
		t.Fatalf("loadLayerCache(%s) error = %v", layerID, err)
	}
	inodes, err := e.store.readRawTree(t.Context(), entry.RawMetaExtents)
	if err != nil {
		t.Fatalf("readRawTree(%s) error = %v", layerID, err)
	}
	return inodes
}

func waitForLockWaiter(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		err := pool.QueryRow(t.Context(), `SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		if err != nil {
			t.Fatalf("query pg_stat_activity: %v", err)
		}
		if waiting > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no session blocked on a lock within 5s")
}

func assertBytesEqual(t *testing.T, label string, got, want []byte) {
	t.Helper()
	if bytes.Equal(got, want) {
		return
	}
	if len(got) != len(want) {
		t.Errorf("%s: len = %d, want %d", label, len(got), len(want))
		return
	}
	i := 0
	for got[i] == want[i] {
		i++
	}
	end := min(i+16, len(got))
	t.Errorf("%s: first difference at offset %d: got %x, want %x", label, i, got[i:end], want[i:end])
}

func writeSyntheticExt4ToBlockMount(t *testing.T, bm *BlockMount, files map[string][]byte) {
	t.Helper()
	now := time.Unix(1700000100, 0).UTC()
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)

	rootEntries := make([]layer.DirEntry, 0, len(names))
	for idx, name := range names {
		rootEntries = append(rootEntries, layer.DirEntry{Name: name, Ino: layer.Ino(idx + 2), Kind: layer.KindRegular})
	}
	inodes := []layer.ExportedInode{{
		Attr:      layer.Attr{Ino: layer.RootIno, Kind: layer.KindDir, Mode: 0o755, Nlink: 2, Atime: now, Mtime: now, Ctime: now},
		ParentIno: layer.RootIno,
		Entries:   rootEntries,
	}}
	for idx, name := range names {
		data := files[name]
		var extents []layer.FileExtent
		if len(data) > 0 {
			extents = []layer.FileExtent{{FileOffset: 0, Length: int64(len(data)), Key: objectstore.ObjectKey("synthetic-" + name)}}
		}
		inodes = append(inodes, layer.ExportedInode{
			Attr:      layer.Attr{Ino: layer.Ino(idx + 2), Kind: layer.KindRegular, Mode: 0o644, Nlink: 1, Size: int64(len(data)), Atime: now, Mtime: now, Ctime: now},
			ParentIno: layer.RootIno,
			Extents:   extents,
		})
	}

	bundle, err := ext4meta.SynthesizeBundle(inodes, bm.Size())
	if err != nil {
		t.Fatalf("ext4meta.SynthesizeBundle() error = %v", err)
	}
	blockSize := int64(bundle.BlockSize)
	for _, mb := range bundle.MetaBlocks {
		if _, err := bm.WriteAt(mb.Data, int64(mb.LBA)*blockSize); err != nil {
			t.Fatalf("WriteAt(meta lba=%d) error = %v", mb.LBA, err)
		}
	}
	for _, dr := range bundle.DataRuns {
		name := string(dr.Extent.Key[len("synthetic-"):])
		buf := make([]byte, int64(dr.BlockCount)*blockSize)
		copy(buf, files[name])
		if _, err := bm.WriteAt(buf, int64(dr.StartLBA)*blockSize); err != nil {
			t.Fatalf("WriteAt(data %s lba=%d) error = %v", name, dr.StartLBA, err)
		}
	}
	if err := bm.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
}
