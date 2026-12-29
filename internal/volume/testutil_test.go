package volume

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume/fstree"
)

type testEnv struct {
	pool       *pgxpool.Pool
	objects    *objectstore.Store
	objectsDir string
	trees      *fstree.Store
	store      *Store
}

type testEnvOption func(*Options)

func newTestEnv(t *testing.T, opts ...testEnvOption) *testEnv {
	t.Helper()
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	objectsDir := filepath.Join(t.TempDir(), "objects")
	objects, err := objectstore.New(ctx, objectstore.Options{DataDir: objectsDir})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	storeOpts := Options{DB: pool, Objects: objects}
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
		pool:       pool,
		objects:    objects,
		objectsDir: objectsDir,
		trees:      store.trees.(*fstree.Store),
		store:      store,
	}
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

func (e *testEnv) countLayers(t *testing.T) int64 {
	t.Helper()
	return e.countRows(t, "fstree.trees")
}

func (e *testEnv) countRows(t *testing.T, table string) int64 {
	t.Helper()
	var n int64
	if err := e.pool.QueryRow(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func (e *testEnv) assertLayerMissing(t *testing.T, id fstree.TreeID) {
	t.Helper()
	if _, err := e.trees.GetAttr(t.Context(), id, fstree.RootIno); !errors.Is(err, fstree.ErrNotFound) {
		t.Errorf("GetAttr(%s, root) error = %v, want fstree.ErrNotFound", id, err)
	}
}

func (e *testEnv) assertLayerExists(t *testing.T, id fstree.TreeID) {
	t.Helper()
	if _, err := e.trees.GetAttr(t.Context(), id, fstree.RootIno); err != nil {
		t.Errorf("GetAttr(%s, root) error = %v, want nil", id, err)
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
