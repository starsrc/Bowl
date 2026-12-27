package volume

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/layer"
)

func TestUpperCommitLogAndDiff(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "workflow"})
	upper := env.openTempUpper(t, vol, c0)

	dir, err := upper.Mkdir(ctx, layer.RootIno, "src", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(src) error = %v", err)
	}
	file, err := upper.CreateFile(ctx, dir.Ino, "main.go", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(main.go) error = %v", err)
	}
	if _, err := upper.writeFile(ctx, file.Ino, bytes.NewReader([]byte("package main\n"))); err != nil {
		t.Fatalf("writeFile(main.go) error = %v", err)
	}
	if err := upper.SetXattr(ctx, file.Ino, "user.lang", []byte("go")); err != nil {
		t.Fatalf("SetXattr(main.go) error = %v", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "entry", "/src/main.go", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(entry) error = %v", err)
	}

	if names, err := upper.listXattr(ctx, file.Ino); err != nil || !slices.Equal(names, []string{"user.lang"}) {
		t.Errorf("listXattr(main.go) = (%v, %v), want ([user.lang], nil)", names, err)
	}
	if entries, err := upper.readDir(ctx, layer.RootIno); err != nil || len(entries) != 2 {
		t.Errorf("readDir(/) = (%+v, %v), want 2 entries", entries, err)
	}

	c1, err := env.store.commitTempLayer(ctx, commitLayerParams{
		volumeID:       vol.ID,
		branch:         "main",
		upper:          upper,
		expectedParent: c0.ID,
		message:        "add src",
		author:         "bob",
	})
	if err != nil {
		t.Fatalf("commitTempLayer(c1) error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) || c1.Message != "add src" || c1.Author != "bob" {
		t.Errorf("commitTempLayer(c1) = %+v, want ParentIDs=[%s] Message=add src Author=bob", c1, c0.ID)
	}
	if want := (Usage{Bytes: 13, Files: 3}); c1.Usage != want {
		t.Errorf("c1.Usage = %+v, want %+v", c1.Usage, want)
	}
	env.assertFileContent(t, vol.ID, "main", "/src/main.go", "package main\n")
	env.assertNotExist(t, vol.ID, string(c0.ID), "/src/main.go")

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	env.mustWriteFile(t, vol.ID, "main", "/README.md", []byte("# hi\n"), WritePathOptions{Message: "readme"})
	env.mustWriteFile(t, vol.ID, "feat", "/src/util.go", []byte("package main\n"), WritePathOptions{Message: "util"})
	mRes, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{Message: "merge feat"})
	if err != nil {
		t.Fatalf("Merge(main, feat) error = %v", err)
	}
	m1 := mRes.Commit

	t.Run("Log", func(t *testing.T) {
		ctx := t.Context()
		fullLog, err := env.store.Log(ctx, vol.ID, "main", LogOptions{})
		if err != nil {
			t.Fatalf("Log(main) error = %v", err)
		}
		if len(fullLog) != 5 {
			t.Fatalf("len(Log(main)) = %d, want 5", len(fullLog))
		}
		if fullLog[0].ID != m1.ID || fullLog[4].ID != c0.ID {
			t.Errorf("Log(main) head/root = (%s, %s), want (%s, %s)", fullLog[0].ID, fullLog[4].ID, m1.ID, c0.ID)
		}

		page, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: 1, Limit: 2})
		if err != nil || len(page) != 2 || page[0].ID != fullLog[1].ID || page[1].ID != fullLog[2].ID {
			t.Errorf("Log(Offset=1, Limit=2) = (%+v, %v), want [%s %s]", page, err, fullLog[1].ID, fullLog[2].ID)
		}
		if emptyPage, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: 10, Limit: 5}); err != nil || len(emptyPage) != 0 {
			t.Errorf("Log(Offset=10, Limit=5) = (%+v, %v), want empty", emptyPage, err)
		}
		for _, opts := range []LogOptions{{Limit: -1}, {Offset: -1}} {
			if _, err := env.store.Log(ctx, vol.ID, "main", opts); !errors.Is(err, ErrInvalidInput) {
				t.Errorf("Log(%+v) error = %v, want ErrInvalidInput", opts, err)
			}
		}
	})

	t.Run("Diff", func(t *testing.T) {
		ctx := t.Context()
		diffAll, err := env.store.Diff(ctx, vol.ID, string(c0.ID), "main", "")
		if err != nil {
			t.Fatalf("Diff(c0, main) error = %v", err)
		}
		gotPaths := make([]string, len(diffAll))
		for i, d := range diffAll {
			gotPaths[i] = d.Path
		}
		if wantPaths := []string{"/README.md", "/entry", "/src", "/src/main.go", "/src/util.go"}; !slices.Equal(gotPaths, wantPaths) {
			t.Errorf("Diff(c0, main) paths = %v, want %v", gotPaths, wantPaths)
		}

		diffSub, err := env.store.Diff(ctx, vol.ID, string(c1.ID), "main", "/src")
		if err != nil {
			t.Fatalf("Diff(c1, main, /src) error = %v", err)
		}
		if len(diffSub) != 1 || diffSub[0].Path != "/src/util.go" || diffSub[0].Kind != layer.DiffAdded {
			t.Errorf("Diff(c1, main, /src) = %+v, want [/src/util.go added]", diffSub)
		}
	})
}

type failingSealLayerStore struct {
	*layer.Store
	failSeal atomic.Bool
	sealErr  error
}

func (f *failingSealLayerStore) Seal(ctx context.Context, id layer.LayerID) (layer.LayerMeta, error) {
	if f.failSeal.Load() {
		_, _ = f.Store.Seal(ctx, id)
		return layer.LayerMeta{}, f.sealErr
	}
	return f.Store.Seal(ctx, id)
}

func TestCommitTempLayerSealFailureCleansUpEphemeralLayer(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "seal-fail-cleanup"})

	injectedErr := errors.New("injected seal failure")
	wrapped := &failingSealLayerStore{Store: env.layers, sealErr: injectedErr}
	wrapped.failSeal.Store(true)
	env.store.layers = wrapped
	t.Cleanup(func() { env.store.layers = env.layers })

	layersBefore := env.countLayers(t)
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/boom.txt", []byte("data"), WritePathOptions{}); !errors.Is(err, injectedErr) {
		t.Fatalf("WriteFile(/boom.txt) with failing Seal error = %v, want %v", err, injectedErr)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Errorf("layer count after Seal failure = %d, want %d", got, layersBefore)
	}
	if br, err := env.store.GetBranch(ctx, vol.ID, "main"); err != nil || br.CommitID != c0.ID {
		t.Errorf("GetBranch(main) after Seal failure = (%s, %v), want (%s, nil)", br.CommitID, err, c0.ID)
	}
	env.assertNotExist(t, vol.ID, "main", "/boom.txt")

	wrapped.failSeal.Store(false)
	c1 := env.mustWriteFile(t, vol.ID, "main", "/ok.txt", []byte("recovered"), WritePathOptions{})
	env.assertFileContent(t, vol.ID, string(c1.ID), "/ok.txt", "recovered")
}

func TestReadExtentPassthrough(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, _ := env.createVolume(t, CreateOptions{Name: "extent-vol"})
	c1 := env.mustWriteFile(t, vol.ID, "main", "/data.bin", []byte("0123456789abcdef"), WritePathOptions{})

	exported, err := env.layers.ExportTree(ctx, c1.LayerID)
	if err != nil {
		t.Fatalf("ExportTree(%s) error = %v", c1.LayerID, err)
	}
	idx := slices.IndexFunc(exported, func(in layer.ExportedInode) bool {
		return in.Attr.Kind == layer.KindRegular && len(in.Extents) > 0
	})
	if idx < 0 {
		t.Fatalf("ExportTree(%s) has no regular file with extents", c1.LayerID)
	}
	ext := exported[idx].Extents[0]

	var nilCtx context.Context
	if _, err := env.store.ReadExtent(nilCtx, ext, make([]byte, 4), 0); !errors.Is(err, ErrNilContext) {
		t.Errorf("ReadExtent(nil ctx) error = %v, want ErrNilContext", err)
	}
	buf := make([]byte, 6)
	if n, err := env.store.ReadExtent(ctx, ext, buf, 4); err != nil || n != 6 || string(buf) != "456789" {
		t.Errorf("ReadExtent(relOff=4) = (%d, %q, %v), want (6, %q, nil)", n, buf, err, "456789")
	}

	if _, err := env.store.ReadExtentBatch(nilCtx, nil); !errors.Is(err, ErrNilContext) {
		t.Errorf("ReadExtentBatch(nil ctx) error = %v, want ErrNilContext", err)
	}
	b1 := make([]byte, 4)
	b2 := make([]byte, 6)
	batchRes, err := env.store.ReadExtentBatch(ctx, []layer.ExtentReadRequest{
		{Extent: ext, RelOff: 0, Dst: b1},
		{Extent: ext, RelOff: 10, Dst: b2},
		{Extent: ext, RelOff: -1, Dst: make([]byte, 2)},
	})
	if err != nil || len(batchRes) != 3 {
		t.Fatalf("ReadExtentBatch() = (%+v, %v), want 3 results", batchRes, err)
	}
	if batchRes[0].Err != nil || batchRes[0].N != 4 || string(b1) != "0123" {
		t.Errorf("ReadExtentBatch()[0] = (%+v, %q), want (N=4, %q)", batchRes[0], b1, "0123")
	}
	if batchRes[1].Err != nil || batchRes[1].N != 6 || string(b2) != "abcdef" {
		t.Errorf("ReadExtentBatch()[1] = (%+v, %q), want (N=6, %q)", batchRes[1], b2, "abcdef")
	}
	if !errors.Is(batchRes[2].Err, layer.ErrOutOfRange) {
		t.Errorf("ReadExtentBatch()[2].Err = %v, want layer.ErrOutOfRange", batchRes[2].Err)
	}
}

func TestCommitTempLayerExpectedParentCAS(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	vol, c0 := env.createVolume(t, CreateOptions{Name: "cas-vol"})

	u1 := env.openTempUpper(t, vol, c0)
	f1, err := u1.CreateFile(ctx, layer.RootIno, "a.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("u1.CreateFile(a.txt) error = %v", err)
	}
	if _, err := u1.writeFile(ctx, f1.Ino, bytes.NewReader([]byte("a"))); err != nil {
		t.Fatalf("u1.writeFile(a.txt) error = %v", err)
	}
	c1, err := env.store.commitTempLayer(ctx, commitLayerParams{volumeID: vol.ID, branch: "main", upper: u1, expectedParent: c0.ID, message: "c1"})
	if err != nil {
		t.Fatalf("commitTempLayer(expectedParent=c0) error = %v", err)
	}
	if b, err := env.store.GetBranch(ctx, vol.ID, "main"); err != nil || b.CommitID != c1.ID {
		t.Fatalf("GetBranch(main) = (%s, %v), want (%s, nil)", b.CommitID, err, c1.ID)
	}

	t.Run("StaleExpectedParentPreCheck", func(t *testing.T) {
		ctx := t.Context()
		layersBefore := env.countLayers(t)
		uStale := env.openTempUpper(t, vol, c1)
		if _, err := env.store.commitTempLayer(ctx, commitLayerParams{volumeID: vol.ID, branch: "main", upper: uStale, expectedParent: c0.ID, message: "stale"}); !errors.Is(err, ErrConflict) {
			t.Errorf("commitTempLayer(stale expectedParent) error = %v, want ErrConflict", err)
		}
		if err := uStale.close(ctx); err != nil {
			t.Fatalf("uStale.close() error = %v", err)
		}
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("layer count after stale pre-check conflict = %d, want %d", got, layersBefore)
		}
	})

	t.Run("HeadMovedAfterSeal", func(t *testing.T) {
		ctx := t.Context()
		layersBefore := env.countLayers(t)
		uRace := env.openTempUpper(t, vol, c1)
		fRace, err := uRace.CreateFile(ctx, layer.RootIno, "pending.txt", layer.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("uRace.CreateFile(pending.txt) error = %v", err)
		}
		if _, err := uRace.writeFile(ctx, fRace.Ino, bytes.NewReader([]byte("discard-me"))); err != nil {
			t.Fatalf("uRace.writeFile(pending.txt) error = %v", err)
		}
		raceLayerID := uRace.layerID

		var wg sync.WaitGroup
		lockTx, err := env.pool.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin(lockTx) error = %v", err)
		}
		t.Cleanup(func() {
			_ = lockTx.Rollback(context.Background())
			wg.Wait()
		})
		if _, err := lockTx.Exec(ctx, `SELECT id FROM volume.volumes WHERE id = $1 FOR UPDATE`, string(vol.ID)); err != nil {
			t.Fatalf("lock volume row error = %v", err)
		}

		commitErrCh := make(chan error, 1)
		wg.Go(func() {
			_, err := env.store.commitTempLayer(ctx, commitLayerParams{volumeID: vol.ID, branch: "main", upper: uRace, expectedParent: c1.ID, message: "race"})
			commitErrCh <- err
		})
		waitForLayerSealed(t, env.pool, raceLayerID, commitErrCh)

		if _, err := lockTx.Exec(ctx, `UPDATE volume.branches SET commit_id = $1 WHERE volume_id = $2 AND name = 'main'`, string(c0.ID), string(vol.ID)); err != nil {
			t.Fatalf("move main head under lock error = %v", err)
		}
		if err := lockTx.Commit(ctx); err != nil {
			t.Fatalf("Commit(lockTx) error = %v", err)
		}
		if err := <-commitErrCh; !errors.Is(err, ErrConflict) {
			t.Errorf("commitTempLayer(head moved after seal) error = %v, want ErrConflict", err)
		}
		if err := uRace.close(ctx); err != nil {
			t.Errorf("uRace.close() after conflict error = %v", err)
		}
		env.assertLayerMissing(t, raceLayerID)
		env.assertCacheMissing(t, raceLayerID)
		if got := env.countLayers(t); got != layersBefore {
			t.Errorf("layer count after post-seal CAS conflict = %d, want %d", got, layersBefore)
		}
		if b, err := env.store.GetBranch(ctx, vol.ID, "main"); err != nil || b.CommitID != c0.ID {
			t.Errorf("GetBranch(main) after race = (%s, %v), want (%s, nil)", b.CommitID, err, c0.ID)
		}
		env.assertNotExist(t, vol.ID, "main", "/pending.txt")
	})
}

func waitForLayerSealed(t *testing.T, pool *pgxpool.Pool, id layer.LayerID, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var state string
		err := pool.QueryRow(t.Context(), `SELECT state FROM layer.layers WHERE id = $1`, string(id)).Scan(&state)
		if err == nil && state == string(layer.StateSealed) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("layer %s not sealed within 5s: state = %q, err = %v", id, state, err)
		}
		select {
		case err := <-done:
			t.Fatalf("commitTempLayer returned before layer %s was sealed: %v", id, err)
		case <-ticker.C:
		}
	}
}
