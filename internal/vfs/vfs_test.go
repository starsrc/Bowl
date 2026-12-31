package vfs_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/pkg/pg"
	"github.com/starsrc/bowl/pkg/pg/pgtest"
)

func newTestStore(t *testing.T, loader vfs.SnapshotLoader) (*vfs.Store, *pgxpool.Pool, *objectstore.Store, string) {
	t.Helper()
	pool := pgtest.OpenPool(t)
	dataDir := t.TempDir()
	objs, err := objectstore.New(objectstore.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	store, err := vfs.New(t.Context(), vfs.Options{
		DB:      pool,
		Objects: objs,
		Loader:  loader,
		GCGrace: time.Nanosecond,
	})
	if err != nil {
		t.Fatalf("vfs.New: %v", err)
	}
	return store, pool, objs, dataDir
}

var testWorkspaceSeq atomic.Int64

func createWorkspace(t *testing.T, store *vfs.Store, pool *pgxpool.Pool, opts vfs.CreateWorkspaceOptions) vfs.WorkspaceID {
	t.Helper()
	ws := vfs.WorkspaceID(fmt.Sprintf("test:%s:%d", t.Name(), testWorkspaceSeq.Add(1)))
	err := pg.WriteTx(t.Context(), pool, func(tx pgx.Tx) error {
		return store.CreateWorkspaceTx(t.Context(), tx, ws, opts)
	})
	if err != nil {
		t.Fatalf("CreateWorkspaceTx: %v", err)
	}
	return ws
}

func countObjectFiles(t *testing.T, dataDir string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(dataDir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".data") {
			n++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	return n
}

func readAll(t *testing.T, store *vfs.Store, ws vfs.WorkspaceID, ino vfs.Ino, size int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	n, err := store.Read(t.Context(), ws, ino, 0, size, &buf)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if n != int64(buf.Len()) {
		t.Fatalf("Read returned %d, buffer len %d", n, buf.Len())
	}
	return buf.Bytes()
}

func TestDirAndFileLifecycle(t *testing.T) {
	ctx := t.Context()
	store, pool, _, _ := newTestStore(t, nil)
	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{})

	dirA, err := store.Mkdir(ctx, ws, vfs.RootIno, "a", 0o755, 1000, 1000)
	if err != nil || dirA.Kind != vfs.KindDir {
		t.Fatalf("Mkdir a: %+v, err=%v", dirA, err)
	}
	file1, err := store.Create(ctx, ws, dirA.Ino, "f1", 0o644, 1000, 1000, true)
	if err != nil || file1.Kind != vfs.KindRegular {
		t.Fatalf("Create f1: %+v, err=%v", file1, err)
	}
	file2, err := store.Create(ctx, ws, dirA.Ino, "f2", 0o644, 1000, 1000, true)
	if err != nil {
		t.Fatalf("Create f2: %v", err)
	}
	sym, err := store.Symlink(ctx, ws, dirA.Ino, "ln", "f1", 1000, 1000)
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if target, err := store.ReadLink(ctx, ws, sym.Ino); err != nil || target != "f1" {
		t.Fatalf("ReadLink: got %q err=%v", target, err)
	}

	got, err := store.Lookup(ctx, ws, dirA.Ino, "f1")
	if err != nil || got.Ino != file1.Ino {
		t.Fatalf("Lookup f1: %+v err=%v", got, err)
	}
	entries, err := store.ReadDir(ctx, ws, dirA.Ino, true)
	if err != nil || len(entries) != 3 || entries[0].Name != "f1" || entries[0].Attr == nil {
		t.Fatalf("ReadDir(plus): %+v err=%v", entries, err)
	}

	if err := store.Rename(ctx, ws, "", dirA.Ino, "f1", dirA.Ino, "f2", vfs.RenameNoReplace); !errors.Is(err, vfs.ErrAlreadyExists) {
		t.Fatalf("RenameNoReplace: got %v, want ErrAlreadyExists", err)
	}
	if err := store.Rename(ctx, ws, "", dirA.Ino, "f1", dirA.Ino, "f2", vfs.RenameExchange); err != nil {
		t.Fatalf("RenameExchange: %v", err)
	}
	swapped1, err := store.Lookup(ctx, ws, dirA.Ino, "f1")
	if err != nil || swapped1.Ino != file2.Ino {
		t.Fatalf("after exchange Lookup f1: %+v err=%v", swapped1, err)
	}
	swapped2, err := store.Lookup(ctx, ws, dirA.Ino, "f2")
	if err != nil || swapped2.Ino != file1.Ino {
		t.Fatalf("after exchange Lookup f2: %+v err=%v", swapped2, err)
	}

	sub, err := store.Mkdir(ctx, ws, dirA.Ino, "sub", 0o755, 0, 0)
	if err != nil {
		t.Fatalf("Mkdir sub: %v", err)
	}
	if err := store.Rename(ctx, ws, "", vfs.RootIno, "a", sub.Ino, "loop", 0); !errors.Is(err, vfs.ErrInvalidInput) {
		t.Fatalf("Rename cycle: got %v, want ErrInvalidInput", err)
	}

	if err := store.Rmdir(ctx, ws, vfs.RootIno, "a"); !errors.Is(err, vfs.ErrNotEmpty) {
		t.Fatalf("Rmdir non-empty: got %v, want ErrNotEmpty", err)
	}
	for _, name := range []string{"f1", "f2", "ln"} {
		if err := store.Unlink(ctx, ws, "", dirA.Ino, name); err != nil {
			t.Fatalf("Unlink %s: %v", name, err)
		}
	}
	if err := store.Rmdir(ctx, ws, dirA.Ino, "sub"); err != nil {
		t.Fatalf("Rmdir sub: %v", err)
	}
	if err := store.Rmdir(ctx, ws, vfs.RootIno, "a"); err != nil {
		t.Fatalf("Rmdir a: %v", err)
	}
	if err := pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		return store.DeleteWorkspaceTx(ctx, tx, ws)
	}); err != nil {
		t.Fatalf("DeleteWorkspaceTx: %v", err)
	}
}

func TestExtentWriteAndSparseTruncate(t *testing.T) {
	ctx := t.Context()
	store, pool, _, dataDir := newTestStore(t, nil)
	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{})

	f, err := store.Create(ctx, ws, vfs.RootIno, "data.bin", 0o644, 0, 0, true)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if _, err := store.WriteAt(ctx, ws, f.Ino, 4, bytes.NewReader([]byte("ABCDEFGH"))); err != nil {
		t.Fatalf("WriteAt offset 4: %v", err)
	}
	if _, err := store.WriteAt(ctx, ws, f.Ino, 6, bytes.NewReader([]byte("wxyz"))); err != nil {
		t.Fatalf("WriteAt offset 6: %v", err)
	}
	extSize := int64(16)
	attr, err := store.SetAttr(ctx, ws, f.Ino, vfs.SetAttrOptions{Size: &extSize})
	if err != nil || attr.Size != 16 {
		t.Fatalf("SetAttr extend: %+v err=%v", attr, err)
	}
	wantExtended := []byte{0, 0, 0, 0, 'A', 'B', 'w', 'x', 'y', 'z', 'G', 'H', 0, 0, 0, 0}
	if got := readAll(t, store, ws, f.Ino, 32); !bytes.Equal(got, wantExtended) {
		t.Fatalf("Read after extend: got %q, want %q", got, wantExtended)
	}

	shrinkSize := int64(6)
	attr, err = store.SetAttr(ctx, ws, f.Ino, vfs.SetAttrOptions{Size: &shrinkSize})
	if err != nil || attr.Size != 6 {
		t.Fatalf("SetAttr shrink: %+v err=%v", attr, err)
	}
	wantShrunk := []byte{0, 0, 0, 0, 'A', 'B'}
	if got := readAll(t, store, ws, f.Ino, 32); !bytes.Equal(got, wantShrunk) {
		t.Fatalf("Read after shrink: got %q, want %q", got, wantShrunk)
	}

	time.Sleep(time.Millisecond)
	swept, err := store.SweepDeletedObjects(ctx, 10)
	if err != nil || swept != 1 {
		t.Fatalf("SweepDeletedObjects: swept=%d err=%v, want 1", swept, err)
	}
	if objs := countObjectFiles(t, dataDir); objs != 1 {
		t.Fatalf("remaining objects on disk: got %d, want 1", objs)
	}
}

func TestHardlink(t *testing.T) {
	ctx := t.Context()
	store, pool, _, dataDir := newTestStore(t, nil)
	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{})

	f, err := store.Create(ctx, ws, vfs.RootIno, "orig", 0o644, 0, 0, true)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := store.WriteAt(ctx, ws, f.Ino, 0, bytes.NewReader([]byte("shared-body"))); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}

	linked, err := store.Link(ctx, ws, f.Ino, vfs.RootIno, "alias")
	if err != nil || linked.Nlink != 2 {
		t.Fatalf("Link: %+v err=%v", linked, err)
	}
	if err := store.Unlink(ctx, ws, "", vfs.RootIno, "orig"); err != nil {
		t.Fatalf("Unlink orig: %v", err)
	}

	alias, err := store.Lookup(ctx, ws, vfs.RootIno, "alias")
	if err != nil || alias.Ino != f.Ino || alias.Nlink != 1 {
		t.Fatalf("Lookup alias: %+v err=%v", alias, err)
	}
	if got := readAll(t, store, ws, alias.Ino, 64); string(got) != "shared-body" {
		t.Fatalf("Read alias: got %q", got)
	}

	if err := store.Unlink(ctx, ws, "", vfs.RootIno, "alias"); err != nil {
		t.Fatalf("Unlink alias: %v", err)
	}
	time.Sleep(time.Millisecond)
	swept, err := store.SweepDeletedObjects(ctx, 10)
	if err != nil || swept != 1 || countObjectFiles(t, dataDir) != 0 {
		t.Fatalf("Sweep after final unlink: swept=%d files=%d err=%v", swept, countObjectFiles(t, dataDir), err)
	}
}

func TestXattrAndLocks(t *testing.T) {
	ctx := t.Context()
	store, pool, _, _ := newTestStore(t, nil)
	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{})

	f, err := store.Create(ctx, ws, vfs.RootIno, "lockfile", 0o644, 0, 0, true)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := store.SetXattr(ctx, ws, f.Ino, "user.tag", []byte("v1"), vfs.XattrCreate); err != nil {
		t.Fatalf("SetXattr create: %v", err)
	}
	if err := store.SetXattr(ctx, ws, f.Ino, "user.tag", []byte("v2"), vfs.XattrCreate); !errors.Is(err, vfs.ErrAlreadyExists) {
		t.Fatalf("SetXattr duplicate create: got %v, want ErrAlreadyExists", err)
	}
	if err := store.SetXattr(ctx, ws, f.Ino, "user.tag", []byte("v2"), vfs.XattrReplace); err != nil {
		t.Fatalf("SetXattr replace: %v", err)
	}
	if v, err := store.GetXattr(ctx, ws, f.Ino, "user.tag"); err != nil || string(v) != "v2" {
		t.Fatalf("GetXattr: got %q err=%v", v, err)
	}
	if names, err := store.ListXattr(ctx, ws, f.Ino); err != nil || !slices.Equal(names, []string{"user.tag"}) {
		t.Fatalf("ListXattr: got %v err=%v", names, err)
	}
	if err := store.RemoveXattr(ctx, ws, f.Ino, "user.tag"); err != nil {
		t.Fatalf("RemoveXattr: %v", err)
	}

	sid1, sid2 := vfs.SessionID("sess-1"), vfs.SessionID("sess-2")
	err = pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		if err := store.OpenSessionTx(ctx, tx, sid1, ws, time.Now().Add(30*time.Millisecond)); err != nil {
			return err
		}
		return store.OpenSessionTx(ctx, tx, sid2, ws, time.Now().Add(time.Minute))
	})
	if err != nil {
		t.Fatalf("OpenSessionTx: %v", err)
	}

	if err := store.Flock(ctx, ws, sid1, f.Ino, 1, vfs.LockExcl, false); err != nil {
		t.Fatalf("Flock EX sid1: %v", err)
	}
	if err := store.Flock(ctx, ws, sid2, f.Ino, 2, vfs.LockShared, false); !errors.Is(err, vfs.ErrWouldBlock) {
		t.Fatalf("Flock SH sid2 while sid1 holds EX: got %v, want ErrWouldBlock", err)
	}

	lk1 := vfs.Plock{Owner: 10, PID: 101, Type: vfs.LockExcl, Start: 0, End: 99}
	if err := store.Setlk(ctx, ws, sid1, f.Ino, lk1, false); err != nil {
		t.Fatalf("Setlk sid1: %v", err)
	}
	conflict, err := store.Getlk(ctx, ws, sid2, f.Ino, vfs.Plock{Owner: 20, PID: 202, Type: vfs.LockShared, Start: 50, End: math.MaxInt64})
	if err != nil || conflict.Type != vfs.LockExcl || conflict.PID != 101 {
		t.Fatalf("Getlk conflict: %+v err=%v", conflict, err)
	}
	if err := store.Setlk(ctx, ws, sid2, f.Ino, vfs.Plock{Owner: 20, PID: 202, Type: vfs.LockShared, Start: 50, End: 60}, false); !errors.Is(err, vfs.ErrWouldBlock) {
		t.Fatalf("Setlk conflict: got %v, want ErrWouldBlock", err)
	}

	time.Sleep(50 * time.Millisecond)
	if err := store.ReapExpiredSessions(ctx); err != nil {
		t.Fatalf("ReapExpiredSessions: %v", err)
	}
	if err := store.Flock(ctx, ws, sid2, f.Ino, 2, vfs.LockExcl, false); err != nil {
		t.Fatalf("Flock sid2 after sid1 reaped: %v", err)
	}
	if err := store.Setlk(ctx, ws, sid2, f.Ino, vfs.Plock{Owner: 20, PID: 202, Type: vfs.LockExcl, Start: 0, End: 99}, false); err != nil {
		t.Fatalf("Setlk sid2 after sid1 reaped: %v", err)
	}
}

func TestOpenUnlinkedLifecycle(t *testing.T) {
	ctx := t.Context()
	store, pool, _, dataDir := newTestStore(t, nil)
	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{})

	sid := vfs.SessionID("mount-1")
	if err := pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		return store.OpenSessionTx(ctx, tx, sid, ws, time.Now().Add(time.Minute))
	}); err != nil {
		t.Fatalf("OpenSessionTx: %v", err)
	}

	f, err := store.Create(ctx, ws, vfs.RootIno, "temp.dat", 0o644, 0, 0, true)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := store.WriteAt(ctx, ws, f.Ino, 0, bytes.NewReader([]byte("ephemeral"))); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if _, err := store.Open(ctx, ws, sid, f.Ino); err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := store.Unlink(ctx, ws, sid, vfs.RootIno, "temp.dat"); err != nil {
		t.Fatalf("Unlink: %v", err)
	}

	if _, err := store.Lookup(ctx, ws, vfs.RootIno, "temp.dat"); !errors.Is(err, vfs.ErrNotFound) {
		t.Fatalf("Lookup unlinked: got %v, want ErrNotFound", err)
	}
	if got := readAll(t, store, ws, f.Ino, 32); string(got) != "ephemeral" {
		t.Fatalf("Read open-unlinked inode: got %q", got)
	}
	if countObjectFiles(t, dataDir) != 1 {
		t.Fatalf("expected object still present while open")
	}

	if err := store.Release(ctx, ws, sid, f.Ino); err != nil {
		t.Fatalf("Release: %v", err)
	}
	time.Sleep(time.Millisecond)
	swept, err := store.SweepDeletedObjects(ctx, 10)
	if err != nil || swept != 1 || countObjectFiles(t, dataDir) != 0 {
		t.Fatalf("Sweep after Release: swept=%d files=%d err=%v", swept, countObjectFiles(t, dataDir), err)
	}
}

type fakeSnapshotLoader struct {
	dirs   map[string][]vfs.SnapshotEntry
	loaded []string
}

func (l *fakeSnapshotLoader) LoadDir(_ context.Context, _ pgx.Tx, nodeHash string) ([]vfs.SnapshotEntry, error) {
	l.loaded = append(l.loaded, nodeHash)
	return l.dirs[nodeHash], nil
}

func TestLazyExpandAndFreeze(t *testing.T) {
	ctx := t.Context()
	loader := &fakeSnapshotLoader{}
	store, pool, objs, _ := newTestStore(t, loader)

	extsA, err := objs.Put(ctx, bytes.NewReader([]byte("old-a")))
	if err != nil {
		t.Fatalf("objs.Put a: %v", err)
	}
	extsB, err := objs.Put(ctx, bytes.NewReader([]byte("keep-b")))
	if err != nil {
		t.Fatalf("objs.Put b: %v", err)
	}
	if err := pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		return store.IncObjectRefsTx(ctx, tx, []string{string(extsA[0].Key), string(extsB[0].Key)})
	}); err != nil {
		t.Fatalf("IncObjectRefsTx: %v", err)
	}

	hashOldA := sha256.Sum256([]byte("old-a"))
	hashB := sha256.Sum256([]byte("keep-b"))
	loader.dirs = map[string][]vfs.SnapshotEntry{
		"root-v0": {
			{Name: "dirA", Kind: vfs.KindDir, Mode: 0o755, NodeHash: "dirA-v0"},
			{Name: "dirB", Kind: vfs.KindDir, Mode: 0o755, NodeHash: "dirB-v0"},
		},
		"dirA-v0": {
			{Name: "a.txt", Kind: vfs.KindRegular, Mode: 0o644, Size: 5, ContentHash: hex.EncodeToString(hashOldA[:]), Extents: extsA},
		},
		"dirB-v0": {
			{Name: "b.txt", Kind: vfs.KindRegular, Mode: 0o644, Size: 6, ContentHash: hex.EncodeToString(hashB[:]), Extents: extsB},
		},
	}

	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{
		BaseRootHash: "root-v0",
		UsedBytes:    11,
		UsedFiles:    4,
	})

	dirA, err := store.Lookup(ctx, ws, vfs.RootIno, "dirA")
	if err != nil {
		t.Fatalf("Lookup dirA: %v", err)
	}
	fileA, err := store.Lookup(ctx, ws, dirA.Ino, "a.txt")
	if err != nil {
		t.Fatalf("Lookup a.txt: %v", err)
	}
	if _, err := store.WriteAt(ctx, ws, fileA.Ino, 0, bytes.NewReader([]byte("new-content-a"))); err != nil {
		t.Fatalf("WriteAt a.txt: %v", err)
	}
	if err := store.SetXattr(ctx, ws, fileA.Ino, "user.role", []byte("dirty"), 0); err != nil {
		t.Fatalf("SetXattr a.txt: %v", err)
	}

	if slices.Contains(loader.loaded, "dirB-v0") {
		t.Fatalf("dirB-v0 should not have been expanded: loaded=%v", loader.loaded)
	}

	wantNewHash := sha256.Sum256([]byte("new-content-a"))
	wantHashHex := hex.EncodeToString(wantNewHash[:])

	var freezeCalls int
	var gotRootEntries []vfs.SnapshotEntry
	var gotDirAEntries []vfs.SnapshotEntry
	var rootHash string
	var usedBytes, usedFiles int64

	err = pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		var err error
		rootHash, usedBytes, usedFiles, err = store.FreezeTx(ctx, tx, ws, func(_ context.Context, _ pgx.Tx, entries []vfs.SnapshotEntry) (string, error) {
			freezeCalls++
			if len(entries) == 1 && entries[0].Name == "a.txt" {
				gotDirAEntries = entries
				return "dirA-v1", nil
			}
			gotRootEntries = entries
			return "root-v1", nil
		})
		return err
	})
	if err != nil {
		t.Fatalf("FreezeTx: %v", err)
	}
	if freezeCalls != 2 || rootHash != "root-v1" || usedBytes != 19 || usedFiles != 4 {
		t.Fatalf("FreezeTx result: calls=%d root=%q bytes=%d files=%d", freezeCalls, rootHash, usedBytes, usedFiles)
	}
	if len(gotDirAEntries) != 1 || gotDirAEntries[0].ContentHash != wantHashHex || string(gotDirAEntries[0].Xattrs["user.role"]) != "dirty" {
		t.Fatalf("frozen dirA entry mismatch: %+v", gotDirAEntries)
	}
	if len(gotRootEntries) != 2 || gotRootEntries[0].NodeHash != "dirA-v1" || gotRootEntries[1].NodeHash != "dirB-v0" {
		t.Fatalf("frozen root entries did not reuse dirB-v0: %+v", gotRootEntries)
	}

	freezeCalls = 0
	err = pg.WriteTx(ctx, pool, func(tx pgx.Tx) error {
		var err error
		rootHash, _, _, err = store.FreezeTx(ctx, tx, ws, func(_ context.Context, _ pgx.Tx, _ []vfs.SnapshotEntry) (string, error) {
			freezeCalls++
			return "unexpected", nil
		})
		return err
	})
	if err != nil || freezeCalls != 0 || rootHash != "root-v1" {
		t.Fatalf("clean FreezeTx: calls=%d root=%q err=%v", freezeCalls, rootHash, err)
	}
}

func TestWriteRanges(t *testing.T) {
	ctx := t.Context()
	pool := pgtest.OpenPool(t)
	dataDir := t.TempDir()
	objs, err := objectstore.New(objectstore.Options{DataDir: dataDir, MaxObjectSize: objectstore.MinObjectSize})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	store, err := vfs.New(ctx, vfs.Options{DB: pool, Objects: objs, GCGrace: time.Nanosecond})
	if err != nil {
		t.Fatalf("vfs.New: %v", err)
	}
	ws := createWorkspace(t, store, pool, vfs.CreateWorkspaceOptions{})

	f, err := store.Create(ctx, ws, vfs.RootIno, "multi.bin", 0o644, 0, 0, true)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	const objSize = int(objectstore.MinObjectSize)
	const initSize = objSize*2 + objSize/2
	initData := make([]byte, initSize)
	for i := range initData {
		initData[i] = byte('a' + (i % 26))
	}
	if _, err := store.WriteAt(ctx, ws, f.Ino, 0, bytes.NewReader(initData)); err != nil {
		t.Fatalf("WriteAt initial: %v", err)
	}
	if got := countObjectFiles(t, dataDir); got != 3 {
		t.Fatalf("initial objects = %d, want 3", got)
	}

	ranges := []vfs.WriteRange{
		{Offset: 100, Data: []byte("HEAD-PATCH")},
		{Offset: int64(objSize - 8), Data: bytes.Repeat([]byte("S"), 16)},
		{Offset: int64(initSize + 32), Data: []byte("TAIL-EXT")},
	}
	attr, err := store.WriteRanges(ctx, ws, f.Ino, ranges)
	if err != nil {
		t.Fatalf("WriteRanges: %v", err)
	}
	wantSize := int64(initSize + 32 + len("TAIL-EXT"))
	if attr.Size != wantSize {
		t.Fatalf("WriteRanges Size = %d, want %d", attr.Size, wantSize)
	}

	want := make([]byte, wantSize)
	copy(want, initData)
	for _, r := range ranges {
		copy(want[r.Offset:], r.Data)
	}
	if got := readAll(t, store, ws, f.Ino, wantSize); !bytes.Equal(got, want) {
		t.Fatalf("Read after WriteRanges mismatch")
	}

	time.Sleep(time.Millisecond)
	if swept, err := store.SweepDeletedObjects(ctx, 10); err != nil || swept != 0 {
		t.Fatalf("SweepDeletedObjects = (%d, %v), want (0, nil)", swept, err)
	}
	if got := countObjectFiles(t, dataDir); got != 4 {
		t.Fatalf("objects after WriteRanges = %d, want 4 (3 reused + 1 packed)", got)
	}

	wantWriteBytes := int64(initSize + len("HEAD-PATCH") + 16 + len("TAIL-EXT"))
	if st := store.Stats(); st.WriteBytes != wantWriteBytes || st.ReadOps != 1 || st.ReadExtents != 8 {
		t.Fatalf("Stats() = %+v, want {WriteBytes:%d ReadOps:1 ReadExtents:8}", st, wantWriteBytes)
	}
}
