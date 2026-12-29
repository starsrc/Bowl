package fstree_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume/fstree"
)

func newTestEnvWithGrace(t *testing.T, maxObjSize int64, grace time.Duration) *testEnv {
	t.Helper()

	pool := pgtest.OpenPool(t)
	dataDir := t.TempDir()
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir:       dataDir,
		MaxObjectSize: maxObjSize,
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}

	layerStore, err := fstree.New(ctx, fstree.Options{
		DB:                 pool,
		Objects:            objStore,
		PendingDeleteGrace: grace,
	})
	if err != nil {
		t.Fatalf("fstree.New() error = %v", err)
	}

	return &testEnv{
		pool:    pool,
		dataDir: dataDir,
		objects: objStore,
		store:   layerStore,
	}
}

func TestApplyTreeOpsBatch_ValidationAndEmpty(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	l, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	quotaCalled := false
	res, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, nil, fstree.TreeBatchOptions{
		CheckQuota: func(filesDelta, bytesDelta int64) error {
			quotaCalled = true
			if filesDelta != 0 || bytesDelta != 0 {
				t.Errorf("empty batch CheckQuota(%d, %d), want (0, 0)", filesDelta, bytesDelta)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("empty ApplyTreeOpsBatch() error = %v", err)
	}
	if !quotaCalled {
		t.Fatalf("expected CheckQuota to be called for empty batch")
	}
	if res.FilesDelta != 0 || res.BytesDelta != 0 || len(res.CreatedInos) != 0 {
		t.Fatalf("unexpected empty result: %+v", res)
	}

	badCases := []struct {
		name string
		ops  []fstree.TreeOp
	}{
		{
			name: "unknown_kind",
			ops:  []fstree.TreeOp{{Kind: 99}},
		},
		{
			name: "zero_dir_ino",
			ops: []fstree.TreeOp{
				{Kind: fstree.TreeOpCreateFile, Dir: 0, Name: "f", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
			},
		},
		{
			name: "empty_symlink_target",
			ops: []fstree.TreeOp{
				{Kind: fstree.TreeOpSymlink, Dir: fstree.RootIno, Name: "s", SymlinkTarget: "", CreateMeta: fstree.CreateMeta{Mode: 0o777}},
			},
		},
		{
			name: "invalid_mknod_kind",
			ops: []fstree.TreeOp{
				{Kind: fstree.TreeOpMknod, Dir: fstree.RootIno, Name: "n", EntryKind: fstree.KindRegular, CreateMeta: fstree.CreateMeta{Mode: 0o644}},
			},
		},
		{
			name: "invalid_mode",
			ops: []fstree.TreeOp{
				{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "f", CreateMeta: fstree.CreateMeta{Mode: 0o10000}},
			},
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, tc.ops, fstree.TreeBatchOptions{}); !errors.Is(err, fstree.ErrInvalidInput) {
				t.Fatalf("ApplyTreeOpsBatch(%s) err = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}

	if _, err := env.store.Seal(ctx, l.ID); err != nil {
		t.Fatalf("Seal() error = %v", err)
	}
	if _, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, nil, fstree.TreeBatchOptions{}); !errors.Is(err, fstree.ErrReadOnly) {
		t.Fatalf("empty batch on sealed layer err = %v, want ErrReadOnly", err)
	}
	if _, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "a", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
	}, fstree.TreeBatchOptions{}); !errors.Is(err, fstree.ErrReadOnly) {
		t.Fatalf("batch on sealed layer err = %v, want ErrReadOnly", err)
	}

	if _, err := env.store.ApplyTreeOpsBatch(ctx, "missing-layer-id", nil, fstree.TreeBatchOptions{}); !errors.Is(err, fstree.ErrNotFound) {
		t.Fatalf("batch on missing layer err = %v, want ErrNotFound", err)
	}

	if err := env.store.Delete(ctx, l.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestApplyTreeOpsBatch_NestedCreatesHardlinksXattrsSetAttr(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	l, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	tsA := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	tsM := time.Date(2025, 2, 3, 4, 5, 6, 0, time.UTC)
	tsC := time.Date(2025, 3, 4, 5, 6, 7, 0, time.UTC)
	newMode := uint32(0o600)
	newUID := uint32(1000)
	newGID := uint32(2000)

	res1, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "a", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("batch 1 error = %v", err)
	}
	dirA := res1.CreatedInos[0]

	res2, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpMkdir, Dir: dirA, Name: "b", CreateMeta: fstree.CreateMeta{Mode: 0o750}},
		{Kind: fstree.TreeOpSymlink, Dir: dirA, Name: "sym", SymlinkTarget: "b/file.txt", CreateMeta: fstree.CreateMeta{Mode: 0o777}},
		{Kind: fstree.TreeOpMknod, Dir: dirA, Name: "fifo", EntryKind: fstree.KindFIFO, CreateMeta: fstree.CreateMeta{Mode: 0o666}},
		{Kind: fstree.TreeOpMknod, Dir: dirA, Name: "chr", EntryKind: fstree.KindChar, CreateMeta: fstree.CreateMeta{Mode: 0o660, Rdev: 0x0103}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("batch 2 error = %v", err)
	}
	if res2.FilesDelta != 4 || res2.BytesDelta != 0 {
		t.Fatalf("batch 2 deltas = (%d, %d), want (4, 0)", res2.FilesDelta, res2.BytesDelta)
	}
	dirB, symIno, chrIno := res2.CreatedInos[0], res2.CreatedInos[1], res2.CreatedInos[3]

	res3, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpCreateFile, Dir: dirB, Name: "file.txt", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("batch 3 error = %v", err)
	}
	fileIno := res3.CreatedInos[0]

	if _, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpLink, Dir: dirB, Name: "link.txt", Target: fileIno},
		{Kind: fstree.TreeOpSetXattr, Target: fileIno, XattrName: "user.k1", XattrValue: []byte("v1")},
		{Kind: fstree.TreeOpSetXattr, Target: fileIno, XattrName: "user.k2", XattrValue: []byte("v2")},
		{Kind: fstree.TreeOpSetXattr, Target: fileIno, XattrName: "user.k1", XattrValue: []byte("v1-updated")},
		{Kind: fstree.TreeOpRemoveXattr, Target: fileIno, XattrName: "user.k2"},
		{Kind: fstree.TreeOpSetAttr, Target: fileIno, SetAttr: fstree.SetAttrInput{
			Mode: &newMode, UID: &newUID, GID: &newGID, Atime: &tsA, Mtime: &tsM, Ctime: &tsC,
		}},
	}, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("batch 4 error = %v", err)
	}

	rootAttr, err := env.store.GetAttr(ctx, l.ID, fstree.RootIno)
	if err != nil || rootAttr.Nlink != 3 {
		t.Fatalf("root attr = (%+v, %v), want Nlink=3", rootAttr, err)
	}
	dirAAttr, err := env.store.GetAttr(ctx, l.ID, dirA)
	if err != nil || dirAAttr.Nlink != 3 {
		t.Fatalf("/a attr = (%+v, %v), want Nlink=3", dirAAttr, err)
	}
	fileAttr, err := env.store.GetAttr(ctx, l.ID, fileIno)
	if err != nil {
		t.Fatalf("GetAttr(file) error = %v", err)
	}
	if fileAttr.Nlink != 2 || fileAttr.Mode != 0o600 || fileAttr.UID != 1000 || fileAttr.GID != 2000 ||
		!fileAttr.Atime.Equal(tsA) || !fileAttr.Mtime.Equal(tsM) || !fileAttr.Ctime.Equal(tsC) {
		t.Fatalf("unexpected file attr: %+v", fileAttr)
	}
	resolved, err := env.store.ResolvePath(ctx, l.ID, "/a/sym", true)
	if err != nil || resolved.Ino != fileIno {
		t.Fatalf("ResolvePath(/a/sym) = (%+v, %v), want ino %d", resolved, err, fileIno)
	}
	target, err := env.store.ReadLink(ctx, l.ID, symIno)
	if err != nil || target != "b/file.txt" {
		t.Fatalf("ReadLink = (%q, %v), want b/file.txt", target, err)
	}
	chrAttr, err := env.store.GetAttr(ctx, l.ID, chrIno)
	if err != nil || chrAttr.Kind != fstree.KindChar || chrAttr.Rdev != 0x0103 {
		t.Fatalf("chr attr = (%+v, %v)", chrAttr, err)
	}
	xv, err := env.store.GetXattr(ctx, l.ID, fileIno, "user.k1")
	if err != nil || string(xv) != "v1-updated" {
		t.Fatalf("GetXattr(user.k1) = (%q, %v), want v1-updated", string(xv), err)
	}
	if _, err := env.store.GetXattr(ctx, l.ID, fileIno, "user.k2"); !errors.Is(err, fstree.ErrXattrNotFound) {
		t.Fatalf("GetXattr(user.k2) err = %v, want ErrXattrNotFound", err)
	}

	payload := bytes.Repeat([]byte("hello-hardlink!"), 100)
	if _, err := env.store.WriteFile(ctx, l.ID, fileIno, bytes.NewReader(payload)); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	resU1, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpUnlink, Dir: dirB, Name: "file.txt"},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("unlink first hardlink error = %v", err)
	}
	if resU1.FilesDelta != 0 || resU1.BytesDelta != 0 {
		t.Fatalf("unlink 1st link deltas = (%d, %d), want (0, 0)", resU1.FilesDelta, resU1.BytesDelta)
	}
	if got := readAllFile(t, env.store, l.ID, fileIno); !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch after first unlink")
	}

	resU2, err := env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpUnlink, Dir: dirB, Name: "link.txt"},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("unlink final hardlink error = %v", err)
	}
	if resU2.FilesDelta != -1 || resU2.BytesDelta != -int64(len(payload)) {
		t.Fatalf("unlink final link deltas = (%d, %d), want (-1, %d)", resU2.FilesDelta, resU2.BytesDelta, -int64(len(payload)))
	}
	if env.countDiskObjects(t) != 0 {
		t.Fatalf("expected 0 disk objects after unlinking final hardlink, got %d", env.countDiskObjects(t))
	}

	if err := env.store.Delete(ctx, l.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestApplyTreeOpsBatch_RenameSwapAndEphemeral(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	aAttr, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "a", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(a) error = %v", err)
	}
	bAttr, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "b", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(b) error = %v", err)
	}
	victimAttr, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "victim", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(victim) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, victimAttr.Ino, strings.NewReader("victim-data")); err != nil {
		t.Fatalf("WriteFile(victim) error = %v", err)
	}
	dirAttr, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "dir1", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir1) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, dirAttr.Ino, "inside", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(inside) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	cl, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	ops := []fstree.TreeOp{
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: "a", NewDir: fstree.RootIno, NewName: ".tmp1"},
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: "b", NewDir: fstree.RootIno, NewName: "a"},
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: ".tmp1", NewDir: fstree.RootIno, NewName: "b"},
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: "dir1", NewDir: fstree.RootIno, NewName: "dir2"},
		{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "ephemeral-file", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpUnlink, Dir: fstree.RootIno, Name: "ephemeral-file"},
		{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "replacement", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: "replacement", NewDir: fstree.RootIno, NewName: "victim"},
	}

	res, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, ops, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("ApplyTreeOpsBatch() error = %v", err)
	}
	if res.FilesDelta != 0 || res.BytesDelta != -int64(len("victim-data")) {
		t.Fatalf("deltas = (%d, %d), want (0, %d)", res.FilesDelta, res.BytesDelta, -int64(len("victim-data")))
	}

	gotA, err := env.store.Lookup(ctx, cl.ID, fstree.RootIno, "a")
	if err != nil || gotA.Ino != bAttr.Ino {
		t.Fatalf("Lookup(a) = (%+v, %v), want ino %d", gotA, err, bAttr.Ino)
	}
	gotB, err := env.store.Lookup(ctx, cl.ID, fstree.RootIno, "b")
	if err != nil || gotB.Ino != aAttr.Ino {
		t.Fatalf("Lookup(b) = (%+v, %v), want ino %d", gotB, err, aAttr.Ino)
	}
	gotVictim, err := env.store.Lookup(ctx, cl.ID, fstree.RootIno, "victim")
	if err != nil || gotVictim.Ino != res.CreatedInos[6] {
		t.Fatalf("Lookup(victim) = (%+v, %v), want ino %d", gotVictim, err, res.CreatedInos[6])
	}
	if _, err := env.store.ResolvePath(ctx, cl.ID, "/dir2/inside", false); err != nil {
		t.Fatalf("ResolvePath(/dir2/inside) error = %v", err)
	}
	for _, absent := range []string{".tmp1", "dir1", "ephemeral-file", "replacement"} {
		if _, err := env.store.Lookup(ctx, cl.ID, fstree.RootIno, absent); !errors.Is(err, fstree.ErrNotFound) {
			t.Fatalf("expected %q absent, got err=%v", absent, err)
		}
	}

	baseA, err := env.store.Lookup(ctx, base.ID, fstree.RootIno, "a")
	if err != nil || baseA.Ino != aAttr.Ino {
		t.Fatalf("base Lookup(a) = (%+v, %v), want ino %d", baseA, err, aAttr.Ino)
	}
	if got := string(readAllFile(t, env.store, base.ID, victimAttr.Ino)); got != "victim-data" {
		t.Fatalf("base victim content = %q, want victim-data", got)
	}

	subDir, err := env.store.Mkdir(ctx, cl.ID, dirAttr.Ino, "sub", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(sub) error = %v", err)
	}
	_, err = env.store.ApplyTreeOpsBatch(ctx, cl.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: "dir2", NewDir: subDir.Ino, NewName: "cycle"},
	}, fstree.TreeBatchOptions{})
	if !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("cycle rename err = %v, want ErrInvalidInput", err)
	}

	if err := env.store.Delete(ctx, cl.ID); err != nil {
		t.Fatalf("Delete(cl) error = %v", err)
	}
	if err := env.store.Delete(ctx, base.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestApplyTreeOpsBatch_DirEmptyRefillAndLeafSplit(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	dirRes, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "small", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "split", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "big_new", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "to_empty", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("mkdir ApplyTreeOpsBatch() error = %v", err)
	}
	smallIno := dirRes.CreatedInos[0]
	splitIno := dirRes.CreatedInos[1]
	bigNewIno := dirRes.CreatedInos[2]
	toEmptyIno := dirRes.CreatedInos[3]

	initOps := []fstree.TreeOp{
		{Kind: fstree.TreeOpCreateFile, Dir: smallIno, Name: "s1", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpCreateFile, Dir: smallIno, Name: "s2", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
	}
	for i := range 50 {
		initOps = append(initOps, fstree.TreeOp{
			Kind: fstree.TreeOpCreateFile, Dir: splitIno, Name: fmt.Sprintf("orig-%03d", i), CreateMeta: fstree.CreateMeta{Mode: 0o644},
		})
	}
	for i := range 150 {
		initOps = append(initOps, fstree.TreeOp{
			Kind: fstree.TreeOpCreateFile, Dir: bigNewIno, Name: fmt.Sprintf("big-%03d", i), CreateMeta: fstree.CreateMeta{Mode: 0o644},
		})
	}
	for i := range 80 {
		initOps = append(initOps, fstree.TreeOp{
			Kind: fstree.TreeOpCreateFile, Dir: toEmptyIno, Name: fmt.Sprintf("drop-%03d", i), CreateMeta: fstree.CreateMeta{Mode: 0o644},
		})
	}

	if _, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, initOps, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("init ApplyTreeOpsBatch() error = %v", err)
	}

	if entries, err := env.store.ReadDir(ctx, base.ID, bigNewIno); err != nil || len(entries) != 150 {
		t.Fatalf("ReadDir(big_new) = (%d, %v), want 150", len(entries), err)
	}

	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}
	cl, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	mutOps := []fstree.TreeOp{
		{Kind: fstree.TreeOpUnlink, Dir: smallIno, Name: "s1"},
		{Kind: fstree.TreeOpUnlink, Dir: smallIno, Name: "s2"},
		{Kind: fstree.TreeOpCreateFile, Dir: smallIno, Name: "r1", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpCreateFile, Dir: smallIno, Name: "r2", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpCreateFile, Dir: smallIno, Name: "r3", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
	}
	for i := range 20 {
		mutOps = append(mutOps, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink, Dir: splitIno, Name: fmt.Sprintf("orig-%03d", i),
		})
	}
	for i := range 100 {
		mutOps = append(mutOps, fstree.TreeOp{
			Kind: fstree.TreeOpCreateFile, Dir: splitIno, Name: fmt.Sprintf("new-%03d", i), CreateMeta: fstree.CreateMeta{Mode: 0o644},
		})
	}
	for i := range 80 {
		mutOps = append(mutOps, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink, Dir: toEmptyIno, Name: fmt.Sprintf("drop-%03d", i),
		})
	}

	mutRes, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, mutOps, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("mut ApplyTreeOpsBatch() error = %v", err)
	}
	if mutRes.FilesDelta != 1 {
		t.Fatalf("mut FilesDelta = %d, want 1", mutRes.FilesDelta)
	}

	if entries, err := env.store.ReadDir(ctx, cl.ID, smallIno); err != nil || len(entries) != 3 {
		t.Fatalf("cl ReadDir(small) = (%d, %v), want 3", len(entries), err)
	}
	if entries, err := env.store.ReadDir(ctx, cl.ID, splitIno); err != nil || len(entries) != 130 {
		t.Fatalf("cl ReadDir(split) = (%d, %v), want 130", len(entries), err)
	}
	if entries, err := env.store.ReadDir(ctx, cl.ID, toEmptyIno); err != nil || len(entries) != 0 {
		t.Fatalf("cl ReadDir(to_empty) = (%d, %v), want 0", len(entries), err)
	}

	var emptyExclusiveOps []fstree.TreeOp
	for i := 20; i < 50; i++ {
		emptyExclusiveOps = append(emptyExclusiveOps, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink, Dir: splitIno, Name: fmt.Sprintf("orig-%03d", i),
		})
	}
	for i := range 100 {
		emptyExclusiveOps = append(emptyExclusiveOps, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink, Dir: splitIno, Name: fmt.Sprintf("new-%03d", i),
		})
	}
	for i := range 70 {
		emptyExclusiveOps = append(emptyExclusiveOps, fstree.TreeOp{
			Kind: fstree.TreeOpCreateFile, Dir: toEmptyIno, Name: fmt.Sprintf("refill-%03d", i), CreateMeta: fstree.CreateMeta{Mode: 0o644},
		})
	}
	if _, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, emptyExclusiveOps, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("emptyExclusive ApplyTreeOpsBatch() error = %v", err)
	}
	if entries, err := env.store.ReadDir(ctx, cl.ID, splitIno); err != nil || len(entries) != 0 {
		t.Fatalf("cl ReadDir(split) after empty = (%d, %v), want 0", len(entries), err)
	}
	if entries, err := env.store.ReadDir(ctx, cl.ID, toEmptyIno); err != nil || len(entries) != 70 {
		t.Fatalf("cl ReadDir(to_empty) after refill = (%d, %v), want 70", len(entries), err)
	}

	if entries, err := env.store.ReadDir(ctx, base.ID, smallIno); err != nil || len(entries) != 2 {
		t.Fatalf("base ReadDir(small) = (%d, %v), want 2", len(entries), err)
	}
	if entries, err := env.store.ReadDir(ctx, base.ID, splitIno); err != nil || len(entries) != 50 {
		t.Fatalf("base ReadDir(split) = (%d, %v), want 50", len(entries), err)
	}
	if entries, err := env.store.ReadDir(ctx, base.ID, toEmptyIno); err != nil || len(entries) != 80 {
		t.Fatalf("base ReadDir(to_empty) = (%d, %v), want 80", len(entries), err)
	}

	if err := env.store.Delete(ctx, cl.ID); err != nil {
		t.Fatalf("Delete(cl) error = %v", err)
	}
	if err := env.store.Delete(ctx, base.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestApplyTreeOpsBatch_QuotaRejectionRollback(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	l, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	f1, err := env.store.CreateFile(ctx, l.ID, fstree.RootIno, "existing", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile() error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, l.ID, f1.Ino, strings.NewReader("1234567890")); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	before := env.counts(t)

	errQuota := errors.New("quota exceeded")
	var gotFiles, gotBytes int64
	_, err = env.store.ApplyTreeOpsBatch(ctx, l.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpUnlink, Dir: fstree.RootIno, Name: "existing"},
		{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "n1", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "n2", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
		{Kind: fstree.TreeOpCreateFile, Dir: fstree.RootIno, Name: "n3", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
	}, fstree.TreeBatchOptions{
		CheckQuota: func(filesDelta, bytesDelta int64) error {
			gotFiles = filesDelta
			gotBytes = bytesDelta
			return errQuota
		},
	})
	if !errors.Is(err, errQuota) {
		t.Fatalf("ApplyTreeOpsBatch() err = %v, want %v", err, errQuota)
	}
	if gotFiles != 2 || gotBytes != -10 {
		t.Fatalf("CheckQuota got (%d, %d), want (2, -10)", gotFiles, gotBytes)
	}

	after := env.counts(t)
	if after != before {
		t.Fatalf("table counts changed after rollback: before=%+v after=%+v", before, after)
	}
	if got := string(readAllFile(t, env.store, l.ID, f1.Ino)); got != "1234567890" {
		t.Fatalf("existing file content = %q after rollback, want 1234567890", got)
	}
	if _, err := env.store.Lookup(ctx, l.ID, fstree.RootIno, "n1"); !errors.Is(err, fstree.ErrNotFound) {
		t.Fatalf("expected n1 not created after rollback, got %v", err)
	}

	if err := env.store.Delete(ctx, l.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestPendingDeleteGrace(t *testing.T) {
	ctx := context.Background()

	pool := pgtest.OpenPool(t)
	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: t.TempDir(), MaxObjectSize: 64 << 10})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	if _, err := fstree.New(ctx, fstree.Options{DB: pool, Objects: objStore, PendingDeleteGrace: -time.Second}); !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("fstree.New(negative grace) err = %v, want ErrInvalidInput", err)
	}

	grace := 120 * time.Millisecond
	env := newTestEnvWithGrace(t, 64<<10, grace)

	l1, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(l1) error = %v", err)
	}
	f1, err := env.store.CreateFile(ctx, l1.ID, fstree.RootIno, "f1", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	f2, err := env.store.CreateFile(ctx, l1.ID, fstree.RootIno, "f2", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	f3, err := env.store.CreateFile(ctx, l1.ID, fstree.RootIno, "f3", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f3) error = %v", err)
	}
	for _, f := range []fstree.Attr{f1, f2, f3} {
		if _, err := env.store.WriteFile(ctx, l1.ID, f.Ino, strings.NewReader("payload-"+fmt.Sprint(f.Ino))); err != nil {
			t.Fatalf("WriteFile(%d) error = %v", f.Ino, err)
		}
	}
	if got := env.countDiskObjects(t); got != 3 {
		t.Fatalf("disk objects before delete = %d, want 3", got)
	}

	if err := env.store.Unlink(ctx, l1.ID, fstree.RootIno, "f1"); err != nil {
		t.Fatalf("Unlink(f1) error = %v", err)
	}
	if _, err := env.store.ApplyTreeOpsBatch(ctx, l1.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpUnlink, Dir: fstree.RootIno, Name: "f2"},
	}, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("ApplyTreeOpsBatch(unlink f2) error = %v", err)
	}
	if err := env.store.Truncate(ctx, l1.ID, f3.Ino, 0); err != nil {
		t.Fatalf("Truncate(f3, 0) error = %v", err)
	}

	c := env.counts(t)
	if c.pendingObjectDeletes != 3 || c.storeObjects != 3 {
		t.Fatalf("within grace window: counts=%+v, want pending=3 storeObjects=3", c)
	}

	if _, err := env.store.Seal(ctx, l1.ID); err != nil {
		t.Fatalf("Seal(l1) error = %v", err)
	}
	if err := env.store.Delete(ctx, l1.ID); err != nil {
		t.Fatalf("Delete(l1) error = %v", err)
	}
	c = env.counts(t)
	if c.pendingObjectDeletes != 3 || c.storeObjects != 3 {
		t.Fatalf("after Seal+Delete within grace: counts=%+v, want pending=3 storeObjects=3", c)
	}

	time.Sleep(grace + 50*time.Millisecond)

	l2, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(l2) error = %v", err)
	}
	f4, err := env.store.CreateFile(ctx, l2.ID, fstree.RootIno, "f4", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f4) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, l2.ID, f4.Ino, strings.NewReader("fresh-payload")); err != nil {
		t.Fatalf("WriteFile(f4) error = %v", err)
	}
	if err := env.store.Delete(ctx, l2.ID); err != nil {
		t.Fatalf("Delete(l2) error = %v", err)
	}

	c = env.counts(t)
	if c.pendingObjectDeletes != 1 || c.storeObjects != 1 {
		t.Fatalf("after grace elapsed for l1 but not l2: counts=%+v, want pending=1 storeObjects=1", c)
	}

	time.Sleep(grace + 50*time.Millisecond)
	l3, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(l3) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, l3.ID); err != nil {
		t.Fatalf("Seal(l3) error = %v", err)
	}
	if err := env.store.Delete(ctx, l3.ID); err != nil {
		t.Fatalf("Delete(l3) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestApplyTreeOpsBatch_ConcurrentDeadlockAndRefcountStress(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(base) error = %v", err)
	}
	dirRes, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "hot", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "keep", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("base mkdir error = %v", err)
	}
	hotDirIno := dirRes.CreatedInos[0]
	keepDirIno := dirRes.CreatedInos[1]

	var fileOps []fstree.TreeOp
	for i := range 70 {
		fileOps = append(fileOps, fstree.TreeOp{
			Kind: fstree.TreeOpCreateFile, Dir: hotDirIno, Name: fmt.Sprintf("f-%03d", i), CreateMeta: fstree.CreateMeta{Mode: 0o644},
		})
	}
	fileRes, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, fileOps, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("base create files error = %v", err)
	}
	if _, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpLink, Dir: keepDirIno, Name: "hard-0", Target: fileRes.CreatedInos[0]},
		{Kind: fstree.TreeOpSetXattr, Target: fileRes.CreatedInos[0], XattrName: "user.base", XattrValue: []byte("baseval")},
	}, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("base link/xattr error = %v", err)
	}

	var baseWrites []fstree.FileDataWrite
	for i := range 10 {
		data := bytes.Repeat([]byte{byte('a' + i)}, 256)
		baseWrites = append(baseWrites, fstree.FileDataWrite{
			Ino:    fileRes.CreatedInos[i],
			Size:   int64(len(data)),
			Reader: bytes.NewReader(data),
		})
	}
	if err := env.store.WriteFilesBatch(ctx, base.ID, baseWrites); err != nil {
		t.Fatalf("base WriteFilesBatch() error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	const (
		workers = 8
		rounds  = 6
	)
	var wg sync.WaitGroup
	errCh := make(chan error, workers*rounds*4)

	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for r := range rounds {
				cl1, err := env.store.Clone(ctx, base.ID)
				if err != nil {
					errCh <- fmt.Errorf("w%d r%d Clone(base): %w", workerID, r, err)
					return
				}

				mode := uint32(0o600)
				ops1 := []fstree.TreeOp{
					{Kind: fstree.TreeOpRename, Dir: hotDirIno, Name: "f-001", NewDir: hotDirIno, NewName: ".tmp"},
					{Kind: fstree.TreeOpRename, Dir: hotDirIno, Name: "f-002", NewDir: hotDirIno, NewName: "f-001"},
					{Kind: fstree.TreeOpRename, Dir: hotDirIno, Name: ".tmp", NewDir: hotDirIno, NewName: "f-002"},
					{Kind: fstree.TreeOpUnlink, Dir: hotDirIno, Name: "f-000"},
					{Kind: fstree.TreeOpUnlink, Dir: hotDirIno, Name: "f-003"},
					{Kind: fstree.TreeOpSetAttr, Target: fileRes.CreatedInos[4], SetAttr: fstree.SetAttrInput{Mode: &mode}},
					{Kind: fstree.TreeOpSetXattr, Target: fileRes.CreatedInos[0], XattrName: "user.w", XattrValue: []byte(fmt.Sprintf("%d-%d", workerID, r))},
					{Kind: fstree.TreeOpMkdir, Dir: keepDirIno, Name: fmt.Sprintf("sub-%d-%d", workerID, r), CreateMeta: fstree.CreateMeta{Mode: 0o755}},
				}
				res1, err := env.store.ApplyTreeOpsBatch(ctx, cl1.ID, ops1, fstree.TreeBatchOptions{})
				if err != nil {
					errCh <- fmt.Errorf("w%d r%d ApplyTreeOpsBatch(1): %w", workerID, r, err)
					return
				}
				subDirIno := res1.CreatedInos[7]

				resLeaf, err := env.store.ApplyTreeOpsBatch(ctx, cl1.ID, []fstree.TreeOp{
					{Kind: fstree.TreeOpCreateFile, Dir: subDirIno, Name: "leaf", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
				}, fstree.TreeBatchOptions{})
				if err != nil {
					errCh <- fmt.Errorf("w%d r%d create leaf: %w", workerID, r, err)
					return
				}
				leafIno := resLeaf.CreatedInos[0]

				if _, err := env.store.Link(ctx, cl1.ID, subDirIno, "leaf-hl", leafIno); err != nil {
					errCh <- fmt.Errorf("w%d r%d link leaf: %w", workerID, r, err)
					return
				}

				payload := bytes.Repeat([]byte{byte(workerID + r)}, 128)
				if err := env.store.WriteFilesBatch(ctx, cl1.ID, []fstree.FileDataWrite{
					{Ino: leafIno, Size: int64(len(payload)), Reader: bytes.NewReader(payload)},
				}); err != nil {
					errCh <- fmt.Errorf("w%d r%d WriteFilesBatch: %w", workerID, r, err)
					return
				}

				if _, err := env.store.Seal(ctx, cl1.ID); err != nil {
					errCh <- fmt.Errorf("w%d r%d Seal(cl1): %w", workerID, r, err)
					return
				}
				cl2, err := env.store.Clone(ctx, cl1.ID)
				if err != nil {
					errCh <- fmt.Errorf("w%d r%d Clone(cl1): %w", workerID, r, err)
					return
				}

				var subWG sync.WaitGroup
				subWG.Add(2)
				go func() {
					defer subWG.Done()
					if err := env.store.Delete(ctx, cl1.ID); err != nil {
						errCh <- fmt.Errorf("w%d r%d Delete(cl1): %w", workerID, r, err)
					}
				}()
				go func() {
					defer subWG.Done()
					_, err := env.store.ApplyTreeOpsBatch(ctx, cl2.ID, []fstree.TreeOp{
						{Kind: fstree.TreeOpUnlink, Dir: subDirIno, Name: "leaf"},
						{Kind: fstree.TreeOpUnlink, Dir: subDirIno, Name: "leaf-hl"},
						{Kind: fstree.TreeOpRmdir, Dir: keepDirIno, Name: fmt.Sprintf("sub-%d-%d", workerID, r)},
						{Kind: fstree.TreeOpUnlink, Dir: keepDirIno, Name: "hard-0"},
					}, fstree.TreeBatchOptions{})
					if err != nil {
						errCh <- fmt.Errorf("w%d r%d ApplyTreeOpsBatch(2): %w", workerID, r, err)
					}
				}()
				subWG.Wait()

				if err := env.store.Delete(ctx, cl2.ID); err != nil {
					errCh <- fmt.Errorf("w%d r%d Delete(cl2): %w", workerID, r, err)
					return
				}
			}
		}(w)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent stress error: %v", err)
	}
	if t.Failed() {
		return
	}

	if entries, err := env.store.ReadDir(ctx, base.ID, hotDirIno); err != nil || len(entries) != 70 {
		t.Fatalf("base ReadDir(hot) = (%d, %v), want 70", len(entries), err)
	}
	if err := env.store.Delete(ctx, base.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	env.assertAllEmpty(t)
}

func TestApplyTreeOpsBatch_SharedMetadataOnlyAndEdgeSemantics(t *testing.T) {
	env := newTestEnv(t, 64<<10)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(base) error = %v", err)
	}
	r1, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "d1", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
		{Kind: fstree.TreeOpMkdir, Dir: fstree.RootIno, Name: "d2", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("batch 1 error = %v", err)
	}
	d1Ino, d2Ino := r1.CreatedInos[0], r1.CreatedInos[1]

	r2, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpMkdir, Dir: d1Ino, Name: "child_dir", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
		{Kind: fstree.TreeOpMkdir, Dir: d2Ino, Name: "empty_target", CreateMeta: fstree.CreateMeta{Mode: 0o755}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("batch 2 error = %v", err)
	}
	childDirIno := r2.CreatedInos[0]

	r3, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpCreateFile, Dir: childDirIno, Name: "data.bin", CreateMeta: fstree.CreateMeta{Mode: 0o644}},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("batch 3 error = %v", err)
	}
	fileIno := r3.CreatedInos[0]

	if _, err := env.store.ApplyTreeOpsBatch(ctx, base.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpLink, Dir: childDirIno, Name: "data_hl.bin", Target: fileIno},
		{Kind: fstree.TreeOpSetXattr, Target: fileIno, XattrName: "user.orig", XattrValue: []byte("orig")},
	}, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("batch 4 error = %v", err)
	}

	payload := []byte("shared-object-payload")
	if _, err := env.store.WriteFile(ctx, base.ID, fileIno, bytes.NewReader(payload)); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	cl, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	newDirMode := uint32(0o700)
	newFileMode := uint32(0o600)
	if _, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpSetAttr, Target: childDirIno, SetAttr: fstree.SetAttrInput{Mode: &newDirMode}},
		{Kind: fstree.TreeOpSetXattr, Target: childDirIno, XattrName: "user.dir", XattrValue: []byte("d")},
		{Kind: fstree.TreeOpSetAttr, Target: fileIno, SetAttr: fstree.SetAttrInput{Mode: &newFileMode}},
		{Kind: fstree.TreeOpRemoveXattr, Target: fileIno, XattrName: "user.orig"},
		{Kind: fstree.TreeOpRename, Dir: childDirIno, Name: "data.bin", NewDir: childDirIno, NewName: "data.bin"},
		{Kind: fstree.TreeOpRename, Dir: childDirIno, Name: "data.bin", NewDir: childDirIno, NewName: "data_hl.bin"},
	}, fstree.TreeBatchOptions{}); err != nil {
		t.Fatalf("metadata-only ApplyTreeOpsBatch() error = %v", err)
	}

	if got := string(readAllFile(t, env.store, cl.ID, fileIno)); got != string(payload) {
		t.Fatalf("cl file content = %q, want %q", got, string(payload))
	}
	if entries, err := env.store.ReadDir(ctx, cl.ID, childDirIno); err != nil || len(entries) != 2 {
		t.Fatalf("cl ReadDir(child_dir) = (%d, %v), want 2", len(entries), err)
	}
	if xv, err := env.store.GetXattr(ctx, base.ID, fileIno, "user.orig"); err != nil || string(xv) != "orig" {
		t.Fatalf("base xattr = (%q, %v), want orig", string(xv), err)
	}

	mvRes, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpRename, Dir: d1Ino, Name: "child_dir", NewDir: d2Ino, NewName: "empty_target"},
	}, fstree.TreeBatchOptions{})
	if err != nil {
		t.Fatalf("cross-dir rename overwriting empty dir error = %v", err)
	}
	if mvRes.FilesDelta != -1 || mvRes.BytesDelta != 0 {
		t.Fatalf("rename overwrite empty dir deltas = (%d, %d), want (-1, 0)", mvRes.FilesDelta, mvRes.BytesDelta)
	}
	parentViaDotDot, err := env.store.ResolvePath(ctx, cl.ID, "/d2/empty_target/..", false)
	if err != nil || parentViaDotDot.Ino != d2Ino {
		t.Fatalf("ResolvePath(/d2/empty_target/..) = (%+v, %v), want d2 ino %d", parentViaDotDot, err, d2Ino)
	}
	d1Attr, err := env.store.GetAttr(ctx, cl.ID, d1Ino)
	if err != nil || d1Attr.Nlink != 2 {
		t.Fatalf("d1 attr = (%+v, %v), want Nlink=2", d1Attr, err)
	}
	d2Attr, err := env.store.GetAttr(ctx, cl.ID, d2Ino)
	if err != nil || d2Attr.Nlink != 3 {
		t.Fatalf("d2 attr = (%+v, %v), want Nlink=3", d2Attr, err)
	}

	if _, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpRemoveXattr, Target: fileIno, XattrName: "user.missing"},
	}, fstree.TreeBatchOptions{}); !errors.Is(err, fstree.ErrXattrNotFound) {
		t.Fatalf("remove missing xattr err = %v, want ErrXattrNotFound", err)
	}
	if _, err := env.store.ApplyTreeOpsBatch(ctx, cl.ID, []fstree.TreeOp{
		{Kind: fstree.TreeOpRename, Dir: fstree.RootIno, Name: "d1", NewDir: d2Ino, NewName: "empty_target"},
	}, fstree.TreeBatchOptions{}); !errors.Is(err, fstree.ErrNotEmpty) {
		t.Fatalf("rename over non-empty dir err = %v, want ErrNotEmpty", err)
	}

	if err := env.store.Delete(ctx, cl.ID); err != nil {
		t.Fatalf("Delete(cl) error = %v", err)
	}
	if err := env.store.Delete(ctx, base.ID); err != nil {
		t.Fatalf("Delete(base) error = %v", err)
	}
	env.assertAllEmpty(t)
}
