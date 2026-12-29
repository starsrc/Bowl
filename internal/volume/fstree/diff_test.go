package fstree_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

func assertDiffEntries(t *testing.T, got, want []fstree.DiffEntry) {
	t.Helper()
	if got == nil {
		t.Fatalf("Diff() returned nil slice, want non-nil slice")
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Diff() mismatch:\ngot:  %+v\nwant: %+v", got, want)
	}
}

func TestDiffValidationAndNotFound(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	l1, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	missingID := fstree.TreeID("missing-layer-id")

	if _, err := env.store.Diff(nil, l1.ID, l1.ID, ""); !errors.Is(err, fstree.ErrNilContext) {
		t.Fatalf("Diff(nil ctx) err = %v, want ErrNilContext", err)
	}
	if _, err := env.store.Diff(ctx, "", l1.ID, ""); !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("Diff(empty baseID) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, "bad/id", ""); !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("Diff(invalid targetID) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, l1.ID, "/bad\x00path"); !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("Diff(NUL subpath) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, l1.ID, "/\xff\xfe"); !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("Diff(invalid UTF-8 subpath) err = %v, want ErrInvalidInput", err)
	}
	longComp := "/" + strings.Repeat("a", fstree.MaxEntryNameLength+1)
	if _, err := env.store.Diff(ctx, l1.ID, l1.ID, longComp); !errors.Is(err, fstree.ErrInvalidInput) {
		t.Fatalf("Diff(too long subpath component) err = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Diff(ctx, missingID, l1.ID, ""); !errors.Is(err, fstree.ErrNotFound) {
		t.Fatalf("Diff(missing base) err = %v, want ErrNotFound", err)
	}
	if _, err := env.store.Diff(ctx, l1.ID, missingID, ""); !errors.Is(err, fstree.ErrNotFound) {
		t.Fatalf("Diff(missing target) err = %v, want ErrNotFound", err)
	}
	if _, err := env.store.Diff(ctx, missingID, missingID, ""); !errors.Is(err, fstree.ErrNotFound) {
		t.Fatalf("Diff(same missing id) err = %v, want ErrNotFound", err)
	}

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := env.store.Diff(canceledCtx, l1.ID, l1.ID, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("Diff(canceled ctx) err = %v, want context.Canceled", err)
	}
}

func TestDiffIdenticalAndUntouchedClone(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dirA, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "a", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir() error = %v", err)
	}
	fileF, err := env.store.CreateFile(ctx, base.ID, dirA.Ino, "f.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile() error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, fileF.Ino, bytes.NewReader([]byte("hello"))); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal() error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, base.ID, "")
	if err != nil {
		t.Fatalf("Diff(base, base) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})

	clone, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	got, err = env.store.Diff(ctx, base.ID, clone.ID, "/")
	if err != nil {
		t.Fatalf("Diff(base, untouched clone) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})

	now := time.Now().Add(time.Hour).UTC()
	if _, err := env.store.SetAttr(ctx, clone.ID, fileF.Ino, fstree.SetAttrInput{
		Atime: &now,
		Mtime: &now,
		Ctime: &now,
	}); err != nil {
		t.Fatalf("SetAttr(file) error = %v", err)
	}
	if _, err := env.store.SetAttr(ctx, clone.ID, dirA.Ino, fstree.SetAttrInput{
		Atime: &now,
		Mtime: &now,
		Ctime: &now,
	}); err != nil {
		t.Fatalf("SetAttr(dir) error = %v", err)
	}
	got, err = env.store.Diff(ctx, base.ID, clone.ID, "")
	if err != nil {
		t.Fatalf("Diff(timestamp-only changes) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})
}

func TestDiffAddModifyDeleteNoNoisyAncestorDirs(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dirA, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "a", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(a) error = %v", err)
	}
	dirB, err := env.store.Mkdir(ctx, base.ID, dirA.Ino, "b", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(b) error = %v", err)
	}
	dirC, err := env.store.Mkdir(ctx, base.ID, dirB.Ino, "c", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(c) error = %v", err)
	}
	modFile, err := env.store.CreateFile(ctx, base.ID, dirC.Ino, "mod.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(mod.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, modFile.Ino, bytes.NewReader([]byte("v1"))); err != nil {
		t.Fatalf("WriteFile(mod.txt) error = %v", err)
	}
	keepFile, err := env.store.CreateFile(ctx, base.ID, dirC.Ino, "keep.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(keep.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, keepFile.Ino, bytes.NewReader([]byte("same"))); err != nil {
		t.Fatalf("WriteFile(keep.txt) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, dirA.Ino, "del.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(del.txt) error = %v", err)
	}
	delDir, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "del_dir", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(del_dir) error = %v", err)
	}
	delSub, err := env.store.Mkdir(ctx, base.ID, delDir.Ino, "sub", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(del_dir/sub) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, delSub.Ino, "gone.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(gone.txt) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	if _, err := env.store.WriteFile(ctx, target.ID, modFile.Ino, bytes.NewReader([]byte("v2"))); err != nil {
		t.Fatalf("WriteFile(mod.txt v2) error = %v", err)
	}

	newFile, err := env.store.CreateFile(ctx, target.ID, dirB.Ino, "new.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(new.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, target.ID, newFile.Ino, bytes.NewReader([]byte("hello"))); err != nil {
		t.Fatalf("WriteFile(new.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, dirA.Ino, "del.txt"); err != nil {
		t.Fatalf("Unlink(del.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, delSub.Ino, "gone.txt"); err != nil {
		t.Fatalf("Unlink(gone.txt) error = %v", err)
	}
	if err := env.store.Rmdir(ctx, target.ID, delDir.Ino, "sub"); err != nil {
		t.Fatalf("Rmdir(sub) error = %v", err)
	}
	if err := env.store.Rmdir(ctx, target.ID, fstree.RootIno, "del_dir"); err != nil {
		t.Fatalf("Rmdir(del_dir) error = %v", err)
	}

	addedDir, err := env.store.Mkdir(ctx, target.ID, fstree.RootIno, "added_dir", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(added_dir) error = %v", err)
	}
	addedSub, err := env.store.Mkdir(ctx, target.ID, addedDir.Ino, "sub", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(added_dir/sub) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, addedSub.Ino, "f.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(added_dir/sub/f.txt) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff() error = %v", err)
	}
	want := []fstree.DiffEntry{
		{Path: "/a/b/c/mod.txt", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/a/b/new.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
		{Path: "/a/del.txt", Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular},
		{Path: "/added_dir", Kind: fstree.DiffAdded, NewKind: fstree.KindDir},
		{Path: "/added_dir/sub", Kind: fstree.DiffAdded, NewKind: fstree.KindDir},
		{Path: "/added_dir/sub/f.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
		{Path: "/del_dir", Kind: fstree.DiffDeleted, OldKind: fstree.KindDir},
		{Path: "/del_dir/sub", Kind: fstree.DiffDeleted, OldKind: fstree.KindDir},
		{Path: "/del_dir/sub/gone.txt", Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular},
	}
	assertDiffEntries(t, got, want)
}

func TestDiffLargeDirectorySplit(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	smallBase, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	bigDir, err := env.store.Mkdir(ctx, smallBase.ID, fstree.RootIno, "big", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(big) error = %v", err)
	}
	subDir, err := env.store.Mkdir(ctx, smallBase.ID, bigDir.Ino, "sub", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(big/sub) error = %v", err)
	}
	subFile, err := env.store.CreateFile(ctx, smallBase.ID, subDir.Ino, "nested.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(nested.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, smallBase.ID, subFile.Ino, bytes.NewReader([]byte("init"))); err != nil {
		t.Fatalf("WriteFile(nested.txt) error = %v", err)
	}

	fileInos := make(map[string]fstree.Ino)
	for i := range 50 {
		name := fmt.Sprintf("file-%03d.txt", i)
		attr, err := env.store.CreateFile(ctx, smallBase.ID, bigDir.Ino, name, fstree.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		fileInos[name] = attr.Ino
	}
	if _, err := env.store.Seal(ctx, smallBase.ID); err != nil {
		t.Fatalf("Seal(smallBase) error = %v", err)
	}

	largeBase, err := env.store.Clone(ctx, smallBase.ID)
	if err != nil {
		t.Fatalf("Clone(smallBase) error = %v", err)
	}
	var wantAdded []fstree.DiffEntry
	var wantDeleted []fstree.DiffEntry
	for i := 50; i < 90; i++ {
		name := fmt.Sprintf("file-%03d.txt", i)
		attr, err := env.store.CreateFile(ctx, largeBase.ID, bigDir.Ino, name, fstree.CreateMeta{Mode: 0o644})
		if err != nil {
			t.Fatalf("CreateFile(%s) error = %v", name, err)
		}
		fileInos[name] = attr.Ino
		p := "/big/" + name
		wantAdded = append(wantAdded, fstree.DiffEntry{Path: p, Kind: fstree.DiffAdded, NewKind: fstree.KindRegular})
		wantDeleted = append(wantDeleted, fstree.DiffEntry{Path: p, Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular})
	}
	if _, err := env.store.Seal(ctx, largeBase.ID); err != nil {
		t.Fatalf("Seal(largeBase) error = %v", err)
	}

	got, err := env.store.Diff(ctx, smallBase.ID, largeBase.ID, "")
	if err != nil {
		t.Fatalf("Diff(leaf -> internal) error = %v", err)
	}
	assertDiffEntries(t, got, wantAdded)

	got, err = env.store.Diff(ctx, largeBase.ID, smallBase.ID, "")
	if err != nil {
		t.Fatalf("Diff(internal -> leaf) error = %v", err)
	}
	assertDiffEntries(t, got, wantDeleted)

	target, err := env.store.Clone(ctx, largeBase.ID)
	if err != nil {
		t.Fatalf("Clone(largeBase) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, bigDir.Ino, "file-999.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(file-999.txt) error = %v", err)
	}
	if err := env.store.Unlink(ctx, target.ID, bigDir.Ino, "file-017.txt"); err != nil {
		t.Fatalf("Unlink(file-017.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, target.ID, fileInos["file-042.txt"], bytes.NewReader([]byte("changed"))); err != nil {
		t.Fatalf("WriteFile(file-042.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, target.ID, subFile.Ino, bytes.NewReader([]byte("updated-nested"))); err != nil {
		t.Fatalf("WriteFile(nested.txt) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, subDir.Ino, "extra.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(extra.txt) error = %v", err)
	}

	got, err = env.store.Diff(ctx, largeBase.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff(internal -> internal partial) error = %v", err)
	}
	wantPartial := []fstree.DiffEntry{
		{Path: "/big/file-017.txt", Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular},
		{Path: "/big/file-042.txt", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/big/file-999.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
		{Path: "/big/sub/extra.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
		{Path: "/big/sub/nested.txt", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
	}
	assertDiffEntries(t, got, wantPartial)
}

func TestDiffTypeChanges(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "f_to_d", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(f_to_d) error = %v", err)
	}

	dToF, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "d_to_f", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(d_to_f) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, dToF.Ino, "old.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(d_to_f/old.txt) error = %v", err)
	}

	if _, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "f_to_sym", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(f_to_sym) error = %v", err)
	}

	if _, err := env.store.Symlink(ctx, base.ID, fstree.RootIno, "sym_to_fifo", "/target", fstree.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(sym_to_fifo) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, fstree.RootIno, "f_to_d"); err != nil {
		t.Fatalf("Unlink(f_to_d) error = %v", err)
	}
	newDir, err := env.store.Mkdir(ctx, target.ID, fstree.RootIno, "f_to_d", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(f_to_d) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, newDir.Ino, "child.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(f_to_d/child.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, dToF.Ino, "old.txt"); err != nil {
		t.Fatalf("Unlink(d_to_f/old.txt) error = %v", err)
	}
	if err := env.store.Rmdir(ctx, target.ID, fstree.RootIno, "d_to_f"); err != nil {
		t.Fatalf("Rmdir(d_to_f) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, fstree.RootIno, "d_to_f", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(d_to_f) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, fstree.RootIno, "f_to_sym"); err != nil {
		t.Fatalf("Unlink(f_to_sym) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, target.ID, fstree.RootIno, "f_to_sym", "/somewhere", fstree.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(f_to_sym) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, fstree.RootIno, "sym_to_fifo"); err != nil {
		t.Fatalf("Unlink(sym_to_fifo) error = %v", err)
	}
	if _, err := env.store.Mknod(ctx, target.ID, fstree.RootIno, "sym_to_fifo", fstree.KindFIFO, fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod(sym_to_fifo) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff() error = %v", err)
	}
	want := []fstree.DiffEntry{
		{Path: "/d_to_f", Kind: fstree.DiffModified, OldKind: fstree.KindDir, NewKind: fstree.KindRegular},
		{Path: "/d_to_f/old.txt", Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular},
		{Path: "/f_to_d", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindDir},
		{Path: "/f_to_d/child.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
		{Path: "/f_to_sym", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindSymlink},
		{Path: "/sym_to_fifo", Kind: fstree.DiffModified, OldKind: fstree.KindSymlink, NewKind: fstree.KindFIFO},
	}
	assertDiffEntries(t, got, want)
}

func TestDiffSymlinkModeXattrAndHardlinks(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	dirMode, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "dir_mode", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir_mode) error = %v", err)
	}
	dirXattr, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "dir_xattr", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(dir_xattr) error = %v", err)
	}
	fileMode, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "file_mode", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(file_mode) error = %v", err)
	}
	fileXattr, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "file_xattr", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(file_xattr) error = %v", err)
	}
	if err := env.store.SetXattr(ctx, base.ID, fileXattr.Ino, "user.k", []byte("v1")); err != nil {
		t.Fatalf("SetXattr(base) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, base.ID, fstree.RootIno, "link", "/old/target", fstree.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink() error = %v", err)
	}
	hlFile, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "hl_a", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(hl_a) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, hlFile.Ino, bytes.NewReader([]byte("shared"))); err != nil {
		t.Fatalf("WriteFile(hl_a) error = %v", err)
	}
	if _, err := env.store.Link(ctx, base.ID, fstree.RootIno, "hl_b", hlFile.Ino); err != nil {
		t.Fatalf("Link(hl_b) error = %v", err)
	}
	hlOnlyLink, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "hl_keep", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(hl_keep) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	rootMode := uint32(0o700)
	if _, err := env.store.SetAttr(ctx, target.ID, fstree.RootIno, fstree.SetAttrInput{Mode: &rootMode}); err != nil {
		t.Fatalf("SetAttr(root) error = %v", err)
	}
	newMode := uint32(0o750)
	if _, err := env.store.SetAttr(ctx, target.ID, dirMode.Ino, fstree.SetAttrInput{Mode: &newMode}); err != nil {
		t.Fatalf("SetAttr(dir_mode) error = %v", err)
	}
	if err := env.store.SetXattr(ctx, target.ID, dirXattr.Ino, "user.tag", []byte("yes")); err != nil {
		t.Fatalf("SetXattr(dir_xattr) error = %v", err)
	}
	execMode := uint32(0o755)
	if _, err := env.store.SetAttr(ctx, target.ID, fileMode.Ino, fstree.SetAttrInput{Mode: &execMode}); err != nil {
		t.Fatalf("SetAttr(file_mode) error = %v", err)
	}
	if err := env.store.SetXattr(ctx, target.ID, fileXattr.Ino, "user.k", []byte("v2")); err != nil {
		t.Fatalf("SetXattr(file_xattr) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, fstree.RootIno, "link"); err != nil {
		t.Fatalf("Unlink(link) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, target.ID, fstree.RootIno, "link", "/new/target", fstree.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(new) error = %v", err)
	}

	if _, err := env.store.WriteFile(ctx, target.ID, hlFile.Ino, bytes.NewReader([]byte("updated"))); err != nil {
		t.Fatalf("WriteFile(hl_a) error = %v", err)
	}

	if _, err := env.store.Link(ctx, target.ID, fstree.RootIno, "hl_keep_2", hlOnlyLink.Ino); err != nil {
		t.Fatalf("Link(hl_keep_2) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "")
	if err != nil {
		t.Fatalf("Diff() error = %v", err)
	}
	want := []fstree.DiffEntry{
		{Path: "/dir_mode", Kind: fstree.DiffModified, OldKind: fstree.KindDir, NewKind: fstree.KindDir},
		{Path: "/dir_xattr", Kind: fstree.DiffModified, OldKind: fstree.KindDir, NewKind: fstree.KindDir},
		{Path: "/file_mode", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/file_xattr", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/hl_a", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/hl_b", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/hl_keep_2", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
		{Path: "/link", Kind: fstree.DiffModified, OldKind: fstree.KindSymlink, NewKind: fstree.KindSymlink},
	}
	assertDiffEntries(t, got, want)
}

func TestDiffIdenticalContentDifferentExtents(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	largePayload := bytes.Repeat([]byte("0123456789abcdef"), 13*1024)

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	smallF, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "small.bin", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(small.bin) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, smallF.Ino, bytes.NewReader([]byte("identical-content"))); err != nil {
		t.Fatalf("WriteFile(small.bin) error = %v", err)
	}
	largeF, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "large.bin", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(large.bin) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, largeF.Ino, bytes.NewReader(largePayload)); err != nil {
		t.Fatalf("WriteFile(large.bin) error = %v", err)
	}
	sparseF, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "sparse.bin", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(sparse.bin) error = %v", err)
	}
	if err := env.store.WriteFilesBatch(ctx, base.ID, []fstree.FileDataWrite{
		{Ino: sparseF.Ino, Offset: 70 << 10, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(Truncate sparse.bin) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	sameTarget, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, sameTarget.ID, smallF.Ino, bytes.NewReader([]byte("identical-content"))); err != nil {
		t.Fatalf("WriteFile(small.bin same) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, sameTarget.ID, largeF.Ino, bytes.NewReader(largePayload)); err != nil {
		t.Fatalf("WriteFile(large.bin same) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, sameTarget.ID, sparseF.Ino, bytes.NewReader(make([]byte, 70<<10))); err != nil {
		t.Fatalf("WriteFile(sparse.bin zeros) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, sameTarget.ID); err != nil {
		t.Fatalf("Seal(sameTarget) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, sameTarget.ID, "")
	if err != nil {
		t.Fatalf("Diff(same content, different extents) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})

	diffTarget, err := env.store.Clone(ctx, sameTarget.ID)
	if err != nil {
		t.Fatalf("Clone(sameTarget) error = %v", err)
	}
	mutated := slices.Clone(largePayload)
	mutated[len(mutated)-1] ^= 0xff
	if _, err := env.store.WriteFile(ctx, diffTarget.ID, largeF.Ino, bytes.NewReader(mutated)); err != nil {
		t.Fatalf("WriteFile(large.bin mutated) error = %v", err)
	}

	got, err = env.store.Diff(ctx, base.ID, diffTarget.ID, "")
	if err != nil {
		t.Fatalf("Diff(last byte differs) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/large.bin", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
	})
}

func TestDiffSubpathFiltering(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	subDir, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "sub", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(sub) error = %v", err)
	}
	subFile, err := env.store.CreateFile(ctx, base.ID, subDir.Ino, "a.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(sub/a.txt) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, base.ID, subFile.Ino, bytes.NewReader([]byte("v1"))); err != nil {
		t.Fatalf("WriteFile(sub/a.txt) error = %v", err)
	}
	otherDir, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "other", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(other) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, otherDir.Ino, "o.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(other/o.txt) error = %v", err)
	}
	if _, err := env.store.Symlink(ctx, base.ID, fstree.RootIno, "sym", "/sub", fstree.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(sym) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, fstree.RootIno, "morph", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(morph) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	target, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}

	if _, err := env.store.WriteFile(ctx, target.ID, subFile.Ino, bytes.NewReader([]byte("v2"))); err != nil {
		t.Fatalf("WriteFile(sub/a.txt v2) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, subDir.Ino, "b.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(sub/b.txt) error = %v", err)
	}

	if _, err := env.store.CreateFile(ctx, target.ID, otherDir.Ino, "extra.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(other/extra.txt) error = %v", err)
	}

	onlyDir, err := env.store.Mkdir(ctx, target.ID, fstree.RootIno, "only_in_target", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(only_in_target) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, onlyDir.Ino, "x.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(only_in_target/x.txt) error = %v", err)
	}

	if err := env.store.Unlink(ctx, target.ID, fstree.RootIno, "morph"); err != nil {
		t.Fatalf("Unlink(morph) error = %v", err)
	}
	morphDir, err := env.store.Mkdir(ctx, target.ID, fstree.RootIno, "morph", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(morph) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, target.ID, morphDir.Ino, "child.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(morph/child.txt) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, target.ID, "sub//.")
	if err != nil {
		t.Fatalf("Diff(sub//.) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/sub/a.txt", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
		{Path: "/sub/b.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
	})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/sub/a.txt")
	if err != nil {
		t.Fatalf("Diff(/sub/a.txt) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/sub/a.txt", Kind: fstree.DiffModified, OldKind: fstree.KindRegular, NewKind: fstree.KindRegular},
	})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/other/o.txt")
	if err != nil {
		t.Fatalf("Diff(/other/o.txt) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/sym")
	if err != nil {
		t.Fatalf("Diff(/sym) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/does/not/exist")
	if err != nil {
		t.Fatalf("Diff(absent both) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/only_in_target")
	if err != nil {
		t.Fatalf("Diff(/only_in_target) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/only_in_target", Kind: fstree.DiffAdded, NewKind: fstree.KindDir},
		{Path: "/only_in_target/x.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
	})

	got, err = env.store.Diff(ctx, target.ID, base.ID, "/only_in_target")
	if err != nil {
		t.Fatalf("Diff(reverse /only_in_target) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/only_in_target", Kind: fstree.DiffDeleted, OldKind: fstree.KindDir},
		{Path: "/only_in_target/x.txt", Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular},
	})

	got, err = env.store.Diff(ctx, base.ID, target.ID, "/morph/child.txt")
	if err != nil {
		t.Fatalf("Diff(/morph/child.txt) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/morph/child.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
	})
}

func TestDiffRenameAndUnrelatedLayers(t *testing.T) {
	env := newTestEnv(t, 1<<20)
	ctx := context.Background()

	base, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	d1, err := env.store.Mkdir(ctx, base.ID, fstree.RootIno, "d1", fstree.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(d1) error = %v", err)
	}
	if _, err := env.store.CreateFile(ctx, base.ID, d1.Ino, "f.txt", fstree.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("CreateFile(d1/f.txt) error = %v", err)
	}
	if _, err := env.store.Seal(ctx, base.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	renamed, err := env.store.Clone(ctx, base.ID)
	if err != nil {
		t.Fatalf("Clone() error = %v", err)
	}
	if err := env.store.Rename(ctx, renamed.ID, fstree.RootIno, "d1", fstree.RootIno, "d2"); err != nil {
		t.Fatalf("Rename(d1 -> d2) error = %v", err)
	}

	got, err := env.store.Diff(ctx, base.ID, renamed.ID, "")
	if err != nil {
		t.Fatalf("Diff(renamed) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{
		{Path: "/d1", Kind: fstree.DiffDeleted, OldKind: fstree.KindDir},
		{Path: "/d1/f.txt", Kind: fstree.DiffDeleted, OldKind: fstree.KindRegular},
		{Path: "/d2", Kind: fstree.DiffAdded, NewKind: fstree.KindDir},
		{Path: "/d2/f.txt", Kind: fstree.DiffAdded, NewKind: fstree.KindRegular},
	})

	indA, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(indA) error = %v", err)
	}
	fA, err := env.store.CreateFile(ctx, indA.ID, fstree.RootIno, "same.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(indA) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, indA.ID, fA.Ino, bytes.NewReader([]byte("abc"))); err != nil {
		t.Fatalf("WriteFile(indA) error = %v", err)
	}

	indB, err := env.store.Create(ctx)
	if err != nil {
		t.Fatalf("Create(indB) error = %v", err)
	}
	fB, err := env.store.CreateFile(ctx, indB.ID, fstree.RootIno, "same.txt", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(indB) error = %v", err)
	}
	if _, err := env.store.WriteFile(ctx, indB.ID, fB.Ino, bytes.NewReader([]byte("abc"))); err != nil {
		t.Fatalf("WriteFile(indB) error = %v", err)
	}

	got, err = env.store.Diff(ctx, indA.ID, indB.ID, "")
	if err != nil {
		t.Fatalf("Diff(indA, indB) error = %v", err)
	}
	assertDiffEntries(t, got, []fstree.DiffEntry{})
}
