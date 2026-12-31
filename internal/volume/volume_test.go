package volume_test

import (
	"bytes"
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/pkg/pg/pgtest"
)

func newTestStore(t *testing.T) (*volume.Store, *vfs.Store, string) {
	t.Helper()
	pool := pgtest.OpenPool(t)
	dataDir := t.TempDir()
	objs, err := objectstore.New(objectstore.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	vfsStore, err := vfs.New(t.Context(), vfs.Options{
		DB:      pool,
		Objects: objs,
		Loader:  volume.NewSnapshotLoader(),
		GCGrace: time.Nanosecond,
	})
	if err != nil {
		t.Fatalf("vfs.New: %v", err)
	}
	store, err := volume.New(t.Context(), volume.Options{
		DB:      pool,
		Objects: objs,
		VFS:     vfsStore,
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, vfsStore, dataDir
}

func countObjectFiles(t *testing.T, dataDir string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(dataDir, func(p string, d fs.DirEntry, err error) error {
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

func TestVolumeCRUDAndQuota(t *testing.T) {
	ctx := t.Context()
	store, vfsStore, dataDir := newTestStore(t)

	vol, initCommit, err := store.CreateVolume(ctx, volume.CreateOptions{
		Name:  "ws",
		Quota: volume.Quota{MaxBytes: 10, MaxFiles: 2},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if vol.DefaultBranch != volume.DefaultBranchName || initCommit.VolumeID != vol.ID {
		t.Fatalf("unexpected volume/commit: %+v / %+v", vol, initCommit)
	}

	got, err := store.GetVolume(ctx, vol.ID)
	if err != nil || got.Name != "ws" {
		t.Fatalf("GetVolume: %+v, err=%v", got, err)
	}
	list, err := store.ListVolumes(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("ListVolumes: len=%d err=%v", len(list), err)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "main", "/big.txt", []byte("01234567890"), volume.WritePathOptions{}); !errors.Is(err, volume.ErrQuotaExceeded) {
		t.Fatalf("WriteFile > MaxBytes: got %v, want ErrQuotaExceeded", err)
	}
	if gotObjs := countObjectFiles(t, dataDir); gotObjs != 0 {
		t.Fatalf("failed quota write leaked %d objects", gotObjs)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "main", "/a.txt", []byte("12345"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile /a.txt: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/b.txt", []byte("12345"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile /b.txt: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/c.txt", []byte(""), volume.WritePathOptions{}); !errors.Is(err, volume.ErrQuotaExceeded) {
		t.Fatalf("WriteFile > MaxFiles: got %v, want ErrQuotaExceeded", err)
	}

	updated, err := store.UpdateQuota(ctx, vol.ID, volume.Quota{MaxBytes: 1024, MaxFiles: 10})
	if err != nil || updated.Quota.MaxBytes != 1024 || updated.Quota.MaxFiles != 10 {
		t.Fatalf("UpdateQuota: %+v, err=%v", updated, err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/c.txt", []byte("ok"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile after quota bump: %v", err)
	}

	if err := store.DeleteVolume(ctx, vol.ID); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	if _, err := vfsStore.SweepDeletedObjects(ctx, 1000); err != nil {
		t.Fatalf("SweepDeletedObjects: %v", err)
	}
	if gotObjs := countObjectFiles(t, dataDir); gotObjs != 0 {
		t.Fatalf("DeleteVolume left %d objects on disk", gotObjs)
	}
}

func TestPathOperationsAndSyncReclaim(t *testing.T) {
	ctx := t.Context()
	store, vfsStore, dataDir := newTestStore(t)

	vol, _, err := store.CreateVolume(ctx, volume.CreateOptions{Name: "fs"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "main", "/missing/a.txt", []byte("x"), volume.WritePathOptions{MkdirParents: false}); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("WriteFile without MkdirParents: got %v, want ErrNotFound", err)
	}

	b, err := store.WriteFileStream(ctx, vol.ID, "main", "/dir/sub/hello.txt", strings.NewReader("hello world"), volume.WritePathOptions{
		Mode:         0o640,
		MkdirParents: true,
	})
	if err != nil {
		t.Fatalf("WriteFileStream: %v", err)
	}
	if !b.Dirty || b.Usage.Bytes != 11 || b.Usage.Files != 3 {
		t.Fatalf("unexpected branch state: %+v", b)
	}

	attr, err := store.StatPath(ctx, vol.ID, "main", "/dir/sub/hello.txt")
	if err != nil || attr.Kind != volume.KindRegular || attr.Mode != 0o640 || attr.Size != 11 {
		t.Fatalf("StatPath: %+v, err=%v", attr, err)
	}
	data, err := store.ReadFile(ctx, vol.ID, "main", "/dir/sub/hello.txt")
	if err != nil || string(data) != "hello world" {
		t.Fatalf("ReadFile: %q, err=%v", data, err)
	}
	part, total, err := store.ReadFileRange(ctx, vol.ID, "main", "/dir/sub/hello.txt", 6, 5)
	if err != nil || string(part) != "world" || total != 11 {
		t.Fatalf("ReadFileRange: %q total=%d err=%v", part, total, err)
	}

	if _, err := store.Mkdir(ctx, vol.ID, "main", "/empty", 0o750, ""); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if _, err := store.Symlink(ctx, vol.ID, "main", "/link", "/dir/sub/hello.txt", ""); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	linkAttr, err := store.StatPath(ctx, vol.ID, "main", "/link")
	if err != nil || linkAttr.Kind != volume.KindSymlink || linkAttr.SymlinkTarget != "/dir/sub/hello.txt" {
		t.Fatalf("StatPath symlink: %+v, err=%v", linkAttr, err)
	}

	entries, err := store.ReadDir(ctx, vol.ID, "main", "/")
	if err != nil || len(entries) != 3 {
		t.Fatalf("ReadDir /: %+v, err=%v", entries, err)
	}

	newMode := uint32(0o600)
	newSize := int64(5)
	mtime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	updatedAttr, err := store.SetAttr(ctx, vol.ID, "main", "/dir/sub/hello.txt", volume.SetAttrOptions{
		Mode:  &newMode,
		Mtime: &mtime,
		Size:  &newSize,
	})
	if err != nil || updatedAttr.Mode != 0o600 || updatedAttr.Size != 5 || !updatedAttr.Mtime.Equal(mtime) {
		t.Fatalf("SetAttr: %+v, err=%v", updatedAttr, err)
	}
	shrunk, err := store.ReadFile(ctx, vol.ID, "main", "/dir/sub/hello.txt")
	if err != nil || string(shrunk) != "hello" {
		t.Fatalf("ReadFile after truncate: %q err=%v", shrunk, err)
	}

	if err := store.Rename(ctx, vol.ID, "main", "/dir", "/dir/sub/bad", ""); !errors.Is(err, volume.ErrInvalidInput) {
		t.Fatalf("Rename into descendant: got %v, want ErrInvalidInput", err)
	}
	if err := store.Rename(ctx, vol.ID, "main", "/dir/sub/hello.txt", "/empty/moved.txt", ""); err != nil {
		t.Fatalf("Rename file: %v", err)
	}
	if _, err := store.StatPath(ctx, vol.ID, "main", "/dir/sub/hello.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("old path should be gone: %v", err)
	}

	if _, err := store.DeletePath(ctx, vol.ID, "main", "/empty", volume.DeletePathOptions{OnlyDir: true, Recursive: false}); !errors.Is(err, volume.ErrConflict) {
		t.Fatalf("non-recursive rmdir non-empty: got %v, want ErrConflict", err)
	}
	if _, err := store.DeletePath(ctx, vol.ID, "main", "/empty", volume.DeletePathOptions{Recursive: true}); err != nil {
		t.Fatalf("recursive DeletePath: %v", err)
	}
	if _, err := vfsStore.SweepDeletedObjects(ctx, 1000); err != nil {
		t.Fatalf("SweepDeletedObjects: %v", err)
	}
	if gotObjs := countObjectFiles(t, dataDir); gotObjs != 0 {
		t.Fatalf("expected 0 objects after deleting only file, got %d", gotObjs)
	}
}

func TestMountLeaseSingleWriterMultiReader(t *testing.T) {
	ctx := t.Context()
	store, _, _ := newTestStore(t)

	vol, initCommit, err := store.CreateVolume(ctx, volume.CreateOptions{Name: "mnt"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	rw, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       volume.MountModeRW,
		Mountpoint: "/mnt/rw",
		TTL:        2 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount RW: %v", err)
	}
	if _, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     volume.MountModeRW,
	}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("second RW mount: got %v, want ErrMountActive", err)
	}

	roBranch, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       volume.MountModeRO,
		Mountpoint: "/mnt/ro-branch",
	})
	if err != nil {
		t.Fatalf("AcquireMount RO branch: %v", err)
	}
	roCommit, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID:   vol.ID,
		CommitID:   initCommit.ID,
		Mode:       volume.MountModeRO,
		Mountpoint: "/mnt/ro-commit",
	})
	if err != nil {
		t.Fatalf("AcquireMount RO commit: %v", err)
	}
	roCommitBind, err := store.ResolveMountVFS(ctx, vol.ID, roCommit.ID)
	wantCommitWS := vfs.WorkspaceID("mount:" + string(roCommit.ID))
	if err != nil || roCommitBind.WorkspaceID != wantCommitWS || roCommitBind.SessionID != "" || !roCommitBind.ReadOnly {
		t.Fatalf("ResolveMountVFS RO commit: %+v wantWS=%q err=%v", roCommitBind, wantCommitWS, err)
	}

	mounts, err := store.ListMounts(ctx, vol.ID)
	if err != nil || len(mounts) != 3 {
		t.Fatalf("ListMounts: len=%d err=%v", len(mounts), err)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "main", "/a.txt", []byte("fail"), volume.WritePathOptions{}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("unmounted write during active RW: got %v, want ErrMountActive", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/a.txt", []byte("live"), volume.WritePathOptions{MountID: rw.ID}); err != nil {
		t.Fatalf("RW mount write: %v", err)
	}

	data, err := store.ReadFile(ctx, vol.ID, "main", "/a.txt")
	if err != nil || string(data) != "live" {
		t.Fatalf("RO branch read live write: %q err=%v", data, err)
	}
	if _, err := store.ReadFile(ctx, vol.ID, string(initCommit.ID), "/a.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Fatalf("RO commit should remain immutable: %v", err)
	}

	c1, err := store.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{
		ExpectedParent: initCommit.ID,
		Message:        "live commit",
	})
	if err != nil || c1.Usage.Bytes != 4 {
		t.Fatalf("live CommitBranch while RW mounted: %+v err=%v", c1, err)
	}

	hb, err := store.HeartbeatMount(ctx, vol.ID, rw.ID, 5*time.Second)
	if err != nil || !hb.ExpiresAt.After(rw.ExpiresAt) {
		t.Fatalf("HeartbeatMount: %+v err=%v", hb, err)
	}
	if err := store.ReleaseMount(ctx, vol.ID, rw.ID); err != nil {
		t.Fatalf("ReleaseMount RW: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/b.txt", []byte("after"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("external write after RW release: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/c.txt", []byte("stale"), volume.WritePathOptions{MountID: rw.ID}); !errors.Is(err, volume.ErrMountActive) {
		t.Fatalf("stale MountID write: got %v, want ErrMountActive", err)
	}

	_ = store.ReleaseMount(ctx, vol.ID, roBranch.ID)
	_ = store.ReleaseMount(ctx, vol.ID, roCommit.ID)

	shortRW, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     volume.MountModeRW,
		TTL:      50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("AcquireMount short TTL: %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/d.txt", []byte("expired"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("write after lease expiration (%s): %v", shortRW.ID, err)
	}
}

func TestBranchForkCommitLogResetDelete(t *testing.T) {
	ctx := t.Context()
	store, vfsStore, dataDir := newTestStore(t)

	vol, c0, err := store.CreateVolume(ctx, volume.CreateOptions{Name: "git"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/v1.txt", []byte("one"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	c1, err := store.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "v1", Author: "alice"})
	if err != nil {
		t.Fatalf("CommitBranch v1: %v", err)
	}

	feat, err := store.CreateBranch(ctx, vol.ID, "feat", "main")
	if err != nil || feat.CommitID != c1.ID || feat.Dirty || feat.Usage.Bytes != 3 {
		t.Fatalf("CreateBranch feat: %+v err=%v", feat, err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "feat", "/v2.txt", []byte("two"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile feat: %v", err)
	}
	c2, err := store.CommitBranch(ctx, vol.ID, "feat", volume.CommitOptions{Message: "v2"})
	if err != nil {
		t.Fatalf("CommitBranch feat: %v", err)
	}

	commits, err := store.Log(ctx, vol.ID, "feat", volume.LogOptions{Limit: 2})
	if err != nil || len(commits) != 2 || commits[0].ID != c2.ID || commits[1].ID != c1.ID {
		t.Fatalf("Log feat: %+v err=%v", commits, err)
	}

	if _, err := store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), volume.ResetBranchOptions{Prune: true}); err != nil {
		t.Fatalf("ResetBranch prune: %v", err)
	}
	if _, err := vfsStore.SweepDeletedObjects(ctx, 1000); err != nil {
		t.Fatalf("SweepDeletedObjects: %v", err)
	}
	if gotObjs := countObjectFiles(t, dataDir); gotObjs != 1 {
		t.Fatalf("expected 1 object remaining (v1.txt on main), got %d", gotObjs)
	}

	if err := store.DeleteBranch(ctx, vol.ID, "main"); !errors.Is(err, volume.ErrProtectedBranch) {
		t.Fatalf("DeleteBranch default: got %v, want ErrProtectedBranch", err)
	}
	if err := store.DeleteBranch(ctx, vol.ID, "feat"); err != nil {
		t.Fatalf("DeleteBranch feat: %v", err)
	}
}

func TestDiffAndThreeWayMerge(t *testing.T) {
	ctx := t.Context()
	store, _, dataDir := newTestStore(t)

	vol, _, err := store.CreateVolume(ctx, volume.CreateOptions{Name: "mrg"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/shared.txt", []byte("base"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile base: %v", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "base"}); err != nil {
		t.Fatalf("CommitBranch base: %v", err)
	}

	if _, err := store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch feat: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "feat", "/feat.txt", []byte("from-feat"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile feat: %v", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "feat", volume.CommitOptions{Message: "feat"}); err != nil {
		t.Fatalf("CommitBranch feat: %v", err)
	}

	ff, err := store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{})
	if err != nil || !ff.FastForward {
		t.Fatalf("fast-forward Merge: %+v err=%v", ff, err)
	}
	upToDate, err := store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{})
	if err != nil || !upToDate.AlreadyUpToDate {
		t.Fatalf("already-up-to-date Merge: %+v err=%v", upToDate, err)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "main", "/ours.txt", []byte("ours-only"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile ours: %v", err)
	}
	if _, err := store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{}); !errors.Is(err, volume.ErrDirtyWorkingTree) {
		t.Fatalf("Merge dirty target: got %v, want ErrDirtyWorkingTree", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "ours"}); err != nil {
		t.Fatalf("CommitBranch ours: %v", err)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "feat", "/theirs.txt", []byte("theirs-only"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile theirs: %v", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "feat", volume.CommitOptions{Message: "theirs"}); err != nil {
		t.Fatalf("CommitBranch theirs: %v", err)
	}

	diffs, err := store.Diff(ctx, vol.ID, "main", "feat", "")
	if err != nil || len(diffs) != 2 {
		t.Fatalf("Diff: %+v err=%v", diffs, err)
	}

	objsBefore := countObjectFiles(t, dataDir)
	mRes, err := store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{Message: "merge clean"})
	if err != nil || mRes.FastForward || len(mRes.Commit.ParentIDs) != 2 {
		t.Fatalf("3-way Merge: %+v err=%v", mRes, err)
	}
	if objsAfter := countObjectFiles(t, dataDir); objsAfter != objsBefore {
		t.Fatalf("3-way merge should be zero-copy: before=%d after=%d", objsBefore, objsAfter)
	}
	if got, err := store.ReadFile(ctx, vol.ID, "main", "/theirs.txt"); err != nil || !bytes.Equal(got, []byte("theirs-only")) {
		t.Fatalf("merged file /theirs.txt: %q err=%v", got, err)
	}

	if _, err := store.WriteFile(ctx, vol.ID, "main", "/shared.txt", []byte("main-edit"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile main conflict: %v", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "main conflict"}); err != nil {
		t.Fatalf("CommitBranch main conflict: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "feat", "/shared.txt", []byte("feat-edit"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile feat conflict: %v", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "feat", volume.CommitOptions{Message: "feat conflict"}); err != nil {
		t.Fatalf("CommitBranch feat conflict: %v", err)
	}

	_, err = store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{Strategy: volume.ConflictFail})
	var cErr *volume.ConflictError
	if !errors.As(err, &cErr) || len(cErr.Conflicts) != 1 || cErr.Conflicts[0].Reason != volume.ConflictBothModified {
		t.Fatalf("ConflictFail: got %v, want ConflictBothModified", err)
	}
	if _, err := store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{Strategy: volume.ConflictTheirs}); err != nil {
		t.Fatalf("ConflictTheirs: %v", err)
	}
	if got, err := store.ReadFile(ctx, vol.ID, "main", "/shared.txt"); err != nil || string(got) != "feat-edit" {
		t.Fatalf("ConflictTheirs result: %q err=%v", got, err)
	}
}

func TestVFSMountCommitDiffMerge(t *testing.T) {
	ctx := t.Context()
	store, vfsStore, _ := newTestStore(t)

	vol, _, err := store.CreateVolume(ctx, volume.CreateOptions{Name: "bridge"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/base.txt", []byte("base\n"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile base: %v", err)
	}
	if _, err := store.CommitBranch(ctx, vol.ID, "main", volume.CommitOptions{Message: "base"}); err != nil {
		t.Fatalf("CommitBranch base: %v", err)
	}
	if _, err := store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch feat: %v", err)
	}

	rw, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "feat",
		Mode:     volume.MountModeRW,
	})
	if err != nil {
		t.Fatalf("AcquireMount RW: %v", err)
	}
	binding, err := store.ResolveMountVFS(ctx, vol.ID, rw.ID)
	wantWS := vfs.WorkspaceID("branch:" + string(vol.ID) + ":feat")
	if err != nil || binding.WorkspaceID != wantWS || binding.SessionID != vfs.SessionID(rw.ID) || binding.ReadOnly {
		t.Fatalf("ResolveMountVFS: %+v wantWS=%q err=%v", binding, wantWS, err)
	}

	dir, err := vfsStore.Mkdir(ctx, binding.WorkspaceID, vfs.RootIno, "work", 0o755, 0, 0)
	if err != nil {
		t.Fatalf("vfs.Mkdir: %v", err)
	}
	file, err := vfsStore.Create(ctx, binding.WorkspaceID, dir.Ino, "draft.txt", 0o644, 0, 0, true)
	if err != nil {
		t.Fatalf("vfs.Create: %v", err)
	}
	if _, err := vfsStore.WriteAt(ctx, binding.WorkspaceID, file.Ino, 0, strings.NewReader("hello vfs")); err != nil {
		t.Fatalf("vfs.WriteAt: %v", err)
	}
	if err := vfsStore.SetXattr(ctx, binding.WorkspaceID, file.Ino, "user.tag", []byte("v1"), 0); err != nil {
		t.Fatalf("vfs.SetXattr: %v", err)
	}
	if err := vfsStore.Rename(ctx, binding.WorkspaceID, binding.SessionID, dir.Ino, "draft.txt", dir.Ino, "final.txt", 0); err != nil {
		t.Fatalf("vfs.Rename: %v", err)
	}

	br, err := store.GetBranch(ctx, vol.ID, "feat")
	if err != nil || !br.Dirty || br.Usage.Bytes != 14 || br.Usage.Files != 3 {
		t.Fatalf("GetBranch dirty feat: %+v err=%v", br, err)
	}
	liveDiff, err := store.Diff(ctx, vol.ID, "main", "feat", "")
	if err != nil || len(liveDiff) != 2 {
		t.Fatalf("Diff against dirty VFS branch: %+v err=%v", liveDiff, err)
	}

	cFeat, err := store.CommitBranch(ctx, vol.ID, "feat", volume.CommitOptions{Message: "vfs commit"})
	if err != nil || cFeat.Usage.Bytes != 14 || cFeat.Usage.Files != 3 {
		t.Fatalf("CommitBranch feat: %+v err=%v", cFeat, err)
	}
	if stat, err := store.StatPath(ctx, vol.ID, string(cFeat.ID), "/work/final.txt"); err != nil || stat.ContentHash == "" {
		t.Fatalf("StatPath committed file: %+v err=%v", stat, err)
	}
	if err := store.ReleaseMount(ctx, vol.ID, rw.ID); err != nil {
		t.Fatalf("ReleaseMount: %v", err)
	}

	mRes, err := store.Merge(ctx, vol.ID, "main", "feat", volume.MergeOptions{})
	if err != nil || !mRes.FastForward || mRes.Commit.ID != cFeat.ID {
		t.Fatalf("Merge feat -> main: %+v err=%v", mRes, err)
	}
	if got, err := store.ReadFile(ctx, vol.ID, "main", "/work/final.txt"); err != nil || string(got) != "hello vfs" {
		t.Fatalf("ReadFile merged: %q err=%v", got, err)
	}

	mainRW, err := store.AcquireMount(ctx, volume.AcquireMountOptions{
		VolumeID: vol.ID,
		Branch:   "main",
		Mode:     volume.MountModeRW,
	})
	if err != nil {
		t.Fatalf("AcquireMount main RW: %v", err)
	}
	defer func() { _ = store.ReleaseMount(ctx, vol.ID, mainRW.ID) }()
	mainBind, err := store.ResolveMountVFS(ctx, vol.ID, mainRW.ID)
	if err != nil {
		t.Fatalf("ResolveMountVFS main: %v", err)
	}
	workAttr, err := vfsStore.Lookup(ctx, mainBind.WorkspaceID, vfs.RootIno, "work")
	if err != nil {
		t.Fatalf("vfs.Lookup work: %v", err)
	}
	finalAttr, err := vfsStore.Lookup(ctx, mainBind.WorkspaceID, workAttr.Ino, "final.txt")
	if err != nil {
		t.Fatalf("vfs.Lookup final.txt: %v", err)
	}
	tag, err := vfsStore.GetXattr(ctx, mainBind.WorkspaceID, finalAttr.Ino, "user.tag")
	if err != nil || string(tag) != "v1" {
		t.Fatalf("vfs.GetXattr after commit+merge+lazy-expand: %q err=%v", tag, err)
	}
}

func TestWriteFileAt(t *testing.T) {
	ctx := t.Context()
	store, vfsStore, dataDir := newTestStore(t)

	vol, _, err := store.CreateVolume(ctx, volume.CreateOptions{Name: "patch"})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if _, err := store.WriteFile(ctx, vol.ID, "main", "/doc.bin", []byte("0123456789abcdef"), volume.WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	br, err := store.WriteFileAt(ctx, vol.ID, "main", "/doc.bin", 4, strings.NewReader("WXYZ"), volume.WritePathOptions{})
	if err != nil {
		t.Fatalf("WriteFileAt: %v", err)
	}
	if br.Usage.Bytes != 16 {
		t.Fatalf("branch bytes = %d, want 16", br.Usage.Bytes)
	}
	got, err := store.ReadFile(ctx, vol.ID, "main", "/doc.bin")
	if err != nil || string(got) != "0123WXYZ89abcdef" {
		t.Fatalf("ReadFile after WriteFileAt = (%q, %v), want %q", got, err, "0123WXYZ89abcdef")
	}

	time.Sleep(time.Millisecond)
	if swept, err := vfsStore.SweepDeletedObjects(ctx, 10); err != nil || swept != 0 {
		t.Fatalf("SweepDeletedObjects = (%d, %v), want (0, nil)", swept, err)
	}
	if objs := countObjectFiles(t, dataDir); objs != 2 {
		t.Fatalf("object files = %d, want 2 (original reused + patch)", objs)
	}
}
