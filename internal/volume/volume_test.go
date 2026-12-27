package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/objectstore/pgtest"
)

type testEnv struct {
	pool    *pgxpool.Pool
	objects objectstore.Store
	layers  layer.Store
	store   *pgStore
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	pool := pgtest.OpenPool(t)
	ctx := context.Background()

	objStore, err := objectstore.New(ctx, objectstore.Options{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}

	layerStore, err := layer.New(ctx, layer.Options{
		DB:      pool,
		Objects: objStore,
	})
	if err != nil {
		t.Fatalf("layer.New() error = %v", err)
	}

	volStore, err := New(ctx, Options{
		DB:      pool,
		Layers:  layerStore,
		Objects: objStore,
	})
	if err != nil {
		t.Fatalf("volume.New() error = %v", err)
	}

	t.Cleanup(func() {
		_ = volStore.Close()
	})

	return &testEnv{
		pool:    pool,
		objects: objStore,
		layers:  layerStore,
		store:   volStore.(*pgStore),
	}
}

func (e *testEnv) countLayers(t *testing.T) int64 {
	t.Helper()
	var n int64
	if err := e.pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM layer.layers`).Scan(&n); err != nil {
		t.Fatalf("count layer.layers: %v", err)
	}
	return n
}

func (e *testEnv) assertLayerMissing(t *testing.T, id layer.LayerID) {
	t.Helper()
	_, err := e.layers.GetAttr(context.Background(), id, layer.RootIno)
	if !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("GetAttr(%s, root) error = %v, want layer.ErrNotFound", id, err)
	}
}

func (e *testEnv) assertCacheExists(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.store.getLayerCache(context.Background(), id); err != nil {
		t.Fatalf("getLayerCache(%s) unexpected error = %v", id, err)
	}
}

func (e *testEnv) assertCacheMissing(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.store.getLayerCache(context.Background(), id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("getLayerCache(%s) error = %v, want ErrNotFound", id, err)
	}
}

func (e *testEnv) assertLayerExists(t *testing.T, id layer.LayerID) {
	t.Helper()
	if _, err := e.layers.GetAttr(context.Background(), id, layer.RootIno); err != nil {
		t.Fatalf("GetAttr(%s, root) unexpected error = %v", id, err)
	}
}

func (e *testEnv) mustReadFile(t *testing.T, volID VolumeID, ref, p string) string {
	t.Helper()
	got, err := e.store.ReadFile(context.Background(), volID, ref, p)
	if err != nil {
		t.Fatalf("ReadFile(%s, %s) error = %v", ref, p, err)
	}
	return string(got)
}

func (e *testEnv) mustNotExist(t *testing.T, volID VolumeID, ref, p string) {
	t.Helper()
	_, err := e.store.StatPath(context.Background(), volID, ref, p)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("StatPath(%s, %s) error = %v, want ErrNotFound", ref, p, err)
	}
}

func (e *testEnv) mustWriteAndCommit(t *testing.T, volID VolumeID, branch, p string, data []byte, wopts WritePathOptions, copts CommitOptions) Commit {
	t.Helper()
	ctx := context.Background()
	if wopts.Message == "" {
		wopts.Message = copts.Message
	}
	if wopts.Author == "" {
		wopts.Author = copts.Author
	}
	c, err := e.store.WriteFile(ctx, volID, branch, p, data, wopts)
	if err != nil {
		t.Fatalf("WriteFile(%s, %s) error = %v", branch, p, err)
	}
	return c
}

func (e *testEnv) mustDeleteAndCommit(t *testing.T, volID VolumeID, branch, p string, copts CommitOptions) Commit {
	t.Helper()
	ctx := context.Background()
	c, err := e.store.DeletePath(ctx, volID, branch, p, DeletePathOptions{
		Message: copts.Message,
		Author:  copts.Author,
	})
	if err != nil {
		t.Fatalf("DeletePath(%s, %s) error = %v", branch, p, err)
	}
	return c
}

func TestValidationAndConstructorErrors(t *testing.T) {

	for _, bad := range []string{"", ".", "..", "a/b", "a b", strings.Repeat("a", MaxIDLength+1)} {
		if err := ValidateVolumeID(VolumeID(bad)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateVolumeID(%q) = %v, want ErrInvalidInput", bad, err)
		}
		if err := ValidateCommitID(CommitID(bad)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateCommitID(%q) = %v, want ErrInvalidInput", bad, err)
		}
		if err := ValidateMountID(MountID(bad)); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateMountID(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}
	if id, err := GenerateVolumeID(); err != nil || ValidateVolumeID(id) != nil {
		t.Fatalf("GenerateVolumeID() = (%q, %v)", id, err)
	}
	if id, err := GenerateCommitID(); err != nil || ValidateCommitID(id) != nil {
		t.Fatalf("GenerateCommitID() = (%q, %v)", id, err)
	}
	if id, err := GenerateMountID(); err != nil || ValidateMountID(id) != nil {
		t.Fatalf("GenerateMountID() = (%q, %v)", id, err)
	}

	for _, bad := range []string{
		"", "HEAD", "/lead", "trail/", "a//b", "a..b", "a/./b", ".",
		"with space", "with\ttab", "with\nnewline", "bad\x00nul",
		string([]byte{0xff, 0xfe}), strings.Repeat("x", MaxRefNameLength+1),
	} {
		if err := ValidateRefName(bad); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("ValidateRefName(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}
	for _, good := range []string{"main", "feature/sub-1_0", "v1.2.3", "release/2026"} {
		if err := ValidateRefName(good); err != nil {
			t.Fatalf("ValidateRefName(%q) unexpected error: %v", good, err)
		}
	}

	cases := map[string]string{
		"":            "/",
		"/":           "/",
		"a/b":         "/a/b",
		"/a//b/":      "/a/b",
		"/a/b/../c":   "/a/c",
		"../../../x":  "/x",
		"///./sub///": "/sub",
	}
	for in, want := range cases {
		got, err := NormalizePath(in)
		if err != nil || got != want {
			t.Fatalf("NormalizePath(%q) = (%q, %v), want (%q, nil)", in, got, err, want)
		}
	}
	for _, bad := range []string{"a\x00b", string([]byte{0xff})} {
		if _, err := NormalizePath(bad); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NormalizePath(%q) = %v, want ErrInvalidInput", bad, err)
		}
	}

	ce := &ConflictError{Conflicts: []Conflict{
		{Path: "/a", Reason: ConflictBothModified},
		{Path: "/b", Reason: ConflictTypeMismatch},
	}}
	if !errors.Is(ce, ErrConflict) {
		t.Fatalf("errors.Is(ConflictError, ErrConflict) = false, want true")
	}
	if !strings.Contains(ce.Error(), "/a") || !strings.Contains(ce.Error(), "/b") {
		t.Fatalf("ConflictError.Error() = %q, expected paths", ce.Error())
	}

	if err := Migrate(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Migrate(nil, nil) = %v, want ErrNilContext", err)
	}
	if err := Migrate(context.Background(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Migrate(ctx, nil) = %v, want ErrInvalidInput", err)
	}
	if _, err := New(nil, Options{}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("New(nil) = %v, want ErrNilContext", err)
	}
	if _, err := New(context.Background(), Options{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("New(empty opts) = %v, want ErrInvalidInput", err)
	}
}

func TestVolumeCRUDQuotaAndDeleteReclaim(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Quota: Quota{MaxBytes: -1},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(MaxBytes=-1) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Quota: Quota{MaxFiles: -1},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(MaxFiles=-1) = %v, want ErrInvalidInput", err)
	}

	vol1, root1, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:    "workspace",
		Quota:   Quota{MaxBytes: 4096, MaxFiles: 10},
		Message: "initial",
		Author:  "alice",
	})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}
	if vol1.DefaultBranch != DefaultBranchName {
		t.Fatalf("DefaultBranch = %q, want %q", vol1.DefaultBranch, DefaultBranchName)
	}
	if root1.Usage != (Usage{}) || len(root1.ParentIDs) != 0 || root1.MergedSubpath != "" {
		t.Fatalf("unexpected root commit: %+v", root1)
	}
	env.assertLayerExists(t, root1.LayerID)
	env.assertCacheExists(t, root1.LayerID)

	beforeLayers := env.countLayers(t)
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{ID: vol1.ID}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("CreateVolume(duplicate) = %v, want ErrAlreadyExists", err)
	}
	if got := env.countLayers(t); got != beforeLayers {
		t.Fatalf("layer count after duplicate CreateVolume = %d, want %d (leaked layer)", got, beforeLayers)
	}

	vol2, root2, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		ID:            "custom-vol-2",
		Name:          "secondary",
		DefaultBranch: "trunk",
	})
	if err != nil {
		t.Fatalf("CreateVolume(vol2) error = %v", err)
	}
	if vol2.DefaultBranch != "trunk" {
		t.Fatalf("vol2.DefaultBranch = %q, want trunk", vol2.DefaultBranch)
	}
	if vol2.Quota.MaxBytes != DefaultVolumeMaxBytes {
		t.Fatalf("vol2.Quota.MaxBytes = %d, want DefaultVolumeMaxBytes (%d)", vol2.Quota.MaxBytes, DefaultVolumeMaxBytes)
	}

	gotVol, err := env.store.GetVolume(ctx, vol1.ID)
	if err != nil || gotVol.Name != "workspace" || gotVol.Quota != (Quota{MaxBytes: 4096, MaxFiles: 10}) {
		t.Fatalf("GetVolume() = (%+v, %v)", gotVol, err)
	}
	if _, err := env.store.GetVolume(ctx, "missing-vol"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetVolume(missing) = %v, want ErrNotFound", err)
	}

	list, err := env.store.ListVolumes(ctx)
	if err != nil || len(list) != 2 || list[0].ID != vol1.ID || list[1].ID != vol2.ID {
		t.Fatalf("ListVolumes() = (%+v, %v)", list, err)
	}

	updatedZero, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: 0, MaxFiles: 15})
	if err != nil || updatedZero.Quota != (Quota{MaxBytes: DefaultVolumeMaxBytes, MaxFiles: 15}) {
		t.Fatalf("UpdateQuota(MaxBytes=0) = (%+v, %v), want DefaultVolumeMaxBytes", updatedZero, err)
	}
	updated, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: 8192, MaxFiles: 20})
	if err != nil || updated.Quota != (Quota{MaxBytes: 8192, MaxFiles: 20}) {
		t.Fatalf("UpdateQuota() = (%+v, %v)", updated, err)
	}
	if _, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: -5}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("UpdateQuota(negative) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.UpdateQuota(ctx, "missing-vol", Quota{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateQuota(missing) = %v, want ErrNotFound", err)
	}

	c1 := env.mustWriteAndCommit(t, vol1.ID, "main", "/hello.txt", []byte("hello"), WritePathOptions{}, CommitOptions{Message: "c1"})
	if _, err := env.store.CreateBranch(ctx, vol1.ID, "dev", "main"); err != nil {
		t.Fatalf("CreateBranch(dev) error = %v", err)
	}
	c2 := env.mustWriteAndCommit(t, vol1.ID, "dev", "/dev.txt", []byte("dev"), WritePathOptions{}, CommitOptions{Message: "c2"})
	if _, err := env.store.CreateTag(ctx, vol1.ID, "v1", string(c1.ID), "release 1"); err != nil {
		t.Fatalf("CreateTag(v1) error = %v", err)
	}

	if err := env.store.DeleteVolume(ctx, vol1.ID); err != nil {
		t.Fatalf("DeleteVolume(vol1) error = %v", err)
	}

	if _, err := env.store.GetVolume(ctx, vol1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetVolume(deleted) = %v, want ErrNotFound", err)
	}
	if err := env.store.DeleteVolume(ctx, vol1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeleteVolume(again) = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, root1.LayerID)
	env.assertCacheMissing(t, root1.LayerID)
	env.assertLayerMissing(t, c1.LayerID)
	env.assertCacheMissing(t, c1.LayerID)
	env.assertLayerMissing(t, c2.LayerID)
	env.assertCacheMissing(t, c2.LayerID)
	env.assertLayerExists(t, root2.LayerID)
	env.assertCacheExists(t, root2.LayerID)
}

func TestBranchesTagsResolveRefAndSyncReclaim(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "refs"})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	c1 := env.mustWriteAndCommit(t, vol.ID, "main", "/a.txt", []byte("v1"), WritePathOptions{}, CommitOptions{Message: "c1"})

	if err := env.store.DeleteBranch(ctx, vol.ID, "main"); !errors.Is(err, ErrProtectedBranch) {
		t.Fatalf("DeleteBranch(main) = %v, want ErrProtectedBranch", err)
	}

	feat, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main")
	if err != nil || feat.CommitID != c1.ID {
		t.Fatalf("CreateBranch(feature) = (%+v, %v)", feat, err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("CreateBranch(duplicate) = %v, want ErrAlreadyExists", err)
	}

	f1 := env.mustWriteAndCommit(t, vol.ID, "feature", "/f.txt", []byte("feat1"), WritePathOptions{}, CommitOptions{Message: "f1"})
	f2 := env.mustWriteAndCommit(t, vol.ID, "feature", "/f.txt", []byte("feat2"), WritePathOptions{}, CommitOptions{Message: "f2"})

	gotBranch, err := env.store.GetBranch(ctx, vol.ID, "feature")
	if err != nil || gotBranch.CommitID != f2.ID {
		t.Fatalf("GetBranch(feature) = (%+v, %v)", gotBranch, err)
	}
	branches, err := env.store.ListBranches(ctx, vol.ID)
	if err != nil || len(branches) != 2 || branches[0].Name != "feature" || branches[1].Name != "main" {
		t.Fatalf("ListBranches() = (%+v, %v)", branches, err)
	}

	resetB, err := env.store.ResetBranch(ctx, vol.ID, "feature", string(f1.ID), ResetBranchOptions{Prune: false})
	if err != nil || resetB.CommitID != f1.ID {
		t.Fatalf("ResetBranch(Prune:false) = (%+v, %v)", resetB, err)
	}
	if got, err := env.store.GetCommit(ctx, vol.ID, f2.ID); err != nil || got.ID != f2.ID {
		t.Fatalf("GetCommit(f2) after non-pruning reset = (%+v, %v)", got, err)
	}
	env.assertLayerExists(t, f2.LayerID)
	env.assertCacheExists(t, f2.LayerID)

	tagF1, err := env.store.CreateTag(ctx, vol.ID, "keep-f1", string(f1.ID), "pin f1")
	if err != nil || tagF1.CommitID != f1.ID || tagF1.Message != "pin f1" {
		t.Fatalf("CreateTag(keep-f1) = (%+v, %v)", tagF1, err)
	}
	if _, err := env.store.CreateTag(ctx, vol.ID, "keep-f1", string(c1.ID), "dup"); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("CreateTag(duplicate) = %v, want ErrAlreadyExists", err)
	}

	resetB, err = env.store.ResetBranch(ctx, vol.ID, "feature", "main", ResetBranchOptions{Prune: true})
	if err != nil || resetB.CommitID != c1.ID {
		t.Fatalf("ResetBranch(Prune:true) = (%+v, %v)", resetB, err)
	}
	if _, err := env.store.GetCommit(ctx, vol.ID, f2.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetCommit(f2) after prune = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, f2.LayerID)
	env.assertCacheMissing(t, f2.LayerID)
	env.assertLayerExists(t, f1.LayerID)
	env.assertCacheExists(t, f1.LayerID)
	env.assertLayerExists(t, c1.LayerID)
	env.assertLayerExists(t, c0.LayerID)

	if gotTag, err := env.store.GetTag(ctx, vol.ID, "keep-f1"); err != nil || gotTag.CommitID != f1.ID {
		t.Fatalf("GetTag(keep-f1) = (%+v, %v)", gotTag, err)
	}
	if tags, err := env.store.ListTags(ctx, vol.ID); err != nil || len(tags) != 1 {
		t.Fatalf("ListTags() = (%+v, %v)", tags, err)
	}
	if err := env.store.DeleteTag(ctx, vol.ID, "keep-f1"); err != nil {
		t.Fatalf("DeleteTag(keep-f1) error = %v", err)
	}
	if _, err := env.store.GetCommit(ctx, vol.ID, f1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetCommit(f1) after DeleteTag = %v, want ErrNotFound", err)
	}
	env.assertLayerMissing(t, f1.LayerID)
	env.assertCacheMissing(t, f1.LayerID)
	env.assertLayerExists(t, c1.LayerID)

	f3 := env.mustWriteAndCommit(t, vol.ID, "feature", "/only-feat.txt", []byte("bye"), WritePathOptions{}, CommitOptions{})
	if err := env.store.DeleteBranch(ctx, vol.ID, "feature"); err != nil {
		t.Fatalf("DeleteBranch(feature) error = %v", err)
	}
	env.assertLayerMissing(t, f3.LayerID)
	env.assertCacheMissing(t, f3.LayerID)
	env.assertLayerExists(t, c1.LayerID)
	env.assertLayerExists(t, c0.LayerID)

	if _, err := env.store.CreateBranch(ctx, vol.ID, "shared-name", string(c1.ID)); err != nil {
		t.Fatalf("CreateBranch(shared-name) error = %v", err)
	}
	if _, err := env.store.CreateTag(ctx, vol.ID, "shared-name", string(c0.ID), "tag at c0"); err != nil {
		t.Fatalf("CreateTag(shared-name) error = %v", err)
	}
	resolved, err := env.store.ResolveRef(ctx, vol.ID, "shared-name")
	if err != nil || resolved.ID != c1.ID {
		t.Fatalf("ResolveRef(shared-name) with branch+tag = (%s, %v), want branch target %s", resolved.ID, err, c1.ID)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "shared-name"); err != nil {
		t.Fatalf("DeleteBranch(shared-name) error = %v", err)
	}
	resolved, err = env.store.ResolveRef(ctx, vol.ID, "shared-name")
	if err != nil || resolved.ID != c0.ID {
		t.Fatalf("ResolveRef(shared-name) after deleting branch = (%s, %v), want tag target %s", resolved.ID, err, c0.ID)
	}
	resolved, err = env.store.ResolveRef(ctx, vol.ID, string(c1.ID))
	if err != nil || resolved.ID != c1.ID {
		t.Fatalf("ResolveRef(commitID) = (%s, %v), want %s", resolved.ID, err, c1.ID)
	}
	if _, err := env.store.ResolveRef(ctx, vol.ID, "does-not-exist"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ResolveRef(missing) = %v, want ErrNotFound", err)
	}
}

func TestUpperRealTimeQuotaAndLifecycle(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "quota-vol",
		Quota: Quota{MaxBytes: 10, MaxFiles: 4},
	})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	upper, err := env.store.openTempUpperFromCommit(ctx, vol, c0)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit() error = %v", err)
	}
	if maxB, maxF := upper.QuotaLimits(); maxB != 10 || maxF != 4 {
		t.Fatalf("QuotaLimits() = (%d, %d), want (10, 4)", maxB, maxF)
	}

	var nilCtx context.Context
	if _, err := upper.CreateFile(nilCtx, layer.RootIno, "nil-f", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("CreateFile(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := upper.Mkdir(nilCtx, layer.RootIno, "nil-d", layer.CreateMeta{Mode: 0o755}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Mkdir(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := upper.Symlink(nilCtx, layer.RootIno, "nil-s", "/x", layer.CreateMeta{Mode: 0o777}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Symlink(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := upper.Mknod(nilCtx, layer.RootIno, "nil-m", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrNilContext) {
		t.Fatalf("Mknod(nil ctx) = %v, want ErrNilContext", err)
	}

	usageOf := func() Usage {
		b, f := upper.CurrentUsage()
		return Usage{Bytes: b, Files: f}
	}
	if u := usageOf(); u != (Usage{Bytes: 0, Files: 0}) {
		t.Fatalf("Usage after nil-ctx creates = %+v, want {Bytes:0 Files:0}", u)
	}

	f1, err := upper.CreateFile(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1) error = %v", err)
	}
	if _, err := upper.CreateFile(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, layer.ErrAlreadyExists) {
		t.Fatalf("CreateFile(duplicate f1) = %v, want layer.ErrAlreadyExists", err)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o755}); !errors.Is(err, layer.ErrAlreadyExists) {
		t.Fatalf("Mkdir(duplicate f1) = %v, want layer.ErrAlreadyExists", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "f1", "/f1", layer.CreateMeta{Mode: 0o777}); !errors.Is(err, layer.ErrAlreadyExists) {
		t.Fatalf("Symlink(duplicate f1) = %v, want layer.ErrAlreadyExists", err)
	}
	if _, err := upper.Mknod(ctx, layer.RootIno, "f1", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, layer.ErrAlreadyExists) {
		t.Fatalf("Mknod(duplicate f1) = %v, want layer.ErrAlreadyExists", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 0, Files: 1}) {
		t.Fatalf("Usage after failed duplicate creates = %+v, want {Bytes:0 Files:1}", u)
	}

	dir1, err := upper.Mkdir(ctx, layer.RootIno, "d1", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(d1) error = %v", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "s1", "/f1", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(s1) error = %v", err)
	}
	if _, err := upper.Mknod(ctx, layer.RootIno, "fifo1", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); err != nil {
		t.Fatalf("Mknod(fifo1) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 0, Files: 4}) {
		t.Fatalf("Usage after 4 creates = %+v, want {Bytes:0 Files:4}", u)
	}

	if _, err := upper.CreateFile(ctx, layer.RootIno, "extra-f", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("CreateFile over MaxFiles = %v, want ErrQuotaExceeded", err)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "extra-d", layer.CreateMeta{Mode: 0o755}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Mkdir over MaxFiles = %v, want ErrQuotaExceeded", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "extra-s", "/x", layer.CreateMeta{Mode: 0o777}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Symlink over MaxFiles = %v, want ErrQuotaExceeded", err)
	}
	if _, err := upper.Mknod(ctx, layer.RootIno, "extra-m", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Mknod over MaxFiles = %v, want ErrQuotaExceeded", err)
	}

	if _, err := upper.Link(ctx, layer.RootIno, "f1-hard", f1.Ino); err != nil {
		t.Fatalf("Link(f1-hard) error = %v", err)
	}
	if u := usageOf(); u.Files != 4 {
		t.Fatalf("Usage.Files after Link = %d, want 4", u.Files)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 5, Reader: bytes.NewReader([]byte("12345"))},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(5 bytes) = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 5, Files: 4}) {
		t.Fatalf("Usage after WriteFilesBatch(5) = %+v", u)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 1, Size: 3, Reader: bytes.NewReader([]byte("abc"))},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(in-place) error = %v", err)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 5, Size: 6, Reader: bytes.NewReader([]byte("678901"))},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFilesBatch(11 total bytes) = %v, want ErrQuotaExceeded", err)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 11, Truncate: true},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Truncate(11) = %v, want ErrQuotaExceeded", err)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 10, Truncate: true},
	}); err != nil {
		t.Fatalf("Truncate(10) error = %v", err)
	}
	if u := usageOf(); u.Bytes != 10 {
		t.Fatalf("Usage.Bytes after Truncate(10) = %d, want 10", u.Bytes)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 3, Truncate: true},
	}); err != nil {
		t.Fatalf("Truncate(3) error = %v", err)
	}
	if u := usageOf(); u.Bytes != 3 {
		t.Fatalf("Usage.Bytes after Truncate(3) = %d, want 3", u.Bytes)
	}

	var readBytes int64
	overStream := &countingReader{
		r:       bytes.NewReader(bytes.Repeat([]byte("z"), 1024)),
		counter: &readBytes,
	}
	if _, err := upper.WriteFile(ctx, f1.Ino, overStream); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFile(1024 bytes, MaxBytes=10) = %v, want ErrQuotaExceeded", err)
	}
	if readBytes > 64 {
		t.Fatalf("streaming WriteFile read %d bytes before failing quota, expected immediate abort", readBytes)
	}

	if u := usageOf(); u.Bytes != 3 {
		t.Fatalf("Usage.Bytes after failed WriteFile = %d, want 3", u.Bytes)
	}

	if written, err := upper.WriteFile(ctx, f1.Ino, bytes.NewReader([]byte("0123456789"))); err != nil || written != 10 {
		t.Fatalf("WriteFile(exact 10) = (%d, %v)", written, err)
	}
	if u := usageOf(); u.Bytes != 10 {
		t.Fatalf("Usage.Bytes after WriteFile(10) = %d, want 10", u.Bytes)
	}

	if err := upper.Unlink(ctx, layer.RootIno, "f1-hard"); err != nil {
		t.Fatalf("Unlink(f1-hard) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 10, Files: 4}) {
		t.Fatalf("Usage after unlinking first hardlink = %+v, want {Bytes:10 Files:4}", u)
	}

	if err := upper.Rmdir(ctx, layer.RootIno, "d1"); err != nil {
		t.Fatalf("Rmdir(d1) error = %v", err)
	}
	_ = dir1
	if u := usageOf(); u != (Usage{Bytes: 10, Files: 3}) {
		t.Fatalf("Usage after Rmdir = %+v, want {Bytes:10 Files:3}", u)
	}

	f2, err := upper.CreateFile(ctx, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 10, Files: 4}) {
		t.Fatalf("Usage after CreateFile(f2) = %+v", u)
	}
	if err := upper.Rename(ctx, layer.RootIno, "f2", layer.RootIno, "f1"); err != nil {
		t.Fatalf("Rename(f2 -> f1) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 0, Files: 3}) {
		t.Fatalf("Usage after Rename overwrite = %+v, want {Bytes:0 Files:3}", u)
	}

	if _, err := upper.WriteFile(ctx, f2.Ino, bytes.NewReader([]byte("123456"))); err != nil {
		t.Fatalf("WriteFile(f2) error = %v", err)
	}
	if _, err := upper.Link(ctx, layer.RootIno, "f1-link", f2.Ino); err != nil {
		t.Fatalf("Link(f1-link) error = %v", err)
	}
	if err := upper.Rename(ctx, layer.RootIno, "f1", layer.RootIno, "f1-link"); err != nil {
		t.Fatalf("Rename(same inode) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 6, Files: 3}) {
		t.Fatalf("Usage after same-inode Rename = %+v, want {Bytes:6 Files:3}", u)
	}

	if err := upper.Unlink(ctx, layer.RootIno, "s1"); err != nil {
		t.Fatalf("Unlink(s1) error = %v", err)
	}
	if err := upper.Unlink(ctx, layer.RootIno, "fifo1"); err != nil {
		t.Fatalf("Unlink(fifo1) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 6, Files: 1}) {
		t.Fatalf("Usage after unlinking s1/fifo1 = %+v, want {Bytes:6 Files:1}", u)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "dirA", layer.CreateMeta{Mode: 0o755}); err != nil {
		t.Fatalf("Mkdir(dirA) error = %v", err)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "dirB", layer.CreateMeta{Mode: 0o755}); err != nil {
		t.Fatalf("Mkdir(dirB) error = %v", err)
	}

	if err := upper.Rename(ctx, layer.RootIno, "dirA", layer.RootIno, "dirB"); err != nil {
		t.Fatalf("Rename(dirA -> dirB) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 6, Files: 2}) {
		t.Fatalf("Usage after Rename(dirA -> dirB) = %+v, want {Bytes:6 Files:2}", u)
	}

	if err := upper.Unlink(ctx, layer.RootIno, "f1-link"); err != nil {
		t.Fatalf("Unlink(f1-link) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 6, Files: 2}) {
		t.Fatalf("Usage after Unlink(f1-link) = %+v, want {Bytes:6 Files:2}", u)
	}
	if err := upper.Unlink(ctx, layer.RootIno, "f1"); err != nil {
		t.Fatalf("Unlink(f1) error = %v", err)
	}
	if u := usageOf(); u != (Usage{Bytes: 0, Files: 1}) {
		t.Fatalf("Usage after Unlink(last link f1) = %+v, want {Bytes:0 Files:1}", u)
	}

	uncommittedLayerID := upper.LayerID()
	env.assertLayerExists(t, uncommittedLayerID)
	if err := upper.Close(ctx); err != nil {
		t.Fatalf("upper.Close() error = %v", err)
	}
	if err := upper.Close(ctx); err != nil {
		t.Fatalf("second upper.Close() error = %v", err)
	}
	env.assertLayerMissing(t, uncommittedLayerID)

	if _, err := upper.Lookup(ctx, layer.RootIno, "f1"); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("Lookup after Close = %v, want ErrUpperClosed", err)
	}
	if _, err := upper.CreateFile(ctx, layer.RootIno, "x", layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("CreateFile after Close = %v, want ErrUpperClosed", err)
	}
	if _, err := upper.Mkdir(ctx, layer.RootIno, "x", layer.CreateMeta{Mode: 0o755}); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("Mkdir after Close = %v, want ErrUpperClosed", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "x", "/y", layer.CreateMeta{Mode: 0o777}); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("Symlink after Close = %v, want ErrUpperClosed", err)
	}
	if _, err := upper.Mknod(ctx, layer.RootIno, "x", layer.KindFIFO, layer.CreateMeta{Mode: 0o644}); !errors.Is(err, ErrUpperClosed) {
		t.Fatalf("Mknod after Close = %v, want ErrUpperClosed", err)
	}

	u2, err := env.store.openTempUpperFromCommit(ctx, vol, c0)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(u2) error = %v", err)
	}
	fOk, err := u2.CreateFile(ctx, layer.RootIno, "ok.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		_ = u2.Close(ctx)
		t.Fatalf("CreateFile(ok.txt) error = %v", err)
	}
	if _, err := u2.WriteFile(ctx, fOk.Ino, bytes.NewReader([]byte("123456"))); err != nil {
		_ = u2.Close(ctx)
		t.Fatalf("WriteFile(ok.txt) error = %v", err)
	}
	if usedB, usedF := u2.CurrentUsage(); usedB != 6 || usedF != 1 {
		_ = u2.Close(ctx)
		t.Fatalf("CurrentUsage() = (%d, %d), want (6, 1)", usedB, usedF)
	}
	committed, err := env.store.commitTempLayer(ctx, vol.ID, "main", u2, c0.ID, "", "", "commit ok", "")
	if err != nil {
		_ = u2.Close(ctx)
		t.Fatalf("commitTempLayer(main) error = %v", err)
	}
	if err := u2.Close(ctx); err != nil {
		t.Fatalf("u2.Close() after commit error = %v", err)
	}
	if committed.Usage != (Usage{Bytes: 6, Files: 1}) {
		t.Fatalf("committed.Usage = %+v, want {Bytes:6 Files:1}", committed.Usage)
	}
	env.assertLayerExists(t, committed.LayerID)
	mainAfterCommit, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || mainAfterCommit.CommitID != committed.ID {
		t.Fatalf("branch main after commitTempLayer = (%+v, %v), want CommitID=%s", mainAfterCommit, err, committed.ID)
	}

	layersBefore := env.countLayers(t)
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/too-big.txt", []byte("12345"), WritePathOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFile exceeding quota = %v, want ErrQuotaExceeded", err)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("layer count after failed WriteFile = %d, want %d (leaked layer)", got, layersBefore)
	}
	mainAfterFailedWrite, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || mainAfterFailedWrite.CommitID != committed.ID {
		t.Fatalf("branch main moved after failed WriteFile: %+v", mainAfterFailedWrite)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "feat", "/f.txt", []byte("1234"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/m.txt", []byte("1234"), WritePathOptions{}, CommitOptions{})

	layersBefore = env.countLayers(t)
	if _, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("Merge exceeding quota = %v, want ErrQuotaExceeded", err)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("layer count after failed Merge = %d, want %d (leaked layer)", got, layersBefore)
	}
}

type countingReader struct {
	r       io.Reader
	counter *int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	*c.counter += int64(n)
	return n, err
}

func TestUpperCommitLogAndDiff(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "workflow"})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	upper, err := env.store.openTempUpperFromCommit(ctx, vol, c0)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit() error = %v", err)
	}
	defer func() { _ = upper.Close(context.Background()) }()
	dir, err := upper.Mkdir(ctx, layer.RootIno, "src", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir(src) error = %v", err)
	}
	file, err := upper.CreateFile(ctx, dir.Ino, "main.go", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(main.go) error = %v", err)
	}
	if _, err := upper.WriteFile(ctx, file.Ino, bytes.NewReader([]byte("package main\n"))); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if err := upper.SetXattr(ctx, file.Ino, "user.lang", []byte("go")); err != nil {
		t.Fatalf("SetXattr() error = %v", err)
	}
	if _, err := upper.Symlink(ctx, layer.RootIno, "entry", "/src/main.go", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink() error = %v", err)
	}

	if xnames, err := upper.ListXattr(ctx, file.Ino); err != nil || !slices.Equal(xnames, []string{"user.lang"}) {
		t.Fatalf("upper.ListXattr() = (%v, %v)", xnames, err)
	}
	if entries, err := upper.ReadDir(ctx, layer.RootIno); err != nil || len(entries) != 2 {
		t.Fatalf("upper.ReadDir(/) = (%+v, %v)", entries, err)
	}

	c1, err := env.store.commitTempLayer(ctx, vol.ID, "main", upper, c0.ID, "", "", "add src", "bob")
	if err != nil {
		t.Fatalf("commitTempLayer(c1) error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) || c1.Message != "add src" || c1.Author != "bob" {
		t.Fatalf("unexpected c1: %+v", c1)
	}
	if c1.Usage != (Usage{Bytes: 13, Files: 3}) {
		t.Fatalf("c1.Usage = %+v, want {Bytes:13 Files:3}", c1.Usage)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/src/main.go"); got != "package main\n" {
		t.Fatalf("ReadFile(main) = %q", got)
	}
	env.mustNotExist(t, vol.ID, string(c0.ID), "/src/main.go")

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	c2 := env.mustWriteAndCommit(t, vol.ID, "main", "/README.md", []byte("# hi\n"), WritePathOptions{}, CommitOptions{Message: "readme"})
	f1 := env.mustWriteAndCommit(t, vol.ID, "feat", "/src/util.go", []byte("package main\n"), WritePathOptions{}, CommitOptions{Message: "util"})
	mRes, err := env.store.Merge(ctx, vol.ID, "main", "feat", MergeOptions{Message: "merge feat"})
	if err != nil {
		t.Fatalf("Merge() error = %v", err)
	}
	m1 := mRes.Commit

	fullLog, err := env.store.Log(ctx, vol.ID, "main", LogOptions{})
	if err != nil {
		t.Fatalf("Log() error = %v", err)
	}
	if len(fullLog) != 5 {
		t.Fatalf("Log len = %d, want 5", len(fullLog))
	}
	if fullLog[0].ID != m1.ID || fullLog[4].ID != c0.ID {
		t.Fatalf("Log head/root = (%s, %s), want (%s, %s)", fullLog[0].ID, fullLog[4].ID, m1.ID, c0.ID)
	}

	page, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: 1, Limit: 2})
	if err != nil || len(page) != 2 || page[0].ID != fullLog[1].ID || page[1].ID != fullLog[2].ID {
		t.Fatalf("Log(Offset=1, Limit=2) = (%+v, %v)", page, err)
	}
	emptyPage, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: 10, Limit: 5})
	if err != nil || len(emptyPage) != 0 {
		t.Fatalf("Log(Offset=10) = (%+v, %v)", emptyPage, err)
	}
	if _, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Limit: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Log(Limit=-1) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.Log(ctx, vol.ID, "main", LogOptions{Offset: -1}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Log(Offset=-1) = %v, want ErrInvalidInput", err)
	}

	diffAll, err := env.store.Diff(ctx, vol.ID, string(c0.ID), "main", "")
	if err != nil {
		t.Fatalf("Diff(c0..main) error = %v", err)
	}
	wantPaths := []string{"/README.md", "/entry", "/src", "/src/main.go", "/src/util.go"}
	gotPaths := make([]string, len(diffAll))
	for i, d := range diffAll {
		gotPaths[i] = d.Path
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("Diff(c0..main) paths = %v, want %v", gotPaths, wantPaths)
	}

	diffSub, err := env.store.Diff(ctx, vol.ID, string(c1.ID), "main", "/src")
	if err != nil {
		t.Fatalf("Diff(c1..main, /src) error = %v", err)
	}
	if len(diffSub) != 1 || diffSub[0].Path != "/src/util.go" || diffSub[0].Kind != layer.DiffAdded {
		t.Fatalf("Diff(c1..main, /src) = %+v, want [/src/util.go added]", diffSub)
	}
	_ = c2
	_ = f1
}

func TestMergeFullScenariosAndConflicts(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "merge-full"})
	if err != nil {
		t.Fatalf("CreateVolume() error = %v", err)
	}

	env.mustWriteAndCommit(t, vol.ID, "main", "/shared.txt", []byte("base"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/keep-del.txt", []byte("old"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/same-edit.txt", []byte("v0"), WritePathOptions{}, CommitOptions{})
	baseHead := env.mustWriteAndCommit(t, vol.ID, "main", "/dir/base.txt", []byte("b"), WritePathOptions{}, CommitOptions{})

	if _, err := env.store.Merge(ctx, vol.ID, "main", "main", MergeOptions{Strategy: "bogus"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Merge(bogus strategy) = %v, want ErrInvalidInput", err)
	}

	res, err := env.store.Merge(ctx, vol.ID, "main", "main", MergeOptions{})
	if err != nil || !res.AlreadyUpToDate || res.Commit.ID != baseHead.ID {
		t.Fatalf("Merge(main, main) = (%+v, %v), want AlreadyUpToDate", res, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-branch", "main"); err != nil {
		t.Fatalf("CreateBranch(ff-branch): %v", err)
	}
	ffCommit := env.mustWriteAndCommit(t, vol.ID, "ff-branch", "/ff.txt", []byte("fast"), WritePathOptions{}, CommitOptions{})

	res, err = env.store.Merge(ctx, vol.ID, "main", "ff-branch", MergeOptions{})
	if err != nil || !res.FastForward || res.AlreadyUpToDate || res.Commit.ID != ffCommit.ID {
		t.Fatalf("Merge(FF) = (%+v, %v), want FastForward to %s", res, err, ffCommit.ID)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "noff-branch", "main"); err != nil {
		t.Fatalf("CreateBranch(noff-branch): %v", err)
	}
	noffTip := env.mustWriteAndCommit(t, vol.ID, "noff-branch", "/noff.txt", []byte("noff"), WritePathOptions{}, CommitOptions{})
	res, err = env.store.Merge(ctx, vol.ID, "main", "noff-branch", MergeOptions{NoFastForward: true, Message: "no-ff"})
	if err != nil || res.FastForward || res.AlreadyUpToDate {
		t.Fatalf("Merge(NoFastForward) = (%+v, %v)", res, err)
	}
	if !slices.Equal(res.Commit.ParentIDs, []CommitID{ffCommit.ID, noffTip.ID}) || res.Commit.MergedSubpath != "" {
		t.Fatalf("NoFastForward commit parents/subpath = (%v, %q)", res.Commit.ParentIDs, res.Commit.MergedSubpath)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/noff.txt"); got != "noff" {
		t.Fatalf("/noff.txt = %q, want noff", got)
	}

	res, err = env.store.Merge(ctx, vol.ID, "main", "noff-branch", MergeOptions{})
	if err != nil || !res.AlreadyUpToDate {
		t.Fatalf("Merge(already merged ancestor) = (%+v, %v), want AlreadyUpToDate", res, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "clean-feat", "main"); err != nil {
		t.Fatalf("CreateBranch(clean-feat): %v", err)
	}

	env.mustWriteAndCommit(t, vol.ID, "main", "/ours.txt", []byte("ours-only"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "main", "/same-edit.txt", []byte("v1"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "main", "/ff.txt", CommitOptions{})

	featVol, featHead, err := env.store.loadBranchHead(ctx, vol.ID, "clean-feat")
	if err != nil {
		t.Fatalf("loadBranchHead(clean-feat): %v", err)
	}
	uFeat, err := env.store.openTempUpperFromCommit(ctx, featVol, featHead)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(clean-feat): %v", err)
	}
	defer func() { _ = uFeat.Close(context.Background()) }()
	sameAttr, err := uFeat.Lookup(ctx, layer.RootIno, "same-edit.txt")
	if err != nil {
		t.Fatalf("Lookup(same-edit.txt): %v", err)
	}
	if _, err := uFeat.WriteFile(ctx, sameAttr.Ino, bytes.NewReader([]byte("v1"))); err != nil {
		t.Fatalf("WriteFile(/same-edit.txt): %v", err)
	}
	if err := uFeat.Unlink(ctx, layer.RootIno, "ff.txt"); err != nil {
		t.Fatalf("Unlink(ff.txt): %v", err)
	}
	if err := uFeat.Unlink(ctx, layer.RootIno, "keep-del.txt"); err != nil {
		t.Fatalf("Unlink(keep-del.txt): %v", err)
	}
	thDir, err := uFeat.Mkdir(ctx, layer.RootIno, "theirs", layer.CreateMeta{Mode: 0o750})
	if err != nil {
		t.Fatalf("Mkdir(theirs): %v", err)
	}
	if err := uFeat.SetXattr(ctx, thDir.Ino, "user.dir", []byte("yes")); err != nil {
		t.Fatalf("SetXattr(theirs): %v", err)
	}
	sc, err := uFeat.CreateFile(ctx, thDir.Ino, "script.sh", layer.CreateMeta{Mode: 0o755})
	if err != nil {
		t.Fatalf("CreateFile(script.sh): %v", err)
	}
	if _, err := uFeat.WriteFile(ctx, sc.Ino, bytes.NewReader([]byte("#!/bin/sh\n"))); err != nil {
		t.Fatalf("WriteFile(script.sh): %v", err)
	}
	if err := uFeat.SetXattr(ctx, sc.Ino, "user.exec", []byte("1")); err != nil {
		t.Fatalf("SetXattr(script.sh): %v", err)
	}
	if _, err := uFeat.Symlink(ctx, thDir.Ino, "link", "/ours.txt", layer.CreateMeta{Mode: 0o777}); err != nil {
		t.Fatalf("Symlink(link): %v", err)
	}
	if _, err := env.store.commitTempLayer(ctx, vol.ID, "clean-feat", uFeat, featHead.ID, "", "", "clean feat", ""); err != nil {
		t.Fatalf("commitTempLayer(clean-feat): %v", err)
	}

	cleanRes, err := env.store.Merge(ctx, vol.ID, "main", "clean-feat", MergeOptions{Message: "clean 3-way"})
	if err != nil {
		t.Fatalf("Merge(clean-feat) error = %v", err)
	}
	if len(cleanRes.Commit.ParentIDs) != 2 || cleanRes.Commit.MergedSubpath != "" {
		t.Fatalf("clean merge commit = %+v", cleanRes.Commit)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/ours.txt"); got != "ours-only" {
		t.Fatalf("/ours.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/same-edit.txt"); got != "v1" {
		t.Fatalf("/same-edit.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/theirs/script.sh"); got != "#!/bin/sh\n" {
		t.Fatalf("/theirs/script.sh = %q", got)
	}
	env.mustNotExist(t, vol.ID, "main", "/ff.txt")
	env.mustNotExist(t, vol.ID, "main", "/keep-del.txt")

	scAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs/script.sh")
	if err != nil || scAttr.Mode != 0o755 {
		t.Fatalf("StatPath(/theirs/script.sh) = (%+v, %v), want mode 0755", scAttr, err)
	}
	if xv, err := env.layers.GetXattr(ctx, cleanRes.Commit.LayerID, scAttr.Ino, "user.exec"); err != nil || string(xv) != "1" {
		t.Fatalf("script.sh xattr = (%q, %v), want 1", string(xv), err)
	}
	thDirAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs")
	if err != nil || thDirAttr.Mode != 0o750 {
		t.Fatalf("StatPath(/theirs) = (%+v, %v), want mode 0750", thDirAttr, err)
	}
	if xv, err := env.layers.GetXattr(ctx, cleanRes.Commit.LayerID, thDirAttr.Ino, "user.dir"); err != nil || string(xv) != "yes" {
		t.Fatalf("theirs dir xattr = (%q, %v), want yes", string(xv), err)
	}
	linkAttr, err := env.store.StatPath(ctx, vol.ID, "main", "/theirs/link")
	if err != nil || linkAttr.Kind != layer.KindSymlink {
		t.Fatalf("StatPath(/theirs/link) = (%+v, %v), want symlink", linkAttr, err)
	}
	if target, err := env.layers.ReadLink(ctx, cleanRes.Commit.LayerID, linkAttr.Ino); err != nil || target != "/ours.txt" {
		t.Fatalf("ReadLink(/theirs/link) = (%q, %v), want /ours.txt", target, err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "conflict-ours", "main"); err != nil {
		t.Fatalf("CreateBranch(conflict-ours): %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "conflict-theirs", "main"); err != nil {
		t.Fatalf("CreateBranch(conflict-theirs): %v", err)
	}

	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/shared.txt", []byte("ours-mod"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/both-added.txt", []byte("ours-add"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/dir/base.txt", []byte("ours-keep"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "conflict-ours", "/ours.txt", CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-ours", "/type-node", []byte("ours-file"), WritePathOptions{}, CommitOptions{})

	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/shared.txt", []byte("theirs-mod"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/both-added.txt", []byte("theirs-add"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "conflict-theirs", "/dir/base.txt", CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/ours.txt", []byte("theirs-mod"), WritePathOptions{}, CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "conflict-theirs", "/type-node/child.txt", []byte("theirs-child"), WritePathOptions{}, CommitOptions{})

	layersBefore := env.countLayers(t)
	_, err = env.store.Merge(ctx, vol.ID, "conflict-ours", "conflict-theirs", MergeOptions{Strategy: ConflictFail})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("Merge(ConflictFail) error = %v, want ErrConflict", err)
	}
	var ce *ConflictError
	if !errors.As(err, &ce) {
		t.Fatalf("expected *ConflictError, got %T", err)
	}
	wantConflicts := []Conflict{
		{Path: "/both-added.txt", Reason: ConflictBothAdded},
		{Path: "/dir/base.txt", Reason: ConflictModifyDelete},
		{Path: "/ours.txt", Reason: ConflictModifyDelete},
		{Path: "/shared.txt", Reason: ConflictBothModified},
		{Path: "/type-node", Reason: ConflictTypeMismatch},
	}
	if !slices.Equal(ce.Conflicts, wantConflicts) {
		t.Fatalf("Conflicts = %+v, want %+v", ce.Conflicts, wantConflicts)
	}
	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("ConflictFail leaked layers: got %d, want %d", got, layersBefore)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "try-ours", "conflict-ours"); err != nil {
		t.Fatalf("CreateBranch(try-ours): %v", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "try-ours", "conflict-theirs", MergeOptions{Strategy: ConflictOurs}); err != nil {
		t.Fatalf("Merge(ConflictOurs) error = %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/shared.txt"); got != "ours-mod" {
		t.Fatalf("ConflictOurs /shared.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/both-added.txt"); got != "ours-add" {
		t.Fatalf("ConflictOurs /both-added.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/dir/base.txt"); got != "ours-keep" {
		t.Fatalf("ConflictOurs /dir/base.txt = %q", got)
	}
	env.mustNotExist(t, vol.ID, "try-ours", "/ours.txt")
	if got := env.mustReadFile(t, vol.ID, "try-ours", "/type-node"); got != "ours-file" {
		t.Fatalf("ConflictOurs /type-node = %q", got)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "try-theirs", "conflict-ours"); err != nil {
		t.Fatalf("CreateBranch(try-theirs): %v", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "try-theirs", "conflict-theirs", MergeOptions{Strategy: ConflictTheirs}); err != nil {
		t.Fatalf("Merge(ConflictTheirs) error = %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/shared.txt"); got != "theirs-mod" {
		t.Fatalf("ConflictTheirs /shared.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/both-added.txt"); got != "theirs-add" {
		t.Fatalf("ConflictTheirs /both-added.txt = %q", got)
	}
	env.mustNotExist(t, vol.ID, "try-theirs", "/dir/base.txt")
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/ours.txt"); got != "theirs-mod" {
		t.Fatalf("ConflictTheirs /ours.txt = %q", got)
	}
	if got := env.mustReadFile(t, vol.ID, "try-theirs", "/type-node/child.txt"); got != "theirs-child" {
		t.Fatalf("ConflictTheirs /type-node/child.txt = %q", got)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-base", "main"); err != nil {
		t.Fatalf("CreateBranch(anc-base): %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "anc-base", "/anc/init.txt", []byte("i"), WritePathOptions{}, CommitOptions{})
	if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-ours", "anc-base"); err != nil {
		t.Fatalf("CreateBranch(anc-ours): %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "anc-theirs", "anc-base"); err != nil {
		t.Fatalf("CreateBranch(anc-theirs): %v", err)
	}
	env.mustWriteAndCommit(t, vol.ID, "anc-ours", "/anc/new.txt", []byte("n"), WritePathOptions{}, CommitOptions{})
	env.mustDeleteAndCommit(t, vol.ID, "anc-theirs", "/anc", CommitOptions{})
	env.mustWriteAndCommit(t, vol.ID, "anc-theirs", "/anc", []byte("file-now"), WritePathOptions{}, CommitOptions{})
	_, err = env.store.Merge(ctx, vol.ID, "anc-ours", "anc-theirs", MergeOptions{Strategy: ConflictFail})
	var ancCE *ConflictError
	if !errors.As(err, &ancCE) || len(ancCE.Conflicts) != 1 || ancCE.Conflicts[0] != (Conflict{Path: "/anc", Reason: ConflictTypeMismatch}) {
		t.Fatalf("reverse ancestor mismatch = %v, want [/anc type_mismatch]", err)
	}
	if _, err := env.store.Merge(ctx, vol.ID, "anc-ours", "anc-theirs", MergeOptions{Strategy: ConflictTheirs}); err != nil {
		t.Fatalf("reverse ancestor ConflictTheirs error = %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, "anc-ours", "/anc"); got != "file-now" {
		t.Fatalf("reverse ancestor ConflictTheirs /anc = %q, want file-now", got)
	}
}

func TestMergeSubpathAndPathAwareLCA(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	t.Run("plan_exact_subpath_then_full_merge", func(t *testing.T) {
		vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-plan"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}

		for _, bad := range []string{"", "/", "///", "."} {
			if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "main", bad, MergeOptions{}); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("MergeSubpath(%q) = %v, want ErrInvalidInput", bad, err)
			}
		}

		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("v1"), WritePathOptions{}, CommitOptions{})
		f1 := env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("hello"), WritePathOptions{}, CommitOptions{})

		m1Res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{Message: "merge /sub"})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub) error = %v", err)
		}
		m1 := m1Res.Commit
		if m1Res.AlreadyUpToDate || m1Res.FastForward {
			t.Fatalf("unexpected m1Res flags: %+v", m1Res)
		}
		if !slices.Equal(m1.ParentIDs, []CommitID{c0.ID, f1.ID}) {
			t.Fatalf("M1.ParentIDs = %v, want [%s %s]", m1.ParentIDs, c0.ID, f1.ID)
		}
		if m1.MergedSubpath != "/sub" {
			t.Fatalf("M1.MergedSubpath = %q, want /sub", m1.MergedSubpath)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "v1" {
			t.Fatalf("main /sub/a.txt = %q, want v1", got)
		}
		env.mustNotExist(t, vol.ID, "main", "/other/b.txt")

		again, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{})
		if err != nil || !again.AlreadyUpToDate || again.Commit.ID != m1.ID {
			t.Fatalf("repeat MergeSubpath(/sub) = (%+v, %v), want AlreadyUpToDate", again, err)
		}

		f2 := env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("v2"), WritePathOptions{}, CommitOptions{Message: "f2"})

		m2Res, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{Message: "full merge"})
		if err != nil {
			t.Fatalf("full Merge(main, feature) error = %v", err)
		}
		m2 := m2Res.Commit
		if m2Res.AlreadyUpToDate || m2Res.FastForward {
			t.Fatalf("unexpected m2Res flags: %+v", m2Res)
		}
		if !slices.Equal(m2.ParentIDs, []CommitID{m1.ID, f2.ID}) {
			t.Fatalf("M2.ParentIDs = %v, want [%s %s]", m2.ParentIDs, m1.ID, f2.ID)
		}
		if m2.MergedSubpath != "" {
			t.Fatalf("M2.MergedSubpath = %q, want empty", m2.MergedSubpath)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "v2" {
			t.Fatalf("M2 /sub/a.txt = %q, want v2", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "hello" {
			t.Fatalf("M2 /other/b.txt = %q, want hello", got)
		}
	})

	t.Run("deletion_after_subpath_merge", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-del"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/x.txt", []byte("temp"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/keep.txt", []byte("ok"), WritePathOptions{}, CommitOptions{})
		if _, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{}); err != nil {
			t.Fatalf("MergeSubpath(/sub): %v", err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/x.txt"); got != "temp" {
			t.Fatalf("main /sub/x.txt = %q, want temp", got)
		}

		env.mustDeleteAndCommit(t, vol.ID, "feature", "/sub/x.txt", CommitOptions{})

		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{}); err != nil {
			t.Fatalf("Merge(main, feature) after subpath delete error = %v", err)
		}
		env.mustNotExist(t, vol.ID, "main", "/sub/x.txt")
		if got := env.mustReadFile(t, vol.ID, "main", "/other/keep.txt"); got != "ok" {
			t.Fatalf("main /other/keep.txt = %q, want ok", got)
		}
	})

	t.Run("sequential_subpath_merges", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-seq"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("a1"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("b1"), WritePathOptions{}, CommitOptions{})

		m1, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{})
		if err != nil || m1.Commit.MergedSubpath != "/sub" {
			t.Fatalf("MergeSubpath(/sub) = (%+v, %v)", m1, err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "a1" {
			t.Fatalf("/sub/a.txt = %q", got)
		}
		env.mustNotExist(t, vol.ID, "main", "/other/b.txt")

		m2, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/other", MergeOptions{})
		if err != nil || m2.Commit.MergedSubpath != "/other" {
			t.Fatalf("MergeSubpath(/other) = (%+v, %v)", m2, err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "a1" {
			t.Fatalf("/sub/a.txt = %q", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "b1" {
			t.Fatalf("/other/b.txt = %q", got)
		}

		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("a2"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("b2"), WritePathOptions{}, CommitOptions{})
		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{}); err != nil {
			t.Fatalf("full Merge after sequential MergeSubpath error = %v", err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "a2" {
			t.Fatalf("/sub/a.txt = %q, want a2", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "b2" {
			t.Fatalf("/other/b.txt = %q, want b2", got)
		}
	})

	t.Run("out_of_scope_nondir_in_theirs", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-oos"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "main", "/a/b/c.txt", []byte("ours"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/a", []byte("theirs-file"), WritePathOptions{}, CommitOptions{})

		res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/a/b", MergeOptions{Strategy: ConflictFail})
		if err != nil {
			t.Fatalf("MergeSubpath(/a/b, ConflictFail) error = %v, want AlreadyUpToDate", err)
		}
		if !res.AlreadyUpToDate {
			t.Fatalf("MergeSubpath(/a/b) AlreadyUpToDate = false, want true")
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/a/b/c.txt"); got != "ours" {
			t.Fatalf("main /a/b/c.txt = %q, want ours", got)
		}
	})

	t.Run("subpath_conflict_ours_records_merge", func(t *testing.T) {
		vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "subpath-ours"})
		if err != nil {
			t.Fatalf("CreateVolume(): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "main", "/sub/a.txt", []byte("base"), WritePathOptions{}, CommitOptions{})
		if _, err := env.store.CreateBranch(ctx, vol.ID, "feature", "main"); err != nil {
			t.Fatalf("CreateBranch(feature): %v", err)
		}
		env.mustWriteAndCommit(t, vol.ID, "main", "/sub/a.txt", []byte("ours"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/sub/a.txt", []byte("theirs"), WritePathOptions{}, CommitOptions{})
		env.mustWriteAndCommit(t, vol.ID, "feature", "/other/b.txt", []byte("other"), WritePathOptions{}, CommitOptions{})

		m1Res, err := env.store.MergeSubpath(ctx, vol.ID, "main", "feature", "/sub", MergeOptions{Strategy: ConflictOurs})
		if err != nil {
			t.Fatalf("MergeSubpath(/sub, ConflictOurs) error = %v", err)
		}
		if m1Res.AlreadyUpToDate || len(m1Res.Commit.ParentIDs) != 2 || m1Res.Commit.MergedSubpath != "/sub" {
			t.Fatalf("expected 2-parent subpath merge commit, got %+v", m1Res)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "ours" {
			t.Fatalf("main /sub/a.txt = %q, want ours", got)
		}

		if _, err := env.store.Merge(ctx, vol.ID, "main", "feature", MergeOptions{Strategy: ConflictFail}); err != nil {
			t.Fatalf("full Merge after ConflictOurs subpath merge error = %v", err)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/sub/a.txt"); got != "ours" {
			t.Fatalf("final /sub/a.txt = %q, want ours", got)
		}
		if got := env.mustReadFile(t, vol.ID, "main", "/other/b.txt"); got != "other" {
			t.Fatalf("final /other/b.txt = %q, want other", got)
		}
	})
}

func TestPathDirectAPIs(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "path-ops"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/", []byte("x"), WritePathOptions{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("WriteFile(/) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/a.txt", []byte("x"), WritePathOptions{Mode: 0o10000}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("WriteFile(mode>07777) = %v, want ErrInvalidInput", err)
	}

	c1, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", nil, WritePathOptions{Message: "add empty", Author: "alice"})
	if err != nil {
		t.Fatalf("WriteFile(empty) error = %v", err)
	}
	if !slices.Equal(c1.ParentIDs, []CommitID{c0.ID}) || c1.Message != "add empty" || c1.Author != "alice" || c1.Usage != (Usage{Bytes: 0, Files: 3}) {
		t.Fatalf("unexpected c1: %+v", c1)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || br.CommitID != c1.ID {
		t.Fatalf("branch after WriteFile = (%+v, %v), want CommitID=%s", br, err, c1.ID)
	}
	attr, err := env.store.StatPath(ctx, vol.ID, "main", "/a/b/empty.txt")
	if err != nil || attr.Mode != 0o644 || attr.Size != 0 {
		t.Fatalf("StatPath(empty.txt) = (%+v, %v)", attr, err)
	}
	env.mustNotExist(t, vol.ID, string(c0.ID), "/a/b/empty.txt")
	if got := env.mustReadFile(t, vol.ID, "main", "/a/b/empty.txt"); got != "" {
		t.Fatalf("ReadFile(empty.txt) = %q, want empty", got)
	}

	c2, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/b/empty.txt", []byte("hello world"), WritePathOptions{Mode: 0o600, Message: "overwrite"})
	if err != nil {
		t.Fatalf("WriteFile(overwrite) error = %v", err)
	}
	if !slices.Equal(c2.ParentIDs, []CommitID{c1.ID}) || c2.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Fatalf("c2 = %+v, want Parent=[%s] Usage={Bytes:11 Files:3}", c2, c1.ID)
	}
	attr, err = env.store.StatPath(ctx, vol.ID, "main", "/a/b/empty.txt")
	if err != nil || attr.Mode != 0o600 || attr.Size != 11 {
		t.Fatalf("StatPath(overwritten) = (%+v, %v)", attr, err)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/a/b/empty.txt"); got != "hello world" {
		t.Fatalf("ReadFile(overwritten) = %q", got)
	}

	entries, err := env.store.ReadDir(ctx, vol.ID, "main", "/a/b")
	if err != nil || len(entries) != 1 || entries[0].Name != "empty.txt" {
		t.Fatalf("ReadDir(/a/b) = (%+v, %v)", entries, err)
	}
	if _, err := env.store.ReadDir(ctx, vol.ID, "main", "/a/b/empty.txt"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ReadDir(file) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/a/b"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("ReadFile(dir) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.ReadFile(ctx, vol.ID, "main", "/nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadFile(missing) = %v, want ErrNotFound", err)
	}

	if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/", DeletePathOptions{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("DeletePath(/) = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/a/other.txt", []byte("1234"), WritePathOptions{}); err != nil {
		t.Fatalf("WriteFile(/a/other.txt): %v", err)
	}
	cDelFile, err := env.store.DeletePath(ctx, vol.ID, "main", "/a/other.txt", DeletePathOptions{Message: "del file", Author: "bob"})
	if err != nil {
		t.Fatalf("DeletePath(/a/other.txt) error = %v", err)
	}
	if cDelFile.Message != "del file" || cDelFile.Author != "bob" || cDelFile.Usage != (Usage{Bytes: 11, Files: 3}) {
		t.Fatalf("cDelFile = %+v, want Usage={Bytes:11 Files:3}", cDelFile)
	}
	env.mustNotExist(t, vol.ID, "main", "/a/other.txt")

	cDelDir, err := env.store.DeletePath(ctx, vol.ID, "main", "/a", DeletePathOptions{Message: "del dir"})
	if err != nil {
		t.Fatalf("DeletePath(/a) error = %v", err)
	}
	if cDelDir.Usage != (Usage{Bytes: 0, Files: 0}) {
		t.Fatalf("cDelDir.Usage = %+v, want {Bytes:0 Files:0}", cDelDir.Usage)
	}
	env.mustNotExist(t, vol.ID, "main", "/a")
	if got := env.mustReadFile(t, vol.ID, string(cDelFile.ID), "/a/b/empty.txt"); got != "hello world" {
		t.Fatalf("ReadFile(cDelFile, /a/b/empty.txt) = %q, want hello world", got)
	}
	if _, err := env.store.DeletePath(ctx, vol.ID, "main", "/a", DeletePathOptions{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DeletePath(missing) = %v, want ErrNotFound", err)
	}
}

func TestWriteFileConcurrentCASAndQuotaSafety(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "concurrent-write-cas",
		Quota: Quota{MaxBytes: 1024, MaxFiles: 100},
	})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	const workers = 8
	start := make(chan struct{})
	type result struct {
		idx    int
		commit Commit
		err    error
	}
	results := make(chan result, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			payload := bytes.Repeat([]byte{byte('a' + idx)}, idx+1)
			c, err := env.store.WriteFile(ctx, vol.ID, "main", fmt.Sprintf("/w-%d.txt", idx), payload, WritePathOptions{
				Message: fmt.Sprintf("worker-%d", idx),
			})
			results <- result{idx: idx, commit: c, err: err}
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)

	var succeeded []result
	var conflicts int
	for r := range results {
		switch {
		case r.err == nil:
			succeeded = append(succeeded, r)
		case errors.Is(r.err, ErrConflict):
			conflicts++
		default:
			t.Fatalf("worker %d unexpected error: %v", r.idx, r.err)
		}
	}
	if len(succeeded) == 0 {
		t.Fatalf("expected at least 1 concurrent WriteFile to succeed, got 0")
	}
	if len(succeeded)+conflicts != workers {
		t.Fatalf("unexpected outcomes: succeeded=%d conflicts=%d total=%d", len(succeeded), conflicts, workers)
	}

	commits, err := env.store.Log(ctx, vol.ID, "main", LogOptions{})
	if err != nil {
		t.Fatalf("Log(main): %v", err)
	}
	wantCommits := 1 + len(succeeded)
	if len(commits) != wantCommits {
		t.Fatalf("Log len = %d, want %d (root + %d succeeded writes)", len(commits), wantCommits, len(succeeded))
	}
	if gotLayers := env.countLayers(t); gotLayers != int64(wantCommits) {
		t.Fatalf("layer count = %d, want %d (leaked ephemeral layers on CAS conflict)", gotLayers, wantCommits)
	}

	head := commits[0]
	entries, err := env.store.ReadDir(ctx, vol.ID, "main", "/")
	if err != nil {
		t.Fatalf("ReadDir(/): %v", err)
	}
	var actualBytes int64
	for _, de := range entries {
		attr, err := env.store.StatPath(ctx, vol.ID, "main", "/"+de.Name)
		if err != nil {
			t.Fatalf("StatPath(/%s): %v", de.Name, err)
		}
		actualBytes += attr.Size
	}
	if head.Usage.Files != int64(len(entries)) || head.Usage.Bytes != actualBytes {
		t.Fatalf("HEAD Usage = %+v, want {Bytes:%d Files:%d}", head.Usage, actualBytes, len(entries))
	}
}

type failingSealLayerStore struct {
	layer.Store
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
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "seal-fail-cleanup"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	injectedErr := errors.New("injected seal failure")
	wrapped := &failingSealLayerStore{Store: env.store.layers, sealErr: injectedErr}
	wrapped.failSeal.Store(true)
	origLayers := env.store.layers
	env.store.layers = wrapped
	defer func() { env.store.layers = origLayers }()

	layersBefore := env.countLayers(t)
	if _, err := env.store.WriteFile(ctx, vol.ID, "main", "/boom.txt", []byte("data"), WritePathOptions{}); !errors.Is(err, injectedErr) {
		t.Fatalf("WriteFile with failing Seal = %v, want %v", err, injectedErr)
	}

	if got := env.countLayers(t); got != layersBefore {
		t.Fatalf("layer count after Seal failure = %d, want %d (leaked sealed temp layer)", got, layersBefore)
	}
	br, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || br.CommitID != c0.ID {
		t.Fatalf("branch main after Seal failure = (%+v, %v), want CommitID=%s", br, err, c0.ID)
	}
	env.mustNotExist(t, vol.ID, "main", "/boom.txt")

	wrapped.failSeal.Store(false)
	c1, err := env.store.WriteFile(ctx, vol.ID, "main", "/ok.txt", []byte("recovered"), WritePathOptions{})
	if err != nil {
		t.Fatalf("WriteFile after Seal recovery failed: %v", err)
	}
	if got := env.mustReadFile(t, vol.ID, string(c1.ID), "/ok.txt"); got != "recovered" {
		t.Fatalf("/ok.txt = %q, want recovered", got)
	}
}

type stubCreateEntryLayerStore struct {
	layer.Store
	calls int
	err   error
	next  layer.Ino
}

func (s *stubCreateEntryLayerStore) nextAttr(kind layer.Kind) (layer.Attr, error) {
	s.calls++
	if s.err != nil {
		return layer.Attr{}, s.err
	}
	s.next++
	return layer.Attr{Ino: s.next, Kind: kind, Nlink: 1}, nil
}

func (s *stubCreateEntryLayerStore) CreateFile(context.Context, layer.LayerID, layer.Ino, string, layer.CreateMeta) (layer.Attr, error) {
	return s.nextAttr(layer.KindRegular)
}

func (s *stubCreateEntryLayerStore) Mkdir(context.Context, layer.LayerID, layer.Ino, string, layer.CreateMeta) (layer.Attr, error) {
	return s.nextAttr(layer.KindDir)
}

func (s *stubCreateEntryLayerStore) Symlink(context.Context, layer.LayerID, layer.Ino, string, string, layer.CreateMeta) (layer.Attr, error) {
	return s.nextAttr(layer.KindSymlink)
}

func (s *stubCreateEntryLayerStore) Mknod(_ context.Context, _ layer.LayerID, _ layer.Ino, _ string, kind layer.Kind, _ layer.CreateMeta) (layer.Attr, error) {
	return s.nextAttr(kind)
}

func TestUpperCreateEntryGuards(t *testing.T) {
	ctx := context.Background()
	var nilCtx context.Context
	stub := &stubCreateEntryLayerStore{next: 100}
	u := &upper{
		layers: stub,
		quota:  Quota{MaxFiles: 4},
	}

	ops := []struct {
		name string
		kind layer.Kind
		call func(context.Context) (layer.Attr, error)
	}{
		{
			name: "CreateFile",
			kind: layer.KindRegular,
			call: func(c context.Context) (layer.Attr, error) {
				return u.CreateFile(c, layer.RootIno, "f", layer.CreateMeta{Mode: 0o644})
			},
		},
		{
			name: "Mkdir",
			kind: layer.KindDir,
			call: func(c context.Context) (layer.Attr, error) {
				return u.Mkdir(c, layer.RootIno, "d", layer.CreateMeta{Mode: 0o755})
			},
		},
		{
			name: "Symlink",
			kind: layer.KindSymlink,
			call: func(c context.Context) (layer.Attr, error) {
				return u.Symlink(c, layer.RootIno, "s", "/target", layer.CreateMeta{Mode: 0o777})
			},
		},
		{
			name: "Mknod",
			kind: layer.KindFIFO,
			call: func(c context.Context) (layer.Attr, error) {
				return u.Mknod(c, layer.RootIno, "m", layer.KindFIFO, layer.CreateMeta{Mode: 0o644})
			},
		},
	}

	u.mu.Lock()
	for _, op := range ops {
		if _, err := op.call(nilCtx); !errors.Is(err, ErrNilContext) {
			u.mu.Unlock()
			t.Fatalf("%s(nil ctx) = %v, want ErrNilContext", op.name, err)
		}
	}
	u.mu.Unlock()
	if stub.calls != 0 {
		t.Fatalf("layer store calls after nil ctx = %d, want 0", stub.calls)
	}

	layerErr := errors.New("layer create failed")
	stub.err = layerErr
	for _, op := range ops {
		if _, err := op.call(ctx); !errors.Is(err, layerErr) {
			t.Fatalf("%s(failing layer) = %v, want %v", op.name, err, layerErr)
		}
		if _, files := u.CurrentUsage(); files != 0 {
			t.Fatalf("usedFiles after failed %s = %d, want 0", op.name, files)
		}
	}

	stub.err = nil
	for i, op := range ops {
		attr, err := op.call(ctx)
		if err != nil {
			t.Fatalf("%s(success) error = %v", op.name, err)
		}
		if attr.Kind != op.kind {
			t.Fatalf("%s(success) kind = %v, want %v", op.name, attr.Kind, op.kind)
		}
		if _, files := u.CurrentUsage(); files != int64(i+1) {
			t.Fatalf("usedFiles after %s = %d, want %d", op.name, files, i+1)
		}
	}

	callsBeforeQuota := stub.calls
	for _, op := range ops {
		if _, err := op.call(ctx); !errors.Is(err, ErrQuotaExceeded) {
			t.Fatalf("%s(over quota) = %v, want ErrQuotaExceeded", op.name, err)
		}
	}
	if stub.calls != callsBeforeQuota {
		t.Fatalf("layer store calls when over quota = %d, want %d", stub.calls, callsBeforeQuota)
	}

	u.mu.Lock()
	u.closed = true
	u.mu.Unlock()
	for _, op := range ops {
		if _, err := op.call(ctx); !errors.Is(err, ErrUpperClosed) {
			t.Fatalf("%s(closed at quota) = %v, want ErrUpperClosed", op.name, err)
		}
	}
	if stub.calls != callsBeforeQuota {
		t.Fatalf("layer store calls when closed = %d, want %d", stub.calls, callsBeforeQuota)
	}
}
