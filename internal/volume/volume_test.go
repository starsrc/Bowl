package volume

import (
	"bytes"
	"errors"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestVolumeCRUDQuotaAndDeleteReclaim(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	for _, q := range []Quota{{MaxBytes: -1}, {MaxFiles: -1}} {
		if _, _, err := env.store.CreateVolume(ctx, CreateOptions{Quota: q}); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("CreateVolume(Quota=%+v) error = %v, want ErrInvalidInput", q, err)
		}
	}

	vol1, root1 := env.createVolume(t, CreateOptions{
		Name:    "workspace",
		Quota:   Quota{MaxBytes: 4096, MaxFiles: 10},
		Message: "initial",
		Author:  "alice",
	})
	if vol1.DefaultBranch != DefaultBranchName {
		t.Errorf("vol1.DefaultBranch = %q, want %q", vol1.DefaultBranch, DefaultBranchName)
	}
	if root1.Usage != (Usage{}) || len(root1.ParentIDs) != 0 || root1.MergedSubpath != "" {
		t.Errorf("root commit = %+v, want zero usage, no parents, no merged subpath", root1)
	}
	env.assertLayerExists(t, root1.TreeID)
	env.assertCacheExists(t, root1.TreeID)

	beforeLayers := env.countLayers(t)
	if _, _, err := env.store.CreateVolume(ctx, CreateOptions{ID: vol1.ID}); !errors.Is(err, ErrAlreadyExists) {
		t.Errorf("CreateVolume(duplicate ID) error = %v, want ErrAlreadyExists", err)
	}
	if got := env.countLayers(t); got != beforeLayers {
		t.Errorf("layer count after duplicate CreateVolume = %d, want %d", got, beforeLayers)
	}

	vol2, root2 := env.createVolume(t, CreateOptions{
		ID:            "custom-vol-2",
		Name:          "secondary",
		DefaultBranch: "trunk",
	})
	if vol2.DefaultBranch != "trunk" {
		t.Errorf("vol2.DefaultBranch = %q, want %q", vol2.DefaultBranch, "trunk")
	}
	if vol2.Quota.MaxBytes != DefaultMaxBytes {
		t.Errorf("vol2.Quota.MaxBytes = %d, want %d", vol2.Quota.MaxBytes, DefaultMaxBytes)
	}

	gotVol, err := env.store.GetVolume(ctx, vol1.ID)
	if err != nil {
		t.Fatalf("GetVolume(%s) error = %v", vol1.ID, err)
	}
	if gotVol.Name != "workspace" || gotVol.Quota != (Quota{MaxBytes: 4096, MaxFiles: 10}) {
		t.Errorf("GetVolume(%s) = %+v, want Name=workspace Quota={4096 10}", vol1.ID, gotVol)
	}
	if _, err := env.store.GetVolume(ctx, "missing-vol"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetVolume(missing-vol) error = %v, want ErrNotFound", err)
	}

	list, err := env.store.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes() error = %v", err)
	}
	if len(list) != 2 || list[0].ID != vol1.ID || list[1].ID != vol2.ID {
		t.Errorf("ListVolumes() = %+v, want [%s %s]", list, vol1.ID, vol2.ID)
	}

	updatedZero, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: 0, MaxFiles: 15})
	if want := (Quota{MaxBytes: DefaultMaxBytes, MaxFiles: 15}); err != nil || updatedZero.Quota != want {
		t.Errorf("UpdateQuota(MaxBytes=0) = (%+v, %v), want (%+v, nil)", updatedZero.Quota, err, want)
	}
	updated, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: 8192, MaxFiles: 20})
	if want := (Quota{MaxBytes: 8192, MaxFiles: 20}); err != nil || updated.Quota != want {
		t.Errorf("UpdateQuota() = (%+v, %v), want (%+v, nil)", updated.Quota, err, want)
	}
	if _, err := env.store.UpdateQuota(ctx, vol1.ID, Quota{MaxBytes: -5}); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("UpdateQuota(MaxBytes=-5) error = %v, want ErrInvalidInput", err)
	}
	if _, err := env.store.UpdateQuota(ctx, "missing-vol", Quota{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("UpdateQuota(missing-vol) error = %v, want ErrNotFound", err)
	}

	c1 := env.mustWriteFile(t, vol1.ID, "main", "/hello.txt", []byte("hello"), WritePathOptions{})
	if _, err := env.store.CreateBranch(ctx, vol1.ID, "dev", "main"); err != nil {
		t.Fatalf("CreateBranch(dev) error = %v", err)
	}
	c2 := env.mustWriteFile(t, vol1.ID, "dev", "/dev.txt", []byte("dev"), WritePathOptions{})

	if err := env.store.DeleteVolume(ctx, vol1.ID); err != nil {
		t.Fatalf("DeleteVolume(%s) error = %v", vol1.ID, err)
	}
	if _, err := env.store.GetVolume(ctx, vol1.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetVolume(deleted) error = %v, want ErrNotFound", err)
	}
	if err := env.store.DeleteVolume(ctx, vol1.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("DeleteVolume(deleted) error = %v, want ErrNotFound", err)
	}
	for _, id := range []fstree.TreeID{root1.TreeID, c1.TreeID, c2.TreeID} {
		env.assertLayerMissing(t, id)
		env.assertCacheMissing(t, id)
	}
	env.assertLayerExists(t, root2.TreeID)
	env.assertCacheExists(t, root2.TreeID)
}

func TestCreateVolumeRootfsAndSyncLayerCache(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	invalid := []struct {
		name string
		opts CreateOptions
	}{
		{"invalid kind", CreateOptions{Kind: Kind("invalid")}},
		{"rootfs nil source", CreateOptions{Kind: KindRootfs}},
		{"rootfs empty refs", CreateOptions{Kind: KindRootfs, Composed: &ComposedSource{BaseTreeID: "base-tree"}}},
		{"rootfs empty base tree", CreateOptions{Kind: KindRootfs, Composed: &ComposedSource{ImageRef: "alpine:3.20", BaseTreeID: ""}}},
		{"rootfs negative base usage", CreateOptions{Kind: KindRootfs, Composed: &ComposedSource{ImageRef: "alpine:3.20", BaseTreeID: "base-tree", BaseUsage: Usage{Bytes: -1}}}},
		{"data composed invalid runtime json", CreateOptions{Kind: KindData, Composed: &ComposedSource{BaseTreeID: "base-tree", RuntimeJSON: []byte("{bad")}}},
	}
	for _, tt := range invalid {
		if _, _, err := env.store.CreateVolume(ctx, tt.opts); !errors.Is(err, ErrInvalidInput) {
			t.Errorf("CreateVolume(%s) error = %v, want ErrInvalidInput", tt.name, err)
		}
	}

	baseLayer, err := env.trees.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create() error = %v", err)
	}
	fAttr, err := env.trees.CreateFile(ctx, baseLayer.ID, fstree.RootIno, "os-release", fstree.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("layers.CreateFile(os-release) error = %v", err)
	}
	if _, err := env.trees.WriteFile(ctx, baseLayer.ID, fAttr.Ino, bytes.NewReader([]byte("ID=alpine\n"))); err != nil {
		t.Fatalf("layers.WriteFile(os-release) error = %v", err)
	}
	if _, err := env.trees.Seal(ctx, baseLayer.ID); err != nil {
		t.Fatalf("layers.Seal(base) error = %v", err)
	}

	if _, _, err := env.store.CreateVolume(ctx, CreateOptions{
		Kind:     KindRootfs,
		Quota:    Quota{MaxBytes: 5},
		Composed: &ComposedSource{ImageRef: "alpine:3.20", BaseTreeID: baseLayer.ID, BaseUsage: Usage{Bytes: 10, Files: 1}},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Errorf("CreateVolume(rootfs base usage > quota) error = %v, want ErrQuotaExceeded", err)
	}

	dataVol, dataCommit := env.createVolume(t, CreateOptions{Name: "data-default"})
	if dataVol.Kind != KindData || dataVol.ImageRef != "" || dataVol.Quota.MaxBytes != DefaultMaxBytes {
		t.Errorf("CreateVolume(data) = %+v, want Kind=data, empty ImageRef, MaxBytes=%d", dataVol, DefaultMaxBytes)
	}
	dataCache, err := env.store.loadTreeCache(ctx, dataCommit.TreeID)
	if err != nil {
		t.Fatalf("loadTreeCache(dataCommit) error = %v", err)
	}
	if want := ext4meta.AlignDiskSize(DefaultMaxBytes); dataCache.ParentTreeID != "" || dataCache.Ext4DiskSizeBytes != want {
		t.Errorf("data cache = (parent %q, disk %d), want (\"\", %d)", dataCache.ParentTreeID, dataCache.Ext4DiskSizeBytes, want)
	}

	rootfsVol, rootfsCommit := env.createVolume(t, CreateOptions{
		Name:  "rootfs-sb",
		Kind:  KindRootfs,
		Quota: Quota{MaxBytes: 200 << 20, MaxFiles: 100},
		Composed: &ComposedSource{
			ImageRef:    "alpine:3.20",
			LayerRefs:   []string{"oci://alpine:3.20", "local://uv:0.6.12"},
			RuntimeJSON: []byte(`{"path":["/opt/bowl/tools/uv/bin"]}`),
			BaseTreeID:  baseLayer.ID,
			BaseUsage:   Usage{Bytes: 10, Files: 1},
		},
	})
	if rootfsVol.Kind != KindRootfs || rootfsVol.ImageRef != "alpine:3.20" || len(rootfsVol.LayerRefs) != 2 {
		t.Errorf("CreateVolume(rootfs) = %+v, want Kind=rootfs ImageRef=alpine:3.20 LayerRefs=2", rootfsVol)
	}
	if want := (Usage{Bytes: 10, Files: 1}); rootfsCommit.Usage != want {
		t.Errorf("rootfs commit Usage = %+v, want %+v", rootfsCommit.Usage, want)
	}
	env.assertFileContent(t, rootfsVol.ID, "main", "/os-release", "ID=alpine\n")

	rootfsCache, err := env.store.loadTreeCache(ctx, rootfsCommit.TreeID)
	if err != nil {
		t.Fatalf("loadTreeCache(rootfsCommit) error = %v", err)
	}
	if want := ext4meta.AlignDiskSize(200 << 20); rootfsCache.ParentTreeID != baseLayer.ID || rootfsCache.Ext4DiskSizeBytes != want {
		t.Errorf("rootfs cache = (parent %q, disk %d), want (%q, %d)", rootfsCache.ParentTreeID, rootfsCache.Ext4DiskSizeBytes, baseLayer.ID, want)
	}
	if _, err := env.store.loadExt4Meta(ctx, rootfsCommit.TreeID); err != nil {
		t.Errorf("loadExt4Meta(rootfsCommit) error = %v", err)
	}
}
