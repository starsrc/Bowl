package volume

import (
	"errors"
	"testing"

	"github.com/starsrc/bowl/internal/volume/fstree"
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
	}
	env.assertLayerExists(t, root2.TreeID)
}
