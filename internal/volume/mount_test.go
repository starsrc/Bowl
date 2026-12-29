package volume

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestMountGatingLeasesAndActiveMountProtection(t *testing.T) {
	env := newTestEnv(t)
	ctx := t.Context()

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	env.store.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		curTime = curTime.Add(d)
	}
	vol, c0 := env.createVolume(t, CreateOptions{Name: "mount-vol"})
	opts := func(branch string, mode MountMode, holder string, ttl time.Duration) AcquireMountOptions {
		return AcquireMountOptions{VolumeID: vol.ID, Branch: branch, Mode: mode, HolderID: holder, TTL: ttl}
	}
	mustAcquire := func(o AcquireMountOptions) Mount {
		t.Helper()
		info, err := env.store.acquireMountInfo(ctx, o)
		if err != nil {
			t.Fatalf("acquireMountInfo(%s, %s, %s) error = %v", o.Branch, o.Mode, o.HolderID, err)
		}
		return info.mount
	}

	mRW := mustAcquire(opts("main", MountModeRW, "sb-rw-1", 30*time.Second))
	if mRW.CommitID != c0.ID || mRW.LayerID != c0.LayerID || mRW.Mode != MountModeRW || mRW.HolderID != "sb-rw-1" {
		t.Errorf("acquireMountInfo(rw) = %+v, want CommitID=%s LayerID=%s Mode=rw HolderID=sb-rw-1", mRW, c0.ID, c0.LayerID)
	}
	if _, err := env.store.acquireMountInfo(ctx, opts("main", MountModeRW, "sb-rw-2", 30*time.Second)); !errors.Is(err, ErrMountActive) {
		t.Errorf("acquireMountInfo(second rw) error = %v, want ErrMountActive", err)
	}

	mRO1 := mustAcquire(opts("main", MountModeRO, "sb-ro-1", 30*time.Second))
	mRO2 := mustAcquire(opts("main", MountModeRO, "sb-ro-2", 0))
	if got := mRO2.ExpiresAt.Sub(mRO2.CreatedAt); got != DefaultMountTTL {
		t.Errorf("acquireMount(TTL=0) lease = %v, want %v", got, DefaultMountTTL)
	}

	if mounts, err := env.store.ListMounts(ctx, vol.ID); err != nil || len(mounts) != 3 {
		t.Errorf("ListMounts() = (%d mounts, %v), want (3, nil)", len(mounts), err)
	}

	if _, err := env.store.heartbeatMount(ctx, mRW.ID, 0); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("heartbeatMount(ttl=0) error = %v, want ErrInvalidInput", err)
	}
	advance(10 * time.Second)
	hbRW, err := env.store.heartbeatMount(ctx, mRW.ID, 40*time.Second)
	if err != nil {
		t.Fatalf("heartbeatMount(rw, 40s) error = %v", err)
	}
	if !hbRW.ExpiresAt.After(mRW.ExpiresAt) || hbRW.CommitID != c0.ID || hbRW.LayerID != c0.LayerID {
		t.Errorf("heartbeatMount(rw, 40s) = %+v, want ExpiresAt after %v and CommitID=%s LayerID=%s", hbRW, mRW.ExpiresAt, c0.ID, c0.LayerID)
	}

	if err := env.store.DeleteVolume(ctx, vol.ID); !errors.Is(err, ErrMountActive) {
		t.Errorf("DeleteVolume() with active mounts error = %v, want ErrMountActive", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "main", string(c0.ID), ResetBranchOptions{}); !errors.Is(err, ErrMountActive) {
		t.Errorf("ResetBranch(main) with active mounts error = %v, want ErrMountActive", err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat) error = %v", err)
	}
	mustAcquire(opts("feat", MountModeRW, "sb-feat", 20*time.Second))
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); !errors.Is(err, ErrMountActive) {
		t.Errorf("DeleteBranch(feat) with active mount error = %v, want ErrMountActive", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), ResetBranchOptions{}); !errors.Is(err, ErrMountActive) {
		t.Errorf("ResetBranch(feat) with active mount error = %v, want ErrMountActive", err)
	}

	for _, id := range []MountID{mRO1.ID, mRO1.ID, mRO2.ID} {
		if err := env.store.releaseMount(ctx, id); err != nil {
			t.Errorf("releaseMount(%s) error = %v", id, err)
		}
	}

	advance(60 * time.Second)
	if _, err := env.store.heartbeatMount(ctx, mRW.ID, 30*time.Second); !errors.Is(err, ErrNotFound) {
		t.Errorf("heartbeatMount(expired) error = %v, want ErrNotFound", err)
	}
	if active, err := env.store.ListMounts(ctx, vol.ID); err != nil || len(active) != 0 {
		t.Errorf("ListMounts() after expiry = (%d mounts, %v), want (0, nil)", len(active), err)
	}

	mRWNew := mustAcquire(opts("main", MountModeRW, "sb-3", 30*time.Second))
	if err := env.store.releaseMount(ctx, mRWNew.ID); err != nil {
		t.Errorf("releaseMount(%s) error = %v", mRWNew.ID, err)
	}

	if _, err := env.store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), ResetBranchOptions{}); err != nil {
		t.Errorf("ResetBranch(feat) after mount expired error = %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); err != nil {
		t.Errorf("DeleteBranch(feat) after mount expired error = %v", err)
	}
	if err := env.store.DeleteVolume(ctx, vol.ID); err != nil {
		t.Errorf("DeleteVolume() after mounts released/expired error = %v", err)
	}
}
