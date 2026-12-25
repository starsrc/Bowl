package volume

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func TestCreateVolumeRootfsAndSyncLayerCache(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind: VolumeKind("invalid"),
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(invalid kind) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind: VolumeKindData,
		Rootfs: &RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: "base-layer",
		},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(data with rootfs) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind: VolumeKindRootfs,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs nil source) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:   VolumeKindRootfs,
		Rootfs: &RootfsSource{ImageRef: "", BaseLayerID: "base-layer"},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs empty image_ref) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:   VolumeKindRootfs,
		Rootfs: &RootfsSource{ImageRef: "alpine:3.20", BaseLayerID: ""},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs empty base layer) = %v, want ErrInvalidInput", err)
	}
	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:   VolumeKindRootfs,
		Rootfs: &RootfsSource{ImageRef: "alpine:3.20", BaseLayerID: "base-layer", BaseUsage: Usage{Bytes: -1}},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CreateVolume(rootfs negative base usage) = %v, want ErrInvalidInput", err)
	}

	baseLayer, err := env.layers.Create(ctx)
	if err != nil {
		t.Fatalf("layers.Create(): %v", err)
	}
	fAttr, err := env.layers.CreateFile(ctx, baseLayer.ID, layer.RootIno, "os-release", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("layers.CreateFile(): %v", err)
	}
	if _, err := env.layers.WriteAt(ctx, baseLayer.ID, fAttr.Ino, []byte("ID=alpine\n"), 0); err != nil {
		t.Fatalf("layers.WriteAt(): %v", err)
	}
	if _, err := env.layers.Seal(ctx, baseLayer.ID); err != nil {
		t.Fatalf("layers.Seal(): %v", err)
	}

	if _, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Kind:  VolumeKindRootfs,
		Quota: Quota{MaxBytes: 5},
		Rootfs: &RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: baseLayer.ID,
			BaseUsage:   Usage{Bytes: 10, Files: 1},
		},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("CreateVolume(rootfs base usage > quota) = %v, want ErrQuotaExceeded", err)
	}

	dataVol, dataCommit, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name: "data-default",
	})
	if err != nil {
		t.Fatalf("CreateVolume(data): %v", err)
	}
	if dataVol.Kind != VolumeKindData || dataVol.ImageRef != "" || dataVol.Quota.MaxBytes != DefaultVolumeMaxBytes {
		t.Fatalf("unexpected dataVol: %+v (want MaxBytes=%d)", dataVol, DefaultVolumeMaxBytes)
	}
	dataCache, err := env.store.getLayerCache(ctx, dataCommit.LayerID)
	if err != nil {
		t.Fatalf("getLayerCache(dataCommit): %v", err)
	}
	if dataCache.ParentLayerID != "" || dataCache.Ext4DiskSizeBytes != ext4meta.AlignDiskSize(DefaultVolumeMaxBytes) {
		t.Fatalf("unexpected dataCache: %+v", dataCache)
	}

	rootfsVol, rootfsCommit, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "rootfs-sb",
		Kind:  VolumeKindRootfs,
		Quota: Quota{MaxBytes: (200 << 20), MaxFiles: 100},
		Rootfs: &RootfsSource{
			ImageRef:    "alpine:3.20",
			BaseLayerID: baseLayer.ID,
			BaseUsage:   Usage{Bytes: 10, Files: 1},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume(rootfs): %v", err)
	}
	if rootfsVol.Kind != VolumeKindRootfs || rootfsVol.ImageRef != "alpine:3.20" {
		t.Fatalf("unexpected rootfsVol: %+v", rootfsVol)
	}
	if rootfsCommit.Usage != (Usage{Bytes: 10, Files: 1}) {
		t.Fatalf("unexpected rootfsCommit: %+v", rootfsCommit)
	}
	if got := env.mustReadFile(t, rootfsVol.ID, "main", "/os-release"); got != "ID=alpine\n" {
		t.Fatalf("rootfs /os-release = %q, want ID=alpine\\n", got)
	}

	rootfsCache, err := env.store.getLayerCache(ctx, rootfsCommit.LayerID)
	if err != nil {
		t.Fatalf("getLayerCache(rootfsCommit): %v", err)
	}
	wantDiskSize := ext4meta.AlignDiskSize(200 << 20)
	if rootfsCache.ParentLayerID != baseLayer.ID || rootfsCache.Ext4DiskSizeBytes != wantDiskSize {
		t.Fatalf("unexpected rootfsCache: %+v (want parent=%s disk=%d)", rootfsCache, baseLayer.ID, wantDiskSize)
	}
	if _, err := env.store.loadExt4Meta(ctx, rootfsCommit.LayerID); err != nil {
		t.Fatalf("loadExt4Meta(rootfsCommit): %v", err)
	}
}

func TestReadExtentPassthrough(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, _, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "extent-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}
	c1 := env.mustWriteAndCommit(t, vol.ID, "main", "/data.bin", []byte("0123456789abcdef"), WritePathOptions{}, CommitOptions{})

	exported, err := env.layers.ExportTree(ctx, c1.LayerID)
	if err != nil {
		t.Fatalf("ExportTree(): %v", err)
	}
	var ext layer.FileExtent
	found := false
	for _, in := range exported {
		if in.Attr.Kind == layer.KindRegular && len(in.Extents) > 0 {
			ext = in.Extents[0]
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected regular file extent in exported tree")
	}

	if _, err := env.store.ReadExtent(nil, ext, make([]byte, 4), 0); !errors.Is(err, ErrNilContext) {
		t.Fatalf("ReadExtent(nil ctx) = %v, want ErrNilContext", err)
	}

	buf := make([]byte, 6)
	n, err := env.store.ReadExtent(ctx, ext, buf, 4)
	if err != nil || n != 6 || string(buf) != "456789" {
		t.Fatalf("ReadExtent() = (%d, %q, %v), want (6, 456789, nil)", n, string(buf), err)
	}

	if _, err := env.store.ReadExtentBatch(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Fatalf("ReadExtentBatch(nil ctx) = %v, want ErrNilContext", err)
	}
	b1 := make([]byte, 4)
	b2 := make([]byte, 6)
	batchRes, err := env.store.ReadExtentBatch(ctx, []layer.ExtentReadRequest{
		{Extent: ext, RelOff: 0, Dst: b1},
		{Extent: ext, RelOff: 10, Dst: b2},
		{Extent: ext, RelOff: -1, Dst: make([]byte, 2)},
	})
	if err != nil || len(batchRes) != 3 {
		t.Fatalf("ReadExtentBatch() = (%+v, %v)", batchRes, err)
	}
	if batchRes[0].Err != nil || batchRes[0].N != 4 || string(b1) != "0123" {
		t.Fatalf("batchRes[0] = %+v data=%q", batchRes[0], string(b1))
	}
	if batchRes[1].Err != nil || batchRes[1].N != 6 || string(b2) != "abcdef" {
		t.Fatalf("batchRes[1] = %+v data=%q", batchRes[1], string(b2))
	}
	if !errors.Is(batchRes[2].Err, layer.ErrOutOfRange) {
		t.Fatalf("batchRes[2].Err = %v, want layer.ErrOutOfRange", batchRes[2].Err)
	}
}

func TestSyncLayerCacheChainAndIncrementalBuild(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "sync-cache-chain"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	c1 := env.mustWriteAndCommit(t, vol.ID, "main", "/f1.txt", []byte("one"), WritePathOptions{}, CommitOptions{})
	c2 := env.mustWriteAndCommit(t, vol.ID, "main", "/f2.txt", []byte("two"), WritePathOptions{}, CommitOptions{})

	lc0, err := env.store.getLayerCache(ctx, c0.LayerID)
	if err != nil {
		t.Fatalf("getLayerCache(c0): %v", err)
	}
	lc1, err := env.store.getLayerCache(ctx, c1.LayerID)
	if err != nil {
		t.Fatalf("getLayerCache(c1): %v", err)
	}
	lc2, err := env.store.getLayerCache(ctx, c2.LayerID)
	if err != nil {
		t.Fatalf("getLayerCache(c2): %v", err)
	}

	if lc0.ParentLayerID != "" {
		t.Fatalf("lc0.ParentLayerID = %q, want empty", lc0.ParentLayerID)
	}
	if lc1.ParentLayerID != c0.LayerID {
		t.Fatalf("lc1.ParentLayerID = %q, want %q", lc1.ParentLayerID, c0.LayerID)
	}
	if lc2.ParentLayerID != c1.LayerID {
		t.Fatalf("lc2.ParentLayerID = %q, want %q", lc2.ParentLayerID, c1.LayerID)
	}

	bundle, err := env.store.loadExt4Meta(ctx, c2.LayerID)
	if err != nil {
		t.Fatalf("loadExt4Meta(c2): %v", err)
	}
	if bundle.BaseManifest.ByPath()["/f1.txt"] == nil || bundle.BaseManifest.ByPath()["/f2.txt"] == nil {
		t.Fatalf("c2 BaseManifest missing expected files: %v", bundle.BaseManifest.ByPath())
	}
}

func TestCommitExpectedParentAndMergeCAS(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "cas-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	u1, err := env.store.openTempUpperFromCommit(ctx, vol, c0)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(u1): %v", err)
	}
	f1, err := u1.CreateFile(ctx, layer.RootIno, "a.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		_ = u1.Close(ctx)
		t.Fatalf("u1.CreateFile: %v", err)
	}
	if _, err := u1.WriteAt(ctx, f1.Ino, []byte("a"), 0); err != nil {
		_ = u1.Close(ctx)
		t.Fatalf("u1.WriteAt: %v", err)
	}

	c1, err := env.store.commitTempLayer(ctx, vol.ID, "main", u1, c0.ID, "", "", "c1", "")
	if err != nil {
		_ = u1.Close(ctx)
		t.Fatalf("commitTempLayer(ExpectedParent=c0): %v", err)
	}

	bAfterC1, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || bAfterC1.CommitID != c1.ID {
		t.Fatalf("branch main head = (%+v, %v), want %s", bAfterC1, err, c1.ID)
	}

	layersBeforeStale := env.countLayers(t)
	uStale, err := env.store.openTempUpperFromCommit(ctx, vol, c1)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(uStale): %v", err)
	}
	if _, err := env.store.commitTempLayer(ctx, vol.ID, "main", uStale, c0.ID, "", "", "stale", ""); !errors.Is(err, ErrConflict) {
		_ = uStale.Close(ctx)
		t.Fatalf("commitTempLayer(stale ExpectedParent) = %v, want ErrConflict", err)
	}
	if err := uStale.Close(ctx); err != nil {
		t.Fatalf("uStale.Close: %v", err)
	}
	if got := env.countLayers(t); got != layersBeforeStale {
		t.Fatalf("layer count after stale pre-check conflict = %d, want %d", got, layersBeforeStale)
	}

	layersBeforeRace := env.countLayers(t)
	uRace, err := env.store.openTempUpperFromCommit(ctx, vol, c1)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(uRace): %v", err)
	}
	fRace, err := uRace.CreateFile(ctx, layer.RootIno, "pending.txt", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		_ = uRace.Close(ctx)
		t.Fatalf("uRace.CreateFile: %v", err)
	}
	if _, err := uRace.WriteAt(ctx, fRace.Ino, []byte("discard-me"), 0); err != nil {
		_ = uRace.Close(ctx)
		t.Fatalf("uRace.WriteAt: %v", err)
	}
	raceLayerID := uRace.LayerID()

	lockTx, err := env.pool.Begin(ctx)
	if err != nil {
		_ = uRace.Close(ctx)
		t.Fatalf("Begin lockTx: %v", err)
	}
	if _, err := lockTx.Exec(ctx, `SELECT id FROM volume.volumes WHERE id = $1 FOR UPDATE`, string(vol.ID)); err != nil {
		_ = lockTx.Rollback(ctx)
		_ = uRace.Close(ctx)
		t.Fatalf("lock volume: %v", err)
	}

	commitErrCh := make(chan error, 1)
	go func() {
		_, err := env.store.commitTempLayer(ctx, vol.ID, "main", uRace, c1.ID, "", "", "race", "")
		commitErrCh <- err
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta, statErr := env.layers.StatLayer(ctx, raceLayerID)
		if statErr == nil && meta.State == layer.StateSealed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := lockTx.Exec(ctx, `UPDATE volume.branches SET commit_id = $1 WHERE volume_id = $2 AND name = 'main'`, string(c0.ID), string(vol.ID)); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatalf("move main head under lock: %v", err)
	}
	if err := lockTx.Commit(ctx); err != nil {
		t.Fatalf("Commit lockTx: %v", err)
	}

	if err := <-commitErrCh; !errors.Is(err, ErrConflict) {
		t.Fatalf("post-seal CAS commitTempLayer = %v, want ErrConflict", err)
	}
	if err := uRace.Close(ctx); err != nil {
		t.Fatalf("uRace.Close after conflict: %v", err)
	}
	env.assertLayerMissing(t, raceLayerID)
	env.assertCacheMissing(t, raceLayerID)
	if got := env.countLayers(t); got != layersBeforeRace {
		t.Fatalf("layer count after post-seal CAS conflict = %d, want %d (leaked layer)", got, layersBeforeRace)
	}
	bAfterRace, err := env.store.GetBranch(ctx, vol.ID, "main")
	if err != nil || bAfterRace.CommitID != c0.ID {
		t.Fatalf("GetBranch(after race) = (%+v, %v), want CommitID=%s", bAfterRace, err, c0.ID)
	}
	env.mustNotExist(t, vol.ID, "main", "/pending.txt")

	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-target", string(c0.ID)); err != nil {
		t.Fatalf("CreateBranch(ff-target): %v", err)
	}
	if _, err := env.store.CreateBranch(ctx, vol.ID, "ff-src", string(c1.ID)); err != nil {
		t.Fatalf("CreateBranch(ff-src): %v", err)
	}
	ffOther := env.mustWriteAndCommit(t, vol.ID, "ff-src", "/other.txt", []byte("x"), WritePathOptions{}, CommitOptions{})

	lockTx2, err := env.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin lockTx2: %v", err)
	}
	if _, err := lockTx2.Exec(ctx, `SELECT id FROM volume.volumes WHERE id = $1 FOR UPDATE`, string(vol.ID)); err != nil {
		_ = lockTx2.Rollback(ctx)
		t.Fatalf("lock volume for ff: %v", err)
	}

	mergeErrCh := make(chan error, 1)
	go func() {
		_, err := env.store.Merge(ctx, vol.ID, "ff-target", "ff-src", MergeOptions{})
		mergeErrCh <- err
	}()

	time.Sleep(50 * time.Millisecond)
	if _, err := lockTx2.Exec(ctx, `UPDATE volume.branches SET commit_id = $1 WHERE volume_id = $2 AND name = 'ff-target'`, string(c1.ID), string(vol.ID)); err != nil {
		_ = lockTx2.Rollback(ctx)
		t.Fatalf("move ff-target under lock: %v", err)
	}
	if err := lockTx2.Commit(ctx); err != nil {
		t.Fatalf("Commit lockTx2: %v", err)
	}
	if err := <-mergeErrCh; !errors.Is(err, ErrConflict) {
		t.Fatalf("fast-forward Merge CAS conflict = %v, want ErrConflict", err)
	}
	_ = ffOther
}

func TestMountGatingLeasesAndActiveMountProtection(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	env.store.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{Name: "mount-vol"})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderKind("fuse"),
		HolderID:   "fuse-1",
		TTL:        30 * time.Second,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("AcquireMount(holder_kind=fuse) = %v, want ErrInvalidInput", err)
	}

	mRW, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-rw-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(rw): %v", err)
	}
	if mRW.CommitID != c0.ID || mRW.LayerID != c0.LayerID || mRW.Mode != MountModeRW || mRW.HolderKind != MountHolderSandbox || mRW.HolderID != "sb-rw-1" {
		t.Fatalf("unexpected mRW: %+v", mRW)
	}

	if _, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-rw-2",
		TTL:        30 * time.Second,
	}); !errors.Is(err, ErrMountActive) {
		t.Fatalf("second rw AcquireMount = %v, want ErrMountActive", err)
	}

	mRO1, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-ro-1",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(ro-1): %v", err)
	}
	mRO2, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRO,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-ro-2",
	})
	if err != nil {
		t.Fatalf("AcquireMount(ro-2 default TTL): %v", err)
	}
	if mRO2.ExpiresAt.Sub(mRO2.CreatedAt) != DefaultMountTTL {
		t.Fatalf("default TTL = %v, want %v", mRO2.ExpiresAt.Sub(mRO2.CreatedAt), DefaultMountTTL)
	}

	mounts, err := env.store.ListMounts(ctx, vol.ID)
	if err != nil || len(mounts) != 3 {
		t.Fatalf("ListMounts = (%d, %v), want 3", len(mounts), err)
	}

	if _, err := env.store.HeartbeatMount(ctx, mRW.ID, 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("HeartbeatMount(ttl=0) = %v, want ErrInvalidInput", err)
	}
	advance(10 * time.Second)
	hbRW, err := env.store.HeartbeatMount(ctx, mRW.ID, 40*time.Second)
	if err != nil {
		t.Fatalf("HeartbeatMount(): %v", err)
	}
	if !hbRW.ExpiresAt.After(mRW.ExpiresAt) || hbRW.CommitID != c0.ID || hbRW.LayerID != c0.LayerID {
		t.Fatalf("unexpected hbRW: %+v", hbRW)
	}

	if err := env.store.DeleteVolume(ctx, vol.ID); !errors.Is(err, ErrMountActive) {
		t.Fatalf("DeleteVolume with active mounts = %v, want ErrMountActive", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "main", string(c0.ID), ResetBranchOptions{}); !errors.Is(err, ErrMountActive) {
		t.Fatalf("ResetBranch with active mounts = %v, want ErrMountActive", err)
	}

	if _, err := env.store.CreateBranch(ctx, vol.ID, "feat", "main"); err != nil {
		t.Fatalf("CreateBranch(feat): %v", err)
	}
	mFeat, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "feat",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-feat",
		TTL:        20 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(feat): %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); !errors.Is(err, ErrMountActive) {
		t.Fatalf("DeleteBranch(feat) with active mount = %v, want ErrMountActive", err)
	}
	if _, err := env.store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), ResetBranchOptions{}); !errors.Is(err, ErrMountActive) {
		t.Fatalf("ResetBranch(feat) with active mount = %v, want ErrMountActive", err)
	}

	if err := env.store.ReleaseMount(ctx, mRO1.ID); err != nil {
		t.Fatalf("ReleaseMount(mRO1): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRO1.ID); err != nil {
		t.Fatalf("second ReleaseMount(mRO1): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRO2.ID); err != nil {
		t.Fatalf("ReleaseMount(mRO2): %v", err)
	}

	advance(60 * time.Second)
	if _, err := env.store.HeartbeatMount(ctx, mRW.ID, 30*time.Second); !errors.Is(err, ErrNotFound) {
		t.Fatalf("HeartbeatMount(expired) = %v, want ErrNotFound", err)
	}
	if active, err := env.store.ListMounts(ctx, vol.ID); err != nil || len(active) != 0 {
		t.Fatalf("ListMounts after expiry = (%d, %v), want 0", len(active), err)
	}

	mRWNew, err := env.store.AcquireMount(ctx, AcquireMountOptions{
		VolumeID:   vol.ID,
		Branch:     "main",
		Mode:       MountModeRW,
		HolderKind: MountHolderSandbox,
		HolderID:   "sb-3",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireMount(rw after previous expired): %v", err)
	}
	if err := env.store.ReleaseMount(ctx, mRWNew.ID); err != nil {
		t.Fatalf("ReleaseMount(mRWNew): %v", err)
	}

	if _, err := env.store.ResetBranch(ctx, vol.ID, "feat", string(c0.ID), ResetBranchOptions{}); err != nil {
		t.Fatalf("ResetBranch(feat) after mount expired = %v", err)
	}
	if err := env.store.DeleteBranch(ctx, vol.ID, "feat"); err != nil {
		t.Fatalf("DeleteBranch(feat) after mount expired = %v", err)
	}
	if err := env.store.DeleteVolume(ctx, vol.ID); err != nil {
		t.Fatalf("DeleteVolume after mounts released/expired = %v", err)
	}
	_ = mFeat
}

func TestUpperWriteFilesBatchNetQuota(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "batch-quota",
		Quota: Quota{MaxBytes: 10, MaxFiles: 10},
	})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	upper, err := env.store.openTempUpperFromCommit(ctx, vol, c0)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(): %v", err)
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	f1, err := upper.CreateFile(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1): %v", err)
	}
	f2, err := upper.CreateFile(ctx, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2): %v", err)
	}
	if _, err := upper.WriteAt(ctx, f1.Ino, []byte("12345678"), 0); err != nil {
		t.Fatalf("WriteAt(f1): %v", err)
	}
	if u := upper.Usage(); u.Bytes != 8 {
		t.Fatalf("initial usage bytes = %d, want 8", u.Bytes)
	}

	err = upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 2, Reader: bytes.NewReader([]byte("ab")), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: 8, Reader: bytes.NewReader([]byte("01234567")), Replace: true},
	})
	if err != nil {
		t.Fatalf("WriteFilesBatch(net delta +2 within quota 10) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after net-delta batch = %d, want 10", u.Bytes)
	}

	err = upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 3, Reader: bytes.NewReader([]byte("xyz")), Replace: true},
	})
	if !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFilesBatch(over quota) = %v, want ErrQuotaExceeded", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after rejected batch = %d, want 10", u.Bytes)
	}

	err = upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f2.Ino, Offset: 0, Size: 0, Replace: true},
		{Ino: f1.Ino, Offset: 2, Size: 3, Reader: bytes.NewReader([]byte("cde")), Replace: false},
	})
	if err != nil {
		t.Fatalf("WriteFilesBatch(truncate f2 + append f1) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 5 {
		t.Fatalf("usage after truncate+append batch = %d, want 5", u.Bytes)
	}

	c, err := env.store.commitTempLayer(ctx, vol.ID, "main", upper, c0.ID, "", "", "batch", "")
	if err != nil {
		t.Fatalf("commitTempLayer(): %v", err)
	}
	if c.Usage.Bytes != 5 {
		t.Fatalf("committed usage bytes = %d, want 5", c.Usage.Bytes)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/f1"); got != "abcde" {
		t.Fatalf("/f1 = %q, want abcde", got)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/f2"); got != "" {
		t.Fatalf("/f2 = %q, want empty", got)
	}
}

func TestUpperWriteFilesBatchPunchHoleAndTruncateQuota(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()

	vol, c0, err := env.store.CreateVolume(ctx, CreateVolumeOptions{
		Name:  "batch-punch-trunc-quota",
		Quota: Quota{MaxBytes: 10, MaxFiles: 10},
	})
	if err != nil {
		t.Fatalf("CreateVolume(): %v", err)
	}

	upper, err := env.store.openTempUpperFromCommit(ctx, vol, c0)
	if err != nil {
		t.Fatalf("openTempUpperFromCommit(): %v", err)
	}
	defer func() {
		_ = upper.Close(context.Background())
	}()

	f1, err := upper.CreateFile(ctx, layer.RootIno, "f1", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f1): %v", err)
	}
	f2, err := upper.CreateFile(ctx, layer.RootIno, "f2", layer.CreateMeta{Mode: 0o644})
	if err != nil {
		t.Fatalf("CreateFile(f2): %v", err)
	}
	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 0, Size: 8, Reader: bytes.NewReader([]byte("abcdefgh")), Replace: true},
		{Ino: f2.Ino, Offset: 0, Size: 2, Reader: bytes.NewReader([]byte("xy")), Replace: true},
	}); err != nil {
		t.Fatalf("initial WriteFilesBatch: %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("initial usage = %d, want 10", u.Bytes)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 2, Size: 4, PunchHole: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(PunchHole at quota) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after PunchHole = %d, want 10", u.Bytes)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 9, Truncate: true},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("WriteFilesBatch(Truncate sparse grow over quota) = %v, want ErrQuotaExceeded", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after rejected Truncate grow = %d, want 10", u.Bytes)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 4, Truncate: true},
		{Ino: f2.Ino, Offset: 6, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(shrink+grow net 0) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after shrink+grow net 0 = %d, want 10", u.Bytes)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f2.Ino, Offset: 1, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(Truncate shrink f2) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 5 {
		t.Fatalf("usage after shrink f2 = %d, want 5", u.Bytes)
	}

	if err := upper.WriteFilesBatch(ctx, []layer.FileDataWrite{
		{Ino: f1.Ino, Offset: 9, Truncate: true},
	}); err != nil {
		t.Fatalf("WriteFilesBatch(Truncate grow f1 within freed quota) error = %v", err)
	}
	if u := upper.Usage(); u.Bytes != 10 {
		t.Fatalf("usage after grow f1 = %d, want 10", u.Bytes)
	}

	c, err := env.store.commitTempLayer(ctx, vol.ID, "main", upper, c0.ID, "", "", "punch-trunc-quota", "")
	if err != nil {
		t.Fatalf("commitTempLayer(): %v", err)
	}
	if c.Usage.Bytes != 10 {
		t.Fatalf("committed usage bytes = %d, want 10", c.Usage.Bytes)
	}
	wantF1 := []byte{'a', 'b', 0, 0, 0, 0, 0, 0, 0}
	if got := []byte(env.mustReadFile(t, vol.ID, "main", "/f1")); !bytes.Equal(got, wantF1) {
		t.Fatalf("/f1 = %x, want %x", got, wantF1)
	}
	if got := env.mustReadFile(t, vol.ID, "main", "/f2"); got != "x" {
		t.Fatalf("/f2 = %q, want x", got)
	}
}
