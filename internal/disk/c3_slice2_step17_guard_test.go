package disk

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestC3Step17_Catalog_SharedPackRefsAndMeta_IdempotentAtomicPersistence(t *testing.T) {
	t.Parallel()

	cat, err := openPebbleCatalog(t.TempDir(), nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, cat.Close())
	})

	packA := uuid.MustParse("01960000-0000-7000-8000-000000000101")
	packB := uuid.MustParse("01960000-0000-7000-8000-000000000102")
	disk1 := uuid.MustParse("01960000-0000-7000-8000-000000000201")
	disk2 := uuid.MustParse("01960000-0000-7000-8000-000000000202")

	rawKey := sharedPackRefKey(packA, disk1)
	require.Equal(t, "ref/"+packA.String()+"/"+disk1.String(), string(rawKey))
	decPack, decDisk, err := decodeSharedPackRefKey(rawKey)
	require.NoError(t, err)
	require.Equal(t, packA, decPack)
	require.Equal(t, disk1, decDisk)

	require.NoError(t, cat.Put(disk1, catalogRecord{Meta: DiskMeta{DiskID: disk1.String(), Name: "d1"}}, true))
	require.NoError(t, cat.Put(disk2, catalogRecord{Meta: DiskMeta{DiskID: disk2.String(), Name: "d2"}}, true))

	require.NoError(t, cat.AddSharedPackRefs(disk1, []uuid.UUID{packA, packB}, true))
	require.NoError(t, cat.AddSharedPackRefs(disk1, []uuid.UUID{packA, packB}, true))
	require.NoError(t, cat.AddSharedPackRefs(disk2, []uuid.UUID{packA}, true))

	hasA, err := cat.HasSharedPackRefs(packA)
	require.NoError(t, err)
	require.True(t, hasA)

	disk1Refs, err := cat.ListDiskSharedPackRefs(disk1)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{packA, packB}, disk1Refs)

	allRefs, err := cat.ListSharedPackRefs()
	require.NoError(t, err)
	require.Len(t, allRefs[packA], 2)
	require.Len(t, allRefs[packB], 1)

	metaA := sharedPackMeta{Size: 4096, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	require.NoError(t, cat.PutSharedPackMeta(packA, metaA, true))
	gotMeta, err := cat.GetSharedPackMeta(packA)
	require.NoError(t, err)
	require.Equal(t, metaA, gotMeta)

	require.NoError(t, cat.DeleteDiskAndSharedRefs(disk1, true))

	recs, err := cat.LoadAll()
	require.NoError(t, err)
	_, hasDisk1 := recs[disk1]
	require.False(t, hasDisk1)
	_, hasDisk2 := recs[disk2]
	require.True(t, hasDisk2)

	hasA, err = cat.HasSharedPackRefs(packA)
	require.NoError(t, err)
	require.True(t, hasA)
	hasB, err := cat.HasSharedPackRefs(packB)
	require.NoError(t, err)
	require.False(t, hasB)

	require.NoError(t, cat.RemoveSharedPackRefs(disk2, []uuid.UUID{packA}, true))
	hasA, err = cat.HasSharedPackRefs(packA)
	require.NoError(t, err)
	require.False(t, hasA)

	require.NoError(t, cat.DeleteSharedPackMeta(packA, true))
	_, err = cat.GetSharedPackMeta(packA)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestC3Step17_SharedPackPool_WriteOnceAdopt_DigestVerification_TamperFailClosed_AndBoundedReadFDs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	root := t.TempDir()
	cat, err := openPebbleCatalog(filepath.Join(root, "catalog"), nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, cat.Close())
	})

	poolDir := filepath.Join(root, "shared-packs")
	pool, err := openSharedPackPool(poolDir, cat, 2)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})

	var fileSyncs, dirSyncs atomic.Int32
	pool.syncFileHook = func(_ uuid.UUID) error {
		fileSyncs.Add(1)
		return nil
	}
	pool.syncDirHook = func(_ string) error {
		dirSyncs.Add(1)
		return nil
	}

	packA := uuid.MustParse("01960000-0000-7000-8000-000000001001")
	payloadA := bytes.Repeat([]byte("SHARED-BASE-A-"), 512)
	szA, err := pool.Adopt(ctx, packA, bytes.NewReader(payloadA))
	require.NoError(t, err)
	require.Equal(t, uint64(len(payloadA)), szA)
	require.Equal(t, int32(1), fileSyncs.Load())
	require.Equal(t, int32(1), dirSyncs.Load())

	packAPath := filepath.Join(poolDir, packA.String()+".pack")
	infoA, err := os.Stat(packAPath)
	require.NoError(t, err)
	require.Zero(t, infoA.Mode().Perm()&0o222)

	szDup, err := pool.Adopt(ctx, packA, bytes.NewReader(payloadA))
	require.NoError(t, err)
	require.Equal(t, szA, szDup)

	badPayload := bytes.Repeat([]byte("TAMPERED-DATA!"), 512)
	_, err = pool.Adopt(ctx, packA, bytes.NewReader(badPayload))
	require.ErrorIs(t, err, ErrPackIntegrity)

	gotA, err := pool.ReadSlice(packA, 0, uint32(len(payloadA)))
	require.NoError(t, err)
	require.Equal(t, payloadA, gotA)

	extraPacks := []uuid.UUID{
		uuid.MustParse("01960000-0000-7000-8000-000000001002"),
		uuid.MustParse("01960000-0000-7000-8000-000000001003"),
		uuid.MustParse("01960000-0000-7000-8000-000000001004"),
	}
	for i, pid := range extraPacks {
		data := bytes.Repeat([]byte{byte('B' + i)}, 4096)
		_, adoptErr := pool.Adopt(ctx, pid, bytes.NewReader(data))
		require.NoError(t, adoptErr)
		got, readErr := pool.ReadSlice(pid, 0, 4096)
		require.NoError(t, readErr)
		require.Equal(t, data, got)
	}
	stats := pool.Stats()
	require.Equal(t, 4, stats.PackCount)
	require.Equal(t, uint64(len(payloadA)+3*4096), stats.PhysicalBytes)
	require.LessOrEqual(t, stats.OpenReadFDs, 2)

	require.NoError(t, os.Chmod(packAPath, 0o644))
	tampered := append([]byte(nil), payloadA...)
	tampered[0] ^= 0xff
	require.NoError(t, os.WriteFile(packAPath, tampered, 0o444))

	require.ErrorIs(t, pool.VerifyPack(packA), ErrPackIntegrity)
	_, err = pool.ReadPackBytes(packA)
	require.ErrorIs(t, err, ErrPackIntegrity)

	require.NoError(t, pool.Close())

	reopened, err := openSharedPackPool(poolDir, cat, 2)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})
	_, err = reopened.ReadSlice(packA, 0, 64)
	require.ErrorIs(t, err, ErrPackIntegrity)
}

func TestC3Step17_PackStore_FallbackToSharedPackPool_NoDoubleCountingAndReadOnly(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	root := t.TempDir()
	cat, err := openPebbleCatalog(filepath.Join(root, "catalog"), nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, cat.Close())
	})

	pool, err := openSharedPackPool(filepath.Join(root, "shared-packs"), cat, 16)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})

	sharedPackID := uuid.MustParse("01960000-0000-7000-8000-000000002001")
	sharedPayload := bytes.Repeat([]byte("BASE-PACK-"), 400)
	sz, err := pool.Adopt(ctx, sharedPackID, bytes.NewReader(sharedPayload))
	require.NoError(t, err)
	require.Equal(t, uint64(len(sharedPayload)), sz)

	ps, err := newPackStoreWithSharedPool(filepath.Join(root, "disk-packs"), 64<<10, pool, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, ps.Close())
	})

	require.Zero(t, ps.PhysicalBytes())
	workPacks, commitPacks := ps.ListPacksByTier()
	require.Empty(t, workPacks)
	require.Empty(t, commitPacks)

	gotSz, exists := ps.CommitPackSize(sharedPackID)
	require.True(t, exists)
	require.Equal(t, uint64(len(sharedPayload)), gotSz)

	gotSlice, err := ps.ReadSlice(sharedPackID, 100, 256)
	require.NoError(t, err)
	require.Equal(t, sharedPayload[100:356], gotSlice)

	gotBytes, err := ps.ReadCommitPackBytes(sharedPackID)
	require.NoError(t, err)
	require.Equal(t, sharedPayload, gotBytes)

	require.Zero(t, ps.PhysicalBytes())

	clonedID, clonedSz, err := ps.CloneCommitPack(ctx, sharedPackID)
	require.NoError(t, err)
	require.NotEqual(t, sharedPackID, clonedID)
	require.Equal(t, uint64(len(sharedPayload)), clonedSz)
	require.Equal(t, uint64(len(sharedPayload)), ps.PhysicalBytes())

	clonedBytes, err := ps.ReadCommitPackBytes(clonedID)
	require.NoError(t, err)
	require.Equal(t, sharedPayload, clonedBytes)
}

type recordingSharedCatalog struct {
	inner     *pebbleCatalog
	mu        sync.Mutex
	events    []string
	failPutID uuid.UUID
	putErr    error
}

func (r *recordingSharedCatalog) LoadAll() (map[uuid.UUID]catalogRecord, error) {
	return r.inner.LoadAll()
}

func (r *recordingSharedCatalog) Put(diskID uuid.UUID, rec catalogRecord, syncFlag bool) error {
	r.mu.Lock()
	r.events = append(r.events, "put:"+diskID.String())
	fail := r.failPutID != uuid.Nil && r.failPutID == diskID
	err := r.putErr
	r.mu.Unlock()
	if fail {
		return err
	}
	return r.inner.Put(diskID, rec, syncFlag)
}

func (r *recordingSharedCatalog) Delete(diskID uuid.UUID, syncFlag bool) error {
	return r.inner.Delete(diskID, syncFlag)
}

func (r *recordingSharedCatalog) Metrics() *pebble.Metrics {
	return r.inner.Metrics()
}

func (r *recordingSharedCatalog) Close() error {
	return r.inner.Close()
}

func (r *recordingSharedCatalog) AddSharedPackRefs(diskID uuid.UUID, packIDs []uuid.UUID, syncFlag bool) error {
	r.mu.Lock()
	r.events = append(r.events, "add_refs:"+diskID.String())
	r.mu.Unlock()
	return r.inner.AddSharedPackRefs(diskID, packIDs, syncFlag)
}

func (r *recordingSharedCatalog) RemoveSharedPackRefs(diskID uuid.UUID, packIDs []uuid.UUID, syncFlag bool) error {
	return r.inner.RemoveSharedPackRefs(diskID, packIDs, syncFlag)
}

func (r *recordingSharedCatalog) RemoveSharedPackRefPairs(pairs []sharedPackRefPair, syncFlag bool) error {
	return r.inner.RemoveSharedPackRefPairs(pairs, syncFlag)
}

func (r *recordingSharedCatalog) DeleteDiskAndSharedRefs(diskID uuid.UUID, syncFlag bool) error {
	return r.inner.DeleteDiskAndSharedRefs(diskID, syncFlag)
}

func (r *recordingSharedCatalog) ListSharedPackRefs() (map[uuid.UUID]map[uuid.UUID]struct{}, error) {
	return r.inner.ListSharedPackRefs()
}

func (r *recordingSharedCatalog) ListDiskSharedPackRefs(diskID uuid.UUID) ([]uuid.UUID, error) {
	return r.inner.ListDiskSharedPackRefs(diskID)
}

func (r *recordingSharedCatalog) HasSharedPackRefs(packID uuid.UUID) (bool, error) {
	return r.inner.HasSharedPackRefs(packID)
}

func (r *recordingSharedCatalog) PutSharedPackMeta(packID uuid.UUID, meta sharedPackMeta, syncFlag bool) error {
	return r.inner.PutSharedPackMeta(packID, meta, syncFlag)
}

func (r *recordingSharedCatalog) GetSharedPackMeta(packID uuid.UUID) (sharedPackMeta, error) {
	return r.inner.GetSharedPackMeta(packID)
}

func (r *recordingSharedCatalog) DeleteSharedPackMeta(packID uuid.UUID, syncFlag bool) error {
	return r.inner.DeleteSharedPackMeta(packID, syncFlag)
}

func (r *recordingSharedCatalog) LoadAllSharedPackMeta() (map[uuid.UUID]sharedPackMeta, error) {
	return r.inner.LoadAllSharedPackMeta()
}

func TestC3Step17_NodeStore_DeriveDisk_SharesReadOnlyBasePacks_NoHardlinks_NoDoubleCount_AndCOWIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)

	baseInfo, err := node.CreateDisk(ctx, "base-image", 16<<20)
	require.NoError(t, err)
	baseID := uuid.MustParse(baseInfo.DiskID)

	basePayload := bytes.Repeat([]byte("IMMUTABLE-BASE-"), 512)
	var baseFileIno uint64
	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "base.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		baseFileIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, basePayload)
		return wErr
	}))

	baseCommit, err := node.Commit(ctx, baseID, DefaultBranchName, "base-v1")
	require.NoError(t, err)

	derived1, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: baseCommit.ID,
		Name:         "sandbox-1",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	d1ID := uuid.MustParse(derived1.DiskID)

	derived2, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: baseCommit.ID,
		Name:         "sandbox-2",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	d2ID := uuid.MustParse(derived2.DiskID)

	d1CommitEntries, err := os.ReadDir(filepath.Join(dataDir, "disks", d1ID.String(), "packs", "commit"))
	require.NoError(t, err)
	require.Empty(t, d1CommitEntries)
	d2CommitEntries, err := os.ReadDir(filepath.Join(dataDir, "disks", d2ID.String(), "packs", "commit"))
	require.NoError(t, err)
	require.Empty(t, d2CommitEntries)

	poolStats := node.SharedPackPool().Stats()
	require.Equal(t, 1, poolStats.PackCount)
	require.Equal(t, uint64(len(basePayload)), poolStats.PhysicalBytes)
	require.Equal(t, uint64(len(basePayload)), node.MetricsSnapshot().SharedPackPhysicalBytes)

	cowPayload := bytes.Repeat([]byte("SANDBOX1-LOCAL!"), 512)
	require.NoError(t, node.WithDisk(ctx, d1ID, func(ds *DiskStore) error {
		require.Zero(t, ds.PackPhysicalBytes())
		got, rErr := ds.Read(ctx, DefaultBranchName, baseFileIno, 0, len(basePayload))
		require.NoError(t, rErr)
		require.Equal(t, basePayload, got)

		_, wErr := ds.Write(ctx, DefaultBranchName, baseFileIno, 0, cowPayload)
		require.NoError(t, wErr)
		require.Positive(t, ds.PackPhysicalBytes())
		return nil
	}))
	_, err = node.Commit(ctx, d1ID, DefaultBranchName, "sandbox1-cow")
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, d2ID, func(ds *DiskStore) error {
		require.Zero(t, ds.PackPhysicalBytes())
		got, rErr := ds.Read(ctx, DefaultBranchName, baseFileIno, 0, len(basePayload))
		require.NoError(t, rErr)
		require.Equal(t, basePayload, got)
		return nil
	}))

	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(ctx))
	})

	require.Equal(t, 1, reopened.SharedPackPool().Stats().PackCount)
	require.NoError(t, reopened.WithDisk(ctx, d1ID, func(ds *DiskStore) error {
		got, rErr := ds.Read(ctx, DefaultBranchName, baseFileIno, 0, len(cowPayload))
		require.NoError(t, rErr)
		require.Equal(t, cowPayload, got)
		return nil
	}))
	require.NoError(t, reopened.WithDisk(ctx, d2ID, func(ds *DiskStore) error {
		require.Zero(t, ds.PackPhysicalBytes())
		got, rErr := ds.Read(ctx, DefaultBranchName, baseFileIno, 0, len(basePayload))
		require.NoError(t, rErr)
		require.Equal(t, basePayload, got)
		return nil
	}))
}

func TestC3Step17_NodeStore_DeriveDisk_RegistersCatalogRefsBeforeDiskRecord_AndGCReconcilesStaleRefs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	baseInfo, err := node.CreateDisk(ctx, "order-base", 16<<20)
	require.NoError(t, err)
	baseID := uuid.MustParse(baseInfo.DiskID)

	payload := bytes.Repeat([]byte("ORDER-CHECK-"), 256)
	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "a.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, payload)
		return wErr
	}))
	c1, err := node.Commit(ctx, baseID, DefaultBranchName, "c1")
	require.NoError(t, err)

	pc, ok := node.catalog.(*pebbleCatalog)
	require.True(t, ok)
	recCat := &recordingSharedCatalog{inner: pc}
	node.catalog = recCat
	node.sharedCat = recCat

	derived, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: c1.ID,
		Name:         "order-child",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	childID := uuid.MustParse(derived.DiskID)

	recCat.mu.Lock()
	addIdx := slices.Index(recCat.events, "add_refs:"+childID.String())
	putIdx := slices.Index(recCat.events, "put:"+childID.String())
	recCat.mu.Unlock()
	require.GreaterOrEqual(t, addIdx, 0)
	require.GreaterOrEqual(t, putIdx, 0)
	require.Less(t, addIdx, putIdx)

	orphanPackID := uuid.MustParse("01960000-0000-7000-8000-000000009991")
	orphanPayload := bytes.Repeat([]byte("ORPHAN-"), 256)
	_, err = node.SharedPackPool().Adopt(ctx, orphanPackID, bytes.NewReader(orphanPayload))
	require.NoError(t, err)

	ghostDiskID := uuid.MustParse("01960000-0000-7000-8000-000000009992")
	require.NoError(t, recCat.AddSharedPackRefs(ghostDiskID, []uuid.UUID{orphanPackID}, true))

	gcStats, err := node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, gcStats.StaleRefsRemoved)
	require.Equal(t, 1, gcStats.PacksDeleted)
	require.Equal(t, uint64(len(orphanPayload)), gcStats.BytesReclaimed)

	_, exists := node.SharedPackPool().PackSize(orphanPackID)
	require.False(t, exists)
	require.Equal(t, 1, node.SharedPackPool().Stats().PackCount)
}

func TestC3Step17_NodeStore_DiskGCReleasesSharedRefs_NeverUnlinksSharedPool_AndGCSharedPacksReclaimsZeroRef(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	baseInfo, err := node.CreateDisk(ctx, "gc-base", 16<<20)
	require.NoError(t, err)
	baseID := uuid.MustParse(baseInfo.DiskID)

	payload1 := bytes.Repeat([]byte("LAYER1-"), 512)
	payload2 := bytes.Repeat([]byte("LAYER2-"), 512)
	var ino1, ino2 uint64
	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		f1, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "f1.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		ino1 = f1.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f1.Ino, 0, payload1)
		return wErr
	}))
	c1, err := node.Commit(ctx, baseID, DefaultBranchName, "c1")
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		f2, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "f2.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		ino2 = f2.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f2.Ino, 0, payload2)
		return wErr
	}))
	c2, err := node.Commit(ctx, baseID, DefaultBranchName, "c2")
	require.NoError(t, err)

	var p1, p2 uuid.UUID
	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		packs1, pErr := ds.CommitPackIDs(c1.ID)
		require.NoError(t, pErr)
		require.Len(t, packs1, 1)
		p1 = packs1[0]

		packs2, pErr := ds.CommitPackIDs(c2.ID)
		require.NoError(t, pErr)
		require.Len(t, packs2, 1)
		p2 = packs2[0]
		return nil
	}))
	require.NotEqual(t, p1, p2)

	child1Info, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: c2.ID,
		Name:         "child-1",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	child1ID := uuid.MustParse(child1Info.DiskID)

	child2Info, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: c1.ID,
		Name:         "child-2",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	child2ID := uuid.MustParse(child2Info.DiskID)

	require.NoError(t, node.DeleteDisk(ctx, baseID))

	gc0, err := node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Zero(t, gc0.PacksDeleted)
	require.Equal(t, 2, node.SharedPackPool().Stats().PackCount)

	_, err = node.ResetBranch(ctx, child1ID, DefaultBranchName, c1.ID)
	require.NoError(t, err)

	diskGCStats, err := node.RunDiskGC(ctx, child1ID, true)
	require.NoError(t, err)
	require.Equal(t, 1, diskGCStats.CommitsPruned)
	require.Equal(t, 1, diskGCStats.SharedRefsReleased)

	_, err = os.Stat(filepath.Join(dataDir, "shared-packs", p2.String()+".pack"))
	require.NoError(t, err)

	c1Refs, err := node.sharedCat.ListDiskSharedPackRefs(child1ID)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{p1}, c1Refs)

	gc1, err := node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, gc1.PacksDeleted)
	require.Equal(t, uint64(len(payload2)), gc1.BytesReclaimed)
	_, err = os.Stat(filepath.Join(dataDir, "shared-packs", p2.String()+".pack"))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(filepath.Join(dataDir, "shared-packs", p1.String()+".pack"))
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, child2ID, func(ds *DiskStore) error {
		got1, rErr := ds.Read(ctx, DefaultBranchName, ino1, 0, len(payload1))
		require.NoError(t, rErr)
		require.Equal(t, payload1, got1)
		_, rErr = ds.Read(ctx, DefaultBranchName, ino2, 0, len(payload2))
		require.ErrorIs(t, rErr, ErrNotFound)
		return nil
	}))

	require.NoError(t, node.DeleteDisk(ctx, child1ID))
	gc2, err := node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Zero(t, gc2.PacksDeleted)

	require.NoError(t, node.DeleteDisk(ctx, child2ID))
	gc3, err := node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, gc3.PacksDeleted)
	require.Equal(t, uint64(len(payload1)), gc3.BytesReclaimed)
	require.Zero(t, node.SharedPackPool().Stats().PackCount)
	require.Zero(t, node.SharedPackPool().Stats().PhysicalBytes)
}

func TestC3Step17_NodeStore_DeriveDisk_RootFSAndConcurrentDeriveDeleteGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	baseInfo, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "rootfs-base",
		MaxBytes:         16 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 1 << 20,
	})
	require.NoError(t, err)
	baseID := uuid.MustParse(baseInfo.DiskID)

	sectorData := bytes.Repeat([]byte("ROOTFS-IMG-"), 372)
	sectorData = append(sectorData, make([]byte, 4096-len(sectorData))...)
	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		_, wErr := ds.WriteBlock(ctx, DefaultBranchName, 0, sectorData)
		return wErr
	}))
	baseCommit, err := node.Commit(ctx, baseID, DefaultBranchName, "rootfs-v1")
	require.NoError(t, err)

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := range 6 {
		idx := i
		wg.Go(func() {
			info, dErr := node.DeriveDisk(ctx, DeriveDiskOptions{
				BaseDiskID:   baseID,
				BaseCommitID: baseCommit.ID,
				Name:         "rootfs-child",
				MaxBytes:     16 << 20,
			})
			if dErr != nil {
				errCh <- dErr
				return
			}
			cid := uuid.MustParse(info.DiskID)
			if info.Kind != KindRootFS || info.VirtualSizeBytes != 1<<20 {
				errCh <- errors.New("unexpected rootfs metadata")
				return
			}
			rErr := node.WithDisk(ctx, cid, func(ds *DiskStore) error {
				buf := make([]byte, 4096)
				if _, readErr := ds.ReadBlock(ctx, DefaultBranchName, 0, buf); readErr != nil {
					return readErr
				}
				if !bytes.Equal(buf, sectorData) {
					return errors.New("rootfs sector mismatch")
				}
				return nil
			})
			if rErr != nil {
				errCh <- rErr
				return
			}
			if idx%2 == 0 {
				if delErr := node.DeleteDisk(ctx, cid); delErr != nil {
					errCh <- delErr
					return
				}
			}
		})
	}
	wg.Go(func() {
		for range 5 {
			if _, gcErr := node.GCSharedPacks(ctx); gcErr != nil {
				errCh <- gcErr
				return
			}
		}
	})
	wg.Wait()
	close(errCh)
	for e := range errCh {
		require.NoError(t, e)
	}
	require.Equal(t, 1, node.SharedPackPool().Stats().PackCount)
}

func TestC3Step17_NodeStore_DeriveDisk_FromOnlineCommit_NestedDerivation_AndCatalogPutRollback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:     dataDir,
		BlockSize:   4096,
		MaxPackSize: 64 << 10,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(ctx))
	})

	baseInfo, err := node.CreateDisk(ctx, "online-base", 16<<20)
	require.NoError(t, err)
	baseID := uuid.MustParse(baseInfo.DiskID)

	mnt, err := node.MountBranch(ctx, baseID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epochCtx := WithWriterEpoch(ctx, mnt.Mount.WriterEpoch)

	baseData := bytes.Repeat([]byte("ONLINE-BASE-"), 300)
	var baseIno uint64
	require.NoError(t, node.WithDisk(ctx, baseID, func(ds *DiskStore) error {
		f, cErr := ds.Create(epochCtx, DefaultBranchName, RootIno, "online.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		baseIno = f.Ino
		_, wErr := ds.Write(epochCtx, DefaultBranchName, f.Ino, 0, baseData)
		return wErr
	}))
	onlineCommit, err := node.SealOnlineCommit(epochCtx, baseID, DefaultBranchName, SealOnlineCommitOptions{
		Message: "online-v1",
	})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, onlineCommit.StorageLayerID)
	require.NoError(t, node.UnmountBranch(ctx, baseID, uuid.MustParse(mnt.Mount.ID)))

	childInfo, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   baseID,
		BaseCommitID: onlineCommit.ID,
		Name:         "child-from-online",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	childID := uuid.MustParse(childInfo.DiskID)

	require.NoError(t, node.DeleteDisk(ctx, baseID))

	childExtra := bytes.Repeat([]byte("CHILD-DELTA-"), 200)
	var childIno uint64
	require.NoError(t, node.WithDisk(ctx, childID, func(ds *DiskStore) error {
		f, cErr := ds.Create(ctx, DefaultBranchName, RootIno, "child.bin", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		childIno = f.Ino
		_, wErr := ds.Write(ctx, DefaultBranchName, f.Ino, 0, childExtra)
		return wErr
	}))
	childCommit, err := node.Commit(ctx, childID, DefaultBranchName, "child-v2")
	require.NoError(t, err)

	grandInfo, err := node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID:   childID,
		BaseCommitID: childCommit.ID,
		Name:         "grandchild",
		MaxBytes:     16 << 20,
	})
	require.NoError(t, err)
	grandID := uuid.MustParse(grandInfo.DiskID)

	require.NoError(t, node.DeleteDisk(ctx, childID))
	gcStats, err := node.GCSharedPacks(ctx)
	require.NoError(t, err)
	require.Zero(t, gcStats.PacksDeleted)

	require.NoError(t, node.WithDisk(ctx, grandID, func(ds *DiskStore) error {
		require.Zero(t, ds.PackPhysicalBytes())
		gotBase, rErr := ds.Read(ctx, DefaultBranchName, baseIno, 0, len(baseData))
		require.NoError(t, rErr)
		require.Equal(t, baseData, gotBase)
		gotChild, rErr := ds.Read(ctx, DefaultBranchName, childIno, 0, len(childExtra))
		require.NoError(t, rErr)
		require.Equal(t, childExtra, gotChild)
		return nil
	}))

	pc, ok := node.catalog.(*pebbleCatalog)
	require.True(t, ok)
	recCat := &recordingSharedCatalog{
		inner:  pc,
		putErr: errors.New("injected catalog put failure"),
	}
	node.catalog = recCat
	node.sharedCat = recCat
	recCat.failPutID = uuid.Max

	_, err = node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID: grandID,
		Name:       "rollback-child",
		MaxBytes:   16 << 20,
	})
	require.NoError(t, err)

	recCat.failPutID = uuid.Nil
	node.catalog = &failingCatalog{
		inner:    recCat,
		failPuts: true,
		putErr:   errors.New("injected catalog put failure"),
	}
	_, err = node.DeriveDisk(ctx, DeriveDiskOptions{
		BaseDiskID: grandID,
		Name:       "failed-child",
		MaxBytes:   16 << 20,
	})
	require.Error(t, err)

	node.catalog = recCat.inner
	node.sharedCat = recCat.inner
	allRefs, err := recCat.inner.ListSharedPackRefs()
	require.NoError(t, err)
	for _, diskSet := range allRefs {
		require.Len(t, diskSet, 2)
	}
}
