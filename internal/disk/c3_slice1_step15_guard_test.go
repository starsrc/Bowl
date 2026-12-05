package disk

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestC3Step15_CommitMetaV2Codec_AndV1BackwardCompatibility(t *testing.T) {
	t.Parallel()

	id := uuid.MustParse("01960000-0000-7000-8000-000000000001")
	parentID := uuid.MustParse("01960000-0000-7000-8000-000000000002")
	mergeParentID := uuid.MustParse("01960000-0000-7000-8000-000000000003")
	storageLayerID := uuid.MustParse("01960000-0000-7000-8000-000000000004")

	v2WithStorage := CommitMeta{
		ID:             id,
		ParentID:       parentID,
		MergeParentID:  mergeParentID,
		Kind:           CommitKindManual,
		OwnedBytes:     4096,
		Message:        "online-checkpoint",
		CreatedAt:      1700000000123456789,
		StorageLayerID: storageLayerID,
	}
	require.Equal(t, storageLayerID, v2WithStorage.EffectiveLayerID())

	encV2 := EncodeCommitMeta(v2WithStorage)
	decV2, err := DecodeCommitMeta(encV2)
	require.NoError(t, err)
	require.Equal(t, v2WithStorage, decV2)
	require.Equal(t, storageLayerID, decV2.EffectiveLayerID())

	v2NilStorage := CommitMeta{
		ID:         id,
		ParentID:   parentID,
		Kind:       CommitKindInit,
		OwnedBytes: 256,
		Message:    "init",
		CreatedAt:  1700000000000000000,
	}
	require.Equal(t, id, v2NilStorage.EffectiveLayerID())

	decNilStorage, err := DecodeCommitMeta(EncodeCommitMeta(v2NilStorage))
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, decNilStorage.StorageLayerID)
	require.Equal(t, id, decNilStorage.EffectiveLayerID())

	msg := "legacy-v1"
	rawV1 := make([]byte, 70+len(msg))
	rawV1[0] = 1
	copy(rawV1[1:17], id[:])
	copy(rawV1[17:33], parentID[:])
	copy(rawV1[33:49], mergeParentID[:])
	rawV1[49] = byte(CommitKindManual)
	binary.BigEndian.PutUint64(rawV1[50:58], 8192)
	binary.BigEndian.PutUint64(rawV1[58:66], uint64(1700000000000000999))
	binary.BigEndian.PutUint32(rawV1[66:70], uint32(len(msg)))
	copy(rawV1[70:], msg)

	decV1, err := DecodeCommitMeta(rawV1)
	require.NoError(t, err)
	require.Equal(t, id, decV1.ID)
	require.Equal(t, parentID, decV1.ParentID)
	require.Equal(t, mergeParentID, decV1.MergeParentID)
	require.Equal(t, CommitKindManual, decV1.Kind)
	require.Equal(t, uint64(8192), decV1.OwnedBytes)
	require.Equal(t, int64(1700000000000000999), decV1.CreatedAt)
	require.Equal(t, msg, decV1.Message)
	require.Equal(t, uuid.Nil, decV1.StorageLayerID)
	require.Equal(t, id, decV1.EffectiveLayerID())

	truncatedV2 := append([]byte(nil), encV2[:len(encV2)-1]...)
	_, err = DecodeCommitMeta(truncatedV2)
	require.ErrorIs(t, err, ErrInvalidValue)

	badVer := append([]byte(nil), encV2...)
	badVer[0] = 99
	_, err = DecodeCommitMeta(badVer)
	require.ErrorIs(t, err, ErrInvalidValue)
}

func TestC3Step15_PackStore_WorkPackIsolationAndLegacyRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()

	store, err := newPackStore(dir, 4096, nil)
	require.NoError(t, err)

	deltaA, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	deltaB, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	payloadA := bytes.Repeat([]byte("A"), 2048)
	payloadB := bytes.Repeat([]byte("B"), 2048)
	valsA, err := store.AppendWork(ctx, deltaA, [][]byte{payloadA})
	require.NoError(t, err)
	valsB, err := store.AppendWork(ctx, deltaB, [][]byte{payloadB})
	require.NoError(t, err)
	require.NotEqual(t, valsA[0].PackID, valsB[0].PackID)

	expectedPathA := filepath.Join(dir, "work", deltaA.String()+"-"+valsA[0].PackID.String()+".pack")
	expectedPathB := filepath.Join(dir, "work", deltaB.String()+"-"+valsB[0].PackID.String()+".pack")
	_, err = os.Stat(expectedPathA)
	require.NoError(t, err)
	_, err = os.Stat(expectedPathB)
	require.NoError(t, err)

	require.NoError(t, store.Close())

	legacyPackID, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	legacyPayload := bytes.Repeat([]byte("L"), 1024)
	legacyPath := filepath.Join(dir, "work", legacyPackID.String()+".pack")
	require.NoError(t, os.WriteFile(legacyPath, legacyPayload, 0o644))

	reopened, err := newPackStore(dir, 4096, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close())
	})

	gotA, err := reopened.ReadSlice(valsA[0].PackID, valsA[0].PackOff, valsA[0].Length)
	require.NoError(t, err)
	require.Equal(t, payloadA, gotA)

	gotB, err := reopened.ReadSlice(valsB[0].PackID, valsB[0].PackOff, valsB[0].Length)
	require.NoError(t, err)
	require.Equal(t, payloadB, gotB)

	gotLegacy, err := reopened.ReadSlice(legacyPackID, 0, uint32(len(legacyPayload)))
	require.NoError(t, err)
	require.Equal(t, legacyPayload, gotLegacy)

	reclaimed, err := reopened.DeletePacks([]uuid.UUID{valsB[0].PackID, legacyPackID}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(len(payloadB)+len(legacyPayload)), reclaimed)

	_, err = os.Stat(expectedPathB)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(legacyPath)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(expectedPathA)
	require.NoError(t, err)
}

func TestC3Step15_PackStore_BatchPromoteWorkLayerPacks_DirFsyncBudgetAndRace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()

	store, err := newPackStore(dir, 4096, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	deltaA, err := nextMonotonicUUIDv7()
	require.NoError(t, err)
	deltaB, err := nextMonotonicUUIDv7()
	require.NoError(t, err)

	chunksA := [][]byte{
		bytes.Repeat([]byte("1"), 3000),
		bytes.Repeat([]byte("2"), 3000),
		bytes.Repeat([]byte("3"), 3000),
	}
	valsA, err := store.AppendWork(ctx, deltaA, chunksA)
	require.NoError(t, err)
	require.Len(t, valsA, 3)

	payloadB := bytes.Repeat([]byte("Z"), 2048)
	valsB, err := store.AppendWork(ctx, deltaB, [][]byte{payloadB})
	require.NoError(t, err)

	var (
		fileSyncs      atomic.Int32
		workDirSyncs   atomic.Int32
		commitDirSyncs atomic.Int32
	)
	store.syncFileHook = func(_ uuid.UUID) error {
		fileSyncs.Add(1)
		return nil
	}
	store.syncDirHook = func(syncTarget string) error {
		switch syncTarget {
		case store.workDir:
			workDirSyncs.Add(1)
		case store.commitDir:
			commitDirSyncs.Add(1)
		}
		return nil
	}

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	readerErrs := make(chan error, 4)
	for r := range 4 {
		idx := r % len(valsA)
		readerWG.Go(func() {
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				got, readErr := store.ReadSlice(valsA[idx].PackID, valsA[idx].PackOff, valsA[idx].Length)
				if readErr != nil {
					readerErrs <- readErr
					return
				}
				if !bytes.Equal(got, chunksA[idx]) {
					readerErrs <- errors.New("payload mismatch during batch promote")
					return
				}
			}
		})
	}

	promoted, err := store.PromoteWorkLayerPacks(ctx, deltaA, nil)
	close(stopReaders)
	readerWG.Wait()
	close(readerErrs)
	for rErr := range readerErrs {
		require.NoError(t, rErr)
	}
	require.NoError(t, err)
	require.Len(t, promoted, 3)
	require.Equal(t, int32(3), fileSyncs.Load())
	require.LessOrEqual(t, commitDirSyncs.Load(), int32(1))
	require.LessOrEqual(t, workDirSyncs.Load(), int32(1))
	require.Equal(t, int32(1), commitDirSyncs.Load())
	require.Equal(t, int32(1), workDirSyncs.Load())

	for i, v := range valsA {
		_, isWork := store.WorkPackSize(v.PackID)
		require.False(t, isWork)
		sz, isCommit := store.CommitPackSize(v.PackID)
		require.True(t, isCommit)
		require.Equal(t, uint64(len(chunksA[i])), sz)
		_, statErr := os.Stat(filepath.Join(dir, "commit", v.PackID.String()+".pack"))
		require.NoError(t, statErr)
		_, oldStatErr := os.Stat(filepath.Join(dir, "work", deltaA.String()+"-"+v.PackID.String()+".pack"))
		require.ErrorIs(t, oldStatErr, os.ErrNotExist)
	}

	_, bStillWork := store.WorkPackSize(valsB[0].PackID)
	require.True(t, bStillWork)
	gotB, err := store.ReadSlice(valsB[0].PackID, valsB[0].PackOff, valsB[0].Length)
	require.NoError(t, err)
	require.Equal(t, payloadB, gotB)
}

func TestC3Step15_SealOnlineCommit_ActiveRWMountEpochPreservedAndPinnedOrphans(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   4096,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)

	info, err := node.CreateDisk(ctx, "c3-step15-online", 16<<20)
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	var baseFile Inode
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		var cErr error
		baseFile, cErr = ds.Create(ctx, DefaultBranchName, RootIno, "base.txt", 0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		_, wErr := ds.Write(ctx, DefaultBranchName, baseFile.Ino, 0, []byte("base-v1"))
		return wErr
	}))
	cBase, err := node.Commit(ctx, diskID, DefaultBranchName, "offline-base")
	require.NoError(t, err)
	require.Equal(t, uuid.Nil, cBase.StorageLayerID)
	require.Equal(t, cBase.ID, cBase.EffectiveLayerID())

	mntRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	var (
		oldWorkDeltaID uuid.UUID
		multiFile      Inode
		pinnedOrphan   Inode
		unpinnedOrphan Inode
		pinnedTmp      Inode
		symIno         Inode
		pack1Payload   = bytes.Repeat([]byte("P"), 3000)
		pack2Payload   = bytes.Repeat([]byte("Q"), 3000)
		pinnedPayload  = []byte("still-open-fd-data")
		tmpPayload     = []byte("open-tmpfile-data")
	)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		bm, gErr := ds.GetBranch(DefaultBranchName)
		if gErr != nil {
			return gErr
		}
		oldWorkDeltaID = bm.WorkDeltaID

		var opErr error
		multiFile, opErr = ds.Create(epochCtx, DefaultBranchName, RootIno, "multi.bin", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(epochCtx, DefaultBranchName, multiFile.Ino, 0, pack1Payload); opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(epochCtx, DefaultBranchName, multiFile.Ino, int64(len(pack1Payload)), pack2Payload); opErr != nil {
			return opErr
		}
		if xErr := ds.SetXattr(epochCtx, DefaultBranchName, multiFile.Ino, "user.tag", []byte("online-v2"), 0); xErr != nil {
			return xErr
		}
		symIno, opErr = ds.Symlink(epochCtx, DefaultBranchName, RootIno, "link.txt", "multi.bin", 0, 0)
		if opErr != nil {
			return opErr
		}

		pinnedOrphan, opErr = ds.Create(epochCtx, DefaultBranchName, RootIno, "pinned-unlinked.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(epochCtx, DefaultBranchName, pinnedOrphan.Ino, 0, pinnedPayload); opErr != nil {
			return opErr
		}
		if uErr := ds.Unlink(epochCtx, DefaultBranchName, RootIno, "pinned-unlinked.txt", true); uErr != nil {
			return uErr
		}

		unpinnedOrphan, opErr = ds.Create(epochCtx, DefaultBranchName, RootIno, "unpinned-unlinked.txt", 0o644, 0, 0)
		if opErr != nil {
			return opErr
		}
		if _, opErr = ds.Write(epochCtx, DefaultBranchName, unpinnedOrphan.Ino, 0, []byte("drop-me")); opErr != nil {
			return opErr
		}
		if uErr := ds.Unlink(epochCtx, DefaultBranchName, RootIno, "unpinned-unlinked.txt", true); uErr != nil {
			return uErr
		}

		pinnedTmp, opErr = ds.CreateTmpfile(epochCtx, DefaultBranchName, RootIno, 0o600, 0, 0, false)
		if opErr != nil {
			return opErr
		}
		_, opErr = ds.Write(epochCtx, DefaultBranchName, pinnedTmp.Ino, 0, tmpPayload)
		return opErr
	}))

	_, err = node.Commit(epochCtx, diskID, DefaultBranchName, "must-reject-mounted")
	require.ErrorIs(t, err, ErrDiskMounted)

	var (
		workDirSyncs   atomic.Int32
		commitDirSyncs atomic.Int32
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		ds.packs.syncDirHook = func(dir string) error {
			switch dir {
			case ds.packs.workDir:
				workDirSyncs.Add(1)
			case ds.packs.commitDir:
				commitDirSyncs.Add(1)
			}
			return nil
		}
		return nil
	}))

	cOnline, err := node.SealOnlineCommit(epochCtx, diskID, DefaultBranchName, SealOnlineCommitOptions{
		Message:        "online-checkpoint-1",
		PinnedOpenInos: []uint64{pinnedOrphan.Ino, pinnedTmp.Ino},
	})
	require.NoError(t, err)
	require.Equal(t, cBase.ID, cOnline.ParentID)
	require.Equal(t, oldWorkDeltaID, cOnline.StorageLayerID)
	require.Equal(t, oldWorkDeltaID, cOnline.EffectiveLayerID())
	require.NotEqual(t, cOnline.ID, cOnline.StorageLayerID)
	require.LessOrEqual(t, commitDirSyncs.Load(), int32(1))
	require.LessOrEqual(t, workDirSyncs.Load(), int32(1))

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		ds.packs.syncDirHook = nil

		bm, gErr := ds.GetBranch(DefaultBranchName)
		require.NoError(t, gErr)
		require.Equal(t, cOnline.ID, bm.HeadCommitID)
		require.Equal(t, epoch, bm.WriterEpoch)
		require.NotEqual(t, oldWorkDeltaID, bm.WorkDeltaID)
		require.Equal(t, uint64(0), bm.WorkOwnedBytes)

		cIDStart, cIDEnd := ds.keys.LayerRangeBounds(cOnline.ID)
		require.Zero(t, countRangeKeys(t, ds.db, cIDStart, cIDEnd))
		sStart, sEnd := ds.keys.LayerRangeBounds(cOnline.StorageLayerID)
		require.Positive(t, countRangeKeys(t, ds.db, sStart, sEnd))

		gotMulti, rErr := ds.Read(ctx, DefaultBranchName, multiFile.Ino, 0, len(pack1Payload)+len(pack2Payload))
		require.NoError(t, rErr)
		require.Equal(t, append(append([]byte(nil), pack1Payload...), pack2Payload...), gotMulti)

		gotAtCmt, rErr := ds.ReadAtCommit(ctx, cOnline.ID, multiFile.Ino, 0, len(pack1Payload)+len(pack2Payload))
		require.NoError(t, rErr)
		require.Equal(t, gotMulti, gotAtCmt)

		gotXattr, xErr := ds.GetXattr(ctx, DefaultBranchName, multiFile.Ino, "user.tag")
		require.NoError(t, xErr)
		require.Equal(t, []byte("online-v2"), gotXattr)

		gotSym, lErr := ds.Readlink(ctx, DefaultBranchName, symIno.Ino)
		require.NoError(t, lErr)
		require.Equal(t, []byte("multi.bin"), gotSym)

		gotPinned, rErr := ds.Read(ctx, DefaultBranchName, pinnedOrphan.Ino, 0, len(pinnedPayload))
		require.NoError(t, rErr)
		require.Equal(t, pinnedPayload, gotPinned)

		_, rErr = ds.GetAttr(ctx, DefaultBranchName, unpinnedOrphan.Ino)
		require.ErrorIs(t, rErr, ErrNotFound)

		gotTmp, rErr := ds.Read(ctx, DefaultBranchName, pinnedTmp.Ino, 0, len(tmpPayload))
		require.NoError(t, rErr)
		require.Equal(t, tmpPayload, gotTmp)

		_, linkErr := ds.Link(epochCtx, DefaultBranchName, pinnedTmp.Ino, RootIno, "promoted-tmp.txt")
		require.NoError(t, linkErr)

		_, wErr := ds.Write(epochCtx, DefaultBranchName, pinnedOrphan.Ino, int64(len(pinnedPayload)), []byte("-tail"))
		require.NoError(t, wErr)

		diffRes, dErr := ds.DiffCommits(ctx, DiffCommitsOptions{
			BaseCommitID:   cBase.ID,
			SourceCommitID: cOnline.ID,
		})
		require.NoError(t, dErr)
		require.Equal(t, uint64(2), diffRes.Summary.Added)
		return nil
	}))

	cOnline2, err := node.SealOnlineCommit(epochCtx, diskID, DefaultBranchName, SealOnlineCommitOptions{
		Message: "online-checkpoint-2-unpinned",
	})
	require.NoError(t, err)
	require.Equal(t, cOnline.ID, cOnline2.ParentID)

	_, err = node.ForkBranch(ctx, diskID, "", "feat-from-online", cOnline.ID)
	require.NoError(t, err)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, gErr := ds.GetAttr(ctx, DefaultBranchName, pinnedOrphan.Ino)
		require.ErrorIs(t, gErr, ErrNotFound)

		fFeat, cErr := ds.Create(ctx, "feat-from-online", RootIno, "feat.txt", 0o644, 0, 0)
		require.NoError(t, cErr)
		_, wErr := ds.Write(ctx, "feat-from-online", fFeat.Ino, 0, []byte("from-feat"))
		require.NoError(t, wErr)
		return nil
	}))
	_, err = node.Commit(ctx, diskID, "feat-from-online", "feat-c1")
	require.NoError(t, err)

	require.NoError(t, node.UnmountBranch(ctx, diskID, uuid.MustParse(mntRes.Mount.ID)))
	mergeRes, err := node.MergeBranch(ctx, diskID, MergeOptions{
		SourceBranch: "feat-from-online",
		TargetBranch: DefaultBranchName,
		Strategy:     MergeStrategyFail,
		Message:      "merge-feat",
	})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, mergeRes.CommitID)

	var (
		usedBytesBeforeClose  uint64
		usedInodesBeforeClose uint64
	)
	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, gcErr := ds.runExclusiveGC(ctx, DefaultGCSparsePackLiveRatio, gcModeFull)
		require.NoError(t, gcErr)
		usedBytesBeforeClose = ds.UsedBytes()
		usedInodesBeforeClose = ds.UsedInodes()
		return nil
	}))
	require.NoError(t, node.Close(ctx))

	reopened, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   4096,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, reopened.Close(context.Background()))
	})

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		require.Equal(t, usedBytesBeforeClose, ds.UsedBytes())
		require.Equal(t, usedInodesBeforeClose, ds.UsedInodes())

		gotBase, rErr := ds.Read(ctx, DefaultBranchName, baseFile.Ino, 0, 16)
		require.NoError(t, rErr)
		require.Equal(t, []byte("base-v1"), gotBase)

		gotMulti, rErr := ds.Read(ctx, DefaultBranchName, multiFile.Ino, 0, len(pack1Payload)+len(pack2Payload))
		require.NoError(t, rErr)
		require.Equal(t, append(append([]byte(nil), pack1Payload...), pack2Payload...), gotMulti)

		ent, _, lErr := ds.Lookup(ctx, DefaultBranchName, RootIno, "feat.txt")
		require.NoError(t, lErr)
		gotFeat, rErr := ds.Read(ctx, DefaultBranchName, ent.Ino, 0, 16)
		require.NoError(t, rErr)
		require.Equal(t, []byte("from-feat"), gotFeat)

		return nil
	}))

	require.NoError(t, reopened.DeleteBranch(ctx, diskID, "feat-from-online"))
	_, err = reopened.ResetBranch(ctx, diskID, DefaultBranchName, cBase.ID)
	require.NoError(t, err)

	require.NoError(t, reopened.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, _, err = ds.resolveCommitLayersWithGen(ds.db, cOnline.ID, ds.commitCacheGen.Load())
		require.NoError(t, err)

		stats, gcErr := ds.runExclusiveGC(ctx, DefaultGCSparsePackLiveRatio, gcModeFull)
		require.NoError(t, gcErr)
		require.GreaterOrEqual(t, stats.CommitsPruned, 3)
		require.GreaterOrEqual(t, stats.PacksDeleted, 1)

		sStart, sEnd := ds.keys.LayerRangeBounds(cOnline.StorageLayerID)
		require.Zero(t, countRangeKeys(t, ds.db, sStart, sEnd))

		ds.commitCacheMu.RLock()
		_, cached := ds.commitCache[cOnline.ID]
		ds.commitCacheMu.RUnlock()
		require.False(t, cached)
		return nil
	}))
}

func TestC3Step15_SealOnlineCommit_RootFS_AndAfterWorkGC(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dataDir := t.TempDir()

	node, err := OpenNode(NodeOptions{
		DataDir:       dataDir,
		BlockSize:     4096,
		MaxPackSize:   8192,
		MountLeaseTTL: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, node.Close(context.Background()))
	})

	info, err := node.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:             "c3-step15-rootfs",
		MaxBytes:         16 << 20,
		Kind:             KindRootFS,
		VirtualSizeBytes: 8 << 20,
	})
	require.NoError(t, err)
	diskID := uuid.MustParse(info.DiskID)

	mntRes, err := node.MountBranch(ctx, diskID, DefaultBranchName, false, false)
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	blockA := bytes.Repeat([]byte{0xAA}, 4096)
	blockB := bytes.Repeat([]byte{0xBB}, 4096)
	_, err = node.WriteBlock(epochCtx, diskID, DefaultBranchName, 0, blockA)
	require.NoError(t, err)
	_, err = node.WriteBlock(epochCtx, diskID, DefaultBranchName, 0, blockB)
	require.NoError(t, err)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		_, gcErr := ds.runExclusiveGC(ctx, 0.9, gcModeWorkOnly)
		require.NoError(t, gcErr)
		return nil
	}))

	cmt, err := node.SealOnlineCommit(epochCtx, diskID, DefaultBranchName, SealOnlineCommitOptions{
		Message: "rootfs-online-1",
	})
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, cmt.StorageLayerID)

	require.NoError(t, node.WithDisk(ctx, diskID, func(ds *DiskStore) error {
		bm, gErr := ds.GetBranch(DefaultBranchName)
		require.NoError(t, gErr)
		require.Equal(t, epoch, bm.WriterEpoch)
		require.Equal(t, cmt.ID, bm.HeadCommitID)

		packIDs, pErr := ds.CommitPackIDs(cmt.ID)
		require.NoError(t, pErr)
		require.NotEmpty(t, packIDs)
		for _, pid := range packIDs {
			_, isCommit := ds.packs.CommitPackSize(pid)
			require.True(t, isCommit, "promoted pack %s must live in commit tier", pid)
		}
		return nil
	}))

	got := make([]byte, 4096)
	n, err := node.ReadBlock(ctx, diskID, DefaultBranchName, 0, got)
	require.NoError(t, err)
	require.Equal(t, 4096, n)
	require.Equal(t, blockB, got)

	blockC := bytes.Repeat([]byte{0xCC}, 4096)
	_, err = node.WriteBlock(epochCtx, diskID, DefaultBranchName, 4096, blockC)
	require.NoError(t, err)
}

func TestC3Step15_SealOnlineCommit_SyncErrorRollbackAndStaleEpoch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	d, err := openTestDisk(testDiskOptions{
		Dir:         t.TempDir(),
		DiskID:      "c3-step15-sync-err",
		BlockSize:   4096,
		MaxPackSize: 4096,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, d.Close())
	})

	mntRes, err := d.MountBranch(ctx, DefaultBranchName, false, false, 30*time.Second)
	require.NoError(t, err)
	epoch := mntRes.Mount.WriterEpoch
	epochCtx := WithWriterEpoch(ctx, epoch)

	f, err := d.Create(epochCtx, DefaultBranchName, RootIno, "data.bin", 0o644, 0, 0)
	require.NoError(t, err)
	payload := bytes.Repeat([]byte("D"), 3000)
	_, err = d.Write(epochCtx, DefaultBranchName, f.Ino, 0, payload)
	require.NoError(t, err)

	bmBefore, err := d.GetBranch(DefaultBranchName)
	require.NoError(t, err)

	staleCtx := WithWriterEpoch(ctx, epoch+1)
	_, err = d.SealOnlineCommit(staleCtx, DefaultBranchName, SealOnlineCommitOptions{Message: "stale"})
	require.ErrorIs(t, err, ErrStaleEpoch)

	injectedErr := errors.New("injected fdatasync failure")
	d.packs.syncFileHook = func(_ uuid.UUID) error {
		return injectedErr
	}
	_, err = d.SealOnlineCommit(epochCtx, DefaultBranchName, SealOnlineCommitOptions{Message: "must-fail-before-wal"})
	require.ErrorIs(t, err, injectedErr)

	bmAfterFail, err := d.GetBranch(DefaultBranchName)
	require.NoError(t, err)
	require.Equal(t, bmBefore.HeadCommitID, bmAfterFail.HeadCommitID)
	require.Equal(t, bmBefore.WorkDeltaID, bmAfterFail.WorkDeltaID)
	require.Equal(t, bmBefore.WriterEpoch, bmAfterFail.WriterEpoch)
	require.Equal(t, bmBefore.WorkOwnedBytes, bmAfterFail.WorkOwnedBytes)

	d.packs.syncFileHook = nil
	d.syncErr.Store(nil)

	cmt, err := d.SealOnlineCommit(epochCtx, DefaultBranchName, SealOnlineCommitOptions{Message: "retry-succeeds"})
	require.NoError(t, err)
	require.Equal(t, bmBefore.WorkDeltaID, cmt.StorageLayerID)

	got, err := d.Read(ctx, DefaultBranchName, f.Ino, 0, len(payload))
	require.NoError(t, err)
	require.Equal(t, payload, got)
}
