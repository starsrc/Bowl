package disk

import (
	"context"
	"errors"
	"math"
	"os"
	"slices"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/google/uuid"
)

type DeriveDiskOptions struct {
	BaseDiskID   uuid.UUID
	BaseCommitID uuid.UUID
	Name         string
	MaxBytes     uint64
}

func (n *NodeStore) SharedPackPool() *SharedPackPool {
	return n.sharedPool
}

func (n *NodeStore) deleteCatalogDiskAndRefs(diskID uuid.UUID, syncFlag bool) error {
	if n.sharedCat != nil {
		return n.sharedCat.DeleteDiskAndSharedRefs(diskID, syncFlag)
	}
	if n.catalog != nil {
		return n.catalog.Delete(diskID, syncFlag)
	}
	return nil
}

func (n *NodeStore) registerDiskSharedRefs(diskID uuid.UUID, packIDs []uuid.UUID) error {
	if len(packIDs) == 0 {
		return nil
	}
	n.sharedPackMu.RLock()
	defer n.sharedPackMu.RUnlock()
	if n.closed.Load() {
		return ErrClosed
	}
	if n.sharedCat == nil {
		return nil
	}
	return n.sharedCat.AddSharedPackRefs(diskID, packIDs, true)
}

func (n *NodeStore) removeDiskSharedRefs(diskID uuid.UUID, packIDs []uuid.UUID) error {
	if len(packIDs) == 0 {
		return nil
	}
	n.sharedPackMu.RLock()
	defer n.sharedPackMu.RUnlock()
	if n.closed.Load() {
		return ErrClosed
	}
	if n.sharedCat == nil {
		return nil
	}
	return n.sharedCat.RemoveSharedPackRefs(diskID, packIDs, true)
}

func (n *NodeStore) reconcileDiskSharedRefs(diskID uuid.UUID, liveExternalPacks map[uuid.UUID]struct{}) (int, error) {
	n.sharedPackMu.RLock()
	defer n.sharedPackMu.RUnlock()
	if n.closed.Load() {
		return 0, ErrClosed
	}
	if n.sharedCat == nil {
		return 0, nil
	}
	existing, err := n.sharedCat.ListDiskSharedPackRefs(diskID)
	if err != nil {
		return 0, err
	}
	var toRemove []uuid.UUID
	for _, pid := range existing {
		if _, stillLive := liveExternalPacks[pid]; !stillLive {
			toRemove = append(toRemove, pid)
		}
	}
	if len(toRemove) == 0 {
		return 0, nil
	}
	if err := n.sharedCat.RemoveSharedPackRefs(diskID, toRemove, true); err != nil {
		return 0, err
	}
	return len(toRemove), nil
}

func collectCommitDAG(r pebbleReader, dk diskKeys, headCommitID uuid.UUID) ([]CommitMeta, error) {
	visited := make(map[uuid.UUID]CommitMeta)
	stack := []uuid.UUID{headCommitID}
	for len(stack) > 0 {
		cid := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cid == uuid.Nil {
			continue
		}
		if _, seen := visited[cid]; seen {
			continue
		}
		cmt, err := readCommitMeta(r, dk, cid)
		if err != nil {
			return nil, err
		}
		visited[cid] = cmt
		if cmt.ParentID != uuid.Nil {
			stack = append(stack, cmt.ParentID)
		}
		if cmt.MergeParentID != uuid.Nil {
			stack = append(stack, cmt.MergeParentID)
		}
	}
	out := make([]CommitMeta, 0, len(visited))
	for _, cmt := range visited {
		out = append(out, cmt)
	}
	slices.SortFunc(out, func(a, b CommitMeta) int {
		return compareUUID(a.ID, b.ID)
	})
	return out, nil
}

const deriveBatchFlushKeys = 4096

func copyCommitLayersToDerivedDB(
	ctx context.Context,
	baseSnap *pebble.Snapshot,
	dstDB *pebble.DB,
	dk diskKeys,
	commits []CommitMeta,
) ([]uuid.UUID, uint64, error) {
	batch := dstDB.NewBatch()
	defer func() { _ = batch.Close() }()

	batchKeys := 0
	flushBatch := func() error {
		if batchKeys == 0 {
			return nil
		}
		if err := batch.Commit(pebble.NoSync); err != nil {
			return err
		}
		batch.Reset()
		batchKeys = 0
		return nil
	}

	packSet := make(map[uuid.UUID]struct{})
	var usedBytes uint64

	for _, cmt := range commits {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, 0, err
			}
		}
		usedBytes += cmt.OwnedBytes
		srcLayerID := cmt.EffectiveLayerID()
		start, end := dk.LayerRangeBounds(srcLayerID)
		iter, err := baseSnap.NewIter(&pebble.IterOptions{
			LowerBound: start,
			UpperBound: end,
		})
		if err != nil {
			return nil, 0, err
		}
		for iter.First(); iter.Valid(); iter.Next() {
			if ctx != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					_ = iter.Close()
					return nil, 0, ctxErr
				}
			}
			k := iter.Key()
			if srcLayerID != cmt.ID {
				normKey := append([]byte(nil), k...)
				dk.setLayerID(normKey, cmt.ID)
				k = normKey
			}
			v, valErr := iter.ValueAndErr()
			if valErr != nil {
				_ = iter.Close()
				return nil, 0, valErr
			}
			if setErr := batch.Set(k, v, nil); setErr != nil {
				_ = iter.Close()
				return nil, 0, setErr
			}
			batchKeys++
			if _, _, _, extErr := dk.DecodeLayerExtentKey(k); extErr == nil {
				ev, decErr := DecodeExtentVal(v)
				if decErr != nil {
					_ = iter.Close()
					return nil, 0, decErr
				}
				if ev.Tag == TagData && ev.PackID != uuid.Nil {
					packSet[ev.PackID] = struct{}{}
				}
			}
			if batchKeys >= deriveBatchFlushKeys {
				if flErr := flushBatch(); flErr != nil {
					_ = iter.Close()
					return nil, 0, flErr
				}
			}
		}
		if closeErr := iter.Close(); closeErr != nil {
			return nil, 0, closeErr
		}

		normMeta := cmt
		normMeta.StorageLayerID = uuid.Nil
		if setErr := batch.Set(dk.MetaCommitKey(normMeta.ID), EncodeCommitMeta(normMeta), nil); setErr != nil {
			return nil, 0, setErr
		}
		batchKeys++
		if batchKeys >= deriveBatchFlushKeys {
			if flErr := flushBatch(); flErr != nil {
				return nil, 0, flErr
			}
		}
	}

	if err := flushBatch(); err != nil {
		return nil, 0, err
	}

	packIDs := make([]uuid.UUID, 0, len(packSet))
	for pid := range packSet {
		packIDs = append(packIDs, pid)
	}
	slices.SortFunc(packIDs, compareUUID)
	return packIDs, usedBytes, nil
}

func (n *NodeStore) DeriveDisk(ctx context.Context, opts DeriveDiskOptions) (DiskInfo, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}
	if opts.BaseDiskID == uuid.Nil {
		return DiskInfo{}, ErrInvalid
	}
	if err := validateDiskName(opts.Name); err != nil {
		return DiskInfo{}, err
	}
	if opts.MaxBytes > math.MaxInt64 {
		return DiskInfo{}, ErrInvalid
	}

	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return DiskInfo{}, ErrClosed
	}

	n.sharedPackMu.RLock()
	defer n.sharedPackMu.RUnlock()

	derivedDiskID, err := uuid.NewV7()
	if err != nil {
		return DiskInfo{}, err
	}

	n.disksMu.Lock()
	if _, exists := n.disks[derivedDiskID]; exists {
		n.disksMu.Unlock()
		return DiskInfo{}, ErrExist
	}
	if _, creating := n.creatingDisks[derivedDiskID]; creating {
		n.disksMu.Unlock()
		return DiskInfo{}, ErrExist
	}
	n.creatingDisks[derivedDiskID] = struct{}{}
	n.disksMu.Unlock()
	defer func() {
		n.disksMu.Lock()
		delete(n.creatingDisks, derivedDiskID)
		n.disksMu.Unlock()
	}()

	if slotErr := n.reserveOpenSlot(derivedDiskID); slotErr != nil {
		return DiskInfo{}, slotErr
	}
	slotCommitted := false
	defer func() {
		if !slotCommitted {
			n.releaseOpenSlot()
		}
	}()

	diskDir := n.diskDir(derivedDiskID)
	metaDir := n.diskMetaDir(derivedDiskID)
	packsDir := n.packsDir(derivedDiskID)
	if mkErr := os.MkdirAll(packsDir, 0o755); mkErr != nil {
		return DiskInfo{}, mkErr
	}
	if mkErr := os.MkdirAll(metaDir, 0o755); mkErr != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, mkErr
	}

	markerName, err := writeDiskMarker(diskDir, "", 1, false, nil)
	if err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	hooks := newDiskPebbleHooks(vfs.Default)
	dstDB, err := pebble.Open(metaDir, newDiskPebbleOptions(n.cache, n.fileCache, n.memTableSize, hooks, n.logger, derivedDiskID))
	if err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	var (
		sharedPackIDs  []uuid.UUID
		refsRegistered bool
		ds             *DiskStore
		entryInstalled bool
		committed      bool
	)
	defer func() {
		if committed {
			return
		}
		if entryInstalled {
			n.disksMu.Lock()
			delete(n.disks, derivedDiskID)
			n.disksMu.Unlock()
		}
		if ds != nil {
			_ = ds.closeResources(nil)
		}
		if dstDB != nil {
			n.detachAndFoldOpenDB(derivedDiskID, dstDB)
			_ = dstDB.Close()
		}
		if refsRegistered && n.sharedCat != nil {
			_ = n.sharedCat.RemoveSharedPackRefs(derivedDiskID, sharedPackIDs, true)
		}
		_ = os.RemoveAll(diskDir)
	}()

	dk := newDiskKeys()
	var (
		baseMeta       DiskMeta
		targetCommitID uuid.UUID
		baseUsedBytes  uint64
	)

	baseEntry, baseDS, acqErr := n.acquireDiskForOpUnderCloseRLock(opts.BaseDiskID)
	if acqErr != nil {
		return DiskInfo{}, acqErr
	}
	baseErr := func() error {
		defer n.releaseDiskAfterOpUnderCloseRLock(baseEntry, false)
		baseSnap := baseDS.db.NewSnapshot()
		defer func() { _ = baseSnap.Close() }()

		baseMeta = baseDS.DiskMeta()
		targetCommitID = opts.BaseCommitID
		if targetCommitID == uuid.Nil {
			br, brErr := readBranchMeta(baseSnap, dk, baseMeta.DefaultBranch)
			if brErr != nil {
				return brErr
			}
			targetCommitID = br.HeadCommitID
		}
		if targetCommitID == uuid.Nil {
			return ErrNotFound
		}

		commits, dagErr := collectCommitDAG(baseSnap, dk, targetCommitID)
		if dagErr != nil {
			return dagErr
		}

		var copyErr error
		sharedPackIDs, baseUsedBytes, copyErr = copyCommitLayersToDerivedDB(ctx, baseSnap, dstDB, dk, commits)
		if copyErr != nil {
			return copyErr
		}

		for _, pid := range sharedPackIDs {
			if _, inPool := n.sharedPool.PackSize(pid); inPool {
				continue
			}
			if _, isLocalCommit := baseDS.Packs().CommitPackSize(pid); !isLocalCommit {
				return ErrNotFound
			}
			if _, adoptErr := n.sharedPool.AdoptFile(ctx, pid, baseDS.Packs().commitPackPath(pid)); adoptErr != nil {
				return adoptErr
			}
		}
		return nil
	}()
	if baseErr != nil {
		return DiskInfo{}, baseErr
	}

	maxBytes := opts.MaxBytes
	if maxBytes == 0 {
		maxBytes = baseMeta.MaxBytes
	}
	if maxBytes == 0 || maxBytes > math.MaxInt64 {
		return DiskInfo{}, ErrInvalid
	}
	if maxBytes < baseUsedBytes {
		return DiskInfo{}, ErrNoSpace
	}

	if len(sharedPackIDs) > 0 && n.sharedCat != nil {
		if refErr := n.sharedCat.AddSharedPackRefs(derivedDiskID, sharedPackIDs, true); refErr != nil {
			return DiskInfo{}, refErr
		}
		refsRegistered = true
	}

	mainWorkDeltaID, err := nextMonotonicUUIDv7()
	if err != nil {
		return DiskInfo{}, err
	}

	nowNano := n.now().UnixNano()
	meta := DiskMeta{
		DiskID:           derivedDiskID.String(),
		Name:             opts.Name,
		DefaultBranch:    DefaultBranchName,
		MaxBytes:         maxBytes,
		BlockSize:        baseMeta.BlockSize,
		CreatedAt:        nowNano,
		UpdatedAt:        nowNano,
		Kind:             baseMeta.Kind,
		VirtualSizeBytes: baseMeta.VirtualSizeBytes,
	}
	mainBranch := BranchMeta{
		Name:         DefaultBranchName,
		HeadCommitID: targetCommitID,
		WorkDeltaID:  mainWorkDeltaID,
		WriterEpoch:  1,
		CreatedAt:    nowNano,
		UpdatedAt:    nowNano,
	}

	finalBatch := dstDB.NewBatch()
	if setErr := finalBatch.Set(dk.MetaDiskKey(), EncodeDiskMeta(meta), nil); setErr != nil {
		_ = finalBatch.Close()
		return DiskInfo{}, setErr
	}
	if setErr := finalBatch.Set(dk.MetaBranchKey(DefaultBranchName), EncodeBranchMeta(mainBranch), nil); setErr != nil {
		_ = finalBatch.Close()
		return DiskInfo{}, setErr
	}
	commitErr := finalBatch.Commit(pebble.Sync)
	_ = finalBatch.Close()
	if commitErr != nil {
		return DiskInfo{}, commitErr
	}

	ds, err = n.instantiateDiskStore(derivedDiskID, dstDB, hooks, meta, false, 0)
	if err != nil {
		return DiskInfo{}, err
	}
	if maxInodes := ds.MaxInodes(); maxInodes > 0 && ds.UsedInodes() > maxInodes {
		return DiskInfo{}, ErrNoSpace
	}

	n.registerOpenDB(derivedDiskID, dstDB)
	entry := &diskEntry{
		id:            derivedDiskID,
		state:         DiskIdle,
		store:         ds,
		idleSinceNano: nowNano,
		markerEpoch:   1,
		markerName:    markerName,
		markerClean:   false,
	}

	rec := catalogRecord{
		Meta:              meta,
		UsedBytes:         ds.UsedBytes(),
		UsedInodes:        ds.UsedInodes(),
		PackPhysicalBytes: ds.PackPhysicalBytes(),
		HasGarbage:        false,
		MutatedSinceGC:    false,
		MaxMountExpiresAt: 0,
		Epoch:             1,
	}
	if putErr := n.catalog.Put(derivedDiskID, rec, true); putErr != nil {
		return DiskInfo{}, putErr
	}

	n.disksMu.Lock()
	n.disks[derivedDiskID] = entry
	delete(n.creatingDisks, derivedDiskID)
	n.disksMu.Unlock()
	entryInstalled = true
	n.upsertCatalogProjection(derivedDiskID, rec)

	slotCommitted = true
	committed = true
	n.openDiskCount.Add(1)
	idleCount := n.openIdleCount.Add(1)
	if n.maxOpenIdleDisks > 0 && int(idleCount) > n.maxOpenIdleDisks {
		n.signalMaintWake()
	}

	return DiskInfo{
		DiskMeta:   meta,
		UsedBytes:  ds.UsedBytes(),
		UsedInodes: ds.UsedInodes(),
		MaxInodes:  ds.MaxInodes(),
	}, nil
}

func (n *NodeStore) GCSharedPacks(ctx context.Context) (SharedPackGCStats, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SharedPackGCStats{}, err
		}
	}

	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return SharedPackGCStats{}, ErrClosed
	}
	if n.sharedPool == nil || n.sharedCat == nil {
		return SharedPackGCStats{}, nil
	}

	n.sharedPackMu.Lock()
	defer n.sharedPackMu.Unlock()

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SharedPackGCStats{}, err
		}
	}

	n.disksMu.RLock()
	entries := make([]*diskEntry, 0, len(n.disks))
	for _, entry := range n.disks {
		entries = append(entries, entry)
	}
	creating := make([]uuid.UUID, 0, len(n.creatingDisks))
	for id := range n.creatingDisks {
		creating = append(creating, id)
	}
	n.disksMu.RUnlock()

	liveDisks := make(map[uuid.UUID]struct{}, len(entries)+len(creating))
	for _, entry := range entries {
		entry.mu.Lock()
		deleted := entry.deleted
		entry.mu.Unlock()
		if !deleted {
			liveDisks[entry.id] = struct{}{}
		}
	}
	for _, id := range creating {
		liveDisks[id] = struct{}{}
	}

	allRefs, err := n.sharedCat.ListSharedPackRefs()
	if err != nil {
		return SharedPackGCStats{}, err
	}

	var stalePairs []sharedPackRefPair
	livePacks := make(map[uuid.UUID]struct{}, len(allRefs))
	for pid, diskSet := range allRefs {
		hasLiveRef := false
		for did := range diskSet {
			if _, isLive := liveDisks[did]; isLive {
				hasLiveRef = true
			} else {
				stalePairs = append(stalePairs, sharedPackRefPair{PackID: pid, DiskID: did})
			}
		}
		if hasLiveRef {
			livePacks[pid] = struct{}{}
		}
	}

	var stats SharedPackGCStats
	if len(stalePairs) > 0 {
		if delErr := n.sharedCat.RemoveSharedPackRefPairs(stalePairs, true); delErr != nil {
			return stats, delErr
		}
		stats.StaleRefsRemoved = len(stalePairs)
	}

	scanned, deleted, reclaimed, sweepErr := n.sharedPool.sweepUnreferencedPacks(ctx, livePacks)
	stats.PacksScanned = scanned
	stats.PacksDeleted = deleted
	stats.BytesReclaimed = reclaimed
	if sweepErr != nil {
		return stats, errors.Join(sweepErr)
	}
	return stats, nil
}
