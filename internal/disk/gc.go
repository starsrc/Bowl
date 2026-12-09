package disk

import (
	"context"
	"slices"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

type gcExtentRef struct {
	layerID      uuid.UUID
	objID        uint64
	logicalStart uint64
	logicalEnd   uint64
	val          ExtentVal
}

type gcCoalescedRun struct {
	layerID      uuid.UUID
	objID        uint64
	logicalStart uint64
	logicalEnd   uint64
	oldEnds      []uint64
	sources      []ExtentVal
	totalLen     uint32
}

type physInterval struct {
	start uint64
	end   uint64
}

func computeUniquePhysicalLiveBytes(refs []gcExtentRef) uint64 {
	if len(refs) == 0 {
		return 0
	}
	intervals := make([]physInterval, len(refs))
	for i, ref := range refs {
		s := uint64(ref.val.PackOff)
		intervals[i] = physInterval{start: s, end: s + uint64(ref.val.Length)}
	}
	slices.SortFunc(intervals, func(a, b physInterval) int {
		if a.start != b.start {
			if a.start < b.start {
				return -1
			}
			return 1
		}
		if a.end < b.end {
			return -1
		}
		if a.end > b.end {
			return 1
		}
		return 0
	})
	var total uint64
	curStart := intervals[0].start
	curEnd := intervals[0].end
	for _, iv := range intervals[1:] {
		if iv.start <= curEnd {
			if iv.end > curEnd {
				curEnd = iv.end
			}
			continue
		}
		total += curEnd - curStart
		curStart = iv.start
		curEnd = iv.end
	}
	total += curEnd - curStart
	return total
}

func packHasFragmentedExtents(refs []gcExtentRef, maxChunk uint32) bool {
	if len(refs) <= 1 {
		return false
	}
	ordered := slices.Clone(refs)
	slices.SortFunc(ordered, compareGCExtentRef)
	for i := 1; i < len(ordered); i++ {
		prev := ordered[i-1]
		cur := ordered[i]
		if prev.layerID != cur.layerID || prev.objID != cur.objID {
			continue
		}
		if prev.logicalEnd == cur.logicalStart && uint64(prev.val.Length)+uint64(cur.val.Length) <= uint64(maxChunk) {
			return true
		}
		if prev.val.PackOff > cur.val.PackOff {
			return true
		}
	}
	return false
}

func compareGCExtentRef(a, b gcExtentRef) int {
	if cmp := compareUUID(a.layerID, b.layerID); cmp != 0 {
		return cmp
	}
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	if a.logicalStart < b.logicalStart {
		return -1
	}
	if a.logicalStart > b.logicalStart {
		return 1
	}
	return 0
}

func coalesceGCExtentRefs(refs []gcExtentRef, maxChunk uint32) []gcCoalescedRun {
	if len(refs) == 0 {
		return nil
	}
	ordered := slices.Clone(refs)
	slices.SortFunc(ordered, compareGCExtentRef)

	var runs []gcCoalescedRun
	for _, ref := range ordered {
		if len(runs) > 0 {
			last := &runs[len(runs)-1]
			if last.layerID == ref.layerID &&
				last.objID == ref.objID &&
				last.logicalEnd == ref.logicalStart &&
				uint64(last.totalLen)+uint64(ref.val.Length) <= uint64(maxChunk) {
				last.logicalEnd = ref.logicalEnd
				last.oldEnds = append(last.oldEnds, ref.logicalEnd)
				last.sources = append(last.sources, ref.val)
				last.totalLen += ref.val.Length
				continue
			}
		}
		runs = append(runs, gcCoalescedRun{
			layerID:      ref.layerID,
			objID:        ref.objID,
			logicalStart: ref.logicalStart,
			logicalEnd:   ref.logicalEnd,
			oldEnds:      []uint64{ref.logicalEnd},
			sources:      []ExtentVal{ref.val},
			totalLen:     ref.val.Length,
		})
	}
	return runs
}

func (d *DiskStore) collectAllLiveLayerIDs() ([]uuid.UUID, error) {
	branches, err := listBranchesFromReader(d.db, d.keys)
	if err != nil {
		return nil, err
	}
	commits, err := listCommitsFromReader(d.db, d.keys)
	if err != nil {
		return nil, err
	}
	seen := make(map[uuid.UUID]struct{}, len(branches)+len(commits))
	layerIDs := make([]uuid.UUID, 0, len(branches)+len(commits))
	for _, b := range branches {
		if b.WorkDeltaID != uuid.Nil {
			if _, ok := seen[b.WorkDeltaID]; !ok {
				seen[b.WorkDeltaID] = struct{}{}
				layerIDs = append(layerIDs, b.WorkDeltaID)
			}
		}
	}
	for _, c := range commits {
		lid := c.EffectiveLayerID()
		if lid != uuid.Nil {
			if _, ok := seen[lid]; !ok {
				seen[lid] = struct{}{}
				layerIDs = append(layerIDs, lid)
			}
		}
	}
	slices.SortFunc(layerIDs, compareUUID)
	return layerIDs, nil
}

type gcMode uint8

const (
	gcModeFull gcMode = iota
	gcModeWorkOnly
)

func (d *DiskStore) pruneMetadataDuringExclusiveGC(ctx context.Context, pruneCommits bool) (commitsPruned, mountsPruned int, err error) {
	dk := d.keys
	nowNano := d.now().UnixNano()

	allMounts, err := listAllMountsFromReader(d.db, dk, "")
	if err != nil {
		return 0, 0, err
	}
	var expiredMounts []string
	for _, m := range allMounts {
		if m.ExpiresAt <= nowNano {
			expiredMounts = append(expiredMounts, m.ID)
		}
	}

	var unreachable []CommitMeta
	if pruneCommits {
		reachable, reachErr := reachableCommitsFromReader(d.db, dk)
		if reachErr != nil {
			return 0, 0, reachErr
		}
		commits, listErr := listCommitsFromReader(d.db, dk)
		if listErr != nil {
			return 0, 0, listErr
		}
		for _, c := range commits {
			if _, ok := reachable[c.ID]; !ok {
				unreachable = append(unreachable, c)
			}
		}
	}

	if len(expiredMounts) == 0 && len(unreachable) == 0 {
		return 0, 0, nil
	}

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	for _, id := range expiredMounts {
		if delErr := batch.Delete(dk.MetaMountKey(id), nil); delErr != nil {
			return 0, 0, delErr
		}
	}
	var freedBytes uint64
	prunedIDs := make([]uuid.UUID, 0, len(unreachable))
	for _, cmt := range unreachable {
		prunedIDs = append(prunedIDs, cmt.ID)
		if delErr := batch.Delete(dk.MetaCommitKey(cmt.ID), nil); delErr != nil {
			return 0, 0, delErr
		}
		start, end := dk.LayerRangeBounds(cmt.EffectiveLayerID())
		if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
			return 0, 0, delErr
		}
		freedBytes += cmt.OwnedBytes
	}

	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return 0, 0, commitErr
	}
	if len(prunedIDs) > 0 {
		d.invalidateCommitCache(prunedIDs...)
		d.releaseQuota(freedBytes)
		_ = d.recoverUsedInodes()
	}
	return len(unreachable), len(expiredMounts), nil
}

func (d *DiskStore) scanLiveExtentsByTier(
	workPacks, commitPacks map[uuid.UUID]uint64,
) (workRefs, commitRefs map[uuid.UUID][]gcExtentRef, externalPackIDs map[uuid.UUID]struct{}, err error) {
	layerIDs, err := d.collectAllLiveLayerIDs()
	if err != nil {
		return nil, nil, nil, err
	}
	dk := d.keys
	workRefs = make(map[uuid.UUID][]gcExtentRef, len(workPacks))
	commitRefs = make(map[uuid.UUID][]gcExtentRef, len(commitPacks))
	externalPackIDs = make(map[uuid.UUID]struct{})

	for _, lid := range layerIDs {
		prefix := dk.LayerExtentAllPrefix(lid)
		iter, iterErr := d.db.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: PrefixUpperBound(prefix),
		})
		if iterErr != nil {
			return nil, nil, nil, iterErr
		}
		for iter.First(); iter.Valid(); iter.Next() {
			_, objID, logicalEnd, keyErr := dk.DecodeLayerExtentKey(iter.Key())
			if keyErr != nil {
				_ = iter.Close()
				return nil, nil, nil, keyErr
			}
			val, valErr := iter.ValueAndErr()
			if valErr != nil {
				_ = iter.Close()
				return nil, nil, nil, valErr
			}
			ev, decErr := DecodeExtentVal(val)
			if decErr != nil {
				_ = iter.Close()
				return nil, nil, nil, decErr
			}
			if ev.Tag != TagData {
				continue
			}
			if uint64(ev.Length) > logicalEnd {
				_ = iter.Close()
				return nil, nil, nil, ErrInvalidValue
			}
			ref := gcExtentRef{
				layerID:      lid,
				objID:        objID,
				logicalStart: logicalEnd - uint64(ev.Length),
				logicalEnd:   logicalEnd,
				val:          ev,
			}
			if _, isWork := workPacks[ev.PackID]; isWork {
				workRefs[ev.PackID] = append(workRefs[ev.PackID], ref)
			} else if _, isCommit := commitPacks[ev.PackID]; isCommit {
				commitRefs[ev.PackID] = append(commitRefs[ev.PackID], ref)
			} else if ev.PackID != uuid.Nil {
				externalPackIDs[ev.PackID] = struct{}{}
			}
		}
		if closeErr := iter.Close(); closeErr != nil {
			return nil, nil, nil, closeErr
		}
	}
	return workRefs, commitRefs, externalPackIDs, nil
}

func (d *DiskStore) compactTierBucket(
	ctx context.Context,
	tier packTier,
	packSizes map[uuid.UUID]uint64,
	packRefs map[uuid.UUID][]gcExtentRef,
	sparseLiveRatio float64,
	stats *GCStats,
) (deadPackIDs []uuid.UUID, err error) {
	if len(packSizes) == 0 {
		return nil, nil
	}
	maxChunk := d.packs.maxExtentChunkSize()

	packIDs := make([]uuid.UUID, 0, len(packSizes))
	for pid := range packSizes {
		packIDs = append(packIDs, pid)
	}
	slices.SortFunc(packIDs, compareUUID)

	var (
		zeroLivePacks []uuid.UUID
		rewritePacks  []uuid.UUID
		rewriteRefs   []gcExtentRef
	)
	for _, pid := range packIDs {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		stats.PacksScanned++
		sz := packSizes[pid]
		refs := packRefs[pid]
		liveBytes := computeUniquePhysicalLiveBytes(refs)
		if liveBytes == 0 {
			zeroLivePacks = append(zeroLivePacks, pid)
			continue
		}
		isSparse := sz > 0 && float64(liveBytes) <= sparseLiveRatio*float64(sz)
		isFrag := packHasFragmentedExtents(refs, maxChunk)
		if isSparse || isFrag {
			rewritePacks = append(rewritePacks, pid)
			rewriteRefs = append(rewriteRefs, refs...)
		}
	}

	if len(rewriteRefs) > 0 {
		runs := coalesceGCExtentRefs(rewriteRefs, maxChunk)
		payloads := make([][]byte, len(runs))
		for i, run := range runs {
			buf := make([]byte, run.totalLen)
			var off uint32
			for _, src := range run.sources {
				if readErr := d.packs.ReadAt(src.PackID, src.PackOff, buf[off:off+src.Length]); readErr != nil {
					return nil, readErr
				}
				off += src.Length
			}
			payloads[i] = buf
		}

		newVals, _, writeErr := d.packs.WriteTierPacks(ctx, tier, payloads)
		if writeErr != nil {
			d.latchSyncErr("gc_compact", writeErr)
			return nil, writeErr
		}

		batch := d.db.NewBatch()
		dk := d.keys
		for i, run := range runs {
			for _, oldEnd := range run.oldEnds {
				if oldEnd != run.logicalEnd {
					if delErr := batch.Delete(dk.LayerExtentKey(run.layerID, run.objID, oldEnd), nil); delErr != nil {
						_ = batch.Close()
						return nil, delErr
					}
				}
			}
			enc, encErr := EncodeExtentVal(newVals[i])
			if encErr != nil {
				_ = batch.Close()
				return nil, encErr
			}
			if setErr := batch.Set(dk.LayerExtentKey(run.layerID, run.objID, run.logicalEnd), enc, nil); setErr != nil {
				_ = batch.Close()
				return nil, setErr
			}
		}
		commitErr := d.commitBatchSync(ctx, batch)
		_ = batch.Close()
		if commitErr != nil {
			return nil, commitErr
		}

		stats.ExtentsRelocated += len(rewriteRefs)
		stats.ExtentsCoalesced += len(runs)
	}

	deadPackIDs = make([]uuid.UUID, 0, len(zeroLivePacks)+len(rewritePacks))
	deadPackIDs = append(deadPackIDs, zeroLivePacks...)
	deadPackIDs = append(deadPackIDs, rewritePacks...)
	return deadPackIDs, nil
}

func reapDeadCommitPacks(
	commitPacks map[uuid.UUID]uint64,
	commitRefs map[uuid.UUID][]gcExtentRef,
	stats *GCStats,
) []uuid.UUID {
	if len(commitPacks) == 0 {
		return nil
	}
	packIDs := make([]uuid.UUID, 0, len(commitPacks))
	for pid := range commitPacks {
		packIDs = append(packIDs, pid)
	}
	slices.SortFunc(packIDs, compareUUID)

	var dead []uuid.UUID
	for _, pid := range packIDs {
		if stats != nil {
			stats.PacksScanned++
		}
		if computeUniquePhysicalLiveBytes(commitRefs[pid]) == 0 {
			dead = append(dead, pid)
		}
	}
	return dead
}

func (d *DiskStore) runExclusiveGC(ctx context.Context, sparseLiveRatio float64, mode gcMode) (GCStats, error) {
	if d.closing.Load() {
		return GCStats{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GCStats{}, err
	}
	if sparseLiveRatio <= 0 {
		sparseLiveRatio = DefaultGCSparsePackLiveRatio
	}

	var stats GCStats
	pruneCommits := mode == gcModeFull
	commitsPruned, mountsPruned, pruneErr := d.pruneMetadataDuringExclusiveGC(ctx, pruneCommits)
	if pruneErr != nil {
		return stats, pruneErr
	}
	stats.CommitsPruned = commitsPruned
	stats.MountsPruned = mountsPruned

	if err := d.syncPacksForBarrier("gc_pre_seal"); err != nil {
		return stats, err
	}
	if err := d.packs.SealAllWorkWriters(); err != nil {
		return stats, err
	}

	workPacks, commitPacks := d.packs.ListPacksByTier()
	var scanCommitPacks map[uuid.UUID]uint64
	if mode == gcModeFull {
		scanCommitPacks = commitPacks
	}
	workRefs, commitRefs, liveExternalPacks, scanErr := d.scanLiveExtentsByTier(workPacks, scanCommitPacks)
	if scanErr != nil {
		return stats, scanErr
	}

	workDead, err := d.compactTierBucket(ctx, packTierWork, workPacks, workRefs, sparseLiveRatio, &stats)
	if err != nil {
		return stats, err
	}

	var commitDead []uuid.UUID
	if mode == gcModeFull {
		commitDead = reapDeadCommitPacks(commitPacks, commitRefs, &stats)
	}

	if len(workDead) > 0 || len(commitDead) > 0 {
		if syncErr := d.SyncWAL(ctx, d.walWriteGen.Load(), d.packs.DirtyGen()); syncErr != nil {
			return stats, syncErr
		}
		reclaimed, delErr := d.packs.DeletePacks(workDead, commitDead)
		if delErr != nil {
			return stats, delErr
		}
		stats.PacksDeleted = len(workDead) + len(commitDead)
		stats.BytesReclaimed = reclaimed
	}

	if mode == gcModeFull && d.node != nil {
		released, relErr := d.node.reconcileDiskSharedRefs(d.diskID, liveExternalPacks)
		if relErr != nil {
			return stats, relErr
		}
		stats.SharedRefsReleased = released
	}

	d.hasGarbage.Store(false)
	d.mutatedForGC.Store(false)
	return stats, nil
}
