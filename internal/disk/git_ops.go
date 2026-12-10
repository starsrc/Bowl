package disk

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

func validateBranchName(name string) error {
	if name == "" || strings.ContainsRune(name, '\x00') || len(name) > MaxFileNameBytes {
		return ErrInvalid
	}
	return nil
}

func rePrefixLayerInBatch(batch *pebble.Batch, dk diskKeys, srcLayerID, dstLayerID uuid.UUID) error {
	start, end := dk.LayerRangeBounds(srcLayerID)
	const chunkCap = 4096
	type kvItem struct {
		key []byte
		val []byte
	}
	buf := make([]kvItem, 0, chunkCap)
	lower := start
	for {
		buf = buf[:0]
		iter, err := batch.NewIter(&pebble.IterOptions{
			LowerBound: lower,
			UpperBound: end,
		})
		if err != nil {
			return err
		}
		var lastKey []byte
		for iter.First(); iter.Valid() && len(buf) < chunkCap; iter.Next() {
			k := append([]byte(nil), iter.Key()...)
			rawVal, valErr := iter.ValueAndErr()
			if valErr != nil {
				_ = iter.Close()
				return valErr
			}
			v := append([]byte(nil), rawVal...)
			buf = append(buf, kvItem{key: k, val: v})
			lastKey = k
		}
		if closeErr := iter.Close(); closeErr != nil {
			return closeErr
		}
		if len(buf) == 0 {
			break
		}
		var nextLower []byte
		if len(buf) == chunkCap {
			nextLower = make([]byte, len(lastKey)+1)
			copy(nextLower, lastKey)
		}
		for _, item := range buf {
			dk.setLayerID(item.key, dstLayerID)
			if setErr := batch.Set(item.key, item.val, nil); setErr != nil {
				return setErr
			}
		}
		if nextLower == nil {
			break
		}
		lower = nextLower
	}
	return batch.DeleteRange(start, end, nil)
}

type commitOpSpec struct {
	message    string
	beforeHook func(batch *pebble.Batch, bm BranchMeta) error
	sweep      func(batch *pebble.Batch, bm BranchMeta) (freedWork, freedInodes uint64, err error)
	prepare    func(ctx context.Context, batch *pebble.Batch, bm BranchMeta) (abandoned bool, err error)
	finalize   func(batch *pebble.Batch, bm BranchMeta, commitID, newWorkDeltaID uuid.UUID) (storageLayerID uuid.UUID, err error)
}

func (d *DiskStore) commitBranch(ctx context.Context, branch string, spec commitOpSpec) (CommitMeta, error) {
	if d.closing.Load() {
		return CommitMeta{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateBranchName(branch); err != nil {
		return CommitMeta{}, err
	}

	d.branchRegMu.RLock()
	defer d.branchRegMu.RUnlock()

	var (
		cmt          CommitMeta
		hasAbandoned bool
	)
	err := d.execBranchOp(ctx, branch, true, true, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, _ *branchLayerCursor) error {
		dk := d.keys
		if spec.beforeHook != nil {
			if preErr := spec.beforeHook(batch, bm); preErr != nil {
				return preErr
			}
		}
		if d.beforeCommitExecHook != nil {
			if hookErr := d.beforeCommitExecHook(bm.Name); hookErr != nil {
				return hookErr
			}
		}

		var (
			freedWork   uint64
			freedInodes uint64
		)
		if d.Kind() != KindRootFS && spec.sweep != nil {
			var sweepErr error
			freedWork, freedInodes, sweepErr = spec.sweep(batch, bm)
			if sweepErr != nil {
				return sweepErr
			}
			if freedWork > 0 {
				bm.WorkOwnedBytes = saturatingSub(bm.WorkOwnedBytes, freedWork)
				quota.release(freedWork)
			}
			if freedInodes > 0 {
				quota.releaseInodes(freedInodes)
			}
		}

		var abandoned bool
		if spec.prepare != nil {
			var prepErr error
			abandoned, prepErr = spec.prepare(ctx, batch, bm)
			if prepErr != nil {
				return prepErr
			}
		}
		hasAbandoned = abandoned || freedWork > 0

		commitID, idErr := nextMonotonicUUIDv7()
		if idErr != nil {
			return idErr
		}
		newWorkDeltaID, idErr := nextMonotonicUUIDv7()
		if idErr != nil {
			return idErr
		}

		var storageLayerID uuid.UUID
		if spec.finalize != nil {
			var finErr error
			storageLayerID, finErr = spec.finalize(batch, bm, commitID, newWorkDeltaID)
			if finErr != nil {
				return finErr
			}
		}

		nowNano := d.now().UnixNano()
		cmt = CommitMeta{
			ID:             commitID,
			ParentID:       bm.HeadCommitID,
			Kind:           CommitKindManual,
			OwnedBytes:     bm.WorkOwnedBytes,
			Message:        spec.message,
			CreatedAt:      nowNano,
			StorageLayerID: storageLayerID,
		}
		bm.HeadCommitID = commitID
		bm.WorkDeltaID = newWorkDeltaID
		bm.WorkOwnedBytes = 0
		bm.UpdatedAt = nowNano

		if setErr := batch.Set(dk.MetaCommitKey(commitID), EncodeCommitMeta(cmt), nil); setErr != nil {
			return setErr
		}
		return batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil)
	})
	if err != nil {
		return CommitMeta{}, err
	}
	if hasAbandoned {
		d.markHasGCGarbage()
	}
	return cmt, nil
}

func (d *DiskStore) Commit(ctx context.Context, branch, message string) (CommitMeta, error) {
	return d.commitBranch(ctx, branch, commitOpSpec{
		message: message,
		beforeHook: func(batch *pebble.Batch, bm BranchMeta) error {
			mountedRW, mntErr := hasActiveMountOnReader(batch, d.keys, bm.Name, d.now().UnixNano(), activeMountRWOnly)
			if mntErr != nil {
				return mntErr
			}
			if mountedRW {
				return ErrDiskMounted
			}
			return nil
		},
		sweep: func(batch *pebble.Batch, bm BranchMeta) (freedWork, freedInodes uint64, err error) {
			return d.sweepOrphansInWorkLayer(batch, bm.WorkDeltaID, bm.HeadCommitID)
		},
		prepare: func(opCtx context.Context, batch *pebble.Batch, bm BranchMeta) (abandoned bool, err error) {
			return d.purifyWorkLayerForCommit(opCtx, batch, bm.WorkDeltaID)
		},
		finalize: func(batch *pebble.Batch, bm BranchMeta, commitID, _ uuid.UUID) (storageLayerID uuid.UUID, err error) {
			if reprefixErr := rePrefixLayerInBatch(batch, d.keys, bm.WorkDeltaID, commitID); reprefixErr != nil {
				return uuid.Nil, reprefixErr
			}
			return uuid.Nil, nil
		},
	})
}

type SealOnlineCommitOptions struct {
	Message        string
	PinnedOpenInos []uint64
}

func collectWorkLayerUnscopedPackIDs(r pebbleReader, dk diskKeys, workDeltaID uuid.UUID, packs *PackStore) ([]uuid.UUID, error) {
	if packs == nil || workDeltaID == uuid.Nil || !packs.HasUnscopedWorkPacks() {
		return nil, nil
	}
	prefix := dk.LayerExtentAllPrefix(workDeltaID)
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	seen := make(map[uuid.UUID]struct{})
	var out []uuid.UUID
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return nil, valErr
		}
		ev, decErr := DecodeExtentVal(val)
		if decErr != nil {
			_ = iter.Close()
			return nil, decErr
		}
		if ev.Tag != TagData || ev.PackID == uuid.Nil {
			continue
		}
		if _, dup := seen[ev.PackID]; dup {
			continue
		}
		if _, isWork := packs.WorkPackSize(ev.PackID); isWork {
			seen[ev.PackID] = struct{}{}
			out = append(out, ev.PackID)
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	return out, nil
}

func (d *DiskStore) SealOnlineCommit(ctx context.Context, branch string, opts SealOnlineCommitOptions) (CommitMeta, error) {
	var preservedOrphan []orphanRecord
	return d.commitBranch(ctx, branch, commitOpSpec{
		message: opts.Message,
		sweep: func(batch *pebble.Batch, bm BranchMeta) (freedWork, freedInodes uint64, err error) {
			var pinnedSet map[uint64]struct{}
			if len(opts.PinnedOpenInos) > 0 {
				pinnedSet = make(map[uint64]struct{}, len(opts.PinnedOpenInos))
				for _, ino := range opts.PinnedOpenInos {
					if ino != 0 {
						pinnedSet[ino] = struct{}{}
					}
				}
			}
			freedWork, freedInodes, preservedOrphan, err = d.sweepOrphansInWorkLayerExcept(batch, bm.WorkDeltaID, bm.HeadCommitID, pinnedSet)
			return freedWork, freedInodes, err
		},
		prepare: func(opCtx context.Context, batch *pebble.Batch, bm BranchMeta) (abandoned bool, err error) {
			if d.packs != nil && bm.WorkDeltaID != uuid.Nil {
				extraPackIDs, extraErr := collectWorkLayerUnscopedPackIDs(batch, d.keys, bm.WorkDeltaID, d.packs)
				if extraErr != nil {
					return false, extraErr
				}
				if _, promErr := d.packs.PromoteWorkLayerPacks(opCtx, bm.WorkDeltaID, extraPackIDs); promErr != nil {
					d.latchSyncErr("online_commit_promote", promErr)
					return false, promErr
				}
			}
			return false, nil
		},
		finalize: func(batch *pebble.Batch, bm BranchMeta, _, newWorkDeltaID uuid.UUID) (storageLayerID uuid.UUID, err error) {
			dk := d.keys
			for _, rec := range preservedOrphan {
				if delErr := batch.Delete(dk.LayerOrphanKey(bm.WorkDeltaID, rec.ino), nil); delErr != nil {
					return uuid.Nil, delErr
				}
				if setErr := batch.Set(dk.LayerOrphanKey(newWorkDeltaID, rec.ino), []byte{rec.kind}, nil); setErr != nil {
					return uuid.Nil, setErr
				}
			}
			return bm.WorkDeltaID, nil
		},
	})
}

func (d *DiskStore) Fork(ctx context.Context, srcBranch, newBranch string, fromCommitID uuid.UUID) (BranchMeta, error) {
	if d.closing.Load() {
		return BranchMeta{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateBranchName(newBranch); err != nil {
		return BranchMeta{}, err
	}
	hasSrcBranch := srcBranch != ""
	hasFromCommit := fromCommitID != uuid.Nil
	if hasSrcBranch == hasFromCommit {
		return BranchMeta{}, ErrInvalid
	}
	if hasSrcBranch {
		if err := validateBranchName(srcBranch); err != nil {
			return BranchMeta{}, err
		}
		if srcBranch == newBranch {
			return BranchMeta{}, ErrExist
		}
	}

	d.branchRegMu.Lock()
	defer d.branchRegMu.Unlock()

	if d.closing.Load() {
		return BranchMeta{}, ErrClosed
	}

	dk := d.keys
	if _, err := readBranchMeta(d.db, dk, newBranch); err == nil {
		return BranchMeta{}, ErrExist
	} else if !errors.Is(err, ErrNotFound) {
		return BranchMeta{}, err
	}

	var headCommitID uuid.UUID
	if hasSrcBranch {
		srcMeta, err := readBranchMeta(d.db, dk, srcBranch)
		if err != nil {
			return BranchMeta{}, err
		}
		if srcMeta.HeadCommitID == uuid.Nil {
			return BranchMeta{}, ErrNotFound
		}
		headCommitID = srcMeta.HeadCommitID
	} else {
		if _, err := readCommitMeta(d.db, dk, fromCommitID); err != nil {
			return BranchMeta{}, err
		}
		headCommitID = fromCommitID
	}

	if d.beforeForkExecHook != nil {
		if hookErr := d.beforeForkExecHook(srcBranch, newBranch); hookErr != nil {
			return BranchMeta{}, hookErr
		}
	}

	dstWorkDeltaID, err := nextMonotonicUUIDv7()
	if err != nil {
		return BranchMeta{}, err
	}
	nowNano := d.now().UnixNano()
	dstBranch := BranchMeta{
		Name:           newBranch,
		HeadCommitID:   headCommitID,
		WorkDeltaID:    dstWorkDeltaID,
		WriterEpoch:    1,
		WorkOwnedBytes: 0,
		CreatedAt:      nowNano,
		UpdatedAt:      nowNano,
	}
	if err := d.setKeySync(ctx, dk.MetaBranchKey(dstBranch.Name), EncodeBranchMeta(dstBranch)); err != nil {
		return BranchMeta{}, err
	}
	return dstBranch, nil
}

func (d *DiskStore) resetBranch(
	ctx context.Context,
	branch string,
	targetCommitID uuid.UUID,
	incrementEpoch bool,
	prepare func(batch *pebble.Batch, bm BranchMeta, cursor *branchLayerCursor) ([]uuid.UUID, error),
) (BranchMeta, error) {
	if err := validateBranchName(branch); err != nil {
		return BranchMeta{}, err
	}
	if targetCommitID == uuid.Nil {
		return BranchMeta{}, ErrInvalid
	}

	d.branchRegMu.RLock()
	defer d.branchRegMu.RUnlock()

	var (
		out            BranchMeta
		oldWorkDeltaID uuid.UUID
	)
	err := d.execBranchOp(ctx, branch, true, true, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, cursor *branchLayerCursor) error {
		dk := d.keys
		ancestorLayers, prepErr := prepare(batch, bm, cursor)
		if prepErr != nil {
			return prepErr
		}
		newWorkID, idErr := nextMonotonicUUIDv7()
		if idErr != nil {
			return idErr
		}

		var freedWorkInodes uint64
		if d.Kind() != KindRootFS && bm.WorkDeltaID != uuid.Nil {
			var countErr error
			freedWorkInodes, countErr = countWorkOnlyLiveInodes(batch, dk, bm.WorkDeltaID, ancestorLayers)
			if countErr != nil {
				return countErr
			}
		}

		oldWorkDeltaID = bm.WorkDeltaID
		if bm.WorkDeltaID != uuid.Nil {
			start, end := dk.LayerRangeBounds(bm.WorkDeltaID)
			if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
				return delErr
			}
		}

		freedWork := bm.WorkOwnedBytes
		bm.HeadCommitID = targetCommitID
		bm.WorkDeltaID = newWorkID
		if incrementEpoch {
			bm.WriterEpoch++
		}
		bm.WorkOwnedBytes = 0
		bm.UpdatedAt = d.now().UnixNano()

		if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
			return setErr
		}
		quota.release(freedWork)
		if freedWorkInodes > 0 {
			quota.releaseInodes(freedWorkInodes)
		}
		out = bm
		return nil
	})
	if err != nil {
		return BranchMeta{}, err
	}
	if oldWorkDeltaID != uuid.Nil && d.packs != nil {
		_ = d.packs.AbandonWorkLayer(oldWorkDeltaID)
	}
	d.markHasGCGarbage()
	return out, nil
}

func (d *DiskStore) Reset(ctx context.Context, branch string, targetCommitID uuid.UUID) (BranchMeta, error) {
	return d.resetBranch(ctx, branch, targetCommitID, true, func(batch *pebble.Batch, bm BranchMeta, _ *branchLayerCursor) ([]uuid.UUID, error) {
		dk := d.keys
		mounted, mntErr := hasActiveMountOnReader(batch, dk, bm.Name, d.now().UnixNano(), activeMountAny)
		if mntErr != nil {
			return nil, mntErr
		}
		if mounted {
			return nil, ErrDiskMounted
		}
		if _, cmtErr := readCommitMeta(batch, dk, targetCommitID); cmtErr != nil {
			return nil, cmtErr
		}
		if d.Kind() != KindRootFS && bm.WorkDeltaID != uuid.Nil && bm.HeadCommitID != uuid.Nil {
			_, ancestorLayers, resErr := d.resolveCommitLayers(batch, bm.HeadCommitID)
			if resErr != nil {
				return nil, resErr
			}
			return ancestorLayers, nil
		}
		return nil, nil
	})
}

type ResetBranchOnlineOptions struct {
	PinnedOpenInos []uint64
}

func pebbleKeyExists(r pebbleReader, key []byte) (bool, error) {
	_, closer, err := r.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if closeErr := closer.Close(); closeErr != nil {
		return false, closeErr
	}
	return true, nil
}

func pebblePrefixHasAnyKey(r pebbleReader, prefix []byte) (bool, error) {
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return false, err
	}
	has := iter.First()
	if closeErr := iter.Close(); closeErr != nil {
		return false, closeErr
	}
	return has, nil
}

func layerTouchesInode(r pebbleReader, dk diskKeys, layerID uuid.UUID, ino uint64, isRootFS bool) (bool, error) {
	if isRootFS {
		return pebblePrefixHasAnyKey(r, dk.LayerExtentPrefix(layerID, ino))
	}
	if ok, err := pebbleKeyExists(r, dk.LayerInodeKey(layerID, ino)); err != nil || ok {
		return ok, err
	}
	if ok, err := pebblePrefixHasAnyKey(r, dk.LayerExtentPrefix(layerID, ino)); err != nil || ok {
		return ok, err
	}
	if ok, err := pebblePrefixHasAnyKey(r, dk.LayerXattrPrefix(layerID, ino)); err != nil || ok {
		return ok, err
	}
	if ok, err := pebblePrefixHasAnyKey(r, dk.LayerEntryPrefix(layerID, ino)); err != nil || ok {
		return ok, err
	}
	if ok, err := pebblePrefixHasAnyKey(r, dk.LayerParentPrefix(layerID, ino)); err != nil || ok {
		return ok, err
	}
	return pebbleKeyExists(r, dk.LayerOrphanKey(layerID, ino))
}

func collectOnlineResetDeltaLayers(currentLayers, targetLayers []uuid.UUID) []uuid.UUID {
	common := commonSuffixLen(currentLayers, targetLayers)
	curDelta := currentLayers[:len(currentLayers)-common]
	tgtDelta := targetLayers[:len(targetLayers)-common]
	seen := make(map[uuid.UUID]struct{}, len(curDelta)+len(tgtDelta))
	out := make([]uuid.UUID, 0, len(curDelta)+len(tgtDelta))
	for _, lid := range curDelta {
		if lid == uuid.Nil {
			continue
		}
		if _, dup := seen[lid]; !dup {
			seen[lid] = struct{}{}
			out = append(out, lid)
		}
	}
	for _, lid := range tgtDelta {
		if lid == uuid.Nil {
			continue
		}
		if _, dup := seen[lid]; !dup {
			seen[lid] = struct{}{}
			out = append(out, lid)
		}
	}
	return out
}

func findConflictingPinnedInodes(
	r pebbleReader,
	dk diskKeys,
	currentLayers, targetLayers []uuid.UUID,
	pinnedInos []uint64,
	isRootFS bool,
) ([]uint64, error) {
	if len(pinnedInos) == 0 {
		return nil, nil
	}
	uniqueInos := make([]uint64, 0, len(pinnedInos))
	seenIno := make(map[uint64]struct{}, len(pinnedInos))
	for _, ino := range pinnedInos {
		if ino == 0 {
			continue
		}
		if _, dup := seenIno[ino]; dup {
			continue
		}
		seenIno[ino] = struct{}{}
		uniqueInos = append(uniqueInos, ino)
	}
	if len(uniqueInos) == 0 {
		return nil, nil
	}
	slices.Sort(uniqueInos)

	deltaLayers := collectOnlineResetDeltaLayers(currentLayers, targetLayers)
	if len(deltaLayers) == 0 {
		return nil, nil
	}

	var conflicts []uint64
	for _, ino := range uniqueInos {
		for _, lid := range deltaLayers {
			touched, err := layerTouchesInode(r, dk, lid, ino, isRootFS)
			if err != nil {
				return nil, err
			}
			if touched {
				conflicts = append(conflicts, ino)
				break
			}
		}
	}
	return conflicts, nil
}

func (d *DiskStore) ResetBranchOnline(
	ctx context.Context,
	branch string,
	targetCommitID uuid.UUID,
	opts ResetBranchOnlineOptions,
) (BranchMeta, error) {
	if d.closing.Load() {
		return BranchMeta{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return d.resetBranch(ctx, branch, targetCommitID, false, func(batch *pebble.Batch, _ BranchMeta, cursor *branchLayerCursor) ([]uuid.UUID, error) {
		dk := d.keys
		_, targetLayers, cmtErr := d.resolveCommitLayersWithGen(batch, targetCommitID, cursor.snapGen)
		if cmtErr != nil {
			return nil, cmtErr
		}
		currentLayers, layerErr := cursor.allLayers()
		if layerErr != nil {
			return nil, layerErr
		}

		if len(opts.PinnedOpenInos) > 0 {
			conflicts, confErr := findConflictingPinnedInodes(batch, dk, currentLayers, targetLayers, opts.PinnedOpenInos, d.Kind() == KindRootFS)
			if confErr != nil {
				return nil, confErr
			}
			if len(conflicts) > 0 {
				return nil, &PinnedInodeConflictError{ConflictingInos: conflicts}
			}
		}

		if len(currentLayers) > 1 {
			return currentLayers[1:], nil
		}
		return nil, nil
	})
}

func (d *DiskStore) deleteBranchRecord(ctx context.Context, branch string, bm BranchMeta, refresh func() (BranchMeta, error)) error {
	dk := d.keys
	staleMounts, err := listAllMountsFromReader(d.db, dk, branch)
	if err != nil {
		return err
	}
	d.removeBranchLock(branch)
	if refresh != nil {
		bm, err = refresh()
		if err != nil {
			return err
		}
	}

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if delErr := batch.Delete(dk.MetaBranchKey(branch), nil); delErr != nil {
		return delErr
	}
	for _, m := range staleMounts {
		if delErr := batch.Delete(dk.MetaMountKey(m.ID), nil); delErr != nil {
			return delErr
		}
	}
	if bm.WorkDeltaID != uuid.Nil {
		start, end := dk.LayerRangeBounds(bm.WorkDeltaID)
		if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
			return delErr
		}
	}
	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return commitErr
	}
	if bm.WorkDeltaID != uuid.Nil && d.packs != nil {
		_ = d.packs.AbandonWorkLayer(bm.WorkDeltaID)
	}
	d.releaseQuota(bm.WorkOwnedBytes)
	_ = d.recoverUsedInodes()
	return nil
}

func (d *DiskStore) DeleteBranch(ctx context.Context, branch string) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if err := validateBranchName(branch); err != nil {
		return err
	}
	if branch == d.DiskMeta().DefaultBranch {
		return ErrDefaultBranch
	}

	d.branchRegMu.Lock()
	defer d.branchRegMu.Unlock()

	if _, err := d.GetBranch(branch); err != nil {
		return err
	}
	mounted, err := hasActiveMountOnReader(d.db, d.keys, branch, d.now().UnixNano(), activeMountAny)
	if err != nil {
		return err
	}
	if mounted {
		return ErrDiskMounted
	}
	if delErr := d.deleteBranchRecord(ctx, branch, BranchMeta{}, func() (BranchMeta, error) {
		return d.GetBranch(branch)
	}); delErr != nil {
		return delErr
	}
	d.markHasGCGarbage()
	return nil
}

func reachableCommitsFromReader(r pebbleReader, dk diskKeys) (map[uuid.UUID]struct{}, error) {
	bPrefix := dk.MetaBranchPrefix()
	bIter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: bPrefix,
		UpperBound: PrefixUpperBound(bPrefix),
	})
	if err != nil {
		return nil, err
	}
	var heads []uuid.UUID
	for bIter.First(); bIter.Valid(); bIter.Next() {
		val, valErr := bIter.ValueAndErr()
		if valErr != nil {
			_ = bIter.Close()
			return nil, valErr
		}
		bm, decErr := DecodeBranchMeta(val)
		if decErr != nil {
			_ = bIter.Close()
			return nil, decErr
		}
		if bm.HeadCommitID != uuid.Nil {
			heads = append(heads, bm.HeadCommitID)
		}
	}
	if closeErr := bIter.Close(); closeErr != nil {
		return nil, closeErr
	}

	reachable := make(map[uuid.UUID]struct{})
	stack := make([]uuid.UUID, 0, len(heads))
	stack = append(stack, heads...)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == uuid.Nil {
			continue
		}
		if _, seen := reachable[cur]; seen {
			continue
		}
		reachable[cur] = struct{}{}
		cmt, cmtErr := readCommitMeta(r, dk, cur)
		if cmtErr != nil {
			if errors.Is(cmtErr, ErrNotFound) {
				continue
			}
			return nil, cmtErr
		}
		if cmt.ParentID != uuid.Nil {
			stack = append(stack, cmt.ParentID)
		}
		if cmt.MergeParentID != uuid.Nil {
			stack = append(stack, cmt.MergeParentID)
		}
	}
	return reachable, nil
}

func (d *DiskStore) deleteCommitRecord(ctx context.Context, commitID uuid.UUID, cmt CommitMeta) error {
	dk := d.keys
	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if delErr := batch.Delete(dk.MetaCommitKey(commitID), nil); delErr != nil {
		return delErr
	}
	start, end := dk.LayerRangeBounds(cmt.EffectiveLayerID())
	if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
		return delErr
	}
	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return commitErr
	}
	d.invalidateCommitCache(commitID)
	d.releaseQuota(cmt.OwnedBytes)
	_ = d.recoverUsedInodes()
	return nil
}

func (d *DiskStore) DeleteCommit(ctx context.Context, commitID uuid.UUID) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if commitID == uuid.Nil {
		return ErrInvalid
	}
	if d.DiskMeta().SyncBound {
		return ErrSyncBoundDisk
	}

	d.branchRegMu.Lock()
	defer d.branchRegMu.Unlock()

	dk := d.keys
	snap := d.db.NewSnapshot()
	cmt, err := readCommitMeta(snap, dk, commitID)
	if err != nil {
		_ = snap.Close()
		return err
	}
	reachable, err := reachableCommitsFromReader(snap, dk)
	closeErr := snap.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if _, inUse := reachable[commitID]; inUse {
		return ErrCommitInUse
	}

	if delErr := d.deleteCommitRecord(ctx, commitID, cmt); delErr != nil {
		return delErr
	}
	d.markHasGCGarbage()
	return nil
}

func (d *DiskStore) PruneCommits(ctx context.Context) (int, error) {
	if d.closing.Load() {
		return 0, ErrClosed
	}
	if d.DiskMeta().SyncBound {
		return 0, ErrSyncBoundDisk
	}

	d.branchRegMu.Lock()
	defer d.branchRegMu.Unlock()

	dk := d.keys
	snap := d.db.NewSnapshot()
	reachable, err := reachableCommitsFromReader(snap, dk)
	if err != nil {
		_ = snap.Close()
		return 0, err
	}

	prefix := dk.MetaCommitPrefix()
	iter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		_ = snap.Close()
		return 0, err
	}
	var unreachable []CommitMeta
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			_ = snap.Close()
			return 0, valErr
		}
		cmt, decErr := DecodeCommitMeta(val)
		if decErr != nil {
			_ = iter.Close()
			_ = snap.Close()
			return 0, decErr
		}
		if _, ok := reachable[cmt.ID]; !ok {
			unreachable = append(unreachable, cmt)
		}
	}
	iterCloseErr := iter.Close()
	snapCloseErr := snap.Close()
	if iterCloseErr != nil || snapCloseErr != nil {
		return 0, errors.Join(iterCloseErr, snapCloseErr)
	}
	if len(unreachable) == 0 {
		return 0, nil
	}

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	var freedBytes uint64
	prunedIDs := make([]uuid.UUID, 0, len(unreachable))
	for _, cmt := range unreachable {
		prunedIDs = append(prunedIDs, cmt.ID)
		if delErr := batch.Delete(dk.MetaCommitKey(cmt.ID), nil); delErr != nil {
			return 0, delErr
		}
		start, end := dk.LayerRangeBounds(cmt.EffectiveLayerID())
		if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
			return 0, delErr
		}
		freedBytes += cmt.OwnedBytes
	}
	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return 0, commitErr
	}
	d.invalidateCommitCache(prunedIDs...)
	d.releaseQuota(freedBytes)
	_ = d.recoverUsedInodes()
	d.markHasGCGarbage()
	return len(unreachable), nil
}
