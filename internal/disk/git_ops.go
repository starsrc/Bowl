package disk

import (
	"context"
	"errors"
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
			v := append([]byte(nil), iter.Value()...)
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

func (d *DiskStore) Commit(ctx context.Context, branch, message string) (CommitMeta, error) {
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
		mountedRW, mntErr := hasActiveMountOnReader(batch, dk, bm.Name, d.now().UnixNano(), true)
		if mntErr != nil {
			return mntErr
		}
		if mountedRW {
			return ErrDiskMounted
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
		if d.Kind() != KindRootFS {
			var sweepErr error
			freedWork, freedInodes, sweepErr = d.sweepOrphansInWorkLayer(batch, bm.WorkDeltaID, bm.HeadCommitID)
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

		abandoned, purErr := d.purifyWorkLayerForCommit(ctx, batch, bm.WorkDeltaID)
		if purErr != nil {
			return purErr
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

		if reprefixErr := rePrefixLayerInBatch(batch, dk, bm.WorkDeltaID, commitID); reprefixErr != nil {
			return reprefixErr
		}

		nowNano := d.now().UnixNano()
		cmt = CommitMeta{
			ID:         commitID,
			ParentID:   bm.HeadCommitID,
			Kind:       CommitKindManual,
			OwnedBytes: bm.WorkOwnedBytes,
			Message:    message,
			CreatedAt:  nowNano,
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

func (d *DiskStore) Reset(ctx context.Context, branch string, targetCommitID uuid.UUID) (BranchMeta, error) {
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
	err := d.execBranchOp(ctx, branch, true, true, func(batch *pebble.Batch, quota *opQuotaTracker, bm BranchMeta, _ *branchLayerCursor) error {
		dk := d.keys
		mounted, err := hasActiveMountOnReader(batch, dk, bm.Name, d.now().UnixNano(), false)
		if err != nil {
			return err
		}
		if mounted {
			return ErrDiskMounted
		}
		if _, cmtErr := readCommitMeta(batch, dk, targetCommitID); cmtErr != nil {
			return cmtErr
		}
		newWorkID, err := nextMonotonicUUIDv7()
		if err != nil {
			return err
		}

		var freedWorkInodes uint64
		if d.Kind() != KindRootFS && bm.WorkDeltaID != uuid.Nil {
			var ancestorLayers []uuid.UUID
			if bm.HeadCommitID != uuid.Nil {
				_, ancestorLayers, err = d.resolveCommitLayers(batch, bm.HeadCommitID)
				if err != nil {
					return err
				}
			}
			freedWorkInodes, err = countWorkOnlyLiveInodes(batch, dk, bm.WorkDeltaID, ancestorLayers)
			if err != nil {
				return err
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
		bm.WriterEpoch++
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

	bm, err := d.GetBranch(branch)
	if err != nil {
		return err
	}
	dk := d.keys
	mounted, err := hasActiveMountOnReader(d.db, dk, branch, d.now().UnixNano(), false)
	if err != nil {
		return err
	}
	if mounted {
		return ErrDiskMounted
	}
	staleMounts, err := listAllMountsFromReader(d.db, dk, branch)
	if err != nil {
		return err
	}
	d.removeBranchLock(branch)

	bm, err = d.GetBranch(branch)
	if err != nil {
		return err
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
		bm, decErr := DecodeBranchMeta(bIter.Value())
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

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if delErr := batch.Delete(dk.MetaCommitKey(commitID), nil); delErr != nil {
		return delErr
	}
	start, end := dk.LayerRangeBounds(cmt.ID)
	if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
		return delErr
	}
	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return commitErr
	}
	d.invalidateCommitCache(commitID)
	d.releaseQuota(cmt.OwnedBytes)
	_ = d.recoverUsedInodes()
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
		cmt, decErr := DecodeCommitMeta(iter.Value())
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
		start, end := dk.LayerRangeBounds(cmt.ID)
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
