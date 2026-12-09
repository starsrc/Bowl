package disk

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/google/uuid"
)

const exportSSTTableFormat = sstable.TableFormatPebblev6

func normalizeSyncState(s SyncState) SyncState {
	if s.SyncedBranches == nil {
		s.SyncedBranches = make(map[string]uuid.UUID)
	}
	if s.CommitSSTKeys == nil {
		s.CommitSSTKeys = make(map[uuid.UUID]string)
	}
	if s.AttemptedUploadCommits == nil {
		s.AttemptedUploadCommits = make(map[uuid.UUID]bool)
	}
	return s
}

func (d *DiskStore) GetSyncState() (SyncState, error) {
	if d.closing.Load() {
		return SyncState{}, ErrClosed
	}
	val, closer, err := d.db.Get(d.keys.MetaSyncStateKey())
	if errors.Is(err, pebble.ErrNotFound) {
		return normalizeSyncState(SyncState{}), nil
	}
	if err != nil {
		return SyncState{}, err
	}
	var state SyncState
	decErr := json.Unmarshal(val, &state)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return SyncState{}, errors.Join(decErr, closeErr)
	}
	return normalizeSyncState(state), nil
}

func (d *DiskStore) PutSyncState(ctx context.Context, state SyncState) error {
	if d.closing.Load() {
		return ErrClosed
	}
	raw, err := json.Marshal(normalizeSyncState(state))
	if err != nil {
		return err
	}
	return d.setKeySync(ctx, d.keys.MetaSyncStateKey(), raw)
}

func (d *DiskStore) LayerHasAnyKey(layerID uuid.UUID) (bool, error) {
	if d.closing.Load() {
		return false, ErrClosed
	}
	if layerID == uuid.Nil {
		return false, nil
	}
	start, end := d.keys.LayerRangeBounds(layerID)
	iter, err := d.db.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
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

func (d *DiskStore) resolveCommitEffectiveLayerID(commitID uuid.UUID) (uuid.UUID, error) {
	cmt, err := readCommitMeta(d.db, d.keys, commitID)
	if errors.Is(err, ErrNotFound) {
		return commitID, nil
	}
	if err != nil {
		return uuid.Nil, err
	}
	return cmt.EffectiveLayerID(), nil
}

func (d *DiskStore) CommitPackIDs(commitID uuid.UUID) ([]uuid.UUID, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if commitID == uuid.Nil {
		return nil, ErrInvalid
	}
	layerID, err := d.resolveCommitEffectiveLayerID(commitID)
	if err != nil {
		return nil, err
	}
	prefix := d.keys.LayerExtentAllPrefix(layerID)
	iter, err := d.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	seen := make(map[uuid.UUID]struct{})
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
		if ev.Tag == TagData && ev.PackID != uuid.Nil {
			seen[ev.PackID] = struct{}{}
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	out := make([]uuid.UUID, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	slices.SortFunc(out, compareUUID)
	return out, nil
}

func (d *DiskStore) ExportCommitSST(ctx context.Context, commitID uuid.UUID, dstPath string) (keyCount int, packIDs []uuid.UUID, err error) {
	if d.closing.Load() {
		return 0, nil, ErrClosed
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, nil, ctxErr
		}
	}
	if commitID == uuid.Nil || dstPath == "" {
		return 0, nil, ErrInvalid
	}
	if mkErr := os.MkdirAll(filepath.Dir(dstPath), 0o755); mkErr != nil {
		return 0, nil, mkErr
	}

	layerID, err := d.resolveCommitEffectiveLayerID(commitID)
	if err != nil {
		return 0, nil, err
	}
	start, end := d.keys.LayerRangeBounds(layerID)
	iter, err := d.db.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = iter.Close() }()

	if !iter.First() {
		return 0, nil, nil
	}

	opts := newDiskPebbleOptions(nil, nil, 0, nil, d.logger, d.diskID)
	opts.EnsureDefaults()
	writerOpts := opts.MakeWriterOptions(pebbleLevelCount-1, exportSSTTableFormat)

	tmpPath := dstPath + ".tmp"
	f, err := vfs.Default.Create(tmpPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		return 0, nil, err
	}
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), writerOpts)
	seenPacks := make(map[uuid.UUID]struct{})

	for ; iter.Valid(); iter.Next() {
		if ctx != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				_ = w.Close()
				_ = os.Remove(tmpPath)
				return 0, nil, ctxErr
			}
		}
		k := iter.Key()
		if layerID != commitID {
			normKey := append([]byte(nil), k...)
			d.keys.setLayerID(normKey, commitID)
			k = normKey
		}
		v, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = w.Close()
			_ = os.Remove(tmpPath)
			return 0, nil, valErr
		}
		if setErr := w.Set(k, v); setErr != nil {
			_ = w.Close()
			_ = os.Remove(tmpPath)
			return 0, nil, setErr
		}
		keyCount++
		if _, _, _, extKeyErr := d.keys.DecodeLayerExtentKey(k); extKeyErr == nil {
			ev, decErr := DecodeExtentVal(v)
			if decErr != nil {
				_ = w.Close()
				_ = os.Remove(tmpPath)
				return 0, nil, decErr
			}
			if ev.Tag == TagData && ev.PackID != uuid.Nil {
				seenPacks[ev.PackID] = struct{}{}
			}
		}
	}

	if closeErr := w.Close(); closeErr != nil {
		_ = os.Remove(tmpPath)
		return 0, nil, closeErr
	}
	if renErr := os.Rename(tmpPath, dstPath); renErr != nil {
		_ = os.Remove(tmpPath)
		return 0, nil, renErr
	}
	if dirErr := syncDir(filepath.Dir(dstPath)); dirErr != nil {
		return 0, nil, dirErr
	}

	packIDs = make([]uuid.UUID, 0, len(seenPacks))
	for pid := range seenPacks {
		packIDs = append(packIDs, pid)
	}
	slices.SortFunc(packIDs, compareUUID)
	return keyCount, packIDs, nil
}

func (d *DiskStore) StageSSTBytes(raw []byte) (string, error) {
	if d.closing.Load() {
		return "", ErrClosed
	}
	if len(raw) == 0 {
		return "", ErrInvalidValue
	}
	stagingDir := d.StagingDir()
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return "", err
	}
	id, err := nextMonotonicUUIDv7()
	if err != nil {
		return "", err
	}
	dstPath := filepath.Join(stagingDir, id.String()+".sst")
	tmpPath := dstPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return "", err
	}
	if _, writeErr := f.Write(raw); writeErr != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return "", writeErr
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		return "", errors.Join(syncErr, closeErr)
	}
	if renErr := os.Rename(tmpPath, dstPath); renErr != nil {
		_ = os.Remove(tmpPath)
		return "", renErr
	}
	if dirErr := syncDir(stagingDir); dirErr != nil {
		return "", dirErr
	}
	return dstPath, nil
}

func (d *DiskStore) registerSharedPacksForLayer(layerID uuid.UUID) error {
	if d.node == nil || d.packs == nil || d.packs.sharedPool == nil || layerID == uuid.Nil {
		return nil
	}
	prefix := d.keys.LayerExtentAllPrefix(layerID)
	iter, err := d.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return err
	}
	_, localCommits := d.packs.ListPacksByTier()
	seen := make(map[uuid.UUID]struct{})
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return valErr
		}
		ev, decErr := DecodeExtentVal(val)
		if decErr != nil {
			_ = iter.Close()
			return decErr
		}
		if ev.Tag != TagData || ev.PackID == uuid.Nil {
			continue
		}
		if _, isLocal := localCommits[ev.PackID]; isLocal {
			continue
		}
		if _, isShared := d.packs.sharedPool.PackSize(ev.PackID); isShared {
			seen[ev.PackID] = struct{}{}
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return closeErr
	}
	if len(seen) == 0 {
		return nil
	}
	packIDs := make([]uuid.UUID, 0, len(seen))
	for pid := range seen {
		packIDs = append(packIDs, pid)
	}
	slices.SortFunc(packIDs, compareUUID)
	return d.node.registerDiskSharedRefs(d.diskID, packIDs)
}

func (d *DiskStore) IngestCommitSST(ctx context.Context, sstPath string, meta CommitMeta) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if meta.ID == uuid.Nil {
		return ErrInvalid
	}
	if sstPath != "" {
		if err := d.db.Ingest(ctx, []string{sstPath}); err != nil {
			_ = os.Remove(sstPath)
			return err
		}
	}
	if err := d.registerSharedPacksForLayer(meta.EffectiveLayerID()); err != nil {
		return err
	}
	if err := d.setKeySync(ctx, d.keys.MetaCommitKey(meta.ID), EncodeCommitMeta(meta)); err != nil {
		return err
	}
	d.invalidateCommitCache(meta.ID)
	return nil
}

func (d *DiskStore) ReplaceCommitSST(ctx context.Context, commitID uuid.UUID, sstPath string, meta CommitMeta) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if commitID == uuid.Nil || meta.ID != commitID {
		return ErrInvalid
	}
	var (
		hasExisting bool
		oldLayerID  uuid.UUID
	)
	if existing, getErr := readCommitMeta(d.db, d.keys, commitID); getErr == nil {
		hasExisting = true
		oldLayerID = existing.EffectiveLayerID()
	} else if !errors.Is(getErr, ErrNotFound) {
		return getErr
	}

	newLayerID := meta.EffectiveLayerID()
	start, end := d.keys.LayerRangeBounds(newLayerID)
	var paths []string
	if sstPath != "" {
		paths = []string{sstPath}
	}
	if _, err := d.db.IngestAndExcise(ctx, paths, nil, nil, pebble.KeyRange{Start: start, End: end}); err != nil {
		if sstPath != "" {
			_ = os.Remove(sstPath)
		}
		return err
	}
	if err := d.registerSharedPacksForLayer(newLayerID); err != nil {
		return err
	}
	if hasExisting && oldLayerID != newLayerID {
		batch := d.db.NewBatch()
		defer func() { _ = batch.Close() }()
		oldStart, oldEnd := d.keys.LayerRangeBounds(oldLayerID)
		if delErr := batch.DeleteRange(oldStart, oldEnd, nil); delErr != nil {
			return delErr
		}
		if setErr := batch.Set(d.keys.MetaCommitKey(meta.ID), EncodeCommitMeta(meta), nil); setErr != nil {
			return setErr
		}
		if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
			return commitErr
		}
	} else if err := d.setKeySync(ctx, d.keys.MetaCommitKey(meta.ID), EncodeCommitMeta(meta)); err != nil {
		return err
	}
	d.invalidateCommitCache(commitID)
	return nil
}

func (d *DiskStore) RemapCommitPackIDs(ctx context.Context, commitID uuid.UUID, packMap map[uuid.UUID]uuid.UUID) (bool, error) {
	if d.closing.Load() {
		return false, ErrClosed
	}
	if commitID == uuid.Nil {
		return false, ErrInvalid
	}
	if len(packMap) == 0 {
		return false, nil
	}

	layerID, err := d.resolveCommitEffectiveLayerID(commitID)
	if err != nil {
		return false, err
	}
	prefix := d.keys.LayerExtentAllPrefix(layerID)
	iter, err := d.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return false, err
	}

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	changed := false
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return false, valErr
		}
		ev, decErr := DecodeExtentVal(val)
		if decErr != nil {
			_ = iter.Close()
			return false, decErr
		}
		if ev.Tag != TagData {
			continue
		}
		newPackID, remap := packMap[ev.PackID]
		if !remap {
			continue
		}
		ev.PackID = newPackID
		enc, encErr := EncodeExtentVal(ev)
		if encErr != nil {
			_ = iter.Close()
			return false, encErr
		}
		if setErr := batch.Set(iter.Key(), enc, nil); setErr != nil {
			_ = iter.Close()
			return false, setErr
		}
		changed = true
	}
	if closeErr := iter.Close(); closeErr != nil {
		return false, closeErr
	}
	if !changed {
		return false, nil
	}
	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return false, commitErr
	}
	return true, nil
}

func (d *DiskStore) PutBranchForSync(ctx context.Context, name string, headCommitID uuid.UUID) (BranchMeta, error) {
	if d.closing.Load() {
		return BranchMeta{}, ErrClosed
	}
	if err := validateBranchName(name); err != nil {
		return BranchMeta{}, err
	}
	if headCommitID == uuid.Nil {
		return BranchMeta{}, ErrInvalid
	}

	dk := d.keys
	if _, err := readCommitMeta(d.db, dk, headCommitID); err != nil {
		return BranchMeta{}, err
	}

	nowNano := d.now().UnixNano()
	newWorkID, err := nextMonotonicUUIDv7()
	if err != nil {
		return BranchMeta{}, err
	}

	var (
		bm             BranchMeta
		oldWorkDeltaID uuid.UUID
	)
	existing, getErr := readBranchMeta(d.db, dk, name)
	switch {
	case getErr == nil:
		oldWorkDeltaID = existing.WorkDeltaID
		bm = existing
		bm.HeadCommitID = headCommitID
		bm.WorkDeltaID = newWorkID
		bm.WriterEpoch++
		bm.WorkOwnedBytes = 0
		bm.UpdatedAt = nowNano
	case errors.Is(getErr, ErrNotFound):
		bm = BranchMeta{
			Name:           name,
			HeadCommitID:   headCommitID,
			WorkDeltaID:    newWorkID,
			WriterEpoch:    1,
			WorkOwnedBytes: 0,
			CreatedAt:      nowNano,
			UpdatedAt:      nowNano,
		}
	default:
		return BranchMeta{}, getErr
	}

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if oldWorkDeltaID != uuid.Nil {
		start, end := dk.LayerRangeBounds(oldWorkDeltaID)
		if delErr := batch.DeleteRange(start, end, nil); delErr != nil {
			return BranchMeta{}, delErr
		}
	}
	if setErr := batch.Set(dk.MetaBranchKey(bm.Name), EncodeBranchMeta(bm), nil); setErr != nil {
		return BranchMeta{}, setErr
	}
	if commitErr := d.commitBatchSync(ctx, batch); commitErr != nil {
		return BranchMeta{}, commitErr
	}
	if oldWorkDeltaID != uuid.Nil && d.packs != nil {
		_ = d.packs.AbandonWorkLayer(oldWorkDeltaID)
	}
	return bm, nil
}

func (d *DiskStore) DeleteBranchForSync(ctx context.Context, name string) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if err := validateBranchName(name); err != nil {
		return err
	}
	dk := d.keys
	bm, err := readBranchMeta(d.db, dk, name)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	staleMounts, err := listAllMountsFromReader(d.db, dk, name)
	if err != nil {
		return err
	}
	d.removeBranchLock(name)

	batch := d.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if delErr := batch.Delete(dk.MetaBranchKey(name), nil); delErr != nil {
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

func (d *DiskStore) DeleteCommitForSync(ctx context.Context, commitID uuid.UUID) error {
	if d.closing.Load() {
		return ErrClosed
	}
	if commitID == uuid.Nil {
		return ErrInvalid
	}
	dk := d.keys
	cmt, err := readCommitMeta(d.db, dk, commitID)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}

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

func (d *DiskStore) ReapPendingCommitPacks(ctx context.Context, candidates []uuid.UUID) (deleted, stillLive []uuid.UUID, bytesReclaimed uint64, err error) {
	if d.closing.Load() {
		return nil, nil, 0, ErrClosed
	}
	if len(candidates) == 0 || d.packs == nil {
		return nil, nil, 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	workPacks, commitPacks := d.packs.ListPacksByTier()
	_, commitRefs, liveExternalPacks, err := d.scanLiveExtentsByTier(workPacks, commitPacks)
	if err != nil {
		return nil, nil, 0, err
	}

	seen := make(map[uuid.UUID]struct{}, len(candidates))
	var uniqueCandidates []uuid.UUID
	for _, pid := range candidates {
		if pid == uuid.Nil {
			continue
		}
		if _, dup := seen[pid]; dup {
			continue
		}
		seen[pid] = struct{}{}
		uniqueCandidates = append(uniqueCandidates, pid)
	}
	slices.SortFunc(uniqueCandidates, compareUUID)

	var deadSharedRefs []uuid.UUID
	for _, pid := range uniqueCandidates {
		if _, exists := commitPacks[pid]; !exists {
			if _, stillShared := liveExternalPacks[pid]; !stillShared {
				deadSharedRefs = append(deadSharedRefs, pid)
			} else {
				stillLive = append(stillLive, pid)
			}
			continue
		}
		if computeUniquePhysicalLiveBytes(commitRefs[pid]) == 0 {
			deleted = append(deleted, pid)
		} else {
			stillLive = append(stillLive, pid)
		}
	}

	if len(deleted) > 0 {
		if syncErr := d.SyncWAL(ctx, d.walWriteGen.Load(), d.packs.DirtyGen()); syncErr != nil {
			return nil, stillLive, 0, syncErr
		}
		bytesReclaimed, err = d.packs.DeletePacks(nil, deleted)
		if err != nil {
			return nil, stillLive, 0, err
		}
	}
	if len(deadSharedRefs) > 0 && d.node != nil {
		if relErr := d.node.removeDiskSharedRefs(d.diskID, deadSharedRefs); relErr != nil {
			return deleted, stillLive, bytesReclaimed, relErr
		}
	}
	return deleted, stillLive, bytesReclaimed, nil
}

func (d *DiskStore) PruneAndReapForGlobalGC(ctx context.Context) (commitsPruned int, packsReaped []uuid.UUID, bytesReclaimed uint64, err error) {
	if d.closing.Load() {
		return 0, nil, 0, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	commitsPruned, _, err = d.pruneMetadataDuringExclusiveGC(ctx, true)
	if err != nil {
		return 0, nil, 0, err
	}

	if barrierErr := d.syncPacksForBarrier("global_gc_pre_seal"); barrierErr != nil {
		return commitsPruned, nil, 0, barrierErr
	}
	if sealErr := d.packs.SealAllWorkWriters(); sealErr != nil {
		return commitsPruned, nil, 0, sealErr
	}

	workPacks, commitPacks := d.packs.ListPacksByTier()
	_, commitRefs, liveExternalPacks, err := d.scanLiveExtentsByTier(workPacks, commitPacks)
	if err != nil {
		return commitsPruned, nil, 0, err
	}

	packsReaped = reapDeadCommitPacks(commitPacks, commitRefs, nil)
	if len(packsReaped) > 0 {
		if syncErr := d.SyncWAL(ctx, d.walWriteGen.Load(), d.packs.DirtyGen()); syncErr != nil {
			return commitsPruned, nil, 0, syncErr
		}
		bytesReclaimed, err = d.packs.DeletePacks(nil, packsReaped)
		if err != nil {
			return commitsPruned, nil, 0, err
		}
	}
	if d.node != nil {
		if _, relErr := d.node.reconcileDiskSharedRefs(d.diskID, liveExternalPacks); relErr != nil {
			return commitsPruned, packsReaped, bytesReclaimed, relErr
		}
	}
	return commitsPruned, packsReaped, bytesReclaimed, nil
}
