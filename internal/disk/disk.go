package disk

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

const defaultLatchedBarrierBackoff = 100 * time.Millisecond

type commitCacheEntry struct {
	parentID uuid.UUID
	layerID  uuid.UUID
}

type DiskStore struct {
	node        *NodeStore
	diskID      uuid.UUID
	keys        diskKeys
	dir         string
	db          *pebble.DB
	packs       *PackStore
	pebbleHooks *diskPebbleHooks
	logger      *slog.Logger
	now         func() time.Time
	blockSize   uint32

	metaMu            sync.RWMutex
	meta              DiskMeta
	usedBytes         atomic.Uint64
	usedInodes        atomic.Uint64
	maxInodesOverride atomic.Uint64

	inoAlloc *nodeInoAllocator

	branchLocksMu sync.Mutex
	branchLocks   map[string]*branchLockEntry

	commitCacheMu  sync.RWMutex
	commitCache    map[uuid.UUID]commitCacheEntry
	commitCacheGen atomic.Uint64

	branchRegMu sync.RWMutex

	syncGate           sync.RWMutex
	syncSem            chan struct{}
	walWriteGen        atomic.Uint64
	walSyncedGen       atomic.Uint64
	syncErr            atomic.Pointer[error]
	syncBarrierBackoff atomic.Int64

	hasGarbage            atomic.Bool
	mutatedForGC          atomic.Bool
	bgErrCount            atomic.Uint64
	bgErrAfterLatchLogged atomic.Bool

	beforeMergeExecHook  func(sourceBranch, targetBranch string) error
	beforeCommitExecHook func(branch string) error
	beforeForkExecHook   func(srcBranch, newBranch string) error
	onDirVisitedHook     func(dirIno uint64)
	walCommitHook        func(sync bool)

	closeCh     chan struct{}
	closeChOnce sync.Once
	closing     atomic.Bool
}

func validateDiskName(name string) error {
	if len(name) > MaxFileNameBytes || strings.ContainsRune(name, '\x00') {
		return ErrInvalid
	}
	return nil
}

func (d *DiskStore) signalCloseCh() {
	d.closeChOnce.Do(func() {
		if d.closeCh != nil {
			close(d.closeCh)
		}
	})
}

func (d *DiskStore) markHasGCGarbage() {
	d.hasGarbage.Store(true)
	d.mutatedForGC.Store(true)
}

func (d *DiskStore) markMutatedForGC() {
	d.mutatedForGC.Store(true)
}

func (d *DiskStore) hasGCGarbage() bool {
	return d.hasGarbage.Load()
}

type branchLockEntry struct {
	mu      sync.Mutex
	removed bool
}

func (d *DiskStore) acquireBranchLock(branch string) (*sync.Mutex, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	if branch == "" {
		return nil, ErrInvalid
	}
	for {
		d.branchLocksMu.Lock()
		if d.closing.Load() {
			d.branchLocksMu.Unlock()
			return nil, ErrClosed
		}
		entry := d.branchLocks[branch]
		d.branchLocksMu.Unlock()

		if entry == nil {
			if _, err := d.GetBranch(branch); err != nil {
				return nil, err
			}
			d.branchLocksMu.Lock()
			if d.closing.Load() {
				d.branchLocksMu.Unlock()
				return nil, ErrClosed
			}
			entry = d.branchLocks[branch]
			if entry == nil {
				entry = &branchLockEntry{}
				d.branchLocks[branch] = entry
			}
			d.branchLocksMu.Unlock()
		}

		entry.mu.Lock()
		if d.closing.Load() {
			entry.mu.Unlock()
			return nil, ErrClosed
		}
		if entry.removed {
			entry.mu.Unlock()
			continue
		}
		return &entry.mu, nil
	}
}

func (d *DiskStore) removeBranchLock(branch string) {
	d.branchLocksMu.Lock()
	entry, ok := d.branchLocks[branch]
	if ok {
		delete(d.branchLocks, branch)
	}
	d.branchLocksMu.Unlock()
	if ok {
		entry.mu.Lock()
		entry.removed = true
		entry.mu.Unlock()
	}
}

func (d *DiskStore) newReadSnapshot() (snap *pebble.Snapshot, snapGen uint64) {
	snapGen = d.commitCacheGen.Load()
	return d.db.NewSnapshot(), snapGen
}

func (d *DiskStore) closeResources(onDetached func()) error {
	d.closing.Store(true)
	d.signalCloseCh()

	d.branchRegMu.Lock()
	d.branchLocksMu.Lock()
	locks := make([]*branchLockEntry, 0, len(d.branchLocks))
	for name, entry := range d.branchLocks {
		locks = append(locks, entry)
		delete(d.branchLocks, name)
	}
	d.branchLocksMu.Unlock()
	for _, entry := range locks {
		entry.mu.Lock()
		entry.removed = true
		entry.mu.Unlock()
	}
	if d.syncSem != nil {
		d.syncSem <- struct{}{}
		defer func() { <-d.syncSem }()
	}
	var packErr error
	if d.packs != nil {
		if d.latchedSyncErr() != nil {
			packErr = d.packs.CloseSkipFlush()
		} else {
			packErr = d.packs.Close()
		}
	}
	if onDetached != nil {
		onDetached()
	}
	d.branchRegMu.Unlock()
	return packErr
}

func (d *DiskStore) recoverUsedBytes() error {
	total, err := computeColdUsedBytes(d.db, d.keys)
	if err != nil {
		return err
	}
	d.usedBytes.Store(total)
	return nil
}

func (d *DiskStore) recoverUsedInodes() error {
	total, err := computeColdUsedInodes(d.db, d.keys)
	if err != nil {
		return err
	}
	d.usedInodes.Store(total)
	return nil
}

func computeColdUsedBytes(r pebbleReader, dk diskKeys) (uint64, error) {
	branches, err := listBranchesFromReader(r, dk)
	if err != nil {
		return 0, err
	}
	commits, err := listCommitsFromReader(r, dk)
	if err != nil {
		return 0, err
	}
	var total uint64
	for _, b := range branches {
		total += b.WorkOwnedBytes
	}
	for _, c := range commits {
		total += c.OwnedBytes
	}
	return total, nil
}

func computeColdUsedInodes(r pebbleReader, dk diskKeys) (uint64, error) {
	branches, err := listBranchesFromReader(r, dk)
	if err != nil {
		return 0, err
	}
	commits, err := listCommitsFromReader(r, dk)
	if err != nil {
		return 0, err
	}
	seenLayers := make(map[uuid.UUID]struct{}, len(branches)+len(commits))
	layerIDs := make([]uuid.UUID, 0, len(branches)+len(commits))
	for _, b := range branches {
		if b.WorkDeltaID != uuid.Nil {
			if _, ok := seenLayers[b.WorkDeltaID]; !ok {
				seenLayers[b.WorkDeltaID] = struct{}{}
				layerIDs = append(layerIDs, b.WorkDeltaID)
			}
		}
	}
	for _, c := range commits {
		lid := c.EffectiveLayerID()
		if lid != uuid.Nil {
			if _, ok := seenLayers[lid]; !ok {
				seenLayers[lid] = struct{}{}
				layerIDs = append(layerIDs, lid)
			}
		}
	}
	liveInos := make(map[uint64]struct{})
	for _, lid := range layerIDs {
		prefix := dk.LayerInodePrefix(lid)
		iter, iterErr := r.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: PrefixUpperBound(prefix),
		})
		if iterErr != nil {
			return 0, iterErr
		}
		for iter.First(); iter.Valid(); iter.Next() {
			_, ino, keyErr := dk.DecodeLayerInodeKey(iter.Key())
			if keyErr != nil {
				_ = iter.Close()
				return 0, keyErr
			}
			val, valErr := iter.ValueAndErr()
			if valErr != nil {
				_ = iter.Close()
				return 0, valErr
			}
			tag, _, envErr := DecodeEnvelope(val)
			if envErr != nil {
				_ = iter.Close()
				return 0, envErr
			}
			if tag == TagLive {
				liveInos[ino] = struct{}{}
			}
		}
		if closeErr := iter.Close(); closeErr != nil {
			return 0, closeErr
		}
	}
	return uint64(len(liveInos)), nil
}

func (d *DiskStore) UsedBytes() uint64 {
	return d.usedBytes.Load()
}

func (d *DiskStore) UsedInodes() uint64 {
	return d.usedInodes.Load()
}

func (d *DiskStore) MaxInodes() uint64 {
	d.metaMu.RLock()
	meta := d.meta
	d.metaMu.RUnlock()
	if meta.Kind == KindRootFS {
		return 0
	}
	if ov := d.maxInodesOverride.Load(); ov > 0 {
		return ov
	}
	return DeriveMaxInodes(meta.MaxBytes)
}

func (d *DiskStore) SetMaxInodes(limit uint64) {
	d.maxInodesOverride.Store(limit)
}

func (d *DiskStore) PackPhysicalBytes() uint64 {
	if d.packs == nil {
		return 0
	}
	return d.packs.PhysicalBytes()
}

func (d *DiskStore) reserveQuota(delta uint64) error {
	if delta == 0 {
		return nil
	}
	d.metaMu.RLock()
	maxB := d.meta.MaxBytes
	for {
		cur := d.usedBytes.Load()
		if maxB > 0 && (cur > maxB || delta > maxB-cur) {
			d.metaMu.RUnlock()
			return ErrNoSpace
		}
		if d.usedBytes.CompareAndSwap(cur, cur+delta) {
			d.metaMu.RUnlock()
			return nil
		}
	}
}

func (d *DiskStore) releaseQuota(delta uint64) {
	if delta == 0 {
		return
	}
	for {
		cur := d.usedBytes.Load()
		next := saturatingSub(cur, delta)
		if d.usedBytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (d *DiskStore) reserveInodes(delta uint64) error {
	if delta == 0 {
		return nil
	}
	d.metaMu.RLock()
	var maxI uint64
	if d.meta.Kind != KindRootFS {
		if ov := d.maxInodesOverride.Load(); ov > 0 {
			maxI = ov
		} else {
			maxI = DeriveMaxInodes(d.meta.MaxBytes)
		}
	}
	for {
		cur := d.usedInodes.Load()
		if maxI > 0 && (cur > maxI || delta > maxI-cur) {
			d.metaMu.RUnlock()
			return ErrNoSpace
		}
		if d.usedInodes.CompareAndSwap(cur, cur+delta) {
			d.metaMu.RUnlock()
			return nil
		}
	}
}

func (d *DiskStore) releaseInodes(delta uint64) {
	if delta == 0 {
		return
	}
	for {
		cur := d.usedInodes.Load()
		next := saturatingSub(cur, delta)
		if d.usedInodes.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (d *DiskStore) allocIno() (uint64, error) {
	if d.inoAlloc == nil {
		return 0, ErrClosed
	}
	return d.inoAlloc.Alloc()
}

func isRealSyncIOError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrClosed) {
		return false
	}
	return true
}

func (d *DiskStore) latchedSyncErr() error {
	if ptr := d.syncErr.Load(); ptr != nil {
		return *ptr
	}
	return nil
}

func (d *DiskStore) latchSyncErr(source string, err error) {
	if !isRealSyncIOError(err) {
		return
	}
	if d.node != nil {
		d.node.packSyncErrorsTotal.Add(1)
	}
	errCopy := err
	if d.syncErr.CompareAndSwap(nil, &errCopy) {
		if d.logger != nil {
			d.logger.Error("disk pack sync error latched",
				"disk_id", d.diskID.String(),
				"source", source,
				"error", err,
			)
		}
	}
}

func (d *DiskStore) onPebbleBackgroundError(err error) {
	if err == nil {
		return
	}
	d.bgErrCount.Add(1)
	if d.latchedSyncErr() != nil && d.bgErrAfterLatchLogged.Swap(true) {
		return
	}
	if d.logger != nil {
		d.logger.Error("pebble background error",
			"disk_id", d.diskID.String(),
			"error", err,
		)
	}
}

func (d *DiskStore) waitLatchedBackoff() {
	if d.closing.Load() {
		return
	}
	delay := time.Duration(d.syncBarrierBackoff.Load())
	if delay <= 0 {
		delay = defaultLatchedBarrierBackoff
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	if d.closeCh != nil {
		select {
		case <-d.closeCh:
		case <-timer.C:
		}
		return
	}
	<-timer.C
}

func (d *DiskStore) advanceWalSyncedGen(target uint64) {
	for {
		cur := d.walSyncedGen.Load()
		if cur >= target {
			return
		}
		if d.walSyncedGen.CompareAndSwap(cur, target) {
			return
		}
	}
}

func (d *DiskStore) invokeWALCommitHooks(isSync bool) {
	if d.walCommitHook != nil {
		d.walCommitHook(isSync)
	}
	if d.node != nil && d.node.walCommitHook != nil {
		d.node.walCommitHook(isSync)
	}
}

func (d *DiskStore) isTargetSynced(targetWalGen, targetPackGen uint64) bool {
	if d.walSyncedGen.Load() < targetWalGen {
		return false
	}
	if d.packs != nil && d.packs.SyncedGen() < targetPackGen {
		return false
	}
	return true
}

func (d *DiskStore) syncPacksForBarrier(source string) error {
	if err := d.latchedSyncErr(); err != nil {
		return err
	}
	if d.packs == nil || !d.packs.hasDirty() {
		return nil
	}
	if err := d.packs.SyncActive(context.Background()); err != nil {
		d.latchSyncErr(source, err)
		return err
	}
	return nil
}

func (d *DiskStore) syncPacksForBarrierFromVFS(source string) error {
	if err := d.latchedSyncErr(); err != nil {
		d.waitLatchedBackoff()
		return err
	}
	if d.packs == nil || !d.packs.hasDirty() {
		return nil
	}
	if err := d.packs.SyncActive(context.Background()); err != nil {
		d.latchSyncErr(source, err)
		return err
	}
	return nil
}

func (d *DiskStore) commitBatchNoSync(batch *pebble.Batch) error {
	d.syncGate.RLock()
	defer d.syncGate.RUnlock()
	d.invokeWALCommitHooks(false)
	if err := batch.Commit(pebble.NoSync); err != nil {
		return err
	}
	d.walWriteGen.Add(1)
	d.markMutatedForGC()
	return nil
}

func (d *DiskStore) runWithSyncBarrier(ctx context.Context, op func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := d.latchedSyncErr(); err != nil {
		return err
	}

	select {
	case d.syncSem <- struct{}{}:
		defer func() { <-d.syncSem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	if err := d.latchedSyncErr(); err != nil {
		return err
	}
	if err := d.syncPacksForBarrier("sync_barrier"); err != nil {
		return err
	}

	d.syncGate.Lock()
	defer d.syncGate.Unlock()

	if err := d.syncPacksForBarrier("sync_barrier"); err != nil {
		return err
	}
	d.invokeWALCommitHooks(true)
	if err := op(); err != nil {
		return err
	}
	if err := d.latchedSyncErr(); err != nil {
		return err
	}
	gen := d.walWriteGen.Add(1)
	d.advanceWalSyncedGen(gen)
	d.markMutatedForGC()
	return nil
}

func (d *DiskStore) SyncWAL(ctx context.Context, targetWalGen, targetPackGen uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.closing.Load() {
		return ErrClosed
	}
	if err := d.latchedSyncErr(); err != nil {
		return err
	}
	if d.isTargetSynced(targetWalGen, targetPackGen) {
		return nil
	}

	select {
	case d.syncSem <- struct{}{}:
		defer func() { <-d.syncSem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	if err := d.latchedSyncErr(); err != nil {
		return err
	}
	if d.closing.Load() {
		return ErrClosed
	}
	if d.isTargetSynced(targetWalGen, targetPackGen) {
		return nil
	}

	if err := d.syncPacksForBarrier("sync_wal"); err != nil {
		return err
	}

	d.syncGate.Lock()
	snapGen := d.walWriteGen.Load()
	if err := d.syncPacksForBarrier("sync_wal"); err != nil {
		d.syncGate.Unlock()
		return err
	}
	d.invokeWALCommitHooks(true)
	if err := d.db.LogData(nil, pebble.Sync); err != nil {
		d.syncGate.Unlock()
		d.latchSyncErr("sync_wal_logdata", err)
		return err
	}
	if err := d.latchedSyncErr(); err != nil {
		d.syncGate.Unlock()
		return err
	}
	d.advanceWalSyncedGen(snapGen)
	d.syncGate.Unlock()
	return nil
}

func (d *DiskStore) Sync(ctx context.Context) error {
	if d.closing.Load() {
		return ErrClosed
	}
	targetWalGen := d.walWriteGen.Load()
	var targetPackGen uint64
	if d.packs != nil {
		targetPackGen = d.packs.DirtyGen()
	}
	return d.SyncWAL(ctx, targetWalGen, targetPackGen)
}

func (d *DiskStore) commitBatchSync(ctx context.Context, batch *pebble.Batch) error {
	return d.runWithSyncBarrier(ctx, func() error {
		return batch.Commit(pebble.Sync)
	})
}

func (d *DiskStore) setKeySync(ctx context.Context, key, val []byte) error {
	return d.runWithSyncBarrier(ctx, func() error {
		return d.db.Set(key, val, pebble.Sync)
	})
}

func (d *DiskStore) deleteKeySync(ctx context.Context, key []byte) error {
	return d.runWithSyncBarrier(ctx, func() error {
		return d.db.Delete(key, pebble.Sync)
	})
}

func (d *DiskStore) DiskMeta() DiskMeta {
	d.metaMu.RLock()
	defer d.metaMu.RUnlock()
	return d.meta
}

func (d *DiskStore) DiskID() uuid.UUID {
	return d.diskID
}

func (d *DiskStore) StagingDir() string {
	return filepath.Join(d.dir, "staging")
}

func (d *DiskStore) Packs() *PackStore {
	return d.packs
}

func (d *DiskStore) RefreshAfterSync() error {
	if d.closing.Load() {
		return ErrClosed
	}
	meta, err := readDiskMeta(d.db, d.keys)
	if err != nil {
		return err
	}
	d.metaMu.Lock()
	d.meta = meta
	d.metaMu.Unlock()

	d.commitCacheMu.Lock()
	clear(d.commitCache)
	d.commitCacheGen.Add(1)
	d.commitCacheMu.Unlock()

	if err := d.recoverUsedBytes(); err != nil {
		return err
	}
	return d.recoverUsedInodes()
}

func (d *DiskStore) UpdateDiskMeta(ctx context.Context, name *string, maxBytes *uint64) (DiskMeta, error) {
	if d.closing.Load() {
		return DiskMeta{}, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskMeta{}, err
		}
	}
	if name == nil && maxBytes == nil {
		return DiskMeta{}, ErrInvalid
	}
	if name != nil {
		if err := validateDiskName(*name); err != nil {
			return DiskMeta{}, err
		}
	}
	if maxBytes != nil {
		if *maxBytes == 0 || *maxBytes > math.MaxInt64 {
			return DiskMeta{}, ErrInvalid
		}
	}

	d.metaMu.Lock()
	defer d.metaMu.Unlock()

	if d.closing.Load() {
		return DiskMeta{}, ErrClosed
	}
	if maxBytes != nil {
		if *maxBytes < d.UsedBytes() {
			return DiskMeta{}, ErrQuotaShrinkBelowUsed
		}
		if d.meta.Kind != KindRootFS && d.maxInodesOverride.Load() == 0 && DeriveMaxInodes(*maxBytes) < d.UsedInodes() {
			return DiskMeta{}, ErrQuotaShrinkBelowUsed
		}
	}

	metaCopy := d.meta
	if name != nil {
		metaCopy.Name = *name
	}
	if maxBytes != nil {
		metaCopy.MaxBytes = *maxBytes
	}
	metaCopy.UpdatedAt = d.now().UnixNano()

	if err := d.setKeySync(ctx, d.keys.MetaDiskKey(), EncodeDiskMeta(metaCopy)); err != nil {
		return DiskMeta{}, err
	}
	d.meta = metaCopy
	return metaCopy, nil
}

func (d *DiskStore) SetSyncBound(ctx context.Context, bound bool) (DiskMeta, error) {
	if d.closing.Load() {
		return DiskMeta{}, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskMeta{}, err
		}
	}

	d.metaMu.Lock()
	defer d.metaMu.Unlock()

	if d.closing.Load() {
		return DiskMeta{}, ErrClosed
	}
	if d.meta.SyncBound == bound && bound {
		return d.meta, nil
	}

	metaCopy := d.meta
	if d.meta.SyncBound != bound {
		metaCopy.SyncBound = bound
		metaCopy.UpdatedAt = d.now().UnixNano()
	}

	if bound {
		if err := d.setKeySync(ctx, d.keys.MetaDiskKey(), EncodeDiskMeta(metaCopy)); err != nil {
			return DiskMeta{}, err
		}
	} else {
		batch := d.db.NewBatch()
		defer func() { _ = batch.Close() }()
		if d.meta.SyncBound != bound {
			if err := batch.Set(d.keys.MetaDiskKey(), EncodeDiskMeta(metaCopy), nil); err != nil {
				return DiskMeta{}, err
			}
		}
		if err := batch.Delete(d.keys.MetaSyncStateKey(), nil); err != nil {
			return DiskMeta{}, err
		}
		if err := d.commitBatchSync(ctx, batch); err != nil {
			return DiskMeta{}, err
		}
	}
	d.meta = metaCopy
	return metaCopy, nil
}

func (d *DiskStore) GetBranch(name string) (BranchMeta, error) {
	if d.closing.Load() {
		return BranchMeta{}, ErrClosed
	}
	if name == "" {
		return BranchMeta{}, ErrInvalid
	}
	val, closer, err := d.db.Get(d.keys.MetaBranchKey(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return BranchMeta{}, ErrNotFound
	}
	if err != nil {
		return BranchMeta{}, err
	}
	meta, decErr := DecodeBranchMeta(val)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return BranchMeta{}, errors.Join(decErr, closeErr)
	}
	return meta, nil
}

func (d *DiskStore) ListBranches() ([]BranchMeta, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	return listBranchesFromReader(d.db, d.keys)
}

func listBranchesFromReader(r pebbleReader, dk diskKeys) ([]BranchMeta, error) {
	prefix := dk.MetaBranchPrefix()
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	var out []BranchMeta
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return nil, valErr
		}
		meta, decErr := DecodeBranchMeta(val)
		if decErr != nil {
			_ = iter.Close()
			return nil, decErr
		}
		out = append(out, meta)
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	slices.SortFunc(out, func(a, b BranchMeta) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

func (d *DiskStore) ListCommits() ([]CommitMeta, error) {
	if d.closing.Load() {
		return nil, ErrClosed
	}
	return listCommitsFromReader(d.db, d.keys)
}

func listCommitsFromReader(r pebbleReader, dk diskKeys) ([]CommitMeta, error) {
	prefix := dk.MetaCommitPrefix()
	iter, err := r.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return nil, err
	}
	var out []CommitMeta
	for iter.First(); iter.Valid(); iter.Next() {
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return nil, valErr
		}
		meta, decErr := DecodeCommitMeta(val)
		if decErr != nil {
			_ = iter.Close()
			return nil, decErr
		}
		out = append(out, meta)
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	slices.SortFunc(out, func(a, b CommitMeta) int {
		return compareUUID(b.ID, a.ID)
	})
	return out, nil
}

func readDiskMeta(r pebbleReader, dk diskKeys) (DiskMeta, error) {
	val, closer, err := r.Get(dk.MetaDiskKey())
	if errors.Is(err, pebble.ErrNotFound) {
		return DiskMeta{}, ErrNotFound
	}
	if err != nil {
		return DiskMeta{}, err
	}
	meta, decErr := DecodeDiskMeta(val)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return DiskMeta{}, errors.Join(decErr, closeErr)
	}
	return meta, nil
}

func (d *DiskStore) SnapshotControlMeta(now time.Time) (ControlSnapshot, error) {
	if d.closing.Load() {
		return ControlSnapshot{}, ErrClosed
	}
	if now.IsZero() {
		now = d.now()
	}

	snap := d.db.NewSnapshot()
	defer func() { _ = snap.Close() }()

	dk := d.keys
	usedBytes := d.UsedBytes()
	usedInodes := d.UsedInodes()
	maxInodes := d.MaxInodes()
	diskMeta, err := readDiskMeta(snap, dk)
	if err != nil {
		return ControlSnapshot{}, err
	}
	branches, err := listBranchesFromReader(snap, dk)
	if err != nil {
		return ControlSnapshot{}, err
	}
	commits, err := listCommitsFromReader(snap, dk)
	if err != nil {
		return ControlSnapshot{}, err
	}
	mounts, err := listActiveMountsFromReader(snap, dk, "", now.UnixNano())
	if err != nil {
		return ControlSnapshot{}, err
	}
	return ControlSnapshot{
		Disk:       diskMeta,
		UsedBytes:  usedBytes,
		UsedInodes: usedInodes,
		MaxInodes:  maxInodes,
		Branches:   branches,
		Commits:    commits,
		Mounts:     mounts,
	}, nil
}

func (d *DiskStore) GetCommit(commitID uuid.UUID) (CommitMeta, error) {
	if d.closing.Load() {
		return CommitMeta{}, ErrClosed
	}
	if commitID == uuid.Nil {
		return CommitMeta{}, ErrInvalid
	}
	val, closer, err := d.db.Get(d.keys.MetaCommitKey(commitID))
	if errors.Is(err, pebble.ErrNotFound) {
		return CommitMeta{}, ErrNotFound
	}
	if err != nil {
		return CommitMeta{}, err
	}
	meta, decErr := DecodeCommitMeta(val)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return CommitMeta{}, errors.Join(decErr, closeErr)
	}
	return meta, nil
}

type DiskMetricsSnapshot struct {
	UsedBytes         uint64
	PackPhysicalBytes uint64
	Inodes            uint64
	Pebble            *pebble.Metrics
}

func (d *DiskStore) MetricsSnapshot() DiskMetricsSnapshot {
	if d.closing.Load() {
		return DiskMetricsSnapshot{}
	}

	var pm *pebble.Metrics
	if d.db != nil && !d.closing.Load() {
		pm = d.db.Metrics()
	}
	return DiskMetricsSnapshot{
		UsedBytes:         d.UsedBytes(),
		PackPhysicalBytes: d.PackPhysicalBytes(),
		Inodes:            d.UsedInodes(),
		Pebble:            pm,
	}
}

func (d *DiskStore) StatFS(_ context.Context) (StatFSResult, error) {
	if err := d.requireWorkspace("StatFS"); err != nil {
		return StatFSResult{}, err
	}
	return d.buildStatFS(d.UsedInodes(), d.UsedBytes())
}

func (d *DiskStore) StatFSBranch(_ context.Context, branch string) (StatFSResult, error) {
	if d.closing.Load() {
		return StatFSResult{}, ErrClosed
	}
	if err := d.requireWorkspace("StatFSBranch"); err != nil {
		return StatFSResult{}, err
	}
	if err := validateBranchName(branch); err != nil {
		return StatFSResult{}, err
	}
	if _, err := readBranchMeta(d.db, d.keys, branch); err != nil {
		return StatFSResult{}, err
	}
	return d.buildStatFS(d.UsedInodes(), d.UsedBytes())
}

func (d *DiskStore) buildStatFS(usedInodes, diskUsedBytes uint64) (StatFSResult, error) {
	if d.closing.Load() {
		return StatFSResult{}, ErrClosed
	}
	total := d.DiskMeta().MaxBytes
	avail := saturatingSub(total, diskUsedBytes)
	maxInodes := d.MaxInodes()
	ffree := saturatingSub(maxInodes, usedInodes)

	const blockSz = uint64(DefaultStatFSBlockSize)
	blocks := total / blockSz
	if blocks == 0 && total > 0 {
		blocks = 1
	}
	var usedBlocks uint64
	if diskUsedBytes > 0 {
		usedBlocks = (diskUsedBytes-1)/blockSz + 1
	}
	bfree := saturatingSub(blocks, usedBlocks)
	bavail := min(bfree, avail/blockSz)

	return StatFSResult{
		TotalBytes: total,
		UsedBytes:  diskUsedBytes,
		AvailBytes: avail,
		Bsize:      DefaultStatFSBlockSize,
		Frsize:     DefaultStatFSBlockSize,
		Blocks:     blocks,
		Bfree:      bfree,
		Bavail:     bavail,
		Files:      maxInodes,
		Ffree:      ffree,
		Namelen:    MaxFileNameBytes,
	}, nil
}
