package disk

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	defaultMaxOpenReadPacks  = 64
	defaultMaxOpenWritePacks = 32
)

type packTier uint8

const (
	packTierWork packTier = iota + 1
	packTierCommit
)

type packReadHandle struct {
	file     *os.File
	refs     atomic.Int32
	accessed atomic.Bool
}

func (h *packReadHandle) acquire() bool {
	for {
		cur := h.refs.Load()
		if cur <= 0 {
			return false
		}
		if h.refs.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (h *packReadHandle) release() {
	_ = h.releaseWithErr()
}

func (h *packReadHandle) releaseWithErr() error {
	if h.refs.Add(-1) == 0 {
		return h.file.Close()
	}
	return nil
}

type workPackWriter struct {
	workLayerID uint64
	packID      uint64
	handle      *packReadHandle
	offset      uint32
	lastUsedSeq uint64
}

type dirtyPackSnap struct {
	packID uint64
	handle *packReadHandle
}

type PackStore struct {
	dir               string
	workDir           string
	commitDir         string
	maxPackSize       uint32
	maxOpenReadPacks  int
	maxOpenWritePacks int

	syncMu sync.Mutex

	packMu             sync.Mutex
	closed             bool
	nextPackID         uint64
	writeSeq           uint64
	openWriteFDs       int
	workWriters        map[uint64]*workPackWriter
	workLayerPacks     map[uint64][]uint64
	workPacks          map[uint64]uint64
	commitPacks        map[uint64]uint64
	dirtyGen           uint64
	syncedGen          uint64
	dirtyGenAtomic     atomic.Uint64
	syncedGenAtomic    atomic.Uint64
	dirtyWorkPacks     map[uint64]uint64
	dirtyWorkDirGen    uint64
	dirtyCommitDirGen  uint64
	dirtyAtomic        atomic.Bool
	totalPhysicalBytes uint64
	atomicPhysical     atomic.Uint64

	syncFileHook   func(packID uint64) error
	syncDirHook    func(dir string) error
	removePackHook func(packID uint64) error
	onDirty        func()

	filesMu            sync.RWMutex
	activeWriteHandles map[uint64]*packReadHandle
	readFiles          map[uint64]*packReadHandle
	readClock          []uint64
	readClockIdx       map[uint64]int
	readClockHand      int
	closedFiles        bool

	closeDone chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func newPackStore(dir string, maxPackSize uint32, onDirty func()) (*PackStore, error) {
	workDir := filepath.Join(dir, "work")
	commitDir := filepath.Join(dir, "commit")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(commitDir, 0o755); err != nil {
		return nil, err
	}
	p := &PackStore{
		dir:                dir,
		workDir:            workDir,
		commitDir:          commitDir,
		maxPackSize:        maxPackSize,
		onDirty:            onDirty,
		workWriters:        make(map[uint64]*workPackWriter),
		workLayerPacks:     make(map[uint64][]uint64),
		workPacks:          make(map[uint64]uint64),
		commitPacks:        make(map[uint64]uint64),
		dirtyWorkPacks:     make(map[uint64]uint64),
		activeWriteHandles: make(map[uint64]*packReadHandle),
		readFiles:          make(map[uint64]*packReadHandle),
		readClockIdx:       make(map[uint64]int),
		closeDone:          make(chan struct{}),
	}
	if err := p.recoverExistingPacks(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *PackStore) recoverTierDir(dir string, dest map[uint64]uint64) (uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	var maxID uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rmErr := os.Remove(filepath.Join(dir, name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return 0, rmErr
			}
			continue
		}
		if !strings.HasSuffix(name, ".pack") {
			continue
		}
		packID, parseErr := parsePackID(name)
		if parseErr != nil || packID == 0 {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return 0, infoErr
		}
		sz := uint64(max(info.Size(), 0))
		dest[packID] = sz
		p.totalPhysicalBytes += sz
		if packID > maxID {
			maxID = packID
		}
	}
	return maxID, nil
}

func (p *PackStore) recoverExistingPacks() error {
	maxWork, err := p.recoverTierDir(p.workDir, p.workPacks)
	if err != nil {
		return err
	}
	maxCommit, err := p.recoverTierDir(p.commitDir, p.commitPacks)
	if err != nil {
		return err
	}
	p.nextPackID = max(maxWork, maxCommit) + 1
	p.atomicPhysical.Store(p.totalPhysicalBytes)
	return nil
}

func sumPackDirBytes(packsDir string) uint64 {
	var total uint64
	for _, sub := range []string{"work", "commit"} {
		entries, err := os.ReadDir(filepath.Join(packsDir, sub))
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".pack") {
				continue
			}
			info, infoErr := entry.Info()
			if infoErr != nil {
				continue
			}
			total += uint64(max(info.Size(), 0))
		}
	}
	return total
}

func (p *PackStore) Close() error {
	return p.closeInternal(true)
}

func (p *PackStore) CloseSkipFlush() error {
	return p.closeInternal(false)
}

func (p *PackStore) closeInternal(flushDirty bool) error {
	p.closeOnce.Do(func() {
		defer close(p.closeDone)

		p.packMu.Lock()
		p.closed = true
		p.packMu.Unlock()

		var flushErr error
		if flushDirty {
			flushErr = p.flushAllOnClose()
		}

		p.packMu.Lock()
		closeErr := p.closeAllWorkWritersLocked()
		p.packMu.Unlock()

		p.filesMu.Lock()
		p.closedFiles = true
		for id := range p.readFiles {
			p.removeReadFileLocked(id)
		}
		p.filesMu.Unlock()

		p.closeErr = errors.Join(flushErr, closeErr)
	})
	return p.closeErr
}

func (p *PackStore) openReadPackLimit() int {
	if p.maxOpenReadPacks > 0 {
		return p.maxOpenReadPacks
	}
	return defaultMaxOpenReadPacks
}

func (p *PackStore) openWritePackLimit() int {
	if p.maxOpenWritePacks > 0 {
		return p.maxOpenWritePacks
	}
	return defaultMaxOpenWritePacks
}

func (p *PackStore) maxExtentChunkSize() uint32 {
	return min(MaxExtentSize, p.maxPackSize)
}

func (p *PackStore) PhysicalBytes() uint64 {
	return p.atomicPhysical.Load()
}

func (p *PackStore) OpenWriteFDCount() int {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	return p.openWriteFDs
}

func (p *PackStore) workPackPath(packID uint64) string {
	return packFilePath(p.workDir, packID)
}

func (p *PackStore) commitPackPath(packID uint64) string {
	return packFilePath(p.commitDir, packID)
}

func (p *PackStore) tierDir(tier packTier) string {
	if tier == packTierCommit {
		return p.commitDir
	}
	return p.workDir
}

func (p *PackStore) releaseWorkWriterHandleLocked(w *workPackWriter) error {
	if w == nil || w.handle == nil {
		return nil
	}
	old := w.handle
	w.handle = nil
	if p.openWriteFDs > 0 {
		p.openWriteFDs--
	}
	p.filesMu.Lock()
	if p.activeWriteHandles[w.packID] == old {
		delete(p.activeWriteHandles, w.packID)
	}
	p.filesMu.Unlock()
	return old.releaseWithErr()
}

func (p *PackStore) closeAllWorkWritersLocked() error {
	var errs []error
	for lid, w := range p.workWriters {
		if err := p.releaseWorkWriterHandleLocked(w); err != nil {
			errs = append(errs, err)
		}
		delete(p.workWriters, lid)
	}
	p.updateDirtyAtomic()
	return errors.Join(errs...)
}

func (p *PackStore) evictLRUWriteFDLocked(excludeLayerID uint64) error {
	limit := p.openWritePackLimit()
	for p.openWriteFDs >= limit {
		var victim *workPackWriter
		for lid, w := range p.workWriters {
			if lid == excludeLayerID || w.handle == nil {
				continue
			}
			if victim == nil || w.lastUsedSeq < victim.lastUsedSeq {
				victim = w
			}
		}
		if victim == nil {
			break
		}
		if err := p.releaseWorkWriterHandleLocked(victim); err != nil {
			return err
		}
	}
	return nil
}

func (p *PackStore) openNextWorkPackLocked(workLayerID uint64) (*workPackWriter, error) {
	if prev := p.workWriters[workLayerID]; prev != nil {
		if err := p.releaseWorkWriterHandleLocked(prev); err != nil {
			return nil, err
		}
	}
	if err := p.evictLRUWriteFDLocked(workLayerID); err != nil {
		return nil, err
	}

	packID := p.nextPackID
	p.nextPackID++
	file, err := os.OpenFile(p.workPackPath(packID), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	handle := &packReadHandle{file: file}
	handle.refs.Store(1)

	p.writeSeq++
	w := &workPackWriter{
		workLayerID: workLayerID,
		packID:      packID,
		handle:      handle,
		offset:      0,
		lastUsedSeq: p.writeSeq,
	}
	p.openWriteFDs++
	p.workWriters[workLayerID] = w
	p.workPacks[packID] = 0
	p.workLayerPacks[workLayerID] = append(p.workLayerPacks[workLayerID], packID)

	p.filesMu.Lock()
	p.activeWriteHandles[packID] = handle
	p.filesMu.Unlock()
	return w, nil
}

func (p *PackStore) reopenWorkWriterLocked(w *workPackWriter) error {
	if w.handle != nil {
		return nil
	}
	if err := p.evictLRUWriteFDLocked(w.workLayerID); err != nil {
		return err
	}
	file, err := os.OpenFile(p.workPackPath(w.packID), os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	handle := &packReadHandle{file: file}
	handle.refs.Store(1)
	w.handle = handle
	p.openWriteFDs++

	p.filesMu.Lock()
	p.activeWriteHandles[w.packID] = handle
	p.filesMu.Unlock()
	return nil
}

func (p *PackStore) AppendWork(ctx context.Context, workLayerID uint64, chunks [][]byte) ([]ExtentVal, error) {
	if workLayerID == 0 || len(chunks) == 0 {
		return nil, ErrInvalidValue
	}
	maxChunk := p.maxExtentChunkSize()
	for _, chunk := range chunks {
		if len(chunk) == 0 || uint32(len(chunk)) > maxChunk {
			return nil, ErrInvalidValue
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	p.packMu.Lock()
	defer p.packMu.Unlock()

	if p.closed {
		return nil, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	vals := make([]ExtentVal, 0, len(chunks))
	createdDir := false

	for _, chunk := range chunks {
		chunkLen := uint32(len(chunk))
		w := p.workWriters[workLayerID]
		if w == nil || uint64(w.offset)+uint64(chunkLen) > uint64(p.maxPackSize) {
			var openErr error
			w, openErr = p.openNextWorkPackLocked(workLayerID)
			if openErr != nil {
				p.recordDirtyWorkLocked(vals, createdDir)
				return nil, openErr
			}
			createdDir = true
		} else if w.handle == nil {
			if reopenErr := p.reopenWorkWriterLocked(w); reopenErr != nil {
				p.recordDirtyWorkLocked(vals, createdDir)
				return nil, reopenErr
			}
		}

		p.writeSeq++
		w.lastUsedSeq = p.writeSeq
		offset := w.offset
		if _, writeErr := w.handle.file.WriteAt(chunk, int64(offset)); writeErr != nil {
			p.recordDirtyWorkLocked(vals, createdDir)
			return nil, writeErr
		}
		w.offset = offset + chunkLen
		p.workPacks[w.packID] = uint64(w.offset)
		p.totalPhysicalBytes += uint64(chunkLen)
		p.atomicPhysical.Store(p.totalPhysicalBytes)

		vals = append(vals, ExtentVal{
			Tag:     TagData,
			PackID:  w.packID,
			PackOff: offset,
			Length:  chunkLen,
		})
	}

	p.recordDirtyWorkLocked(vals, createdDir)
	if p.onDirty != nil {
		p.onDirty()
	}
	return vals, nil
}

func (p *PackStore) recordDirtyWorkLocked(vals []ExtentVal, createdDir bool) {
	if len(vals) == 0 && !createdDir {
		return
	}
	p.dirtyGen++
	gen := p.dirtyGen
	p.dirtyGenAtomic.Store(gen)
	for _, v := range vals {
		p.dirtyWorkPacks[v.PackID] = gen
	}
	if createdDir {
		p.dirtyWorkDirGen = gen
	}
	p.updateDirtyAtomic()
}

func (p *PackStore) SealWorkLayer(workLayerID uint64) ([]uint64, error) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	var closeErr error
	if w, ok := p.workWriters[workLayerID]; ok {
		closeErr = p.releaseWorkWriterHandleLocked(w)
		delete(p.workWriters, workLayerID)
	}
	packs := slices.Clone(p.workLayerPacks[workLayerID])
	delete(p.workLayerPacks, workLayerID)
	return packs, closeErr
}

func (p *PackStore) AbandonWorkLayer(workLayerID uint64) error {
	_, err := p.SealWorkLayer(workLayerID)
	return err
}

func (p *PackStore) SealAllWorkWriters() error {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	if p.closed {
		return ErrClosed
	}
	clear(p.workLayerPacks)
	return p.closeAllWorkWritersLocked()
}

func (p *PackStore) WorkPackSize(packID uint64) (uint64, bool) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	sz, ok := p.workPacks[packID]
	return sz, ok
}

func (p *PackStore) CommitPackSize(packID uint64) (uint64, bool) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	sz, ok := p.commitPacks[packID]
	return sz, ok
}

func (p *PackStore) ListPacksByTier() (work, commit map[uint64]uint64) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	return maps.Clone(p.workPacks), maps.Clone(p.commitPacks)
}

func (p *PackStore) PromoteWorkPackToCommit(ctx context.Context, packID uint64) error {
	if packID == 0 {
		return ErrInvalidValue
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	p.syncMu.Lock()
	defer p.syncMu.Unlock()

	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return ErrClosed
	}
	sz, isWork := p.workPacks[packID]
	if !isWork {
		_, isCommit := p.commitPacks[packID]
		p.packMu.Unlock()
		if isCommit {
			return nil
		}
		return ErrNotFound
	}
	for lid, w := range p.workWriters {
		if w.packID == packID {
			if closeErr := p.releaseWorkWriterHandleLocked(w); closeErr != nil {
				p.packMu.Unlock()
				return closeErr
			}
			delete(p.workWriters, lid)
			break
		}
	}
	flushGen := p.dirtyGen
	p.packMu.Unlock()

	h, acqErr := p.acquireReadHandle(packID)
	if acqErr != nil {
		return acqErr
	}
	syncErr := p.syncPackFile(packID, h.file)
	h.release()
	if syncErr != nil {
		return syncErr
	}
	if err := p.syncTierDir(p.workDir); err != nil {
		return err
	}

	if err := os.Rename(p.workPackPath(packID), p.commitPackPath(packID)); err != nil {
		return err
	}
	if err := p.syncTierDir(p.commitDir); err != nil {
		return err
	}
	if err := p.syncTierDir(p.workDir); err != nil {
		return err
	}

	p.packMu.Lock()
	delete(p.workPacks, packID)
	p.commitPacks[packID] = sz
	if curGen, ok := p.dirtyWorkPacks[packID]; ok && curGen <= flushGen {
		delete(p.dirtyWorkPacks, packID)
	}
	if p.dirtyWorkDirGen <= flushGen {
		p.dirtyWorkDirGen = 0
	}
	p.updateDirtyAtomic()
	p.packMu.Unlock()
	return nil
}

func (p *PackStore) WriteTierPacks(ctx context.Context, tier packTier, chunks [][]byte) ([]ExtentVal, []uint64, error) {
	if len(chunks) == 0 {
		return nil, nil, nil
	}
	maxChunk := p.maxExtentChunkSize()
	for _, c := range chunks {
		if len(c) == 0 || uint32(len(c)) > maxChunk {
			return nil, nil, ErrInvalidValue
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}

	dir := p.tierDir(tier)
	vals := make([]ExtentVal, len(chunks))
	var createdPackIDs []uint64

	type openOutPack struct {
		packID  uint64
		tmpPath string
		dstPath string
		file    *os.File
		offset  uint32
	}
	var cur *openOutPack

	finalizeCur := func() error {
		if cur == nil {
			return nil
		}
		pack := cur
		cur = nil
		syncErr := p.syncPackFile(pack.packID, pack.file)
		closeErr := pack.file.Close()
		if syncErr != nil || closeErr != nil {
			_ = os.Remove(pack.tmpPath)
			return errors.Join(syncErr, closeErr)
		}
		if renErr := os.Rename(pack.tmpPath, pack.dstPath); renErr != nil {
			_ = os.Remove(pack.tmpPath)
			return renErr
		}
		p.packMu.Lock()
		if tier == packTierCommit {
			p.commitPacks[pack.packID] = uint64(pack.offset)
		} else {
			p.workPacks[pack.packID] = uint64(pack.offset)
		}
		p.totalPhysicalBytes += uint64(pack.offset)
		p.atomicPhysical.Store(p.totalPhysicalBytes)
		p.packMu.Unlock()
		createdPackIDs = append(createdPackIDs, pack.packID)
		return nil
	}

	abortCur := func() {
		if cur == nil {
			return
		}
		_ = cur.file.Close()
		_ = os.Remove(cur.tmpPath)
		cur = nil
	}

	for i, chunk := range chunks {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				abortCur()
				return nil, createdPackIDs, err
			}
		}
		chunkLen := uint32(len(chunk))
		if cur != nil && uint64(cur.offset)+uint64(chunkLen) > uint64(p.maxPackSize) {
			if finErr := finalizeCur(); finErr != nil {
				return nil, createdPackIDs, finErr
			}
		}
		if cur == nil {
			p.packMu.Lock()
			if p.closed {
				p.packMu.Unlock()
				return nil, createdPackIDs, ErrClosed
			}
			packID := p.nextPackID
			p.nextPackID++
			p.packMu.Unlock()

			dstPath := packFilePath(dir, packID)
			tmpPath := dstPath + ".tmp"
			f, openErr := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
			if openErr != nil {
				return nil, createdPackIDs, openErr
			}
			cur = &openOutPack{
				packID:  packID,
				tmpPath: tmpPath,
				dstPath: dstPath,
				file:    f,
			}
		}
		off := cur.offset
		if _, writeErr := cur.file.WriteAt(chunk, int64(off)); writeErr != nil {
			abortCur()
			return nil, createdPackIDs, writeErr
		}
		cur.offset = off + chunkLen
		vals[i] = ExtentVal{
			Tag:     TagData,
			PackID:  cur.packID,
			PackOff: off,
			Length:  chunkLen,
		}
	}

	if finErr := finalizeCur(); finErr != nil {
		return nil, createdPackIDs, finErr
	}
	if len(createdPackIDs) > 0 {
		if dirErr := p.syncTierDir(dir); dirErr != nil {
			return nil, createdPackIDs, dirErr
		}
	}
	return vals, createdPackIDs, nil
}

func (p *PackStore) DeletePacks(workIDs, commitIDs []uint64) (uint64, error) {
	if len(workIDs) == 0 && len(commitIDs) == 0 {
		return 0, nil
	}

	var (
		reclaimed     uint64
		removedWork   []uint64
		removedCommit []uint64
		errs          []error
	)

	removeFrom := func(dir string, ids []uint64) []uint64 {
		var okIDs []uint64
		for _, id := range ids {
			if id == 0 {
				continue
			}
			if p.removePackHook != nil {
				if hookErr := p.removePackHook(id); hookErr != nil {
					errs = append(errs, hookErr)
					continue
				}
			}
			if rmErr := os.Remove(packFilePath(dir, id)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
				continue
			}
			okIDs = append(okIDs, id)
		}
		return okIDs
	}

	removedWork = removeFrom(p.workDir, workIDs)
	removedCommit = removeFrom(p.commitDir, commitIDs)

	if len(removedWork) > 0 || len(removedCommit) > 0 {
		p.packMu.Lock()
		p.filesMu.Lock()
		for _, id := range removedWork {
			p.removeReadFileLocked(id)
		}
		for _, id := range removedCommit {
			p.removeReadFileLocked(id)
		}
		p.filesMu.Unlock()

		for _, id := range removedWork {
			delete(p.dirtyWorkPacks, id)
			if sz, ok := p.workPacks[id]; ok {
				delete(p.workPacks, id)
				reclaimed += sz
				p.totalPhysicalBytes = saturatingSub(p.totalPhysicalBytes, sz)
			}
		}
		for _, id := range removedCommit {
			if sz, ok := p.commitPacks[id]; ok {
				delete(p.commitPacks, id)
				reclaimed += sz
				p.totalPhysicalBytes = saturatingSub(p.totalPhysicalBytes, sz)
			}
		}
		p.atomicPhysical.Store(p.totalPhysicalBytes)
		p.updateDirtyAtomic()
		p.packMu.Unlock()
	}

	if len(removedWork) > 0 {
		if syncErr := p.syncTierDir(p.workDir); syncErr != nil {
			errs = append(errs, syncErr)
		}
	}
	if len(removedCommit) > 0 {
		if syncErr := p.syncTierDir(p.commitDir); syncErr != nil {
			errs = append(errs, syncErr)
		}
	}

	return reclaimed, errors.Join(errs...)
}

func (p *PackStore) SyncActive(ctx context.Context) error {
	return p.flushDirty(ctx, true)
}

func (p *PackStore) hasDirty() bool {
	return p.dirtyAtomic.Load()
}

func (p *PackStore) DirtyGen() uint64 {
	return p.dirtyGenAtomic.Load()
}

func (p *PackStore) SyncedGen() uint64 {
	return p.syncedGenAtomic.Load()
}

func (p *PackStore) updateDirtyAtomic() {
	p.dirtyAtomic.Store(len(p.dirtyWorkPacks) > 0 || p.dirtyWorkDirGen > 0 || p.dirtyCommitDirGen > 0)
}

func (p *PackStore) syncPackFile(packID uint64, f *os.File) error {
	if p.syncFileHook != nil {
		if err := p.syncFileHook(packID); err != nil {
			return err
		}
	}
	return syncFileData(f)
}

func (p *PackStore) syncTierDir(dir string) error {
	if p.syncDirHook != nil {
		if err := p.syncDirHook(dir); err != nil {
			return err
		}
	}
	return syncDir(dir)
}

func (p *PackStore) closedFlushResult(ctx context.Context, waitOnClose bool) error {
	if !waitOnClose {
		return ErrClosed
	}
	select {
	case <-p.closeDone:
		return p.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *PackStore) snapshotDirtyLocked() (gen uint64, snaps []dirtyPackSnap, workDirDirty, commitDirDirty bool) {
	flushGen := p.dirtyGen
	needWorkDir := p.dirtyWorkDirGen > 0
	needCommitDir := p.dirtyCommitDirGen > 0
	if len(p.dirtyWorkPacks) == 0 {
		return flushGen, nil, needWorkDir, needCommitDir
	}
	ids := make([]uint64, 0, len(p.dirtyWorkPacks))
	for id := range p.dirtyWorkPacks {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	p.filesMu.RLock()
	snaps = make([]dirtyPackSnap, len(ids))
	for i, id := range ids {
		snaps[i].packID = id
		if h := p.activeWriteHandles[id]; h != nil && h.acquire() {
			snaps[i].handle = h
		}
	}
	p.filesMu.RUnlock()
	return flushGen, snaps, needWorkDir, needCommitDir
}

func releaseDirtySnaps(snaps []dirtyPackSnap) {
	for i := range snaps {
		if snaps[i].handle != nil {
			snaps[i].handle.release()
			snaps[i].handle = nil
		}
	}
}

func (p *PackStore) syncSnapshot(snaps []dirtyPackSnap, needWorkDir, needCommitDir bool) error {
	defer releaseDirtySnaps(snaps)
	for i := range snaps {
		h := snaps[i].handle
		snaps[i].handle = nil
		if h == nil {
			var acqErr error
			h, acqErr = p.acquireReadHandle(snaps[i].packID)
			if errors.Is(acqErr, ErrNotFound) {
				continue
			}
			if acqErr != nil {
				return acqErr
			}
		}
		syncErr := p.syncPackFile(snaps[i].packID, h.file)
		h.release()
		if syncErr != nil {
			return syncErr
		}
	}
	if needWorkDir {
		if err := p.syncTierDir(p.workDir); err != nil {
			return err
		}
	}
	if needCommitDir {
		if err := p.syncTierDir(p.commitDir); err != nil {
			return err
		}
	}
	return nil
}

func (p *PackStore) markSnapshotSyncedLocked(flushGen uint64, snaps []dirtyPackSnap, needWorkDir, needCommitDir bool) {
	for _, snap := range snaps {
		if curGen, ok := p.dirtyWorkPacks[snap.packID]; ok && curGen <= flushGen {
			delete(p.dirtyWorkPacks, snap.packID)
		}
	}
	if needWorkDir && p.dirtyWorkDirGen <= flushGen {
		p.dirtyWorkDirGen = 0
	}
	if needCommitDir && p.dirtyCommitDirGen <= flushGen {
		p.dirtyCommitDirGen = 0
	}
	if flushGen > p.syncedGen {
		p.syncedGen = flushGen
		p.syncedGenAtomic.Store(flushGen)
	}
	p.updateDirtyAtomic()
}

func (p *PackStore) flushDirty(ctx context.Context, waitOnClose bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return p.closedFlushResult(ctx, waitOnClose)
	}
	if len(p.dirtyWorkPacks) == 0 && p.dirtyWorkDirGen == 0 && p.dirtyCommitDirGen == 0 {
		p.packMu.Unlock()
		return nil
	}
	targetGen := p.dirtyGen
	p.packMu.Unlock()

	p.syncMu.Lock()

	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		p.syncMu.Unlock()
		return p.closedFlushResult(ctx, waitOnClose)
	}
	if p.syncedGen >= targetGen {
		p.packMu.Unlock()
		p.syncMu.Unlock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		p.packMu.Unlock()
		p.syncMu.Unlock()
		return err
	}
	flushGen, snaps, needWorkDir, needCommitDir := p.snapshotDirtyLocked()
	if len(snaps) == 0 && !needWorkDir && !needCommitDir {
		if flushGen > p.syncedGen {
			p.syncedGen = flushGen
			p.syncedGenAtomic.Store(flushGen)
		}
		p.updateDirtyAtomic()
		p.packMu.Unlock()
		p.syncMu.Unlock()
		return nil
	}
	p.packMu.Unlock()

	if syncErr := p.syncSnapshot(snaps, needWorkDir, needCommitDir); syncErr != nil {
		p.syncMu.Unlock()
		return syncErr
	}

	p.packMu.Lock()
	p.markSnapshotSyncedLocked(flushGen, snaps, needWorkDir, needCommitDir)
	p.packMu.Unlock()
	p.syncMu.Unlock()
	return nil
}

func (p *PackStore) flushAllOnClose() error {
	p.syncMu.Lock()
	defer p.syncMu.Unlock()

	p.packMu.Lock()
	flushGen, snaps, needWorkDir, needCommitDir := p.snapshotDirtyLocked()
	p.packMu.Unlock()

	if len(snaps) == 0 && !needWorkDir && !needCommitDir {
		return nil
	}
	if err := p.syncSnapshot(snaps, needWorkDir, needCommitDir); err != nil {
		return err
	}

	p.packMu.Lock()
	p.markSnapshotSyncedLocked(flushGen, snaps, needWorkDir, needCommitDir)
	p.packMu.Unlock()
	return nil
}

func (p *PackStore) ReadAt(packID uint64, offset uint32, dst []byte) error {
	if packID == 0 || len(dst) == 0 || uint32(len(dst)) > MaxExtentSize {
		return ErrInvalidValue
	}
	handle, err := p.acquireReadHandle(packID)
	if err != nil {
		return err
	}
	defer handle.release()

	n, readErr := handle.file.ReadAt(dst, int64(offset))
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return readErr
	}
	if n != len(dst) {
		return ErrInvalidValue
	}
	return nil
}

func (p *PackStore) ReadSlice(packID uint64, offset, length uint32) ([]byte, error) {
	if length == 0 || length > MaxExtentSize {
		return nil, ErrInvalidValue
	}
	buf := make([]byte, length)
	if err := p.ReadAt(packID, offset, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (p *PackStore) openPackFileForRead(packID uint64) (*os.File, error) {
	file, err := os.Open(p.commitPackPath(packID))
	if err == nil {
		return file, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	file, err = os.Open(p.workPackPath(packID))
	if err == nil {
		return file, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	file, err = os.Open(p.commitPackPath(packID))
	if err == nil {
		return file, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	return nil, err
}

func (p *PackStore) removeReadFileLocked(packID uint64) {
	handle, ok := p.readFiles[packID]
	if !ok {
		return
	}
	delete(p.readFiles, packID)
	if idx, hasIdx := p.readClockIdx[packID]; hasIdx {
		delete(p.readClockIdx, packID)
		last := len(p.readClock) - 1
		if idx != last {
			moved := p.readClock[last]
			p.readClock[idx] = moved
			p.readClockIdx[moved] = idx
		}
		p.readClock = p.readClock[:last]
		if len(p.readClock) == 0 || p.readClockHand >= len(p.readClock) {
			p.readClockHand = 0
		}
	}
	handle.release()
}

func (p *PackStore) evictReadFileForInsertLocked(limit int) {
	for len(p.readFiles) >= limit && len(p.readClock) > 0 {
		if p.readClockHand >= len(p.readClock) {
			p.readClockHand = 0
		}
		packID := p.readClock[p.readClockHand]
		h := p.readFiles[packID]
		if h != nil && h.accessed.Swap(false) {
			p.readClockHand++
			if p.readClockHand >= len(p.readClock) {
				p.readClockHand = 0
			}
			continue
		}
		p.removeReadFileLocked(packID)
	}
}

func (p *PackStore) acquireReadHandle(packID uint64) (*packReadHandle, error) {
	p.filesMu.RLock()
	if h := p.activeWriteHandles[packID]; h != nil && h.acquire() {
		p.filesMu.RUnlock()
		return h, nil
	}
	if h := p.readFiles[packID]; h != nil && h.acquire() {
		if !h.accessed.Load() {
			h.accessed.Store(true)
		}
		p.filesMu.RUnlock()
		return h, nil
	}
	p.filesMu.RUnlock()

	file, err := p.openPackFileForRead(packID)
	if err != nil {
		return nil, err
	}

	p.filesMu.Lock()
	if h := p.activeWriteHandles[packID]; h != nil && h.acquire() {
		p.filesMu.Unlock()
		_ = file.Close()
		return h, nil
	}
	if existing := p.readFiles[packID]; existing != nil && existing.acquire() {
		if !existing.accessed.Load() {
			existing.accessed.Store(true)
		}
		p.filesMu.Unlock()
		_ = file.Close()
		return existing, nil
	}
	nh := &packReadHandle{file: file}
	if p.closedFiles {
		nh.refs.Store(1)
		p.filesMu.Unlock()
		return nh, nil
	}
	p.evictReadFileForInsertLocked(p.openReadPackLimit())
	nh.refs.Store(2)
	p.readFiles[packID] = nh
	p.readClockIdx[packID] = len(p.readClock)
	p.readClock = append(p.readClock, packID)
	p.filesMu.Unlock()
	return nh, nil
}

func packFileName(packID uint64) string {
	var buf [21]byte
	const hexDigits = "0123456789abcdef"
	for i := 15; i >= 0; i-- {
		buf[i] = hexDigits[packID&0x0f]
		packID >>= 4
	}
	copy(buf[16:], ".pack")
	return string(buf[:])
}

func packFilePath(dir string, packID uint64) string {
	return filepath.Join(dir, packFileName(packID))
}

func parsePackID(name string) (uint64, error) {
	if !strings.HasSuffix(name, ".pack") {
		return 0, ErrInvalidValue
	}
	hexPart := strings.TrimSuffix(name, ".pack")
	if hexPart == "" || len(hexPart) > 16 {
		return 0, ErrInvalidValue
	}
	return strconv.ParseUint(hexPart, 16, 64)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	return errors.Join(syncErr, closeErr)
}
