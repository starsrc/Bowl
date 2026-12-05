package disk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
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
	workDeltaID uuid.UUID
	packID      uuid.UUID
	path        string
	handle      *packReadHandle
	offset      uint32
	lastUsedSeq uint64
}

type dirtyPackSnap struct {
	packID uuid.UUID
	handle *packReadHandle
}

type PackStore struct {
	dir               string
	workDir           string
	commitDir         string
	sharedPool        *SharedPackPool
	maxPackSize       uint32
	maxOpenReadPacks  int
	maxOpenWritePacks int

	syncMu sync.Mutex

	packMu             sync.Mutex
	closed             bool
	writeSeq           uint64
	openWriteFDs       int
	workWriters        map[uuid.UUID]*workPackWriter
	workLayerPacks     map[uuid.UUID][]uuid.UUID
	workPacks          map[uuid.UUID]uint64
	unscopedWorkPacks  map[uuid.UUID]struct{}
	commitPacks        map[uuid.UUID]uint64
	dirtyGen           uint64
	syncedGen          uint64
	dirtyGenAtomic     atomic.Uint64
	syncedGenAtomic    atomic.Uint64
	dirtyWorkPacks     map[uuid.UUID]uint64
	dirtyWorkDirGen    uint64
	dirtyCommitDirGen  uint64
	dirtyAtomic        atomic.Bool
	totalPhysicalBytes uint64
	atomicPhysical     atomic.Uint64

	syncFileHook   func(packID uuid.UUID) error
	syncDirHook    func(dir string) error
	removePackHook func(packID uuid.UUID) error
	onDirty        func()

	filesMu            sync.RWMutex
	activeWriteHandles map[uuid.UUID]*packReadHandle
	workPackPathByID   map[uuid.UUID]string
	readFiles          map[uuid.UUID]*packReadHandle
	readClock          []uuid.UUID
	readClockIdx       map[uuid.UUID]int
	readClockHand      int
	closedFiles        bool

	closeDone chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func newPackStore(dir string, maxPackSize uint32, onDirty func()) (*PackStore, error) {
	return newPackStoreWithSharedPool(dir, maxPackSize, nil, onDirty)
}

func newPackStoreWithSharedPool(dir string, maxPackSize uint32, sharedPool *SharedPackPool, onDirty func()) (*PackStore, error) {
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
		sharedPool:         sharedPool,
		maxPackSize:        maxPackSize,
		onDirty:            onDirty,
		workWriters:        make(map[uuid.UUID]*workPackWriter),
		workLayerPacks:     make(map[uuid.UUID][]uuid.UUID),
		workPacks:          make(map[uuid.UUID]uint64),
		unscopedWorkPacks:  make(map[uuid.UUID]struct{}),
		commitPacks:        make(map[uuid.UUID]uint64),
		dirtyWorkPacks:     make(map[uuid.UUID]uint64),
		activeWriteHandles: make(map[uuid.UUID]*packReadHandle),
		workPackPathByID:   make(map[uuid.UUID]string),
		readFiles:          make(map[uuid.UUID]*packReadHandle),
		readClockIdx:       make(map[uuid.UUID]int),
		closeDone:          make(chan struct{}),
	}
	if err := p.recoverExistingPacks(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *PackStore) recoverTierDir(dir string, dest map[uuid.UUID]uint64) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rmErr := os.Remove(filepath.Join(dir, name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return rmErr
			}
			continue
		}
		if !strings.HasSuffix(name, ".pack") {
			continue
		}
		packID, parseErr := parsePackID(name)
		if parseErr != nil || packID == uuid.Nil {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return infoErr
		}
		sz := uint64(max(info.Size(), 0))
		dest[packID] = sz
		p.totalPhysicalBytes += sz
	}
	return nil
}

func (p *PackStore) recoverWorkDir() error {
	entries, err := os.ReadDir(p.workDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rmErr := os.Remove(filepath.Join(p.workDir, name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return rmErr
			}
			continue
		}
		if !strings.HasSuffix(name, ".pack") {
			continue
		}
		workDeltaID, packID, parseErr := parseWorkPackName(name)
		if parseErr != nil || packID == uuid.Nil {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return infoErr
		}
		sz := uint64(max(info.Size(), 0))
		p.workPacks[packID] = sz
		p.workPackPathByID[packID] = filepath.Join(p.workDir, name)
		if workDeltaID != uuid.Nil {
			p.workLayerPacks[workDeltaID] = append(p.workLayerPacks[workDeltaID], packID)
		} else {
			p.unscopedWorkPacks[packID] = struct{}{}
		}
		p.totalPhysicalBytes += sz
	}
	return nil
}

func (p *PackStore) recoverExistingPacks() error {
	if err := p.recoverWorkDir(); err != nil {
		return err
	}
	if err := p.recoverTierDir(p.commitDir, p.commitPacks); err != nil {
		return err
	}
	p.atomicPhysical.Store(p.totalPhysicalBytes)
	return nil
}

func sumTierPackDirBytes(dir string) uint64 {
	var total uint64
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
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
	return total
}

func sumPackDirBytes(packsDir string) uint64 {
	return sumTierPackDirBytes(filepath.Join(packsDir, "work")) +
		sumTierPackDirBytes(filepath.Join(packsDir, "commit"))
}

func sumWorkPackDirBytes(packsDir string) uint64 {
	return sumTierPackDirBytes(filepath.Join(packsDir, "work"))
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

func (p *PackStore) WorkPhysicalBytes() uint64 {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	var total uint64
	for _, sz := range p.workPacks {
		total += sz
	}
	return total
}

func (p *PackStore) OpenWriteFDCount() int {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	return p.openWriteFDs
}

func (p *PackStore) workPackPath(workDeltaID, packID uuid.UUID) string {
	return filepath.Join(p.workDir, workPackFileName(workDeltaID, packID))
}

func (p *PackStore) lookupWorkPackPath(packID uuid.UUID) string {
	p.filesMu.RLock()
	path := p.workPackPathByID[packID]
	p.filesMu.RUnlock()
	return path
}

func (p *PackStore) HasUnscopedWorkPacks() bool {
	p.packMu.Lock()
	has := len(p.unscopedWorkPacks) > 0
	p.packMu.Unlock()
	return has
}

func (p *PackStore) commitPackPath(packID uuid.UUID) string {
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

func (p *PackStore) evictLRUWriteFDLocked(excludeDeltaID uuid.UUID) error {
	limit := p.openWritePackLimit()
	for p.openWriteFDs >= limit {
		var victim *workPackWriter
		for lid, w := range p.workWriters {
			if lid == excludeDeltaID || w.handle == nil {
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

func (p *PackStore) openNextWorkPackLocked(workDeltaID uuid.UUID) (*workPackWriter, error) {
	if prev := p.workWriters[workDeltaID]; prev != nil {
		if err := p.releaseWorkWriterHandleLocked(prev); err != nil {
			return nil, err
		}
	}
	if err := p.evictLRUWriteFDLocked(workDeltaID); err != nil {
		return nil, err
	}

	packID, err := nextMonotonicUUIDv7()
	if err != nil {
		return nil, err
	}
	packPath := p.workPackPath(workDeltaID, packID)
	file, err := os.OpenFile(packPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	handle := &packReadHandle{file: file}
	handle.refs.Store(1)

	p.writeSeq++
	w := &workPackWriter{
		workDeltaID: workDeltaID,
		packID:      packID,
		path:        packPath,
		handle:      handle,
		offset:      0,
		lastUsedSeq: p.writeSeq,
	}
	p.openWriteFDs++
	p.workWriters[workDeltaID] = w
	p.workPacks[packID] = 0
	p.workLayerPacks[workDeltaID] = append(p.workLayerPacks[workDeltaID], packID)

	p.filesMu.Lock()
	p.activeWriteHandles[packID] = handle
	p.workPackPathByID[packID] = packPath
	p.filesMu.Unlock()
	return w, nil
}

func (p *PackStore) reopenWorkWriterLocked(w *workPackWriter) error {
	if w.handle != nil {
		return nil
	}
	if err := p.evictLRUWriteFDLocked(w.workDeltaID); err != nil {
		return err
	}
	file, err := os.OpenFile(w.path, os.O_RDWR, 0o644)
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

func (p *PackStore) AppendWork(ctx context.Context, workDeltaID uuid.UUID, chunks [][]byte) ([]ExtentVal, error) {
	if workDeltaID == uuid.Nil || len(chunks) == 0 {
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
		w := p.workWriters[workDeltaID]
		if w == nil || uint64(w.offset)+uint64(chunkLen) > uint64(p.maxPackSize) {
			var openErr error
			w, openErr = p.openNextWorkPackLocked(workDeltaID)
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

func (p *PackStore) SealWorkLayer(workDeltaID uuid.UUID) ([]uuid.UUID, error) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	var closeErr error
	if w, ok := p.workWriters[workDeltaID]; ok {
		closeErr = p.releaseWorkWriterHandleLocked(w)
		delete(p.workWriters, workDeltaID)
	}
	packs := slices.Clone(p.workLayerPacks[workDeltaID])
	delete(p.workLayerPacks, workDeltaID)
	return packs, closeErr
}

func (p *PackStore) AbandonWorkLayer(workDeltaID uuid.UUID) error {
	_, err := p.SealWorkLayer(workDeltaID)
	return err
}

func (p *PackStore) SealAllWorkWriters() error {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	if p.closed {
		return ErrClosed
	}
	return p.closeAllWorkWritersLocked()
}

func (p *PackStore) WorkPackSize(packID uuid.UUID) (uint64, bool) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	sz, ok := p.workPacks[packID]
	return sz, ok
}

func (p *PackStore) CommitPackSize(packID uuid.UUID) (uint64, bool) {
	p.packMu.Lock()
	sz, ok := p.commitPacks[packID]
	p.packMu.Unlock()
	if ok {
		return sz, true
	}
	if p.sharedPool != nil {
		return p.sharedPool.PackSize(packID)
	}
	return 0, false
}

func (p *PackStore) ListPacksByTier() (work, commit map[uuid.UUID]uint64) {
	p.packMu.Lock()
	defer p.packMu.Unlock()
	return maps.Clone(p.workPacks), maps.Clone(p.commitPacks)
}

func (p *PackStore) PromoteWorkPackToCommit(ctx context.Context, packID uuid.UUID) error {
	if packID == uuid.Nil {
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

	srcPath := p.lookupWorkPackPath(packID)
	if srcPath == "" {
		srcPath = packFilePath(p.workDir, packID)
	}
	if err := os.Rename(srcPath, p.commitPackPath(packID)); err != nil {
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
	delete(p.unscopedWorkPacks, packID)
	p.commitPacks[packID] = sz
	p.filesMu.Lock()
	delete(p.workPackPathByID, packID)
	p.filesMu.Unlock()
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

type promotePackCandidate struct {
	packID uuid.UUID
	size   uint64
	dirty  bool
}

func (p *PackStore) removeWorkLayerPackLocked(workDeltaID, packID uuid.UUID) {
	list := p.workLayerPacks[workDeltaID]
	if len(list) == 0 {
		return
	}
	filtered := list[:0]
	for _, id := range list {
		if id != packID {
			filtered = append(filtered, id)
		}
	}
	if len(filtered) == 0 {
		delete(p.workLayerPacks, workDeltaID)
		return
	}
	p.workLayerPacks[workDeltaID] = filtered
}

func (p *PackStore) PromoteWorkLayerPacks(ctx context.Context, workDeltaID uuid.UUID, extraPackIDs []uuid.UUID) ([]uuid.UUID, error) {
	if workDeltaID == uuid.Nil {
		return nil, ErrInvalidValue
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	p.syncMu.Lock()
	defer p.syncMu.Unlock()

	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return nil, ErrClosed
	}

	var (
		activePackID uuid.UUID
		activeHandle *packReadHandle
	)
	if w, ok := p.workWriters[workDeltaID]; ok {
		if w.handle != nil && w.handle.acquire() {
			activePackID = w.packID
			activeHandle = w.handle
		}
		closeErr := p.releaseWorkWriterHandleLocked(w)
		delete(p.workWriters, workDeltaID)
		if closeErr != nil {
			p.packMu.Unlock()
			if activeHandle != nil {
				activeHandle.release()
			}
			return nil, closeErr
		}
	}

	seen := make(map[uuid.UUID]struct{}, len(p.workLayerPacks[workDeltaID])+len(extraPackIDs))
	candidates := make([]promotePackCandidate, 0, len(p.workLayerPacks[workDeltaID])+len(extraPackIDs))
	addCandidate := func(packID uuid.UUID) {
		if packID == uuid.Nil {
			return
		}
		if _, dup := seen[packID]; dup {
			return
		}
		sz, isWork := p.workPacks[packID]
		if !isWork {
			return
		}
		seen[packID] = struct{}{}
		_, isDirty := p.dirtyWorkPacks[packID]
		candidates = append(candidates, promotePackCandidate{
			packID: packID,
			size:   sz,
			dirty:  isDirty,
		})
	}
	for _, pid := range p.workLayerPacks[workDeltaID] {
		addCandidate(pid)
	}
	for _, pid := range extraPackIDs {
		addCandidate(pid)
	}
	flushGen := p.dirtyGen
	if len(candidates) == 0 {
		delete(p.workLayerPacks, workDeltaID)
		p.packMu.Unlock()
		if activeHandle != nil {
			activeHandle.release()
		}
		return nil, nil
	}
	p.packMu.Unlock()

	defer func() {
		if activeHandle != nil {
			activeHandle.release()
		}
	}()

	slices.SortFunc(candidates, func(a, b promotePackCandidate) int {
		return compareUUID(a.packID, b.packID)
	})

	for _, c := range candidates {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if !c.dirty {
			continue
		}
		var (
			h      *packReadHandle
			acqErr error
		)
		if c.packID == activePackID && activeHandle != nil {
			h = activeHandle
			activeHandle = nil
		} else {
			h, acqErr = p.acquireReadHandle(c.packID)
			if acqErr != nil {
				return nil, acqErr
			}
		}
		syncErr := p.syncPackFile(c.packID, h.file)
		h.release()
		if syncErr != nil {
			return nil, syncErr
		}
	}
	if activeHandle != nil {
		activeHandle.release()
		activeHandle = nil
	}

	promoted := make([]uuid.UUID, 0, len(candidates))
	for _, c := range candidates {
		srcPath := p.lookupWorkPackPath(c.packID)
		if srcPath == "" {
			srcPath = p.workPackPath(workDeltaID, c.packID)
		}
		dstPath := p.commitPackPath(c.packID)
		if renErr := os.Rename(srcPath, dstPath); renErr != nil {
			return promoted, renErr
		}
		p.packMu.Lock()
		delete(p.workPacks, c.packID)
		delete(p.unscopedWorkPacks, c.packID)
		p.commitPacks[c.packID] = c.size
		p.removeWorkLayerPackLocked(workDeltaID, c.packID)
		p.filesMu.Lock()
		delete(p.workPackPathByID, c.packID)
		p.filesMu.Unlock()
		if curGen, ok := p.dirtyWorkPacks[c.packID]; ok && curGen <= flushGen {
			delete(p.dirtyWorkPacks, c.packID)
		}
		p.updateDirtyAtomic()
		p.packMu.Unlock()
		promoted = append(promoted, c.packID)
	}

	if len(promoted) > 0 {
		if err := p.syncTierDir(p.commitDir); err != nil {
			return promoted, err
		}
		if err := p.syncTierDir(p.workDir); err != nil {
			return promoted, err
		}
	}

	p.packMu.Lock()
	delete(p.workLayerPacks, workDeltaID)
	if p.dirtyWorkDirGen <= flushGen {
		p.dirtyWorkDirGen = 0
	}
	p.updateDirtyAtomic()
	p.packMu.Unlock()
	return promoted, nil
}

func (p *PackStore) AdoptCommitPack(ctx context.Context, packID uuid.UUID, r io.Reader) (uint64, error) {
	if packID == uuid.Nil || r == nil {
		return 0, ErrInvalidValue
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}

	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return 0, ErrClosed
	}
	if existingSz, exists := p.commitPacks[packID]; exists {
		p.packMu.Unlock()
		return existingSz, nil
	}
	p.packMu.Unlock()

	dstPath := p.commitPackPath(packID)
	tmpPath := dstPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}

	limit := int64(DefaultMaxPackSize) + 1
	written, copyErr := io.Copy(f, io.LimitReader(r, limit))
	if copyErr != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, copyErr
	}
	if written <= 0 || written > int64(DefaultMaxPackSize) {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return 0, ErrInvalidValue
	}
	syncErr := p.syncPackFile(packID, f)
	closeErr := f.Close()
	if syncErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		return 0, errors.Join(syncErr, closeErr)
	}
	if renErr := os.Rename(tmpPath, dstPath); renErr != nil {
		_ = os.Remove(tmpPath)
		return 0, renErr
	}
	if dirErr := p.syncTierDir(p.commitDir); dirErr != nil {
		return 0, dirErr
	}

	sz := uint64(written)
	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return 0, ErrClosed
	}
	if existingSz, exists := p.commitPacks[packID]; exists {
		p.packMu.Unlock()
		return existingSz, nil
	}
	p.commitPacks[packID] = sz
	p.totalPhysicalBytes += sz
	p.atomicPhysical.Store(p.totalPhysicalBytes)
	p.packMu.Unlock()
	return sz, nil
}

func (p *PackStore) CloneCommitPack(ctx context.Context, srcPackID uuid.UUID) (uuid.UUID, uint64, error) {
	if srcPackID == uuid.Nil {
		return uuid.Nil, 0, ErrInvalidValue
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return uuid.Nil, 0, err
		}
	}

	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return uuid.Nil, 0, ErrClosed
	}
	_, isLocalCommit := p.commitPacks[srcPackID]
	p.packMu.Unlock()

	var (
		srcReader io.Reader
		srcCloser io.Closer
	)
	switch {
	case isLocalCommit:
		srcFile, err := os.Open(p.commitPackPath(srcPackID))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return uuid.Nil, 0, ErrNotFound
			}
			return uuid.Nil, 0, err
		}
		srcReader = srcFile
		srcCloser = srcFile
	case p.sharedPool != nil:
		raw, err := p.sharedPool.ReadPackBytes(srcPackID)
		if err != nil {
			return uuid.Nil, 0, err
		}
		srcReader = bytes.NewReader(raw)
	default:
		return uuid.Nil, 0, ErrNotFound
	}
	if srcCloser != nil {
		defer func() { _ = srcCloser.Close() }()
	}

	newPackID, err := nextMonotonicUUIDv7()
	if err != nil {
		return uuid.Nil, 0, err
	}
	sz, err := p.AdoptCommitPack(ctx, newPackID, srcReader)
	if err != nil {
		return uuid.Nil, 0, err
	}
	return newPackID, sz, nil
}

func (p *PackStore) ReadCommitPackBytes(packID uuid.UUID) ([]byte, error) {
	if packID == uuid.Nil {
		return nil, ErrInvalidValue
	}
	p.packMu.Lock()
	if p.closed {
		p.packMu.Unlock()
		return nil, ErrClosed
	}
	_, ok := p.commitPacks[packID]
	p.packMu.Unlock()
	if ok {
		raw, err := os.ReadFile(p.commitPackPath(packID))
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, ErrNotFound
			}
			return nil, err
		}
		return raw, nil
	}
	if p.sharedPool != nil {
		return p.sharedPool.ReadPackBytes(packID)
	}
	return nil, ErrNotFound
}

func (p *PackStore) WriteTierPacks(ctx context.Context, tier packTier, chunks [][]byte) ([]ExtentVal, []uuid.UUID, error) {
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
	var createdPackIDs []uuid.UUID

	type openOutPack struct {
		packID  uuid.UUID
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
			p.unscopedWorkPacks[pack.packID] = struct{}{}
			p.filesMu.Lock()
			p.workPackPathByID[pack.packID] = pack.dstPath
			p.filesMu.Unlock()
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
			p.packMu.Unlock()

			packID, idErr := nextMonotonicUUIDv7()
			if idErr != nil {
				return nil, createdPackIDs, idErr
			}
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

func (p *PackStore) DeletePacks(workIDs, commitIDs []uuid.UUID) (uint64, error) {
	if len(workIDs) == 0 && len(commitIDs) == 0 {
		return 0, nil
	}

	var (
		reclaimed     uint64
		removedWork   []uuid.UUID
		removedCommit []uuid.UUID
		errs          []error
	)

	removeFrom := func(dir string, isWork bool, ids []uuid.UUID) []uuid.UUID {
		var okIDs []uuid.UUID
		for _, id := range ids {
			if id == uuid.Nil {
				continue
			}
			if p.removePackHook != nil {
				if hookErr := p.removePackHook(id); hookErr != nil {
					errs = append(errs, hookErr)
					continue
				}
			}
			targetPath := packFilePath(dir, id)
			if isWork {
				if indexed := p.lookupWorkPackPath(id); indexed != "" {
					targetPath = indexed
				}
			}
			if rmErr := os.Remove(targetPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
				continue
			}
			okIDs = append(okIDs, id)
		}
		return okIDs
	}

	removedWork = removeFrom(p.workDir, true, workIDs)
	removedCommit = removeFrom(p.commitDir, false, commitIDs)

	if len(removedWork) > 0 || len(removedCommit) > 0 {
		p.packMu.Lock()
		p.filesMu.Lock()
		for _, id := range removedWork {
			p.removeReadFileLocked(id)
			delete(p.workPackPathByID, id)
		}
		for _, id := range removedCommit {
			p.removeReadFileLocked(id)
		}
		p.filesMu.Unlock()

		removedWorkSet := make(map[uuid.UUID]struct{}, len(removedWork))
		for _, id := range removedWork {
			removedWorkSet[id] = struct{}{}
			delete(p.dirtyWorkPacks, id)
			delete(p.unscopedWorkPacks, id)
			if sz, ok := p.workPacks[id]; ok {
				delete(p.workPacks, id)
				reclaimed += sz
				p.totalPhysicalBytes = saturatingSub(p.totalPhysicalBytes, sz)
			}
		}
		if len(removedWorkSet) > 0 {
			for lid, list := range p.workLayerPacks {
				filtered := list[:0]
				for _, pid := range list {
					if _, removed := removedWorkSet[pid]; !removed {
						filtered = append(filtered, pid)
					}
				}
				if len(filtered) == 0 {
					delete(p.workLayerPacks, lid)
				} else {
					p.workLayerPacks[lid] = filtered
				}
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

func (p *PackStore) syncPackFile(packID uuid.UUID, f *os.File) error {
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
	ids := make([]uuid.UUID, 0, len(p.dirtyWorkPacks))
	for id := range p.dirtyWorkPacks {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, compareUUID)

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

func (p *PackStore) ReadAt(packID uuid.UUID, offset uint32, dst []byte) error {
	if packID == uuid.Nil || len(dst) == 0 || uint32(len(dst)) > MaxExtentSize {
		return ErrInvalidValue
	}
	handle, err := p.acquireReadHandle(packID)
	if err != nil {
		if errors.Is(err, ErrNotFound) && p.sharedPool != nil {
			return p.sharedPool.ReadAt(packID, offset, dst)
		}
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

func (p *PackStore) ReadSlice(packID uuid.UUID, offset, length uint32) ([]byte, error) {
	if length == 0 || length > MaxExtentSize {
		return nil, ErrInvalidValue
	}
	buf := make([]byte, length)
	if err := p.ReadAt(packID, offset, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (p *PackStore) openPackFileForRead(packID uuid.UUID) (*os.File, error) {
	file, err := os.Open(p.commitPackPath(packID))
	if err == nil {
		return file, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	if workPath := p.lookupWorkPackPath(packID); workPath != "" {
		file, err = os.Open(workPath)
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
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

func (p *PackStore) removeReadFileLocked(packID uuid.UUID) {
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

func (p *PackStore) acquireReadHandle(packID uuid.UUID) (*packReadHandle, error) {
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

func packFileName(packID uuid.UUID) string {
	return packID.String() + ".pack"
}

func workPackFileName(workDeltaID, packID uuid.UUID) string {
	if workDeltaID == uuid.Nil {
		return packFileName(packID)
	}
	return workDeltaID.String() + "-" + packID.String() + ".pack"
}

func packFilePath(dir string, packID uuid.UUID) string {
	return filepath.Join(dir, packFileName(packID))
}

func parsePackID(name string) (uuid.UUID, error) {
	if !strings.HasSuffix(name, ".pack") {
		return uuid.Nil, ErrInvalidValue
	}
	raw := strings.TrimSuffix(name, ".pack")
	if len(raw) != 36 {
		return uuid.Nil, ErrInvalidValue
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || id.String() != raw {
		return uuid.Nil, ErrInvalidValue
	}
	return id, nil
}

func parseWorkPackName(name string) (workDeltaID, packID uuid.UUID, err error) {
	if !strings.HasSuffix(name, ".pack") {
		return uuid.Nil, uuid.Nil, ErrInvalidValue
	}
	raw := strings.TrimSuffix(name, ".pack")
	if len(raw) == 36 {
		id, parseErr := parsePackID(name)
		if parseErr != nil {
			return uuid.Nil, uuid.Nil, parseErr
		}
		return uuid.Nil, id, nil
	}
	if len(raw) == 73 && raw[36] == '-' {
		deltaRaw := raw[:36]
		packRaw := raw[37:]
		did, dErr := uuid.Parse(deltaRaw)
		if dErr != nil || did == uuid.Nil || did.String() != deltaRaw {
			return uuid.Nil, uuid.Nil, ErrInvalidValue
		}
		pid, pErr := uuid.Parse(packRaw)
		if pErr != nil || pid == uuid.Nil || pid.String() != packRaw {
			return uuid.Nil, uuid.Nil, ErrInvalidValue
		}
		return did, pid, nil
	}
	return uuid.Nil, uuid.Nil, ErrInvalidValue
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
