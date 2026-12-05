package disk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
)

const DefaultMaxOpenSharedReadPacks = 64

type SharedPackStats struct {
	PackCount     int
	PhysicalBytes uint64
	OpenReadFDs   int
}

type SharedPackGCStats struct {
	StaleRefsRemoved int
	PacksScanned     int
	PacksDeleted     int
	BytesReclaimed   uint64
}

type SharedPackPool struct {
	dir              string
	catalog          sharedPackCatalog
	maxOpenReadPacks int

	mu                 sync.Mutex
	closed             bool
	packs              map[uuid.UUID]uint64
	meta               map[uuid.UUID]sharedPackMeta
	totalPhysicalBytes uint64
	atomicPhysical     atomic.Uint64

	syncFileHook   func(packID uuid.UUID) error
	syncDirHook    func(dir string) error
	removePackHook func(packID uuid.UUID) error

	filesMu       sync.RWMutex
	readFiles     map[uuid.UUID]*packReadHandle
	readClock     []uuid.UUID
	readClockIdx  map[uuid.UUID]int
	readClockHand int
	closedFiles   bool

	closeOnce sync.Once
	closeErr  error
}

func openSharedPackPool(dir string, catalog sharedPackCatalog, maxOpenReadPacks int) (*SharedPackPool, error) {
	if dir == "" || catalog == nil {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if maxOpenReadPacks <= 0 {
		maxOpenReadPacks = DefaultMaxOpenSharedReadPacks
	}

	metaMap, err := catalog.LoadAllSharedPackMeta()
	if err != nil {
		return nil, err
	}

	p := &SharedPackPool{
		dir:              dir,
		catalog:          catalog,
		maxOpenReadPacks: maxOpenReadPacks,
		packs:            make(map[uuid.UUID]uint64, len(metaMap)),
		meta:             metaMap,
		readFiles:        make(map[uuid.UUID]*packReadHandle),
		readClockIdx:     make(map[uuid.UUID]int),
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rmErr := os.Remove(filepath.Join(dir, name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return nil, rmErr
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
		if _, hasMeta := p.meta[packID]; !hasMeta {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return nil, infoErr
		}
		sz := uint64(max(info.Size(), 0))
		p.packs[packID] = sz
		p.totalPhysicalBytes += sz
	}
	p.atomicPhysical.Store(p.totalPhysicalBytes)
	return p, nil
}

func (p *SharedPackPool) Dir() string {
	return p.dir
}

func (p *SharedPackPool) packPath(packID uuid.UUID) string {
	return packFilePath(p.dir, packID)
}

func (p *SharedPackPool) openReadPackLimit() int {
	if p.maxOpenReadPacks > 0 {
		return p.maxOpenReadPacks
	}
	return DefaultMaxOpenSharedReadPacks
}

func (p *SharedPackPool) syncPackFile(packID uuid.UUID, f *os.File) error {
	if p.syncFileHook != nil {
		if err := p.syncFileHook(packID); err != nil {
			return err
		}
	}
	return syncFileData(f)
}

func (p *SharedPackPool) syncPoolDir() error {
	if p.syncDirHook != nil {
		if err := p.syncDirHook(p.dir); err != nil {
			return err
		}
	}
	return syncDir(p.dir)
}

func (p *SharedPackPool) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()

		p.filesMu.Lock()
		p.closedFiles = true
		for id := range p.readFiles {
			p.removeReadFileLocked(id)
		}
		p.filesMu.Unlock()
	})
	return p.closeErr
}

func (p *SharedPackPool) Stats() SharedPackStats {
	p.mu.Lock()
	packCount := len(p.packs)
	physBytes := p.totalPhysicalBytes
	p.mu.Unlock()

	p.filesMu.RLock()
	openFDs := len(p.readFiles)
	p.filesMu.RUnlock()

	return SharedPackStats{
		PackCount:     packCount,
		PhysicalBytes: physBytes,
		OpenReadFDs:   openFDs,
	}
}

func (p *SharedPackPool) PhysicalBytes() uint64 {
	return p.atomicPhysical.Load()
}

func (p *SharedPackPool) PackSize(packID uuid.UUID) (uint64, bool) {
	if packID == uuid.Nil {
		return 0, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0, false
	}
	sz, ok := p.packs[packID]
	return sz, ok
}

func (p *SharedPackPool) AdoptFile(ctx context.Context, packID uuid.UUID, srcPath string) (uint64, error) {
	if packID == uuid.Nil || srcPath == "" {
		return 0, ErrInvalidValue
	}
	f, err := os.OpenFile(srcPath, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, ErrNotFound
		}
		return 0, err
	}
	defer func() { _ = f.Close() }()
	return p.Adopt(ctx, packID, f)
}

func (p *SharedPackPool) Adopt(ctx context.Context, packID uuid.UUID, r io.Reader) (uint64, error) {
	if packID == uuid.Nil || r == nil {
		return 0, ErrInvalidValue
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return 0, ErrClosed
	}
	p.mu.Unlock()

	tmpID, err := nextMonotonicUUIDv7()
	if err != nil {
		return 0, err
	}
	dstPath := p.packPath(packID)
	tmpPath := filepath.Join(p.dir, packID.String()+"."+tmpID.String()+".tmp")

	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, err
	}

	hasher := sha256.New()
	limit := int64(DefaultMaxPackSize) + 1
	written, copyErr := io.Copy(io.MultiWriter(f, hasher), io.LimitReader(r, limit))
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
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return 0, ctxErr
		}
	}

	syncErr := p.syncPackFile(packID, f)
	chmodErr := f.Chmod(0o444)
	closeErr := f.Close()
	if syncErr != nil || chmodErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		return 0, errors.Join(syncErr, chmodErr, closeErr)
	}

	sz := uint64(written)
	digestHex := hex.EncodeToString(hasher.Sum(nil))
	newMeta := sharedPackMeta{
		Size:   sz,
		SHA256: digestHex,
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		_ = os.Remove(tmpPath)
		return 0, ErrClosed
	}

	if existing, exists := p.meta[packID]; exists {
		if existing.Size != newMeta.Size || existing.SHA256 != newMeta.SHA256 {
			_ = os.Remove(tmpPath)
			return 0, ErrPackIntegrity
		}
		if _, hasFile := p.packs[packID]; hasFile {
			_ = os.Remove(tmpPath)
			return existing.Size, nil
		}
		if renErr := os.Rename(tmpPath, dstPath); renErr != nil {
			_ = os.Remove(tmpPath)
			return 0, renErr
		}
		if dirErr := p.syncPoolDir(); dirErr != nil {
			return 0, dirErr
		}
		p.packs[packID] = sz
		p.totalPhysicalBytes += sz
		p.atomicPhysical.Store(p.totalPhysicalBytes)
		return sz, nil
	}

	if putErr := p.catalog.PutSharedPackMeta(packID, newMeta, true); putErr != nil {
		_ = os.Remove(tmpPath)
		return 0, putErr
	}
	if renErr := os.Rename(tmpPath, dstPath); renErr != nil {
		_ = os.Remove(tmpPath)
		_ = p.catalog.DeleteSharedPackMeta(packID, true)
		return 0, renErr
	}
	if dirErr := p.syncPoolDir(); dirErr != nil {
		return 0, dirErr
	}

	p.meta[packID] = newMeta
	p.packs[packID] = sz
	p.totalPhysicalBytes += sz
	p.atomicPhysical.Store(p.totalPhysicalBytes)
	return sz, nil
}

func (p *SharedPackPool) lookupExpectedMeta(packID uuid.UUID) (sharedPackMeta, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return sharedPackMeta{}, ErrClosed
	}
	meta, ok := p.meta[packID]
	if !ok {
		if _, statErr := os.Stat(p.packPath(packID)); statErr == nil {
			return sharedPackMeta{}, ErrPackIntegrity
		}
		return sharedPackMeta{}, ErrNotFound
	}
	return meta, nil
}

func (p *SharedPackPool) openAndVerifyReadOnly(packID uuid.UUID) (*os.File, sharedPackMeta, error) {
	meta, err := p.lookupExpectedMeta(packID)
	if err != nil {
		return nil, sharedPackMeta{}, err
	}
	f, err := os.OpenFile(p.packPath(packID), os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, sharedPackMeta{}, ErrNotFound
		}
		return nil, sharedPackMeta{}, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, sharedPackMeta{}, err
	}
	if uint64(max(info.Size(), 0)) != meta.Size {
		_ = f.Close()
		return nil, sharedPackMeta{}, ErrPackIntegrity
	}

	hasher := sha256.New()
	copied, copyErr := io.Copy(hasher, io.NewSectionReader(f, 0, info.Size()))
	if copyErr != nil {
		_ = f.Close()
		return nil, sharedPackMeta{}, copyErr
	}
	if uint64(copied) != meta.Size || hex.EncodeToString(hasher.Sum(nil)) != meta.SHA256 {
		_ = f.Close()
		return nil, sharedPackMeta{}, ErrPackIntegrity
	}
	return f, meta, nil
}

func (p *SharedPackPool) VerifyPack(packID uuid.UUID) error {
	if packID == uuid.Nil {
		return ErrInvalidValue
	}
	f, _, err := p.openAndVerifyReadOnly(packID)
	if err != nil {
		return err
	}
	return f.Close()
}

func (p *SharedPackPool) ReadPackBytes(packID uuid.UUID) ([]byte, error) {
	if packID == uuid.Nil {
		return nil, ErrInvalidValue
	}
	meta, err := p.lookupExpectedMeta(packID)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(p.packPath(packID), os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, int64(DefaultMaxPackSize)+1))
	if err != nil {
		return nil, err
	}
	if uint64(len(raw)) != meta.Size {
		return nil, ErrPackIntegrity
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != meta.SHA256 {
		return nil, ErrPackIntegrity
	}
	return raw, nil
}

func (p *SharedPackPool) ReadAt(packID uuid.UUID, offset uint32, dst []byte) error {
	if packID == uuid.Nil || len(dst) == 0 || uint32(len(dst)) > MaxExtentSize {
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

func (p *SharedPackPool) ReadSlice(packID uuid.UUID, offset, length uint32) ([]byte, error) {
	if length == 0 || length > MaxExtentSize {
		return nil, ErrInvalidValue
	}
	buf := make([]byte, length)
	if err := p.ReadAt(packID, offset, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (p *SharedPackPool) removeReadFileLocked(packID uuid.UUID) {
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

func (p *SharedPackPool) evictReadFileForInsertLocked(limit int) {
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

func (p *SharedPackPool) acquireReadHandle(packID uuid.UUID) (*packReadHandle, error) {
	p.filesMu.RLock()
	if p.closedFiles {
		p.filesMu.RUnlock()
		return nil, ErrClosed
	}
	if h := p.readFiles[packID]; h != nil && h.acquire() {
		if !h.accessed.Load() {
			h.accessed.Store(true)
		}
		p.filesMu.RUnlock()
		return h, nil
	}
	p.filesMu.RUnlock()

	file, _, err := p.openAndVerifyReadOnly(packID)
	if err != nil {
		return nil, err
	}

	p.filesMu.Lock()
	if p.closedFiles {
		p.filesMu.Unlock()
		_ = file.Close()
		return nil, ErrClosed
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
	p.evictReadFileForInsertLocked(p.openReadPackLimit())
	nh.refs.Store(2)
	p.readFiles[packID] = nh
	p.readClockIdx[packID] = len(p.readClock)
	p.readClock = append(p.readClock, packID)
	p.filesMu.Unlock()
	return nh, nil
}

func (p *SharedPackPool) sweepUnreferencedPacks(ctx context.Context, livePacks map[uuid.UUID]struct{}) (scanned, deleted int, reclaimed uint64, err error) {
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, 0, 0, ctxErr
		}
	}

	entries, readErr := os.ReadDir(p.dir)
	if readErr != nil {
		return 0, 0, 0, readErr
	}

	candidates := make(map[uuid.UUID]uint64)
	var errs []error
	dirChanged := false

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if rmErr := os.Remove(filepath.Join(p.dir, name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
			} else {
				dirChanged = true
			}
			continue
		}
		if !strings.HasSuffix(name, ".pack") {
			continue
		}
		pid, parseErr := parsePackID(name)
		if parseErr != nil || pid == uuid.Nil {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			if !errors.Is(infoErr, os.ErrNotExist) {
				errs = append(errs, infoErr)
			}
			continue
		}
		candidates[pid] = uint64(max(info.Size(), 0))
	}

	p.mu.Lock()
	for pid := range p.meta {
		if _, exists := candidates[pid]; !exists {
			candidates[pid] = 0
		}
	}
	p.mu.Unlock()

	ordered := make([]uuid.UUID, 0, len(candidates))
	for pid := range candidates {
		ordered = append(ordered, pid)
	}
	slices.SortFunc(ordered, compareUUID)

	for _, pid := range ordered {
		if ctx != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				errs = append(errs, ctxErr)
				break
			}
		}
		scanned++
		if _, isLive := livePacks[pid]; isLive {
			continue
		}

		if p.removePackHook != nil {
			if hookErr := p.removePackHook(pid); hookErr != nil {
				errs = append(errs, hookErr)
				continue
			}
		}

		p.filesMu.Lock()
		p.removeReadFileLocked(pid)
		p.filesMu.Unlock()

		fileRemoved := false
		if rmErr := os.Remove(p.packPath(pid)); rmErr != nil {
			if !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
				continue
			}
		} else {
			fileRemoved = true
			dirChanged = true
		}

		if delErr := p.catalog.DeleteSharedPackMeta(pid, true); delErr != nil {
			errs = append(errs, delErr)
			continue
		}

		p.mu.Lock()
		if sz, ok := p.packs[pid]; ok {
			delete(p.packs, pid)
			p.totalPhysicalBytes = saturatingSub(p.totalPhysicalBytes, sz)
			p.atomicPhysical.Store(p.totalPhysicalBytes)
		}
		delete(p.meta, pid)
		p.mu.Unlock()

		if fileRemoved || candidates[pid] > 0 {
			deleted++
			reclaimed += candidates[pid]
		}
	}

	if dirChanged {
		if syncErr := p.syncPoolDir(); syncErr != nil {
			errs = append(errs, syncErr)
		}
	}

	return scanned, deleted, reclaimed, errors.Join(errs...)
}
