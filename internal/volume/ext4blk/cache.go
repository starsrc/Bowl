package ext4blk

import (
	"cmp"
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const DefaultMaxIdleImages = 16

type bundleLoader = func(ctx context.Context) (*ext4meta.Bundle, error)

type metaIndexEntry struct {
	lba     uint64
	fileOff int64
}

type cachedImage struct {
	layerID     layer.LayerID
	diskSize    int64
	blockSize   uint32
	metaPath    string
	metaFile    *os.File
	metaIndex   []metaIndexEntry
	dataRuns    []ext4meta.DataRun
	manifestOff int64
	manifestLen int64

	refs    int
	lruElem *list.Element
}

func (ci *cachedImage) destroy() error {
	var errs []error
	if ci.metaFile != nil {
		if err := ci.metaFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close meta file %s: %w", ci.metaPath, err))
		}
		ci.metaFile = nil
	}
	if ci.metaPath != "" {
		if err := os.Remove(ci.metaPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove meta file %s: %w", ci.metaPath, err))
		}
		ci.metaPath = ""
	}
	return errors.Join(errs...)
}

type inflightLoad struct {
	done chan struct{}
	err  error
}

type ImageCache struct {
	dir     string
	maxIdle int
	seq     atomic.Uint64
	ioStats ioStats

	mu       sync.Mutex
	closed   bool
	entries  map[layer.LayerID]*cachedImage
	inflight map[layer.LayerID]*inflightLoad
	lru      *list.List
}

func NewImageCache(cacheDir string, maxIdle int) (*ImageCache, error) {
	if strings.TrimSpace(cacheDir) == "" {
		return nil, fmt.Errorf("%w: cacheDir must not be empty", ErrInvalidInput)
	}
	if maxIdle < 0 {
		return nil, fmt.Errorf("%w: maxIdle must not be negative", ErrInvalidInput)
	}
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("create image cache dir %s: %w", cacheDir, err)
	}
	return &ImageCache{
		dir:      cacheDir,
		maxIdle:  maxIdle,
		entries:  make(map[layer.LayerID]*cachedImage),
		inflight: make(map[layer.LayerID]*inflightLoad),
		lru:      list.New(),
	}, nil
}

func (c *ImageCache) Acquire(ctx context.Context, layerID layer.LayerID, loader bundleLoader, reader ExtentReader) (*SharedImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if loader == nil {
		return nil, fmt.Errorf("%w: loader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for {
		entry, call, isLeader, err := c.acquireExistingOrJoin(layerID)
		if err != nil {
			return nil, err
		}
		if entry != nil {
			return &SharedImage{
				cache:  c,
				entry:  entry,
				reader: reader,
			}, nil
		}
		if !isLeader {
			select {
			case <-call.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if call.err != nil {
				if (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return nil, call.err
			}
			continue
		}

		entry, err = c.runLeaderLoad(ctx, layerID, call, loader)
		if err != nil {
			return nil, err
		}
		return &SharedImage{
			cache:  c,
			entry:  entry,
			reader: reader,
		}, nil
	}
}

func (c *ImageCache) acquireExistingOrJoin(layerID layer.LayerID) (*cachedImage, *inflightLoad, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, nil, false, ErrClosed
	}
	if entry, ok := c.entries[layerID]; ok {
		if entry.lruElem != nil {
			c.lru.Remove(entry.lruElem)
			entry.lruElem = nil
		}
		entry.refs++
		return entry, nil, false, nil
	}
	if call, ok := c.inflight[layerID]; ok {
		return nil, call, false, nil
	}
	call := &inflightLoad{done: make(chan struct{})}
	c.inflight[layerID] = call
	return nil, call, true, nil
}

func (c *ImageCache) runLeaderLoad(ctx context.Context, layerID layer.LayerID, call *inflightLoad, loader bundleLoader) (*cachedImage, error) {
	completed := false
	defer func() {
		if !completed {
			c.abortInflightLoad(layerID, call, fmt.Errorf("%w: loader panicked", ErrInvalidFormat))
		}
	}()

	entry, loadErr := c.loadEntry(ctx, layerID, loader)
	completed = true

	destroyEntry, err := c.finishLoad(layerID, call, entry, loadErr)
	if destroyEntry != nil {
		_ = destroyEntry.destroy()
	}
	if err != nil {
		return nil, err
	}
	return entry, nil
}

func (c *ImageCache) abortInflightLoad(layerID layer.LayerID, call *inflightLoad, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inflight[layerID] == call {
		delete(c.inflight, layerID)
		call.err = err
		close(call.done)
	}
}

func (c *ImageCache) finishLoad(layerID layer.LayerID, call *inflightLoad, entry *cachedImage, loadErr error) (*cachedImage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.inflight, layerID)
	if loadErr != nil {
		call.err = loadErr
		close(call.done)
		return nil, loadErr
	}
	if c.closed {
		call.err = ErrClosed
		close(call.done)
		return entry, ErrClosed
	}
	entry.refs = 1
	c.entries[layerID] = entry
	close(call.done)
	return nil, nil
}

func cmpMetaBlock(a, b ext4meta.MetaBlock) int {
	return cmp.Compare(a.LBA, b.LBA)
}

func OpenTransientImage(metaPath string, bundle *ext4meta.Bundle, extReader ExtentReader) (*SharedImage, error) {
	if strings.TrimSpace(metaPath) == "" {
		return nil, fmt.Errorf("%w: metaPath must not be empty", ErrInvalidInput)
	}
	if err := os.MkdirAll(filepath.Dir(metaPath), 0o755); err != nil {
		return nil, fmt.Errorf("create transient meta dir: %w", err)
	}
	entry, err := materializeBundle(metaPath, "", bundle)
	if err != nil {
		return nil, err
	}
	return &SharedImage{
		entry:  entry,
		reader: extReader,
	}, nil
}

func (c *ImageCache) loadEntry(ctx context.Context, layerID layer.LayerID, loader bundleLoader) (*cachedImage, error) {
	bundle, err := loader(ctx)
	if err != nil {
		return nil, err
	}
	finalName := fmt.Sprintf("%s-%d.meta", sanitizeFilename(string(layerID)), c.seq.Add(1))
	finalPath := filepath.Join(c.dir, finalName)
	return materializeBundle(finalPath, layerID, bundle)
}

func materializeBundle(finalPath string, layerID layer.LayerID, bundle *ext4meta.Bundle) (*cachedImage, error) {
	if bundle == nil {
		return nil, fmt.Errorf("%w: bundle must not be nil", ErrInvalidFormat)
	}
	if bundle.DiskSizeBytes <= 0 {
		return nil, fmt.Errorf("%w: invalid disk size %d", ErrInvalidFormat, bundle.DiskSizeBytes)
	}
	blockSize := bundle.BlockSize
	if blockSize == 0 {
		blockSize = ext4meta.BlockSize
	}
	if blockSize != ext4meta.BlockSize {
		return nil, fmt.Errorf("%w: unsupported block size %d", ErrInvalidFormat, blockSize)
	}

	metaBlocks := bundle.MetaBlocks
	if !slices.IsSortedFunc(metaBlocks, cmpMetaBlock) {
		metaBlocks = slices.Clone(metaBlocks)
		slices.SortFunc(metaBlocks, cmpMetaBlock)
	}

	metaPath, metaFile, metaIndex, manifestOff, manifestLen, err := writeMetaFileAt(
		finalPath,
		blockSize,
		metaBlocks,
		&bundle.BaseManifest,
	)
	if err != nil {
		return nil, err
	}

	dataRuns := slices.Clone(bundle.DataRuns)
	slices.SortFunc(dataRuns, func(a, b ext4meta.DataRun) int {
		if d := cmp.Compare(a.StartLBA, b.StartLBA); d != 0 {
			return d
		}
		return cmp.Compare(a.BlockOffset, b.BlockOffset)
	})

	return &cachedImage{
		layerID:     layerID,
		diskSize:    bundle.DiskSizeBytes,
		blockSize:   blockSize,
		metaPath:    metaPath,
		metaFile:    metaFile,
		metaIndex:   metaIndex,
		dataRuns:    dataRuns,
		manifestOff: manifestOff,
		manifestLen: manifestLen,
	}, nil
}

func writeMetaFileAt(
	finalPath string,
	blockSize uint32,
	metaBlocks []ext4meta.MetaBlock,
	manifest *ext4meta.BaseManifest,
) (string, *os.File, []metaIndexEntry, int64, int64, error) {
	tmpFile, err := os.CreateTemp(filepath.Dir(finalPath), "meta-*.tmp")
	if err != nil {
		return "", nil, nil, 0, 0, fmt.Errorf("create temp meta file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	metaIndex := make([]metaIndexEntry, 0, len(metaBlocks))
	var curOff int64
	for _, mb := range metaBlocks {
		if len(mb.Data) != int(blockSize) {
			return "", nil, nil, 0, 0, fmt.Errorf("%w: meta block %d length %d != %d", ErrInvalidFormat, mb.LBA, len(mb.Data), blockSize)
		}
		if _, err := tmpFile.Write(mb.Data); err != nil {
			return "", nil, nil, 0, 0, fmt.Errorf("write meta block %d: %w", mb.LBA, err)
		}
		metaIndex = append(metaIndex, metaIndexEntry{
			lba:     mb.LBA,
			fileOff: curOff,
		})
		curOff += int64(blockSize)
	}

	manifestBytes, _, err := ext4meta.EncodeBaseManifest(manifest)
	if err != nil {
		return "", nil, nil, 0, 0, fmt.Errorf("%w: encode base manifest: %w", ErrInvalidFormat, err)
	}
	manifestOff := curOff
	if _, err := tmpFile.Write(manifestBytes); err != nil {
		return "", nil, nil, 0, 0, fmt.Errorf("write base manifest: %w", err)
	}
	manifestLen := int64(len(manifestBytes))

	if err := tmpFile.Close(); err != nil {
		return "", nil, nil, 0, 0, fmt.Errorf("close temp meta file: %w", err)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", nil, nil, 0, 0, fmt.Errorf("rename meta file: %w", err)
	}
	cleanupTmp = false

	metaFile, err := os.Open(finalPath)
	if err != nil {
		_ = os.Remove(finalPath)
		return "", nil, nil, 0, 0, fmt.Errorf("open meta file: %w", err)
	}
	return finalPath, metaFile, metaIndex, manifestOff, manifestLen, nil
}

func (c *ImageCache) releaseEntry(entry *cachedImage) error {
	toDestroy := c.collectEvictions(entry)
	return destroyEntries(toDestroy)
}

func (c *ImageCache) collectEvictions(entry *cachedImage) []*cachedImage {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry.refs--
	if entry.refs > 0 {
		return nil
	}
	if c.closed || c.maxIdle == 0 {
		delete(c.entries, entry.layerID)
		return []*cachedImage{entry}
	}

	var toDestroy []*cachedImage
	entry.lruElem = c.lru.PushFront(entry)
	for c.lru.Len() > c.maxIdle {
		back := c.lru.Back()
		c.lru.Remove(back)
		victim := back.Value.(*cachedImage)
		victim.lruElem = nil
		delete(c.entries, victim.layerID)
		toDestroy = append(toDestroy, victim)
	}
	return toDestroy
}

func (c *ImageCache) Close() error {
	toDestroy := c.drainIdleEntries()
	return destroyEntries(toDestroy)
}

func (c *ImageCache) drainIdleEntries() []*cachedImage {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}
	c.closed = true
	var toDestroy []*cachedImage
	for id, entry := range c.entries {
		if entry.refs == 0 {
			if entry.lruElem != nil {
				c.lru.Remove(entry.lruElem)
				entry.lruElem = nil
			}
			delete(c.entries, id)
			toDestroy = append(toDestroy, entry)
		}
	}
	return toDestroy
}

func destroyEntries(entries []*cachedImage) error {
	var errs []error
	for _, item := range entries {
		if err := item.destroy(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *ImageCache) Stats() (total, idle int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries), c.lru.Len()
}

func (c *ImageCache) IOStats() IOStats {
	if c == nil {
		return IOStats{}
	}
	return c.ioStats.snapshot()
}

func sanitizeFilename(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for i := range len(raw) {
		ch := raw[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "img"
	}
	return b.String()
}
