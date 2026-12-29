package env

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

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/objectstore"
)

const DefaultMaxIdleImages = 16

type BundleLoader func(ctx context.Context) (*ext4meta.Bundle, error)

type metaIndexEntry struct {
	lba     uint64
	fileOff int64
}

type cachedImage struct {
	stackDigest string
	diskSize    int64
	blockSize   uint32
	metaPath    string
	metaFile    *os.File
	metaIndex   []metaIndexEntry
	dataRuns    []ext4meta.DataRun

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

	mu       sync.Mutex
	closed   bool
	entries  map[string]*cachedImage
	inflight map[string]*inflightLoad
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
		entries:  make(map[string]*cachedImage),
		inflight: make(map[string]*inflightLoad),
		lru:      list.New(),
	}, nil
}

func (c *ImageCache) Acquire(ctx context.Context, stackDigest string, loader BundleLoader, objects objectstore.Reader) (*ReadOnlyImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if strings.TrimSpace(stackDigest) == "" {
		return nil, fmt.Errorf("%w: stackDigest must not be empty", ErrInvalidInput)
	}
	if loader == nil {
		return nil, fmt.Errorf("%w: loader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for {
		entry, call, isLeader, err := c.acquireExistingOrJoin(stackDigest)
		if err != nil {
			return nil, err
		}
		if entry != nil {
			return &ReadOnlyImage{
				cache:   c,
				entry:   entry,
				objects: objects,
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

		entry, err = c.runLeaderLoad(ctx, stackDigest, call, loader)
		if err != nil {
			return nil, err
		}
		return &ReadOnlyImage{
			cache:   c,
			entry:   entry,
			objects: objects,
		}, nil
	}
}

func (c *ImageCache) acquireExistingOrJoin(stackDigest string) (*cachedImage, *inflightLoad, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil, nil, false, ErrClosed
	}
	if entry, ok := c.entries[stackDigest]; ok {
		if entry.lruElem != nil {
			c.lru.Remove(entry.lruElem)
			entry.lruElem = nil
		}
		entry.refs++
		return entry, nil, false, nil
	}
	if call, ok := c.inflight[stackDigest]; ok {
		return nil, call, false, nil
	}
	call := &inflightLoad{done: make(chan struct{})}
	c.inflight[stackDigest] = call
	return nil, call, true, nil
}

func (c *ImageCache) runLeaderLoad(ctx context.Context, stackDigest string, call *inflightLoad, loader BundleLoader) (*cachedImage, error) {
	completed := false
	defer func() {
		if !completed {
			c.abortInflightLoad(stackDigest, call, fmt.Errorf("%w: loader panicked", ErrInvalidFormat))
		}
	}()

	entry, loadErr := c.loadEntry(ctx, stackDigest, loader)
	completed = true

	destroyEntry, err := c.finishLoad(stackDigest, call, entry, loadErr)
	if destroyEntry != nil {
		_ = destroyEntry.destroy()
	}
	if err != nil {
		return nil, err
	}
	return entry, nil
}

func (c *ImageCache) abortInflightLoad(stackDigest string, call *inflightLoad, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inflight[stackDigest] == call {
		delete(c.inflight, stackDigest)
		call.err = err
		close(call.done)
	}
}

func (c *ImageCache) finishLoad(stackDigest string, call *inflightLoad, entry *cachedImage, loadErr error) (*cachedImage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.inflight, stackDigest)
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
	c.entries[stackDigest] = entry
	close(call.done)
	return nil, nil
}

func cmpMetaBlock(a, b ext4meta.MetaBlock) int {
	return cmp.Compare(a.LBA, b.LBA)
}

func (c *ImageCache) loadEntry(ctx context.Context, stackDigest string, loader BundleLoader) (*cachedImage, error) {
	bundle, err := loader(ctx)
	if err != nil {
		return nil, err
	}
	finalName := fmt.Sprintf("%s-%d.meta", sanitizeFilename(stackDigest), c.seq.Add(1))
	finalPath := filepath.Join(c.dir, finalName)
	return materializeBundle(finalPath, stackDigest, bundle)
}

func materializeBundle(finalPath, stackDigest string, bundle *ext4meta.Bundle) (*cachedImage, error) {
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

	metaPath, metaFile, metaIndex, err := writeMetaFileAt(finalPath, blockSize, metaBlocks)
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
		stackDigest: stackDigest,
		diskSize:    bundle.DiskSizeBytes,
		blockSize:   blockSize,
		metaPath:    metaPath,
		metaFile:    metaFile,
		metaIndex:   metaIndex,
		dataRuns:    dataRuns,
	}, nil
}

func writeMetaFileAt(finalPath string, blockSize uint32, metaBlocks []ext4meta.MetaBlock) (string, *os.File, []metaIndexEntry, error) {
	tmpFile, err := os.CreateTemp(filepath.Dir(finalPath), "meta-*.tmp")
	if err != nil {
		return "", nil, nil, fmt.Errorf("create temp meta file: %w", err)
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
			return "", nil, nil, fmt.Errorf("%w: meta block %d length %d != %d", ErrInvalidFormat, mb.LBA, len(mb.Data), blockSize)
		}
		if _, err := tmpFile.Write(mb.Data); err != nil {
			return "", nil, nil, fmt.Errorf("write meta block %d: %w", mb.LBA, err)
		}
		metaIndex = append(metaIndex, metaIndexEntry{
			lba:     mb.LBA,
			fileOff: curOff,
		})
		curOff += int64(blockSize)
	}

	if err := tmpFile.Close(); err != nil {
		return "", nil, nil, fmt.Errorf("close temp meta file: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", nil, nil, fmt.Errorf("rename meta file: %w", err)
	}
	cleanupTmp = false

	metaFile, err := os.Open(finalPath)
	if err != nil {
		_ = os.Remove(finalPath)
		return "", nil, nil, fmt.Errorf("open meta file: %w", err)
	}
	return finalPath, metaFile, metaIndex, nil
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
		delete(c.entries, entry.stackDigest)
		return []*cachedImage{entry}
	}

	var toDestroy []*cachedImage
	entry.lruElem = c.lru.PushFront(entry)
	for c.lru.Len() > c.maxIdle {
		back := c.lru.Back()
		c.lru.Remove(back)
		victim := back.Value.(*cachedImage)
		victim.lruElem = nil
		delete(c.entries, victim.stackDigest)
		toDestroy = append(toDestroy, victim)
	}
	return toDestroy
}

func (c *ImageCache) EvictIdle(stackDigest string) error {
	c.mu.Lock()
	entry, ok := c.entries[stackDigest]
	if !ok || entry.refs > 0 {
		c.mu.Unlock()
		return nil
	}
	if entry.lruElem != nil {
		c.lru.Remove(entry.lruElem)
		entry.lruElem = nil
	}
	delete(c.entries, stackDigest)
	c.mu.Unlock()
	return entry.destroy()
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
