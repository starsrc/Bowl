package disk

import (
	"os"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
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

type packReadCache struct {
	mu        sync.RWMutex
	files     map[uuid.UUID]*packReadHandle
	clock     []uuid.UUID
	clockIdx  map[uuid.UUID]int
	clockHand int
	closed    bool
}

func newPackReadCache() packReadCache {
	return packReadCache{
		files:    make(map[uuid.UUID]*packReadHandle),
		clockIdx: make(map[uuid.UUID]int),
	}
}

func (c *packReadCache) removeLocked(packID uuid.UUID) {
	handle, ok := c.files[packID]
	if !ok {
		return
	}
	delete(c.files, packID)
	if idx, hasIdx := c.clockIdx[packID]; hasIdx {
		delete(c.clockIdx, packID)
		last := len(c.clock) - 1
		if idx != last {
			moved := c.clock[last]
			c.clock[idx] = moved
			c.clockIdx[moved] = idx
		}
		c.clock = c.clock[:last]
		if len(c.clock) == 0 || c.clockHand >= len(c.clock) {
			c.clockHand = 0
		}
	}
	handle.release()
}

func (c *packReadCache) evictForInsertLocked(limit int) {
	for len(c.files) >= limit && len(c.clock) > 0 {
		if c.clockHand >= len(c.clock) {
			c.clockHand = 0
		}
		packID := c.clock[c.clockHand]
		h := c.files[packID]
		if h != nil && h.accessed.Swap(false) {
			c.clockHand++
			if c.clockHand >= len(c.clock) {
				c.clockHand = 0
			}
			continue
		}
		c.removeLocked(packID)
	}
}

func (c *packReadCache) acquire(
	packID uuid.UUID,
	limit int,
	rejectClosed bool,
	lookupOverride func(uuid.UUID) *packReadHandle,
	openFn func(uuid.UUID) (*os.File, error),
) (*packReadHandle, error) {
	c.mu.RLock()
	if rejectClosed && c.closed {
		c.mu.RUnlock()
		return nil, ErrClosed
	}
	if lookupOverride != nil {
		if h := lookupOverride(packID); h != nil {
			c.mu.RUnlock()
			return h, nil
		}
	}
	if h := c.files[packID]; h != nil && h.acquire() {
		if !h.accessed.Load() {
			h.accessed.Store(true)
		}
		c.mu.RUnlock()
		return h, nil
	}
	c.mu.RUnlock()

	file, err := openFn(packID)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if rejectClosed && c.closed {
		c.mu.Unlock()
		_ = file.Close()
		return nil, ErrClosed
	}
	if lookupOverride != nil {
		if h := lookupOverride(packID); h != nil {
			c.mu.Unlock()
			_ = file.Close()
			return h, nil
		}
	}
	if existing := c.files[packID]; existing != nil && existing.acquire() {
		if !existing.accessed.Load() {
			existing.accessed.Store(true)
		}
		c.mu.Unlock()
		_ = file.Close()
		return existing, nil
	}
	nh := &packReadHandle{file: file}
	if c.closed {
		nh.refs.Store(1)
		c.mu.Unlock()
		return nh, nil
	}
	c.evictForInsertLocked(limit)
	nh.refs.Store(2)
	c.files[packID] = nh
	c.clockIdx[packID] = len(c.clock)
	c.clock = append(c.clock, packID)
	c.mu.Unlock()
	return nh, nil
}

func (c *packReadCache) remove(packID uuid.UUID) {
	c.mu.Lock()
	c.removeLocked(packID)
	c.mu.Unlock()
}

func (c *packReadCache) close() {
	c.mu.Lock()
	c.closed = true
	for id := range c.files {
		c.removeLocked(id)
	}
	c.mu.Unlock()
}

func (c *packReadCache) len() int {
	c.mu.RLock()
	n := len(c.files)
	c.mu.RUnlock()
	return n
}
