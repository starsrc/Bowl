package vfs

import "sync"

const inodeLockStripes = 256

type inodeLockTable struct {
	stripes [inodeLockStripes]sync.RWMutex
}

func (t *inodeLockTable) stripe(ino uint64) *sync.RWMutex {
	idx := (ino ^ (ino >> 16) ^ (ino >> 32)) & (inodeLockStripes - 1)
	return &t.stripes[idx]
}

func (t *inodeLockTable) lock(ino uint64) func() {
	m := t.stripe(ino)
	m.Lock()
	return m.Unlock
}

func (t *inodeLockTable) rlock(ino uint64) func() {
	m := t.stripe(ino)
	m.RLock()
	return m.RUnlock
}
