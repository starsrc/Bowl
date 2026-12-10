package vfs

import (
	"slices"
	"sync"
	"syscall"

	"github.com/starsrc/bowl/internal/fsmodel"
)

type fileHandle struct {
	fh         uint64
	ino        uint64
	flags      uint32
	isDir      bool
	directIO   bool
	appendMode bool
	canWrite   bool

	dirMu            sync.Mutex
	dirPage          []fsmodel.DirEntryPlus
	dirPageHasInodes bool
	dirBaseOff       uint64
	dirLastName      string
	dirEOF           bool

	statsMu   sync.Mutex
	statsSnap []byte
}

func (h *fileHandle) resetDirCacheLocked() {
	h.dirPage = nil
	h.dirPageHasInodes = false
	h.dirBaseOff = 0
	h.dirLastName = ""
	h.dirEOF = false
}

type handleTable struct {
	mu               sync.Mutex
	nextFH           uint64
	handles          map[uint64]*fileHandle
	openFiles        int
	openDirs         int
	openCount        map[uint64]int
	cachedWriteCount map[uint64]int
	orphans          map[uint64]struct{}
	removedDirs      map[uint64]fsmodel.Inode
}

func newHandleTable() *handleTable {
	return &handleTable{
		nextFH:           1,
		handles:          make(map[uint64]*fileHandle),
		openCount:        make(map[uint64]int),
		cachedWriteCount: make(map[uint64]int),
		orphans:          make(map[uint64]struct{}),
		removedDirs:      make(map[uint64]fsmodel.Inode),
	}
}

func (t *handleTable) open(ino uint64, flags uint32, isDir, directIO bool) *fileHandle {
	accMode := flags & uint32(syscall.O_ACCMODE)
	canWrite := !isDir && (accMode == syscall.O_WRONLY || accMode == syscall.O_RDWR)
	appendMode := !isDir && flags&uint32(syscall.O_APPEND) != 0

	t.mu.Lock()
	fh := t.nextFH
	t.nextFH++
	h := &fileHandle{
		fh:         fh,
		ino:        ino,
		flags:      flags,
		isDir:      isDir,
		directIO:   directIO,
		appendMode: appendMode,
		canWrite:   canWrite,
	}
	t.handles[fh] = h
	t.openCount[ino]++
	if isDir {
		t.openDirs++
	} else {
		t.openFiles++
		if canWrite && !directIO {
			t.cachedWriteCount[ino]++
		}
	}
	t.mu.Unlock()
	return h
}

func (t *handleTable) get(fh uint64) (*fileHandle, bool) {
	t.mu.Lock()
	h, ok := t.handles[fh]
	t.mu.Unlock()
	return h, ok
}

func (t *handleTable) release(fh uint64) (released *fileHandle, lastForIno, wasOrphan bool) {
	t.mu.Lock()
	h, ok := t.handles[fh]
	if !ok {
		t.mu.Unlock()
		return nil, false, false
	}
	delete(t.handles, fh)
	if h.isDir {
		t.openDirs--
	} else {
		t.openFiles--
		if h.canWrite && !h.directIO {
			if c := t.cachedWriteCount[h.ino] - 1; c <= 0 {
				delete(t.cachedWriteCount, h.ino)
			} else {
				t.cachedWriteCount[h.ino] = c
			}
		}
	}
	rem := t.openCount[h.ino] - 1
	if rem <= 0 {
		delete(t.openCount, h.ino)
		lastForIno = true
		if _, orphan := t.orphans[h.ino]; orphan {
			wasOrphan = true
			delete(t.orphans, h.ino)
		}
		delete(t.removedDirs, h.ino)
	} else {
		t.openCount[h.ino] = rem
	}
	t.mu.Unlock()

	if h.isDir {
		h.dirMu.Lock()
		h.resetDirCacheLocked()
		h.dirMu.Unlock()
	}
	return h, lastForIno, wasOrphan
}

func (t *handleTable) isOpen(ino uint64) bool {
	t.mu.Lock()
	open := t.openCount[ino] > 0
	t.mu.Unlock()
	return open
}

func (t *handleTable) anyOpenFiles() bool {
	t.mu.Lock()
	anyOpen := t.openFiles > 0
	t.mu.Unlock()
	return anyOpen
}

func (t *handleTable) anyOpenDirs() bool {
	t.mu.Lock()
	anyOpen := t.openDirs > 0
	t.mu.Unlock()
	return anyOpen
}

func (t *handleTable) hasCachedWriteHandle(ino uint64) bool {
	t.mu.Lock()
	has := t.cachedWriteCount[ino] > 0
	t.mu.Unlock()
	return has
}

func (t *handleTable) markOrphan(ino uint64) {
	t.mu.Lock()
	t.orphans[ino] = struct{}{}
	t.mu.Unlock()
}

func (t *handleTable) clearOrphan(ino uint64) {
	t.mu.Lock()
	delete(t.orphans, ino)
	t.mu.Unlock()
}

func (t *handleTable) markRemovedDir(inode fsmodel.Inode) {
	t.mu.Lock()
	if t.openCount[inode.Ino] > 0 {
		inode.Nlink = 0
		t.removedDirs[inode.Ino] = inode
	}
	t.mu.Unlock()
}

func (t *handleTable) isRemovedDir(ino uint64) bool {
	t.mu.Lock()
	_, removed := t.removedDirs[ino]
	t.mu.Unlock()
	return removed
}

func (t *handleTable) removedDirInode(ino uint64) (fsmodel.Inode, bool) {
	t.mu.Lock()
	inode, ok := t.removedDirs[ino]
	t.mu.Unlock()
	return inode, ok
}

func (t *handleTable) dirCacheLen(fh uint64) int {
	h, ok := t.get(fh)
	if !ok || !h.isDir {
		return 0
	}
	h.dirMu.Lock()
	n := len(h.dirPage)
	h.dirMu.Unlock()
	return n
}

func (t *handleTable) openInodes() []uint64 {
	t.mu.Lock()
	out := make([]uint64, 0, len(t.openCount))
	for ino, count := range t.openCount {
		if count > 0 && ino != VirtualStatsIno {
			out = append(out, ino)
		}
	}
	t.mu.Unlock()
	slices.Sort(out)
	return out
}

func (t *handleTable) resetAllDirCaches() {
	t.mu.Lock()
	dirs := make([]*fileHandle, 0, t.openDirs)
	for _, h := range t.handles {
		if h.isDir {
			dirs = append(dirs, h)
		}
	}
	t.mu.Unlock()
	for _, h := range dirs {
		h.dirMu.Lock()
		h.resetDirCacheLocked()
		h.dirMu.Unlock()
	}
}
