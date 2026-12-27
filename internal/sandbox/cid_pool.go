package sandbox

import (
	"fmt"
	"math"
	"sync"
)

const minGuestVsockCID uint32 = 3

type cidPool struct {
	mu   sync.Mutex
	next uint32
	used map[uint32]struct{}
	free []uint32
}

func nextGuestVsockCID(cid uint32) uint32 {
	if cid == math.MaxUint32 {
		return minGuestVsockCID
	}
	return cid + 1
}

func (p *cidPool) acquire() (uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.used == nil {
		p.used = make(map[uint32]struct{})
	}
	if n := len(p.free); n > 0 {
		cid := p.free[n-1]
		p.free = p.free[:n-1]
		p.used[cid] = struct{}{}
		return cid, nil
	}

	start := max(p.next, minGuestVsockCID)
	cid := start
	for {
		if _, inUse := p.used[cid]; !inUse {
			p.used[cid] = struct{}{}
			p.next = nextGuestVsockCID(cid)
			return cid, nil
		}
		cid = nextGuestVsockCID(cid)
		if cid == start {
			return 0, fmt.Errorf("%w: no available vsock CIDs", ErrInvalidInput)
		}
	}
}

func (p *cidPool) release(cid uint32) {
	if cid < minGuestVsockCID {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.used[cid]; !ok {
		return
	}
	delete(p.used, cid)
	p.free = append(p.free, cid)
}
