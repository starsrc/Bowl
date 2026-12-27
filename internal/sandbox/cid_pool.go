package sandbox

import (
	"fmt"
	"math"
	"sync"
)

type cidPool struct {
	mu   sync.Mutex
	next uint32
	used map[uint32]struct{}
	free []uint32
}

func newCIDPool() *cidPool {
	return &cidPool{
		next: 3,
		used: make(map[uint32]struct{}),
	}
}

func (p *cidPool) acquire() (uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if n := len(p.free); n > 0 {
		cid := p.free[n-1]
		p.free = p.free[:n-1]
		p.used[cid] = struct{}{}
		return cid, nil
	}

	start := max(p.next, 3)
	cand := start
	for {
		if _, inUse := p.used[cand]; !inUse {
			p.used[cand] = struct{}{}
			if cand == math.MaxUint32 {
				p.next = 3
			} else {
				p.next = cand + 1
			}
			return cand, nil
		}
		if cand == math.MaxUint32 {
			cand = 3
		} else {
			cand++
		}
		if cand == start {
			return 0, fmt.Errorf("%w: no available vsock CIDs", ErrInvalidInput)
		}
	}
}

func (p *cidPool) release(cid uint32) {
	if cid < 3 {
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
