package uffd

import "sync"

type GlobalBudget struct {
	mu    sync.Mutex
	limit uint64
	used  uint64
}

func NewGlobalBudget(maxBytes uint64) *GlobalBudget {
	if maxBytes == 0 {
		maxBytes = DefaultGlobalREAPMaxBytes
	}
	return &GlobalBudget{limit: maxBytes}
}

func (b *GlobalBudget) Limit() uint64 {
	if b == nil {
		return 0
	}
	return b.limit
}

func (b *GlobalBudget) Used() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *GlobalBudget) Available() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used >= b.limit {
		return 0
	}
	return b.limit - b.used
}

func (b *GlobalBudget) NewVMLease(perVMMaxBytes uint64) *BudgetLease {
	if perVMMaxBytes == 0 {
		perVMMaxBytes = DefaultPerVMREAPMaxBytes
	}
	effectiveLimit := perVMMaxBytes
	if b != nil && b.limit < effectiveLimit {
		effectiveLimit = b.limit
	}
	return &BudgetLease{
		global: b,
		limit:  effectiveLimit,
	}
}

type BudgetLease struct {
	mu       sync.Mutex
	global   *GlobalBudget
	limit    uint64
	used     uint64
	released bool
}

func (l *BudgetLease) Limit() uint64 {
	if l == nil {
		return 0
	}
	return l.limit
}

func (l *BudgetLease) Used() uint64 {
	if l == nil {
		return 0
	}
	if l.global != nil {
		l.global.mu.Lock()
		defer l.global.mu.Unlock()
		return l.used
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *BudgetLease) Acquire(n uint64) bool {
	if l == nil || n == 0 {
		return false
	}
	if l.global != nil {
		l.global.mu.Lock()
		defer l.global.mu.Unlock()
		if l.released || n > l.limit-l.used || n > l.global.limit-l.global.used {
			return false
		}
		l.used += n
		l.global.used += n
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released || n > l.limit-l.used {
		return false
	}
	l.used += n
	return true
}

func (l *BudgetLease) Refund(n uint64) {
	if l == nil || n == 0 {
		return
	}
	if l.global != nil {
		l.global.mu.Lock()
		defer l.global.mu.Unlock()
		if l.released {
			return
		}
		delta := min(n, l.used)
		l.used -= delta
		if l.global.used >= delta {
			l.global.used -= delta
		} else {
			l.global.used = 0
		}
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return
	}
	l.used -= min(n, l.used)
}

func (l *BudgetLease) Release() {
	if l == nil {
		return
	}
	if l.global != nil {
		l.global.mu.Lock()
		defer l.global.mu.Unlock()
		if l.released {
			return
		}
		l.released = true
		if l.global.used >= l.used {
			l.global.used -= l.used
		} else {
			l.global.used = 0
		}
		l.used = 0
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.released = true
	l.used = 0
}
