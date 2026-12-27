package ingress

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"

	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
)

const maxRateLimitBurstBytes = 64 << 10

type sandboxPool struct {
	maxConns       int
	maxBytesPerSec int64
	sem            chan struct{}
	transport      *http.Transport
}

func (sp *sandboxPool) closeIdle() {
	if sp.transport != nil {
		sp.transport.CloseIdleConnections()
	}
}

func (p *Proxy) evictPool(sandboxID string) {
	p.mu.Lock()
	pool, ok := p.pools[sandboxID]
	if ok {
		delete(p.pools, sandboxID)
	}
	p.mu.Unlock()

	if ok && pool != nil {
		pool.closeIdle()
	}
}

func (p *Proxy) getOrCreatePool(route Route) *sandboxPool {
	maxConns := route.MaxConns
	if maxConns <= 0 {
		maxConns = DefaultMaxConns
	}

	p.mu.Lock()
	if existing, ok := p.pools[route.SandboxID]; ok {
		if existing.maxConns == maxConns && existing.maxBytesPerSec == route.MaxBytesPerSec {
			p.mu.Unlock()
			return existing
		}
		delete(p.pools, route.SandboxID)
		p.mu.Unlock()
		existing.closeIdle()
		p.mu.Lock()

		if raced, ok := p.pools[route.SandboxID]; ok && raced.maxConns == maxConns && raced.maxBytesPerSec == route.MaxBytesPerSec {
			p.mu.Unlock()
			return raced
		}
	}

	if _, ok := p.store.Lookup(route.SandboxID); !ok {
		p.mu.Unlock()
		return nil
	}

	pool := p.newSandboxPool(route, maxConns)
	p.pools[route.SandboxID] = pool
	p.mu.Unlock()
	return pool
}

func (p *Proxy) newSandboxPool(route Route, maxConns int) *sandboxPool {
	var readBucket, writeBucket *ratelimit.Bucket
	if route.MaxBytesPerSec > 0 {
		rate := float64(route.MaxBytesPerSec)
		burst := max(min(rate, float64(maxRateLimitBurstBytes)), 1)
		readBucket = ratelimit.NewBucket(rate, burst)
		writeBucket = ratelimit.NewBucket(rate, burst)
	}

	sandboxID := route.SandboxID
	tr := &http.Transport{
		ForceAttemptHTTP2:      false,
		MaxResponseHeaderBytes: p.maxResponseHeaderBytes,
		ResponseHeaderTimeout:  p.responseHeaderTimeout,
		IdleConnTimeout:        p.idleConnTimeout,
		MaxConnsPerHost:        maxConns,
		MaxIdleConnsPerHost:    maxConns,
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			_, portStr, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, fmt.Errorf("ingress: invalid dial address %q: %w", addr, err)
			}
			portNum, err := strconv.ParseUint(portStr, 10, 16)
			if err != nil || portNum == 0 || isReservedPort(uint16(portNum)) {
				return nil, ErrForbiddenPort
			}
			conn, err := p.dialer.DialIngress(ctx, sandboxID, uint16(portNum))
			if err != nil {
				return nil, err
			}
			if readBucket != nil && writeBucket != nil {
				return ratelimit.NewConn(conn, readBucket, writeBucket), nil
			}
			return conn, nil
		},
	}

	return &sandboxPool{
		maxConns:       maxConns,
		maxBytesPerSec: route.MaxBytesPerSec,
		sem:            make(chan struct{}, maxConns),
		transport:      tr,
	}
}
