package ratelimit

import (
	"net"
	"sync"
	"time"
)

type TokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func NewBucket(ratePerSec, burst float64) *TokenBucket {
	if ratePerSec <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	return &TokenBucket{
		rate:   ratePerSec,
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (b *TokenBucket) Reserve(n int64) time.Duration {
	if b == nil || n <= 0 {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.last = now
	}
	b.tokens -= float64(n)
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration((-b.tokens / b.rate) * float64(time.Second))
}

func (b *TokenBucket) MaxChunk() int {
	if b == nil {
		return 0
	}
	return max(int(b.burst), 1)
}

type Conn struct {
	net.Conn
	readBucket  *TokenBucket
	writeBucket *TokenBucket
	closeOnce   sync.Once
	closed      chan struct{}
}

func NewConn(conn net.Conn, readBucket, writeBucket *TokenBucket) *Conn {
	return &Conn{
		Conn:        conn,
		readBucket:  readBucket,
		writeBucket: writeBucket,
		closed:      make(chan struct{}),
	}
}

func (c *Conn) wait(d time.Duration) error {
	if d <= 0 {
		return nil
	}
	select {
	case <-c.closed:
		return net.ErrClosed
	default:
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-c.closed:
		return net.ErrClosed
	}
}

func (c *Conn) Read(p []byte) (int, error) {
	if limit := c.readBucket.MaxChunk(); limit > 0 && len(p) > limit {
		p = p[:limit]
	}
	n, err := c.Conn.Read(p)
	if n > 0 {
		if werr := c.wait(c.readBucket.Reserve(int64(n))); werr != nil {
			return n, werr
		}
	}
	return n, err
}

func (c *Conn) Write(p []byte) (int, error) {
	if c.writeBucket == nil {
		return c.Conn.Write(p)
	}
	maxChunk := c.writeBucket.MaxChunk()
	total := 0
	for len(p) > 0 {
		chunk := p
		if len(chunk) > maxChunk {
			chunk = p[:maxChunk]
		}
		if err := c.wait(c.writeBucket.Reserve(int64(len(chunk)))); err != nil {
			return total, err
		}
		n, err := c.Conn.Write(chunk)
		total += n
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	return c.Conn.Close()
}

type closeWriter interface {
	CloseWrite() error
}

func (c *Conn) CloseWrite() error {
	if cw, ok := c.Conn.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return nil
}
