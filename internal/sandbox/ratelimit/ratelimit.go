package ratelimit

import (
	"net"
	"sync"
	"time"
)

var _ net.Conn = (*Conn)(nil)

type Bucket struct {
	rate  float64
	burst float64

	mu     sync.Mutex
	tokens float64
	last   time.Time
}

func NewBucket(ratePerSec, burst float64) *Bucket {
	if ratePerSec <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	return &Bucket{
		rate:   ratePerSec,
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (b *Bucket) Reserve(n int64) time.Duration {
	if b == nil || n <= 0 {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = min(b.tokens+elapsed*b.rate, b.burst)
		b.last = now
	}
	b.tokens -= float64(n)
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration((-b.tokens / b.rate) * float64(time.Second))
}

func (b *Bucket) maxChunk() int {
	if b == nil {
		return 0
	}
	return max(int(b.burst), 1)
}

type Conn struct {
	conn        net.Conn
	readBucket  *Bucket
	writeBucket *Bucket
	closeOnce   sync.Once
	closed      chan struct{}
}

func NewConn(conn net.Conn, readBucket, writeBucket *Bucket) *Conn {
	return &Conn{
		conn:        conn,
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
	if limit := c.readBucket.maxChunk(); limit > 0 && len(p) > limit {
		p = p[:limit]
	}
	n, err := c.conn.Read(p)
	if n > 0 {
		if waitErr := c.wait(c.readBucket.Reserve(int64(n))); waitErr != nil {
			return n, waitErr
		}
	}
	return n, err
}

func (c *Conn) Write(p []byte) (int, error) {
	if c.writeBucket == nil {
		return c.conn.Write(p)
	}
	maxChunk := c.writeBucket.maxChunk()
	total := 0
	for len(p) > 0 {
		chunk := p
		if len(chunk) > maxChunk {
			chunk = p[:maxChunk]
		}
		if err := c.wait(c.writeBucket.Reserve(int64(len(chunk)))); err != nil {
			return total, err
		}
		n, err := c.conn.Write(chunk)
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
	return c.conn.Close()
}

func (c *Conn) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *Conn) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *Conn) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *Conn) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

func (c *Conn) CloseWrite() error {
	if cw, ok := c.conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}
