package ratelimit

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func TestTokenBucketNilAndEdgeCases(t *testing.T) {
	if b := NewBucket(0, 100); b != nil {
		t.Fatalf("NewBucket(0, 100) = %v, want nil", b)
	}
	if b := NewBucket(-10, 100); b != nil {
		t.Fatalf("NewBucket(-10, 100) = %v, want nil", b)
	}

	var nilBucket *TokenBucket
	if d := nilBucket.Reserve(100); d != 0 {
		t.Fatalf("nil.Reserve(100) = %v, want 0", d)
	}
	if chunk := nilBucket.MaxChunk(); chunk != 0 {
		t.Fatalf("nil.MaxChunk() = %d, want 0", chunk)
	}

	b := NewBucket(1000, 0)
	if b == nil {
		t.Fatalf("NewBucket(1000, 0) = nil, want non-nil")
	}
	if chunk := b.MaxChunk(); chunk != 1 {
		t.Fatalf("MaxChunk() = %d, want 1", chunk)
	}
	if d := b.Reserve(0); d != 0 {
		t.Fatalf("Reserve(0) = %v, want 0", d)
	}
	if d := b.Reserve(-5); d != 0 {
		t.Fatalf("Reserve(-5) = %v, want 0", d)
	}
}

func TestTokenBucketRefillAndDeficit(t *testing.T) {
	b := NewBucket(1000, 100)
	if b == nil {
		t.Fatalf("NewBucket returned nil")
	}
	if chunk := b.MaxChunk(); chunk != 100 {
		t.Fatalf("MaxChunk() = %d, want 100", chunk)
	}

	if d := b.Reserve(100); d != 0 {
		t.Fatalf("initial burst Reserve(100) = %v, want 0", d)
	}

	d := b.Reserve(100)
	if d < 80*time.Millisecond || d > 120*time.Millisecond {
		t.Fatalf("deficit Reserve(100) = %v, want ~100ms", d)
	}

	time.Sleep(150 * time.Millisecond)
	if d := b.Reserve(40); d != 0 {
		t.Fatalf("post-refill Reserve(40) = %v, want 0", d)
	}

	time.Sleep(200 * time.Millisecond)
	if d := b.Reserve(100); d != 0 {
		t.Fatalf("capped refill Reserve(100) = %v, want 0", d)
	}
	if d := b.Reserve(50); d < 35*time.Millisecond {
		t.Fatalf("excess Reserve(50) after burst = %v, want >= 35ms", d)
	}
}

type recordConn struct {
	net.Conn
	mu           sync.Mutex
	readSizes    []int
	writeSizes   []int
	closeWritten bool
	closeWriteFn func() error
}

func (r *recordConn) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.readSizes = append(r.readSizes, len(p))
	r.mu.Unlock()
	return r.Conn.Read(p)
}

func (r *recordConn) Write(p []byte) (int, error) {
	r.mu.Lock()
	r.writeSizes = append(r.writeSizes, len(p))
	r.mu.Unlock()
	return r.Conn.Write(p)
}

func (r *recordConn) CloseWrite() error {
	r.mu.Lock()
	r.closeWritten = true
	fn := r.closeWriteFn
	r.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}

func TestConnChunkingAndSplitBuckets(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	rec := &recordConn{Conn: c1}
	readBucket := NewBucket(1<<20, 16)
	writeBucket := NewBucket(1<<20, 24)
	wrapped := NewConn(rec, readBucket, writeBucket)

	payload := bytes.Repeat([]byte("a"), 60)
	errCh := make(chan error, 1)
	go func() {
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(c2, buf); err != nil {
			errCh <- err
			return
		}
		_, err := c2.Write(buf)
		errCh <- err
	}()

	n, err := wrapped.Write(payload)
	if err != nil || n != len(payload) {
		t.Fatalf("Write = (%d, %v), want (%d, nil)", n, err, len(payload))
	}

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(wrapped, got); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("peer error: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echoed payload mismatch")
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, sz := range rec.writeSizes {
		if sz > 24 {
			t.Fatalf("write chunk size %d exceeded write MaxChunk 24", sz)
		}
	}
	for _, sz := range rec.readSizes {
		if sz > 16 {
			t.Fatalf("read chunk size %d exceeded read MaxChunk 16", sz)
		}
	}
}

func TestConnSharedBucketAndNilBuckets(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	wrapped := NewConn(c1, nil, nil)
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 5)
		if _, err := io.ReadFull(c2, buf); err != nil {
			done <- err
			return
		}
		_, err := c2.Write(buf)
		done <- err
	}()

	if _, err := wrapped.Write([]byte("hello")); err != nil {
		t.Fatalf("nil-bucket Write: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(wrapped, buf); err != nil {
		t.Fatalf("nil-bucket Read: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("peer error: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("got %q, want %q", string(buf), "hello")
	}

	s1, s2 := net.Pipe()
	defer s1.Close()
	defer s2.Close()

	shared := NewBucket(200, 10)
	sharedConn := NewConn(s1, shared, shared)
	go func() {
		b := make([]byte, 20)
		_, _ = io.ReadFull(s2, b)
		_, _ = s2.Write(b)
	}()

	start := time.Now()
	if _, err := sharedConn.Write(bytes.Repeat([]byte("x"), 20)); err != nil {
		t.Fatalf("shared Write: %v", err)
	}
	out := make([]byte, 20)
	if _, err := io.ReadFull(sharedConn, out); err != nil {
		t.Fatalf("shared Read: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("expected shared bucket throttling >= 100ms, got %v", elapsed)
	}
}

func TestConnCloseCancelsWriteWait(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	b := NewBucket(10, 10)
	b.Reserve(10)
	wrapped := NewConn(c1, b, b)

	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = wrapped.Close()
	}()

	start := time.Now()
	_, err := wrapped.Write(make([]byte, 10))
	elapsed := time.Since(start)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Write err = %v, want net.ErrClosed", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("Close did not cancel Write wait promptly: took %v", elapsed)
	}
}

func TestConnCloseCancelsReadWait(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	b := NewBucket(10, 10)
	b.Reserve(10)
	wrapped := NewConn(c1, b, b)

	go func() {
		_, _ = c2.Write(make([]byte, 10))
		time.Sleep(20 * time.Millisecond)
		_ = wrapped.Close()
	}()

	start := time.Now()
	buf := make([]byte, 10)
	_, err := wrapped.Read(buf)
	elapsed := time.Since(start)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Read err = %v, want net.ErrClosed", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("Close did not cancel Read wait promptly: took %v", elapsed)
	}
}

func TestConnCloseWriteForwarding(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	plain := NewConn(c1, nil, nil)
	if err := plain.CloseWrite(); err != nil {
		t.Fatalf("plain CloseWrite() = %v, want nil", err)
	}

	wantErr := errors.New("half-close failed")
	rec := &recordConn{
		Conn: c1,
		closeWriteFn: func() error {
			return wantErr
		},
	}
	wrapped := NewConn(rec, nil, nil)
	if err := wrapped.CloseWrite(); !errors.Is(err, wantErr) {
		t.Fatalf("wrapped CloseWrite() = %v, want %v", err, wantErr)
	}
	rec.mu.Lock()
	called := rec.closeWritten
	rec.mu.Unlock()
	if !called {
		t.Fatalf("expected underlying CloseWrite to be called")
	}
}
