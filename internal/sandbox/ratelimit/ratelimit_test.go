package ratelimit_test

import (
	"bytes"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
)

type recordingConn struct {
	net.Conn
	mu           sync.Mutex
	readSizes    []int
	writeSizes   []int
	closeWritten bool
	closeWriteFn func() error
}

func (r *recordingConn) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.readSizes = append(r.readSizes, len(p))
	r.mu.Unlock()
	return r.Conn.Read(p)
}

func (r *recordingConn) Write(p []byte) (int, error) {
	r.mu.Lock()
	r.writeSizes = append(r.writeSizes, len(p))
	r.mu.Unlock()
	return r.Conn.Write(p)
}

func (r *recordingConn) CloseWrite() error {
	r.mu.Lock()
	r.closeWritten = true
	fn := r.closeWriteFn
	r.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}

func (r *recordingConn) writeChunks() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.writeSizes)
}

func (r *recordingConn) readChunks() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.readSizes)
}

func (r *recordingConn) closeWriteCalled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closeWritten
}

func startEchoPipe(t *testing.T, n int) (net.Conn, func() error) {
	t.Helper()
	c1, c2 := net.Pipe()
	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, n)
		if _, err := io.ReadFull(c2, buf); err != nil {
			errCh <- err
			return
		}
		_, err := c2.Write(buf)
		errCh <- err
	}()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
		<-done
	})
	return c1, func() error {
		return <-errCh
	}
}

func TestBucketNilAndEdgeCases(t *testing.T) {
	t.Run("invalid_rate", func(t *testing.T) {
		for _, rate := range []float64{0, -10} {
			if b := ratelimit.NewBucket(rate, 100); b != nil {
				t.Errorf("NewBucket(%v, 100) = %v, want nil", rate, b)
			}
		}
	})

	t.Run("nil_bucket", func(t *testing.T) {
		var nilBucket *ratelimit.Bucket
		if d := nilBucket.Reserve(100); d != 0 {
			t.Errorf("nil.Reserve(100) = %v, want 0", d)
		}
	})

	t.Run("min_burst_and_non_positive_reserve", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := ratelimit.NewBucket(1000, 0)
			if b == nil {
				t.Fatalf("NewBucket(1000, 0) = nil, want non-nil")
			}
			for _, n := range []int64{0, -5} {
				if d := b.Reserve(n); d != 0 {
					t.Errorf("Reserve(%d) = %v, want 0", n, d)
				}
			}
			if d := b.Reserve(1); d != 0 {
				t.Errorf("initial clamped-burst Reserve(1) = %v, want 0", d)
			}
			if d := b.Reserve(1); d != time.Millisecond {
				t.Errorf("post-burst Reserve(1) = %v, want %v", d, time.Millisecond)
			}
		})
	})
}

func TestBucketRefillAndDeficit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := ratelimit.NewBucket(1000, 100)
		if b == nil {
			t.Fatalf("NewBucket(1000, 100) = nil, want non-nil")
		}

		if d := b.Reserve(100); d != 0 {
			t.Errorf("initial burst Reserve(100) = %v, want 0", d)
		}

		if d := b.Reserve(100); d != 100*time.Millisecond {
			t.Errorf("deficit Reserve(100) = %v, want %v", d, 100*time.Millisecond)
		}

		time.Sleep(150 * time.Millisecond)
		if d := b.Reserve(40); d != 0 {
			t.Errorf("post-refill Reserve(40) = %v, want 0", d)
		}

		time.Sleep(200 * time.Millisecond)
		if d := b.Reserve(100); d != 0 {
			t.Errorf("capped refill Reserve(100) = %v, want 0", d)
		}
		if d := b.Reserve(50); d != 50*time.Millisecond {
			t.Errorf("excess Reserve(50) after burst = %v, want %v", d, 50*time.Millisecond)
		}
	})
}

func TestConnChunkingAndSplitBuckets(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 60)
	c1, waitPeer := startEchoPipe(t, len(payload))

	rec := &recordingConn{Conn: c1}
	readBucket := ratelimit.NewBucket(1<<20, 16)
	writeBucket := ratelimit.NewBucket(1<<20, 24)
	wrapped := ratelimit.NewConn(rec, readBucket, writeBucket)

	n, err := wrapped.Write(payload)
	if err != nil || n != len(payload) {
		t.Fatalf("Write() = (%d, %v), want (%d, nil)", n, err, len(payload))
	}

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(wrapped, got); err != nil {
		t.Fatalf("ReadFull() = %v, want nil", err)
	}
	if err := waitPeer(); err != nil {
		t.Fatalf("peer err = %v, want nil", err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("echoed payload = %q (len %d), want %q (len %d)", got, len(got), payload, len(payload))
	}

	writeChunks := rec.writeChunks()
	if len(writeChunks) == 0 {
		t.Errorf("writeChunks() is empty, want at least 1 write")
	}
	for i, sz := range writeChunks {
		if sz > 24 {
			t.Errorf("writeChunks[%d] = %d, want <= 24 (all: %v)", i, sz, writeChunks)
		}
	}

	readChunks := rec.readChunks()
	if len(readChunks) == 0 {
		t.Errorf("readChunks() is empty, want at least 1 read")
	}
	for i, sz := range readChunks {
		if sz > 16 {
			t.Errorf("readChunks[%d] = %d, want <= 16 (all: %v)", i, sz, readChunks)
		}
	}
}

func TestConnNilBucketsPassThrough(t *testing.T) {
	c1, waitPeer := startEchoPipe(t, 5)
	wrapped := ratelimit.NewConn(c1, nil, nil)

	if _, err := wrapped.Write([]byte("hello")); err != nil {
		t.Fatalf("Write() = %v, want nil", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(wrapped, buf); err != nil {
		t.Fatalf("ReadFull() = %v, want nil", err)
	}
	if err := waitPeer(); err != nil {
		t.Fatalf("peer err = %v, want nil", err)
	}
	if string(buf) != "hello" {
		t.Errorf("echoed = %q, want %q", string(buf), "hello")
	}
}

func TestConnSharedBucketThrottling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		payload := bytes.Repeat([]byte("x"), 20)
		s1, waitPeer := startEchoPipe(t, len(payload))

		shared := ratelimit.NewBucket(200, 10)
		sharedConn := ratelimit.NewConn(s1, shared, shared)

		start := time.Now()
		if _, err := sharedConn.Write(payload); err != nil {
			t.Fatalf("Write() = %v, want nil", err)
		}
		out := make([]byte, len(payload))
		if _, err := io.ReadFull(sharedConn, out); err != nil {
			t.Fatalf("ReadFull() = %v, want nil", err)
		}
		if err := waitPeer(); err != nil {
			t.Fatalf("peer err = %v, want nil", err)
		}
		if !bytes.Equal(out, payload) {
			t.Errorf("echoed payload = %q (len %d), want %q (len %d)", out, len(out), payload, len(payload))
		}
		if elapsed := time.Since(start); elapsed != 150*time.Millisecond {
			t.Errorf("shared bucket elapsed = %v, want %v", elapsed, 150*time.Millisecond)
		}
	})
}

func TestConnCloseCancelsWriteWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c1, c2 := net.Pipe()
		b := ratelimit.NewBucket(10, 10)
		b.Reserve(10)
		wrapped := ratelimit.NewConn(c1, b, b)
		t.Cleanup(func() {
			_ = wrapped.Close()
			_ = c2.Close()
		})

		errCh := make(chan error, 1)
		go func() {
			_, err := wrapped.Write(make([]byte, 10))
			errCh <- err
		}()

		synctest.Wait()

		closedAt := time.Now()
		_ = wrapped.Close()
		err := <-errCh
		elapsed := time.Since(closedAt)

		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Write() err = %v, want %v", err, net.ErrClosed)
		}
		if elapsed != 0 {
			t.Errorf("Write() cancel delay = %v, want 0", elapsed)
		}
	})
}

func TestConnCloseCancelsReadWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c1, c2 := net.Pipe()
		b := ratelimit.NewBucket(10, 10)
		b.Reserve(10)
		wrapped := ratelimit.NewConn(c1, b, b)
		t.Cleanup(func() {
			_ = wrapped.Close()
			_ = c2.Close()
		})

		peerErrCh := make(chan error, 1)
		go func() {
			_, err := c2.Write(make([]byte, 10))
			peerErrCh <- err
		}()

		readErrCh := make(chan error, 1)
		go func() {
			_, err := wrapped.Read(make([]byte, 10))
			readErrCh <- err
		}()

		synctest.Wait()

		if err := <-peerErrCh; err != nil {
			t.Fatalf("peer Write() err = %v, want nil", err)
		}

		closedAt := time.Now()
		_ = wrapped.Close()
		err := <-readErrCh
		elapsed := time.Since(closedAt)

		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Read() err = %v, want %v", err, net.ErrClosed)
		}
		if elapsed != 0 {
			t.Errorf("Read() cancel delay = %v, want 0", elapsed)
		}
	})
}

func TestConnCloseWriteForwarding(t *testing.T) {
	t.Run("unsupported_conn", func(t *testing.T) {
		c1, c2 := net.Pipe()
		t.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})

		plain := ratelimit.NewConn(c1, nil, nil)
		if err := plain.CloseWrite(); err != nil {
			t.Errorf("plain CloseWrite() = %v, want nil", err)
		}
	})

	t.Run("forwards_to_underlying", func(t *testing.T) {
		c1, c2 := net.Pipe()
		t.Cleanup(func() {
			_ = c1.Close()
			_ = c2.Close()
		})

		wantErr := errors.New("half-close failed")
		rec := &recordingConn{
			Conn: c1,
			closeWriteFn: func() error {
				return wantErr
			},
		}
		wrapped := ratelimit.NewConn(rec, nil, nil)
		if err := wrapped.CloseWrite(); !errors.Is(err, wantErr) {
			t.Errorf("wrapped CloseWrite() = %v, want %v", err, wantErr)
		}
		if !rec.closeWriteCalled() {
			t.Errorf("closeWriteCalled() = false, want true")
		}
	})
}

func TestConnForwardsNetConnMethods(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		_ = c1.Close()
		_ = c2.Close()
	})

	wrapped := ratelimit.NewConn(c1, nil, nil)
	if got, want := wrapped.LocalAddr(), c1.LocalAddr(); got != want {
		t.Errorf("LocalAddr() = %v, want %v", got, want)
	}
	if got, want := wrapped.RemoteAddr(), c1.RemoteAddr(); got != want {
		t.Errorf("RemoteAddr() = %v, want %v", got, want)
	}
	past := time.Now().Add(-time.Second)
	if err := wrapped.SetDeadline(past); err != nil {
		t.Errorf("SetDeadline() = %v, want nil", err)
	}
	if err := wrapped.SetReadDeadline(past); err != nil {
		t.Errorf("SetReadDeadline() = %v, want nil", err)
	}
	if err := wrapped.SetWriteDeadline(past); err != nil {
		t.Errorf("SetWriteDeadline() = %v, want nil", err)
	}
	var netErr net.Error
	if _, err := wrapped.Read(make([]byte, 1)); !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Errorf("Read() after past deadline = %v, want timeout net.Error", err)
	}
}
