package guestproto

import (
	"context"
	"net"
	"os"
	"strconv"
	"sync"
	"time"
)

var _ net.Conn = (*StreamConn)(nil)

type streamAddr struct {
	network string
	address string
}

func (a streamAddr) Network() string { return a.network }
func (a streamAddr) String() string  { return a.address }

type deadlineContext struct {
	done <-chan struct{}
}

func (c deadlineContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c deadlineContext) Done() <-chan struct{}       { return c.done }
func (c deadlineContext) Value(_ any) any             { return nil }

func (c deadlineContext) Err() error {
	select {
	case <-c.done:
		return os.ErrDeadlineExceeded
	default:
		return nil
	}
}

var _ context.Context = deadlineContext{}

type streamDeadline struct {
	mu     sync.Mutex
	timer  *time.Timer
	cancel chan struct{}
	gen    uint64
	closed bool
}

func newStreamDeadline() *streamDeadline {
	return &streamDeadline{cancel: make(chan struct{})}
}

func (d *streamDeadline) set(t time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return ErrStreamClosed
	}
	d.gen++
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}

	expired := isClosedChan(d.cancel)
	if t.IsZero() {
		if expired {
			d.cancel = make(chan struct{})
		}
		return nil
	}

	dur := time.Until(t)
	if dur <= 0 {
		if !expired {
			close(d.cancel)
		}
		return nil
	}

	if expired {
		d.cancel = make(chan struct{})
	}
	ch := d.cancel
	gen := d.gen
	d.timer = time.AfterFunc(dur, func() {
		d.mu.Lock()
		if !d.closed && d.gen == gen && d.cancel == ch && !isClosedChan(ch) {
			close(ch)
		}
		d.mu.Unlock()
	})
	return nil
}

func (d *streamDeadline) close() {
	d.mu.Lock()
	d.closed = true
	d.gen++
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
	d.mu.Unlock()
}

func (d *streamDeadline) wait() <-chan struct{} {
	d.mu.Lock()
	ch := d.cancel
	d.mu.Unlock()
	return ch
}

func isClosedChan(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

type StreamConn struct {
	stream        *Stream
	localAddr     net.Addr
	remoteAddr    net.Addr
	readDeadline  *streamDeadline
	writeDeadline *streamDeadline
	closeOnce     sync.Once
}

func NewStreamConn(stream *Stream, localAddr, remoteAddr net.Addr) *StreamConn {
	var defaultAddr streamAddr
	if stream != nil {
		defaultAddr = streamAddr{
			network: "guestproto",
			address: "stream:" + strconv.FormatUint(stream.ID(), 10),
		}
	} else {
		defaultAddr = streamAddr{
			network: "guestproto",
			address: "stream:0",
		}
	}
	if localAddr == nil {
		localAddr = defaultAddr
	}
	if remoteAddr == nil {
		remoteAddr = defaultAddr
	}
	return &StreamConn{
		stream:        stream,
		localAddr:     localAddr,
		remoteAddr:    remoteAddr,
		readDeadline:  newStreamDeadline(),
		writeDeadline: newStreamDeadline(),
	}
}

func (c *StreamConn) Read(p []byte) (int, error) {
	if c == nil || c.stream == nil {
		return 0, ErrStreamClosed
	}
	ch := c.readDeadline.wait()
	if isClosedChan(ch) {
		return 0, os.ErrDeadlineExceeded
	}
	return c.stream.ReadContext(deadlineContext{done: ch}, p)
}

func (c *StreamConn) Write(p []byte) (int, error) {
	if c == nil || c.stream == nil {
		return 0, ErrStreamClosed
	}
	ch := c.writeDeadline.wait()
	if isClosedChan(ch) {
		return 0, os.ErrDeadlineExceeded
	}
	return c.stream.WriteContext(deadlineContext{done: ch}, p)
}

func (c *StreamConn) Close() error {
	if c == nil || c.stream == nil {
		return nil
	}
	var err error
	c.closeOnce.Do(func() {
		c.readDeadline.close()
		c.writeDeadline.close()
		_ = c.stream.CloseWrite()
		err = c.stream.Close()
	})
	return err
}

func (c *StreamConn) CloseWrite() error {
	if c == nil || c.stream == nil {
		return ErrStreamClosed
	}
	return c.stream.CloseWrite()
}

func (c *StreamConn) Reset(reason string) error {
	if c == nil || c.stream == nil {
		return nil
	}
	var err error
	c.closeOnce.Do(func() {
		c.readDeadline.close()
		c.writeDeadline.close()
		err = c.stream.Reset(reason)
	})
	return err
}

func (c *StreamConn) LocalAddr() net.Addr {
	if c == nil {
		return nil
	}
	return c.localAddr
}

func (c *StreamConn) RemoteAddr() net.Addr {
	if c == nil {
		return nil
	}
	return c.remoteAddr
}

func (c *StreamConn) SetDeadline(t time.Time) error {
	if c == nil || c.stream == nil {
		return ErrStreamClosed
	}
	if err := c.readDeadline.set(t); err != nil {
		return err
	}
	return c.writeDeadline.set(t)
}

func (c *StreamConn) SetReadDeadline(t time.Time) error {
	if c == nil || c.stream == nil {
		return ErrStreamClosed
	}
	return c.readDeadline.set(t)
}

func (c *StreamConn) SetWriteDeadline(t time.Time) error {
	if c == nil || c.stream == nil {
		return ErrStreamClosed
	}
	return c.writeDeadline.set(t)
}
