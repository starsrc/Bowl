package wschan

import (
	"context"
	"io"
	"net"
	"sync"
	"time"
)

type flowLimiter struct {
	mu           sync.Mutex
	maxReqs      int
	maxBytes     int
	inFlightReqs int
	inFlightByte int
	closed       bool
	notify       chan struct{}
}

func newFlowLimiter(maxReqs, maxBytes int) *flowLimiter {
	if maxReqs <= 0 {
		maxReqs = DefaultMaxInFlightRequests
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxInFlightBytes
	}
	return &flowLimiter{
		maxReqs:  maxReqs,
		maxBytes: maxBytes,
		notify:   make(chan struct{}),
	}
}

func (l *flowLimiter) acquire(ctx context.Context, costBytes int) error {
	if costBytes < 0 {
		costBytes = 0
	}
	if costBytes > l.maxBytes {
		return ErrFrameTooLarge
	}
	for {
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return ErrSessionClosed
		}
		if l.inFlightReqs < l.maxReqs && l.inFlightByte+costBytes <= l.maxBytes {
			l.inFlightReqs++
			l.inFlightByte += costBytes
			l.mu.Unlock()
			return nil
		}
		waitCh := l.notify
		l.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *flowLimiter) release(costBytes int) {
	if costBytes < 0 {
		costBytes = 0
	}
	l.mu.Lock()
	if l.inFlightReqs > 0 {
		l.inFlightReqs--
	}
	if l.inFlightByte >= costBytes {
		l.inFlightByte -= costBytes
	} else {
		l.inFlightByte = 0
	}
	close(l.notify)
	l.notify = make(chan struct{})
	l.mu.Unlock()
}

func (l *flowLimiter) close() {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.notify)
		l.notify = make(chan struct{})
	}
	l.mu.Unlock()
}

type outboundFrame struct {
	header  [FrameHeaderSize]byte
	segs    [][]byte
	release func()
}

type priorityWriter struct {
	conn         net.Conn
	writeTimeout time.Duration
	onError      func(error)

	mu        sync.Mutex
	highPri   []outboundFrame
	normalPri []outboundFrame
	closed    bool
	notify    chan struct{}
	done      chan struct{}
}

func newPriorityWriter(conn net.Conn, writeTimeout time.Duration, onError func(error)) *priorityWriter {
	if writeTimeout <= 0 {
		writeTimeout = DefaultWriteTimeout
	}
	pw := &priorityWriter{
		conn:         conn,
		writeTimeout: writeTimeout,
		onError:      onError,
		notify:       make(chan struct{}, 1),
		done:         make(chan struct{}),
	}
	go pw.loop()
	return pw
}

func (w *priorityWriter) enqueue(h FrameHeader, segs [][]byte, highPriority bool, release func()) error {
	var totalLen uint64
	for _, seg := range segs {
		totalLen += uint64(len(seg))
	}
	if totalLen > MaxFramePayloadBytes {
		if release != nil {
			release()
		}
		return ErrFrameTooLarge
	}
	h.Magic = FrameMagic
	h.Version = ProtocolVersion
	h.PayloadLen = uint32(totalLen)
	if highPriority {
		h.Flags |= FlagHighPriority
	}

	frame := outboundFrame{
		segs:    segs,
		release: release,
	}
	EncodeFrameHeader(frame.header[:], h)

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		if release != nil {
			release()
		}
		return ErrSessionClosed
	}
	if highPriority {
		w.highPri = append(w.highPri, frame)
	} else {
		w.normalPri = append(w.normalPri, frame)
	}
	select {
	case w.notify <- struct{}{}:
	default:
	}
	w.mu.Unlock()
	return nil
}

func (w *priorityWriter) pop() (outboundFrame, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.highPri) > 0 {
		f := w.highPri[0]
		w.highPri[0] = outboundFrame{}
		w.highPri = w.highPri[1:]
		if len(w.highPri) == 0 {
			w.highPri = w.highPri[:0]
		}
		return f, true
	}
	if len(w.normalPri) > 0 {
		f := w.normalPri[0]
		w.normalPri[0] = outboundFrame{}
		w.normalPri = w.normalPri[1:]
		if len(w.normalPri) == 0 {
			w.normalPri = w.normalPri[:0]
		}
		return f, true
	}
	return outboundFrame{}, false
}

func (w *priorityWriter) drainLocked() {
	for _, f := range w.highPri {
		if f.release != nil {
			f.release()
		}
	}
	for _, f := range w.normalPri {
		if f.release != nil {
			f.release()
		}
	}
	w.highPri = nil
	w.normalPri = nil
}

func (w *priorityWriter) loop() {
	defer close(w.done)
	var bufs net.Buffers
	for {
		frame, ok := w.pop()
		if !ok {
			w.mu.Lock()
			closed := w.closed
			w.mu.Unlock()
			if closed {
				return
			}
			<-w.notify
			continue
		}

		bufs = bufs[:0]
		bufs = append(bufs, frame.header[:])
		for _, seg := range frame.segs {
			if len(seg) > 0 {
				bufs = append(bufs, seg)
			}
		}

		if w.writeTimeout > 0 {
			_ = w.conn.SetWriteDeadline(time.Now().Add(w.writeTimeout))
		}
		_, err := bufs.WriteTo(w.conn)
		if frame.release != nil {
			frame.release()
		}
		if err != nil {
			w.mu.Lock()
			w.closed = true
			w.drainLocked()
			w.mu.Unlock()
			if w.onError != nil {
				w.onError(err)
			}
			return
		}
	}
}

func (w *priorityWriter) close() {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		w.drainLocked()
		select {
		case w.notify <- struct{}{}:
		default:
		}
	}
	w.mu.Unlock()
	<-w.done
}

func readFrameHeader(conn net.Conn) (FrameHeader, error) {
	return readFrameHeaderWithDeadline(conn, time.Time{})
}

func readFrameHeaderWithDeadline(conn net.Conn, deadline time.Time) (FrameHeader, error) {
	var hdrBuf [FrameHeaderSize]byte
	_ = conn.SetReadDeadline(deadline)
	if _, err := io.ReadFull(conn, hdrBuf[:]); err != nil {
		return FrameHeader{}, err
	}
	return DecodeFrameHeader(hdrBuf[:])
}

func readFramePayload(conn net.Conn, length uint32, readTimeout time.Duration) (pooledBuf, error) {
	var deadline time.Time
	if readTimeout > 0 {
		deadline = time.Now().Add(readTimeout)
	}
	return readFramePayloadWithDeadline(conn, length, deadline)
}

func readFramePayloadWithDeadline(conn net.Conn, length uint32, deadline time.Time) (pooledBuf, error) {
	if length == 0 {
		return pooledBuf{}, nil
	}
	if length > MaxFramePayloadBytes {
		return pooledBuf{}, ErrFrameTooLarge
	}
	pb := getPooledBuf(int(length))
	if !deadline.IsZero() {
		_ = conn.SetReadDeadline(deadline)
	}
	if _, err := io.ReadFull(conn, pb.data); err != nil {
		pb.release()
		return pooledBuf{}, err
	}
	return pb, nil
}
