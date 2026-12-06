package guestproto

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

type DataMuxOptions struct {
	MaxFrameBytes   int
	InitialWindow   int
	MaxStreamBuffer int
}

type DataMux struct {
	conn          net.Conn
	codec         *Codec
	initialWindow int
	maxStreamBuf  int

	writeMu sync.Mutex
	ctrlCh  chan Frame

	mu       sync.Mutex
	streams  map[uint64]*Stream
	closed   bool
	closeErr error

	done chan struct{}
	wg   sync.WaitGroup
}

func NewDataMux(conn net.Conn, opts DataMuxOptions) *DataMux {
	maxFrame := opts.MaxFrameBytes
	if maxFrame <= 0 || maxFrame > MaxFrameBytes {
		maxFrame = MaxFrameBytes
	}
	maxBuf := opts.MaxStreamBuffer
	if maxBuf <= 0 || maxBuf > MaxStreamBufferBytes {
		maxBuf = MaxStreamBufferBytes
	}
	initWin := opts.InitialWindow
	if initWin <= 0 {
		initWin = DefaultInitialStreamWindow
	}
	if initWin > maxBuf {
		initWin = maxBuf
	}

	m := &DataMux{
		conn:          conn,
		codec:         NewCodec(maxFrame),
		initialWindow: initWin,
		maxStreamBuf:  maxBuf,
		ctrlCh:        make(chan Frame, 256),
		streams:       make(map[uint64]*Stream),
		done:          make(chan struct{}),
	}

	m.wg.Add(2)
	go m.readLoop()
	go m.ctrlWriteLoop()
	return m
}

func (m *DataMux) OpenStream(streamID uint64) *Stream {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.streams[streamID]; ok {
		return s
	}
	s := newStream(m, streamID, m.codec.effectiveMaxBytes(), m.initialWindow, m.maxStreamBuf)
	if m.closed {
		s.onMuxClosed(m.closeErr)
	}
	m.streams[streamID] = s
	return s
}

func (m *DataMux) removeStream(streamID uint64) {
	m.mu.Lock()
	delete(m.streams, streamID)
	m.mu.Unlock()
}

func (m *DataMux) Close() error {
	m.closeWithErr(ErrClosed)
	m.wg.Wait()
	return nil
}

func (m *DataMux) Done() <-chan struct{} {
	return m.done
}

func (m *DataMux) err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closeErr != nil {
		return m.closeErr
	}
	return ErrClosed
}

func (m *DataMux) closeWithErr(cause error) {
	if cause == nil {
		cause = ErrClosed
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	m.closeErr = cause
	streams := make([]*Stream, 0, len(m.streams))
	for _, s := range m.streams {
		streams = append(streams, s)
	}
	close(m.done)
	m.mu.Unlock()

	_ = m.conn.Close()
	for _, s := range streams {
		s.onMuxClosed(cause)
	}
}

func (m *DataMux) writeFrame(f Frame) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	select {
	case <-m.done:
		return m.err()
	default:
	}
	return m.codec.WriteFrame(m.conn, f)
}

func (m *DataMux) enqueueCtrlFrame(f Frame) {
	select {
	case m.ctrlCh <- f:
	case <-m.done:
	}
}

func (m *DataMux) enqueueWindowUpdate(streamID uint64, delta uint32) {
	var payload [4]byte
	binary.BigEndian.PutUint32(payload[:], delta)
	m.enqueueCtrlFrame(Frame{
		Version:  ProtocolVersion,
		Type:     FrameWindowUpdate,
		StreamID: streamID,
		Payload:  payload[:],
	})
}

func (m *DataMux) enqueueReset(streamID uint64, reason string) {
	m.enqueueCtrlFrame(Frame{
		Version:  ProtocolVersion,
		Type:     FrameStreamReset,
		StreamID: streamID,
		Payload:  []byte(reason),
	})
}

func (m *DataMux) ctrlWriteLoop() {
	defer m.wg.Done()
	for {
		select {
		case <-m.done:
			return
		case f := <-m.ctrlCh:
			if err := m.writeFrame(f); err != nil {
				m.closeWithErr(err)
				return
			}
		}
	}
}

func (m *DataMux) readLoop() {
	defer m.wg.Done()
	for {
		f, err := m.codec.ReadFrame(m.conn)
		if err != nil {
			m.closeWithErr(err)
			return
		}
		switch f.Type {
		case FrameData:
			s := m.OpenStream(f.StreamID)
			if overflow := s.onData(f.Payload); overflow {
				m.enqueueReset(f.StreamID, ErrWindowExceeded.Error())
			}
		case FrameWindowUpdate:
			if len(f.Payload) != 4 {
				m.closeWithErr(ErrInvalidFrame)
				return
			}
			delta := binary.BigEndian.Uint32(f.Payload)
			s := m.OpenStream(f.StreamID)
			s.onWindowUpdate(int(delta))
		case FrameStreamEOF:
			s := m.OpenStream(f.StreamID)
			s.onEOF()
		case FrameStreamReset:
			s := m.OpenStream(f.StreamID)
			s.onReset(string(f.Payload))
		default:
			m.closeWithErr(ErrInvalidFrame)
			return
		}
	}
}

type Stream struct {
	mux           *DataMux
	id            uint64
	maxFrame      int
	initialWindow int
	maxBuf        int

	mu          sync.Mutex
	recvBuf     []byte
	unacked     int
	sendWindow  int
	recvEOF     bool
	writeClosed bool
	closed      bool
	resetSent   bool
	resetErr    error
	readNotify  chan struct{}
	writeNotify chan struct{}
}

func newStream(mux *DataMux, id uint64, maxFrame, initialWindow, maxBuf int) *Stream {
	return &Stream{
		mux:           mux,
		id:            id,
		maxFrame:      maxFrame,
		initialWindow: initialWindow,
		maxBuf:        maxBuf,
		sendWindow:    initialWindow,
		readNotify:    make(chan struct{}),
		writeNotify:   make(chan struct{}),
	}
}

func replaceNotifyChan(ch chan struct{}) chan struct{} {
	close(ch)
	return make(chan struct{})
}

func (s *Stream) ID() uint64 { return s.id }

func (s *Stream) BufferedBytes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.recvBuf)
}

func (s *Stream) AvailableWindow() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sendWindow
}

func (s *Stream) onData(payload []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.resetErr != nil || s.closed {
		return false
	}
	if len(s.recvBuf)+len(payload) > s.maxBuf {
		s.resetErr = fmt.Errorf("%w: %w", ErrStreamReset, ErrWindowExceeded)
		s.readNotify = replaceNotifyChan(s.readNotify)
		s.writeNotify = replaceNotifyChan(s.writeNotify)
		return true
	}
	s.recvBuf = append(s.recvBuf, payload...)
	s.readNotify = replaceNotifyChan(s.readNotify)
	return false
}

func (s *Stream) onWindowUpdate(delta int) {
	if delta <= 0 {
		return
	}
	s.mu.Lock()
	s.sendWindow += delta
	s.writeNotify = replaceNotifyChan(s.writeNotify)
	s.mu.Unlock()
}

func (s *Stream) onEOF() {
	s.mu.Lock()
	s.recvEOF = true
	s.readNotify = replaceNotifyChan(s.readNotify)
	s.mu.Unlock()
}

func (s *Stream) onReset(reason string) {
	s.mu.Lock()
	if s.resetErr == nil {
		if reason != "" {
			s.resetErr = fmt.Errorf("%w: %s", ErrStreamReset, reason)
		} else {
			s.resetErr = ErrStreamReset
		}
	}
	s.readNotify = replaceNotifyChan(s.readNotify)
	s.writeNotify = replaceNotifyChan(s.writeNotify)
	s.mu.Unlock()
}

func (s *Stream) onMuxClosed(cause error) {
	s.mu.Lock()
	if s.resetErr == nil && !s.recvEOF {
		if errors.Is(cause, io.EOF) {
			s.recvEOF = true
		} else {
			s.resetErr = cause
		}
	}
	s.readNotify = replaceNotifyChan(s.readNotify)
	s.writeNotify = replaceNotifyChan(s.writeNotify)
	s.mu.Unlock()
}

func (s *Stream) Read(p []byte) (int, error) {
	return s.ReadContext(context.Background(), p)
}

func (s *Stream) ReadContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		s.mu.Lock()
		if s.resetErr != nil {
			err := s.resetErr
			s.mu.Unlock()
			return 0, err
		}
		if len(s.recvBuf) > 0 {
			n := copy(p, s.recvBuf)
			s.recvBuf = s.recvBuf[n:]
			if len(s.recvBuf) == 0 {
				s.recvBuf = s.recvBuf[:0]
			}
			s.unacked += n
			var credit uint32
			threshold := max(s.initialWindow/4, 1)
			if s.unacked >= threshold || (len(s.recvBuf) == 0 && s.unacked > 0) {
				credit = uint32(s.unacked)
				s.unacked = 0
			}
			s.mu.Unlock()
			if credit > 0 {
				s.mux.enqueueWindowUpdate(s.id, credit)
			}
			return n, nil
		}
		if s.recvEOF {
			s.mu.Unlock()
			return 0, io.EOF
		}
		if s.closed {
			s.mu.Unlock()
			return 0, ErrStreamClosed
		}
		waitCh := s.readNotify
		s.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-s.mux.done:
			s.mu.Lock()
			if len(s.recvBuf) > 0 {
				s.mu.Unlock()
				continue
			}
			if s.resetErr != nil {
				err := s.resetErr
				s.mu.Unlock()
				return 0, err
			}
			if s.recvEOF {
				s.mu.Unlock()
				return 0, io.EOF
			}
			s.mu.Unlock()
			return 0, s.mux.err()
		}
	}
}

func (s *Stream) Write(p []byte) (int, error) {
	return s.WriteContext(context.Background(), p)
}

func (s *Stream) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	written := 0
	remaining := p
	for len(remaining) > 0 {
		s.mu.Lock()
		if s.resetErr != nil {
			err := s.resetErr
			s.mu.Unlock()
			return written, err
		}
		if s.writeClosed || s.closed {
			s.mu.Unlock()
			return written, ErrStreamClosed
		}
		if s.sendWindow > 0 {
			chunkLen := min(len(remaining), s.sendWindow, s.maxFrame)
			s.sendWindow -= chunkLen
			chunk := remaining[:chunkLen]
			s.mu.Unlock()

			err := s.mux.writeFrame(Frame{
				Version:  ProtocolVersion,
				Type:     FrameData,
				StreamID: s.id,
				Payload:  chunk,
			})
			if err != nil {
				return written, err
			}
			written += chunkLen
			remaining = remaining[chunkLen:]
			continue
		}
		waitCh := s.writeNotify
		s.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return written, ctx.Err()
		case <-s.mux.done:
			return written, s.mux.err()
		}
	}
	return written, nil
}

func (s *Stream) CloseWrite() error {
	s.mu.Lock()
	if s.writeClosed || s.closed {
		s.mu.Unlock()
		return nil
	}
	s.writeClosed = true
	s.writeNotify = replaceNotifyChan(s.writeNotify)
	s.mu.Unlock()
	return s.mux.writeFrame(Frame{
		Version:  ProtocolVersion,
		Type:     FrameStreamEOF,
		StreamID: s.id,
	})
}

func (s *Stream) Reset(reason string) error {
	s.mu.Lock()
	if s.resetErr == nil {
		if reason != "" {
			s.resetErr = fmt.Errorf("%w: %s", ErrStreamReset, reason)
		} else {
			s.resetErr = ErrStreamReset
		}
	}
	alreadySent := s.resetSent
	s.resetSent = true
	s.closed = true
	s.writeClosed = true
	s.readNotify = replaceNotifyChan(s.readNotify)
	s.writeNotify = replaceNotifyChan(s.writeNotify)
	s.mu.Unlock()
	s.mux.removeStream(s.id)
	if alreadySent {
		return nil
	}
	return s.mux.writeFrame(Frame{
		Version:  ProtocolVersion,
		Type:     FrameStreamReset,
		StreamID: s.id,
		Payload:  []byte(reason),
	})
}

func (s *Stream) Close() error {
	s.mu.Lock()
	alreadyClosed := s.closed
	s.closed = true
	s.writeClosed = true
	s.readNotify = replaceNotifyChan(s.readNotify)
	s.writeNotify = replaceNotifyChan(s.writeNotify)
	s.mu.Unlock()
	if !alreadyClosed {
		s.mux.removeStream(s.id)
	}
	return nil
}
