package egress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const defaultCanaryQueueSize = 64

type EventMessageType string

const (
	EventCanaryLeak   EventMessageType = "canary_leak"
	EventHITLRequest  EventMessageType = "hitl_request"
	EventHITLDecision EventMessageType = "hitl_decision"
)

type EventFrame struct {
	Version int              `json:"version"`
	ID      uint64           `json:"id,omitempty"`
	Type    EventMessageType `json:"type"`
	Payload json.RawMessage  `json:"payload,omitempty"`
}

type CanaryLeakEvent struct {
	SandboxInstanceUID string    `json:"sandbox_instance_uid"`
	Generation         uint64    `json:"generation"`
	SecretName         string    `json:"secret_name"`
	TargetHost         string    `json:"target_host"`
	Timestamp          time.Time `json:"timestamp"`
}

type HITLRequest struct {
	SandboxInstanceUID string        `json:"sandbox_instance_uid"`
	Generation         uint64        `json:"generation"`
	TargetHost         string        `json:"target_host"`
	Port               uint16        `json:"port,omitempty"`
	Method             string        `json:"method,omitempty"`
	Path               string        `json:"path,omitempty"`
	Timeout            time.Duration `json:"timeout,omitempty"`
	Timestamp          time.Time     `json:"timestamp"`
}

type HITLDecision struct {
	Approved bool   `json:"approved"`
	TimedOut bool   `json:"timed_out,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type EventClient struct {
	conn      net.Conn
	writeMu   sync.Mutex
	pendingMu sync.Mutex
	pending   map[uint64]chan HITLDecision
	nextID    atomic.Uint64
	canaryCh  chan CanaryLeakEvent
	closedCh  chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

var _ EventDispatcher = (*EventClient)(nil)

func NewEventClient(conn net.Conn) *EventClient {
	c := &EventClient{
		conn:     conn,
		pending:  make(map[uint64]chan HITLDecision),
		canaryCh: make(chan CanaryLeakEvent, defaultCanaryQueueSize),
		closedCh: make(chan struct{}),
	}
	if conn != nil {
		c.wg.Go(c.readLoop)
		c.wg.Go(c.canaryWriteLoop)
	}
	return c
}

func (c *EventClient) EmitCanaryLeak(ev CanaryLeakEvent) {
	if c == nil || c.conn == nil {
		return
	}
	select {
	case <-c.closedCh:
		return
	default:
	}
	select {
	case c.canaryCh <- ev:
	default:
	}
}

func (c *EventClient) RequestHITL(ctx context.Context, req HITLRequest) (HITLDecision, error) {
	if c == nil || c.conn == nil {
		return HITLDecision{}, ErrIPCClosed
	}
	select {
	case <-c.closedCh:
		return HITLDecision{}, ErrIPCClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return HITLDecision{}, wrapHITLContextErr(err)
	}

	raw, err := json.Marshal(req)
	if err != nil {
		return HITLDecision{}, fmt.Errorf("marshal hitl request: %w", err)
	}

	reqID := c.nextID.Add(1)
	respCh := make(chan HITLDecision, 1)

	c.pendingMu.Lock()
	select {
	case <-c.closedCh:
		c.pendingMu.Unlock()
		return HITLDecision{}, ErrIPCClosed
	default:
		c.pending[reqID] = respCh
	}
	c.pendingMu.Unlock()

	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, reqID)
		c.pendingMu.Unlock()
	}()

	frame := EventFrame{
		Version: ProtocolVersion,
		ID:      reqID,
		Type:    EventHITLRequest,
		Payload: raw,
	}
	if err := c.writeFrame(frame); err != nil {
		return HITLDecision{}, fmt.Errorf("write hitl request: %w", err)
	}

	select {
	case dec := <-respCh:
		if dec.TimedOut {
			return HITLDecision{}, wrapHITLContextErr(context.DeadlineExceeded)
		}
		return dec, nil
	case <-ctx.Done():
		return HITLDecision{}, wrapHITLContextErr(ctx.Err())
	case <-c.closedCh:
		return HITLDecision{}, ErrIPCClosed
	}
}

func (c *EventClient) Close() error {
	if c == nil {
		return nil
	}
	var closeErr error
	c.closeOnce.Do(func() {
		close(c.closedCh)
		if c.conn != nil {
			closeErr = c.conn.Close()
		}
	})
	c.wg.Wait()
	return closeErr
}

func (c *EventClient) writeFrame(frame EventFrame) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	select {
	case <-c.closedCh:
		return ErrIPCClosed
	default:
	}
	return WriteIPCFrame(c.conn, frame)
}

func (c *EventClient) canaryWriteLoop() {
	for {
		select {
		case <-c.closedCh:
			return
		case ev := <-c.canaryCh:
			raw, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			_ = c.writeFrame(EventFrame{
				Version: ProtocolVersion,
				Type:    EventCanaryLeak,
				Payload: raw,
			})
		}
	}
}

func (c *EventClient) readLoop() {
	defer func() {
		c.closeOnce.Do(func() {
			close(c.closedCh)
			if c.conn != nil {
				_ = c.conn.Close()
			}
		})
	}()
	for {
		var frame EventFrame
		if err := ReadIPCFrame(c.conn, &frame); err != nil {
			return
		}
		if frame.Version != ProtocolVersion || frame.Type != EventHITLDecision {
			continue
		}
		var dec HITLDecision
		if err := json.Unmarshal(frame.Payload, &dec); err != nil {
			continue
		}
		c.pendingMu.Lock()
		ch, ok := c.pending[frame.ID]
		c.pendingMu.Unlock()
		if ok {
			select {
			case ch <- dec:
			default:
			}
		}
	}
}

func wrapHITLContextErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fmt.Errorf("%w: %w", ErrHITLTimeout, err)
	}
	return err
}

type EventServerOptions struct {
	OnCanaryLeak  func(CanaryLeakEvent)
	OnHITLRequest func(context.Context, HITLRequest) (HITLDecision, error)
	Logger        *slog.Logger
}

type EventServer struct {
	onCanaryLeak  func(CanaryLeakEvent)
	onHITLRequest func(context.Context, HITLRequest) (HITLDecision, error)
	logger        *slog.Logger
}

func NewEventServer(opts EventServerOptions) *EventServer {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &EventServer{
		onCanaryLeak:  opts.OnCanaryLeak,
		onHITLRequest: opts.OnHITLRequest,
		logger:        logger,
	}
}

func (s *EventServer) ServeConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return ErrIPCClosed
	}
	serveCtx, serveCancel := context.WithCancel(ctx)
	defer serveCancel()

	stopDone := make(chan struct{})
	go func() {
		select {
		case <-serveCtx.Done():
			_ = conn.Close()
		case <-stopDone:
		}
	}()
	defer close(stopDone)

	var (
		writeMu sync.Mutex
		wg      sync.WaitGroup
	)
	defer func() {
		serveCancel()
		wg.Wait()
	}()

	writeFrame := func(frame EventFrame) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return WriteIPCFrame(conn, frame)
	}

	for {
		var frame EventFrame
		if err := ReadIPCFrame(conn, &frame); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || serveCtx.Err() != nil {
				return nil
			}
			return err
		}
		if frame.Version != ProtocolVersion {
			s.logger.Warn("ignoring egress event frame with unsupported version", "version", frame.Version)
			continue
		}

		switch frame.Type {
		case EventCanaryLeak:
			var ev CanaryLeakEvent
			if err := json.Unmarshal(frame.Payload, &ev); err != nil {
				s.logger.Warn("invalid canary leak event payload", "error", err)
				continue
			}
			if s.onCanaryLeak != nil {
				s.onCanaryLeak(ev)
			}

		case EventHITLRequest:
			var req HITLRequest
			if err := json.Unmarshal(frame.Payload, &req); err != nil {
				s.logger.Warn("invalid hitl request payload", "error", err)
				continue
			}
			reqID := frame.ID
			wg.Go(func() {
				dec := s.evaluateHITL(serveCtx, req)
				raw, err := json.Marshal(dec)
				if err != nil {
					return
				}
				_ = writeFrame(EventFrame{
					Version: ProtocolVersion,
					ID:      reqID,
					Type:    EventHITLDecision,
					Payload: raw,
				})
			})
		}
	}
}

func (s *EventServer) evaluateHITL(parentCtx context.Context, req HITLRequest) HITLDecision {
	if s.onHITLRequest == nil {
		return HITLDecision{Approved: false, Reason: "default deny"}
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = defaultHITLTimeout
	}
	evalCtx, cancel := context.WithTimeout(parentCtx, timeout)
	defer cancel()

	dec, err := s.onHITLRequest(evalCtx, req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrHITLTimeout) || errors.Is(evalCtx.Err(), context.DeadlineExceeded) {
			return HITLDecision{Approved: false, TimedOut: true, Reason: err.Error()}
		}
		return HITLDecision{Approved: false, Reason: err.Error()}
	}
	return dec
}
