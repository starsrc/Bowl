package guestproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
)

type ControlHandler func(ctx context.Context, method string, params json.RawMessage) (any, error)

type ControlClientOptions struct {
	MaxFrameBytes int
	MaxPending    int
}

type pendingCall struct {
	ch chan rpcCallResult
}

type rpcCallResult struct {
	resp RPCResponse
	err  error
}

type ControlClient struct {
	conn       net.Conn
	codec      *Codec
	maxPending int
	nextID     atomic.Uint64

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[uint64]*pendingCall
	closed  bool
	err     error

	done chan struct{}
	wg   sync.WaitGroup
}

func NewControlClient(conn net.Conn, opts ControlClientOptions) *ControlClient {
	maxPending := opts.MaxPending
	if maxPending <= 0 || maxPending > MaxControlPending {
		maxPending = MaxControlPending
	}
	c := &ControlClient{
		conn:       conn,
		codec:      NewCodec(opts.MaxFrameBytes),
		maxPending: maxPending,
		pending:    make(map[uint64]*pendingCall),
		done:       make(chan struct{}),
	}
	c.wg.Add(1)
	go c.readLoop()
	return c
}

func (c *ControlClient) Close() error {
	c.closeWithErr(ErrClosed)
	c.wg.Wait()
	return nil
}

func (c *ControlClient) closeWithErr(cause error) {
	if cause == nil {
		cause = ErrClosed
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.err = cause
	pending := c.pending
	c.pending = make(map[uint64]*pendingCall)
	close(c.done)
	c.mu.Unlock()

	_ = c.conn.Close()
	for _, p := range pending {
		select {
		case p.ch <- rpcCallResult{err: cause}:
		default:
		}
	}
}

func (c *ControlClient) readLoop() {
	defer c.wg.Done()
	for {
		frame, err := c.codec.ReadFrame(c.conn)
		if err != nil {
			c.closeWithErr(err)
			return
		}
		if frame.Type != FrameRPCResponse {
			c.closeWithErr(ErrInvalidFrame)
			return
		}
		var resp RPCResponse
		unmarshalErr := json.Unmarshal(frame.Payload, &resp)

		c.mu.Lock()
		p, ok := c.pending[frame.StreamID]
		if ok {
			delete(c.pending, frame.StreamID)
		}
		c.mu.Unlock()

		if ok {
			res := rpcCallResult{resp: resp, err: unmarshalErr}
			select {
			case p.ch <- res:
			default:
			}
		}
	}
}

func (c *ControlClient) Call(ctx context.Context, method string, params, resultOut any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var rawParams json.RawMessage
	if params != nil {
		encoded, err := json.Marshal(params)
		if err != nil {
			return err
		}
		rawParams = encoded
	}
	reqBytes, err := json.Marshal(RPCRequest{
		Method: method,
		Params: rawParams,
	})
	if err != nil {
		return err
	}

	reqID := c.nextID.Add(1)
	p := &pendingCall{ch: make(chan rpcCallResult, 1)}

	c.mu.Lock()
	if c.closed {
		err = c.err
		c.mu.Unlock()
		return err
	}
	if len(c.pending) >= c.maxPending {
		c.mu.Unlock()
		return ErrControlQueueFull
	}
	c.pending[reqID] = p
	c.mu.Unlock()

	c.writeMu.Lock()
	writeErr := c.codec.WriteFrame(c.conn, Frame{
		Version:  ProtocolVersion,
		Type:     FrameRPCRequest,
		StreamID: reqID,
		Payload:  reqBytes,
	})
	c.writeMu.Unlock()
	if writeErr != nil {
		c.mu.Lock()
		delete(c.pending, reqID)
		c.mu.Unlock()
		return writeErr
	}

	select {
	case res := <-p.ch:
		if res.err != nil {
			return res.err
		}
		if res.resp.Error != nil {
			return res.resp.Error
		}
		if resultOut != nil && len(res.resp.Result) > 0 {
			if unmarshalErr := json.Unmarshal(res.resp.Result, resultOut); unmarshalErr != nil {
				return unmarshalErr
			}
		}
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, reqID)
		c.mu.Unlock()
		return ctx.Err()
	case <-c.done:
		c.mu.Lock()
		err = c.err
		c.mu.Unlock()
		return err
	}
}

type ControlServerOptions struct {
	MaxFrameBytes   int
	MaxConcurrent   int
	OnAfterResponse func(method string)
}

type ControlServer struct {
	handler         ControlHandler
	codec           *Codec
	maxConcurrent   int
	onAfterResponse func(method string)
}

func NewControlServer(handler ControlHandler, opts ControlServerOptions) *ControlServer {
	maxConc := opts.MaxConcurrent
	if maxConc <= 0 || maxConc > MaxControlPending {
		maxConc = MaxControlPending
	}
	return &ControlServer{
		handler:         handler,
		codec:           NewCodec(opts.MaxFrameBytes),
		maxConcurrent:   maxConc,
		onAfterResponse: opts.OnAfterResponse,
	}
}

func (s *ControlServer) ServeConn(ctx context.Context, conn net.Conn) error {
	if ctx == nil {
		ctx = context.Background()
	}
	connCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(connCtx, func() {
		_ = conn.Close()
	})

	var (
		writeMu sync.Mutex
		wg      sync.WaitGroup
		sem     = make(chan struct{}, s.maxConcurrent)
	)

	defer func() {
		cancel()
		stopClose()
		_ = conn.Close()
		wg.Wait()
	}()

	writeResp := func(reqID uint64, resp RPCResponse) error {
		payload, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		return s.codec.WriteFrame(conn, Frame{
			Version:  ProtocolVersion,
			Type:     FrameRPCResponse,
			StreamID: reqID,
			Payload:  payload,
		})
	}

	for {
		frame, err := s.codec.ReadFrame(conn)
		if err != nil {
			if connCtx.Err() != nil {
				return connCtx.Err()
			}
			return err
		}
		if frame.Type != FrameRPCRequest {
			return ErrInvalidFrame
		}

		var req RPCRequest
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			_ = writeResp(frame.StreamID, RPCResponse{
				Error: &RPCError{Code: "invalid_request", Message: err.Error()},
			})
			continue
		}

		select {
		case sem <- struct{}{}:
		case <-connCtx.Done():
			return connCtx.Err()
		}

		wg.Add(1)
		go func(reqID uint64, r RPCRequest) {
			defer wg.Done()
			defer func() { <-sem }()

			var resp RPCResponse
			if s.handler == nil {
				resp.Error = &RPCError{Code: "not_found", Message: ErrMethodNotFound.Error()}
			} else {
				res, hErr := s.handler(connCtx, r.Method, r.Params)
				if hErr != nil {
					resp.Error = toRPCError(hErr)
				} else if res != nil {
					raw, mErr := json.Marshal(res)
					if mErr != nil {
						resp.Error = &RPCError{Code: "internal", Message: fmt.Sprintf("marshal response: %v", mErr)}
					} else {
						resp.Result = raw
					}
				}
			}
			_ = writeResp(reqID, resp)
			if s.onAfterResponse != nil {
				s.onAfterResponse(r.Method)
			}
		}(frame.StreamID, req)
	}
}

func toRPCError(err error) *RPCError {
	if rpcErr, ok := errors.AsType[*RPCError](err); ok {
		return rpcErr
	}
	if errors.Is(err, ErrMethodNotFound) {
		return &RPCError{Code: "not_found", Message: err.Error()}
	}
	return &RPCError{Code: "error", Message: err.Error()}
}
