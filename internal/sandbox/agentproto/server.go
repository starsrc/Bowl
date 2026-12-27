package agentproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

type Handler interface {
	Health(ctx context.Context, req HealthRequest) (HealthResponse, error)
	Bootstrap(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error)
	Exec(ctx context.Context, req ExecRequest) (ExecResponse, error)
	Freeze(ctx context.Context, req FreezeRequest) (FreezeResponse, error)
	Thaw(ctx context.Context, req ThawRequest) (ThawResponse, error)
}

type HandlerFuncs struct {
	HealthFunc    func(ctx context.Context, req HealthRequest) (HealthResponse, error)
	BootstrapFunc func(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error)
	ExecFunc      func(ctx context.Context, req ExecRequest) (ExecResponse, error)
	FreezeFunc    func(ctx context.Context, req FreezeRequest) (FreezeResponse, error)
	ThawFunc      func(ctx context.Context, req ThawRequest) (ThawResponse, error)
}

func (h HandlerFuncs) Health(ctx context.Context, req HealthRequest) (HealthResponse, error) {
	if h.HealthFunc != nil {
		return h.HealthFunc(ctx, req)
	}
	return HealthResponse{Ready: true}, nil
}

func (h HandlerFuncs) Bootstrap(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error) {
	if h.BootstrapFunc != nil {
		return h.BootstrapFunc(ctx, req)
	}
	return BootstrapResponse{}, nil
}

func (h HandlerFuncs) Exec(ctx context.Context, req ExecRequest) (ExecResponse, error) {
	if h.ExecFunc != nil {
		return h.ExecFunc(ctx, req)
	}
	return ExecResponse{}, ErrUnsupported
}

func (h HandlerFuncs) Freeze(ctx context.Context, req FreezeRequest) (FreezeResponse, error) {
	if h.FreezeFunc != nil {
		return h.FreezeFunc(ctx, req)
	}
	return FreezeResponse{}, ErrUnsupported
}

func (h HandlerFuncs) Thaw(ctx context.Context, req ThawRequest) (ThawResponse, error) {
	if h.ThawFunc != nil {
		return h.ThawFunc(ctx, req)
	}
	return ThawResponse{}, ErrUnsupported
}

type Server struct {
	handler Handler

	mu        sync.Mutex
	closed    bool
	listeners map[net.Listener]struct{}
	conns     map[io.Closer]struct{}
	wg        sync.WaitGroup
}

func NewServer(handler Handler) *Server {
	if handler == nil {
		handler = HandlerFuncs{}
	}
	return &Server{
		handler:   handler,
		listeners: make(map[net.Listener]struct{}),
		conns:     make(map[io.Closer]struct{}),
	}
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if ctx == nil {
		return ErrNilContext
	}
	if ln == nil {
		return fmt.Errorf("%w: nil listener", ErrInvalidRequest)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return ErrClosed
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.listeners, ln)
		s.mu.Unlock()
		_ = ln.Close()
	}()

	if ctx.Done() != nil {
		fired := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(fired)
			_ = ln.Close()
		})
		defer func() {
			if !stop() {
				<-fired
			}
		}()
	}

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || ctx.Err() != nil {
				s.wg.Wait()
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return nil
			}
			return err
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			s.wg.Wait()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return nil
		}
		s.wg.Add(1)
		s.mu.Unlock()

		go func() {
			defer s.wg.Done()
			_ = s.ServeConn(ctx, conn)
		}()
	}
}

func (s *Server) ServeConn(ctx context.Context, conn io.ReadWriteCloser) error {
	if ctx == nil {
		return ErrNilContext
	}
	if conn == nil {
		return fmt.Errorf("%w: nil connection", ErrInvalidRequest)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return ErrClosed
	}
	s.conns[conn] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()

	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	if ctx.Done() != nil {
		fired := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(fired)
			_ = conn.Close()
		})
		defer func() {
			if !stop() {
				<-fired
			}
		}()
	}

	for {
		frame, err := ReadFrame(conn)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		resp, frozenMount := s.dispatch(ctx, frame)
		raw, err := json.Marshal(resp)
		if err != nil {
			if frozenMount != "" {
				_, _ = s.handler.Thaw(context.Background(), ThawRequest{MountPath: frozenMount})
			}
			return err
		}
		writeErr := WriteFrame(conn, raw)
		if frozenMount != "" && (writeErr != nil || ctx.Err() != nil) {
			_, _ = s.handler.Thaw(context.Background(), ThawRequest{MountPath: frozenMount})
		}
		if writeErr != nil {
			if errors.Is(writeErr, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return writeErr
		}
	}
}

func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	listeners := make([]net.Listener, 0, len(s.listeners))
	for ln := range s.listeners {
		listeners = append(listeners, ln)
	}
	conns := make([]io.Closer, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	for _, ln := range listeners {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) dispatch(ctx context.Context, frame []byte) (Response, string) {
	var req Request
	if err := json.Unmarshal(frame, &req); err != nil {
		return errorResponse(0, errCodeInvalidRequest, err.Error()), ""
	}

	var (
		res         any
		err         error
		errResp     *Response
		frozenMount string
	)
	switch req.Method {
	case MethodHealth:
		res, err, errResp = decodeAndCall(ctx, req.ID, req.Params, s.handler.Health)
	case MethodBootstrap:
		res, err, errResp = decodeAndCall(ctx, req.ID, req.Params, s.handler.Bootstrap)
	case MethodExec:
		res, err, errResp = decodeAndCall(ctx, req.ID, req.Params, s.handler.Exec)
	case MethodFreeze:
		var freezeReq FreezeRequest
		if len(req.Params) > 0 {
			if uerr := json.Unmarshal(req.Params, &freezeReq); uerr != nil {
				return errorResponse(req.ID, errCodeInvalidRequest, uerr.Error()), ""
			}
		}
		freezeRes, ferr := s.handler.Freeze(ctx, freezeReq)
		res, err = freezeRes, ferr
		if ferr == nil {
			frozenMount = freezeRes.MountPath
			if frozenMount == "" {
				frozenMount = freezeReq.MountPath
			}
			if frozenMount == "" {
				frozenMount = defaultMountPath
			}
		}
	case MethodThaw:
		res, err, errResp = decodeAndCall(ctx, req.ID, req.Params, s.handler.Thaw)
	default:
		return errorResponse(req.ID, errCodeUnknownMethod, fmt.Sprintf("unknown method %q", req.Method)), ""
	}
	if errResp != nil {
		return *errResp, ""
	}

	if err != nil {
		code := errCodeInternal
		switch {
		case errors.Is(err, ErrUnsupported):
			code = errCodeUnsupported
		case errors.Is(err, ErrInvalidRequest):
			code = errCodeInvalidRequest
		}
		return errorResponse(req.ID, code, err.Error()), ""
	}

	raw, err := json.Marshal(res)
	if err != nil {
		return errorResponse(req.ID, errCodeInternal, err.Error()), frozenMount
	}
	return Response{
		ID:     req.ID,
		Result: raw,
	}, frozenMount
}

func decodeAndCall[Req, Resp any](
	ctx context.Context,
	id uint64,
	params json.RawMessage,
	fn func(context.Context, Req) (Resp, error),
) (any, error, *Response) {
	var req Req
	if len(params) > 0 {
		if err := json.Unmarshal(params, &req); err != nil {
			resp := errorResponse(id, errCodeInvalidRequest, err.Error())
			return nil, nil, &resp
		}
	}
	res, err := fn(ctx, req)
	return res, err, nil
}

func errorResponse(id uint64, code, msg string) Response {
	return Response{
		ID: id,
		Error: &RPCError{
			Code:    code,
			Message: msg,
		},
	}
}
