package agentproto

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"
)

const (
	defaultPollInterval = 25 * time.Millisecond
	defaultMountPath    = "/"
)

var aLongTimeAgo = time.Unix(1, 0)

type DialFunc func(ctx context.Context) (io.ReadWriteCloser, error)

type Client struct {
	dial   DialFunc
	closed atomic.Bool
	nextID atomic.Uint64
}

func NewClient(dial DialFunc) *Client {
	return &Client{dial: dial}
}

func (c *Client) Close() error {
	c.closed.Store(true)
	return nil
}

func (c *Client) Health(ctx context.Context) (HealthResponse, error) {
	var resp HealthResponse
	err := c.call(ctx, MethodHealth, HealthRequest{}, &resp)
	return resp, err
}

func (c *Client) Bootstrap(ctx context.Context, req BootstrapRequest) (BootstrapResponse, error) {
	var resp BootstrapResponse
	err := c.call(ctx, MethodBootstrap, req, &resp)
	return resp, err
}

func (c *Client) WaitReady(ctx context.Context, pollInterval time.Duration) (HealthResponse, error) {
	if ctx == nil {
		return HealthResponse{}, ErrNilContext
	}
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	var lastErr error
	for {
		resp, err := c.Health(ctx)
		if err == nil && resp.Ready {
			return resp, nil
		}
		if err != nil {
			lastErr = err
		}
		if ctx.Err() != nil {
			return HealthResponse{}, waitReadyErr(ctx.Err(), lastErr)
		}
		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return HealthResponse{}, waitReadyErr(ctx.Err(), lastErr)
		case <-timer.C:
		}
	}
}

func waitReadyErr(ctxErr, lastErr error) error {
	if lastErr != nil {
		return fmt.Errorf("%w: last error: %v", ctxErr, lastErr)
	}
	return ctxErr
}

func (c *Client) Exec(ctx context.Context, req ExecRequest) (ExecResponse, error) {
	if req.Command == "" {
		return ExecResponse{}, fmt.Errorf("%w: empty command", ErrInvalidRequest)
	}
	var resp ExecResponse
	err := c.call(ctx, MethodExec, req, &resp)
	return resp, err
}

func (c *Client) Freeze(ctx context.Context, mountPath string) (FreezeResponse, error) {
	return c.FreezeWithTimeout(ctx, mountPath, 0)
}

func (c *Client) FreezeWithTimeout(ctx context.Context, mountPath string, timeout time.Duration) (FreezeResponse, error) {
	if mountPath == "" {
		mountPath = defaultMountPath
	}
	var timeoutMs int64
	if timeout > 0 {
		timeoutMs = timeout.Milliseconds()
		if timeoutMs == 0 {
			timeoutMs = 1
		}
	}
	var resp FreezeResponse
	err := c.call(ctx, MethodFreeze, FreezeRequest{
		MountPath: mountPath,
		TimeoutMs: timeoutMs,
	}, &resp)
	return resp, err
}

func (c *Client) Thaw(ctx context.Context, mountPath string) (ThawResponse, error) {
	if mountPath == "" {
		mountPath = defaultMountPath
	}
	var resp ThawResponse
	err := c.call(ctx, MethodThaw, ThawRequest{MountPath: mountPath}, &resp)
	return resp, err
}

func (c *Client) call(ctx context.Context, method Method, reqPayload, respPayload any) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() || c.dial == nil {
		return ErrClosed
	}

	var params json.RawMessage
	if reqPayload != nil {
		raw, err := json.Marshal(reqPayload)
		if err != nil {
			return err
		}
		params = raw
	}

	reqID := c.nextID.Add(1)
	rawReq, err := json.Marshal(Request{
		ID:     reqID,
		Method: method,
		Params: params,
	})
	if err != nil {
		return err
	}

	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return roundTrip(ctx, conn, reqID, rawReq, respPayload)
}

type deadlineSetter interface {
	SetDeadline(time.Time) error
}

func watchConnContext(ctx context.Context, conn io.ReadWriteCloser) func() {
	ds, ok := conn.(deadlineSetter)
	if !ok {
		return func() {}
	}
	if dl, has := ctx.Deadline(); has {
		_ = ds.SetDeadline(dl)
	}
	if ctx.Done() == nil {
		return func() {}
	}
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(fired)
		_ = ds.SetDeadline(aLongTimeAgo)
	})
	return func() {
		if !stop() {
			<-fired
		}
	}
}

func contextDeadlineOrErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		if _, has := ctx.Deadline(); has {
			return context.DeadlineExceeded
		}
	}
	return nil
}

func roundTrip(ctx context.Context, conn io.ReadWriteCloser, reqID uint64, rawReq []byte, respPayload any) error {
	stopWatch := watchConnContext(ctx, conn)
	defer stopWatch()

	if err := WriteFrame(conn, rawReq); err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	rawResp, err := ReadFrame(conn)
	if err != nil {
		if ctxErr := contextDeadlineOrErr(ctx, err); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	var resp Response
	if err := json.Unmarshal(rawResp, &resp); err != nil {
		return err
	}
	if resp.ID != 0 && resp.ID != reqID {
		return fmt.Errorf("%w: response id %d != request id %d", ErrInvalidRequest, resp.ID, reqID)
	}
	if resp.Error != nil {
		switch resp.Error.Code {
		case errCodeUnsupported:
			return fmt.Errorf("%w: %s", ErrUnsupported, resp.Error.Message)
		case errCodeInvalidRequest:
			return fmt.Errorf("%w: %s", ErrInvalidRequest, resp.Error.Message)
		default:
			return resp.Error
		}
	}
	if respPayload != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, respPayload); err != nil {
			return err
		}
	}
	return nil
}
