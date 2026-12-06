package guestproto

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
)

type ClientOptions struct {
	Control                ControlClientOptions
	Data                   DataMuxOptions
	MaxConcurrentProcWaits int
}

type Client struct {
	control      *ControlClient
	data         *DataMux
	procWaitSem  chan struct{}
	maxProcWaits int
}

type PTYAttachment struct {
	SessionID string
	Output    *Stream
	Input     *Stream
}

func NewClient(controlConn, dataConn net.Conn, opts ClientOptions) *Client {
	maxWaits := opts.MaxConcurrentProcWaits
	if maxWaits <= 0 {
		maxWaits = DefaultMaxProcWaits
	}
	if maxWaits > MaxProcWaitsLimit {
		maxWaits = MaxProcWaitsLimit
	}
	var dataMux *DataMux
	if dataConn != nil {
		dataMux = NewDataMux(dataConn, opts.Data)
	}
	return &Client{
		control:      NewControlClient(controlConn, opts.Control),
		data:         dataMux,
		procWaitSem:  make(chan struct{}, maxWaits),
		maxProcWaits: maxWaits,
	}
}

func (c *Client) MaxConcurrentProcWaits() int { return c.maxProcWaits }

func (c *Client) Data() *DataMux { return c.data }

func (c *Client) OpenDataStream(streamID uint64) *Stream {
	return c.data.OpenStream(streamID)
}

func (c *Client) Close() error {
	var errs error
	if c.control != nil {
		errs = errors.Join(errs, c.control.Close())
	}
	if c.data != nil {
		errs = errors.Join(errs, c.data.Close())
	}
	return errs
}

func (c *Client) Ping(ctx context.Context) (PingResponse, error) {
	var resp PingResponse
	err := c.control.Call(ctx, MethodPing, PingRequest{}, &resp)
	return resp, err
}

func (c *Client) MountWorkspace(ctx context.Context, req MountWorkspaceRequest) (MountWorkspaceResponse, error) {
	var resp MountWorkspaceResponse
	err := c.control.Call(ctx, MethodMountWorkspace, req, &resp)
	return resp, err
}

func (c *Client) ExecStart(ctx context.Context, req ExecStartRequest) (ExecStartResponse, error) {
	var resp ExecStartResponse
	err := c.control.Call(ctx, MethodExecStart, req, &resp)
	return resp, err
}

func (c *Client) Exec(ctx context.Context, req ExecStartRequest, stdout, stderr io.Writer) (ProcWaitResponse, error) {
	req.Background = false
	started, err := c.ExecStart(ctx, req)
	if err != nil {
		return ProcWaitResponse{}, err
	}

	pumpCtx, cancelPump := context.WithCancel(ctx)
	defer cancelPump()

	var (
		wg       sync.WaitGroup
		pumpMu   sync.Mutex
		pumpErrs error
	)
	pump := func(streamID uint64, dst io.Writer) {
		if streamID == 0 {
			return
		}
		if dst == nil {
			dst = io.Discard
		}
		s := c.OpenDataStream(streamID)
		wg.Go(func() {
			sawEOF := false
			defer func() {
				if !sawEOF {
					_ = s.Reset("canceled")
					return
				}
				_ = s.Close()
			}()
			buf := make([]byte, 32*1024)
			for {
				n, rErr := s.ReadContext(pumpCtx, buf)
				if n > 0 {
					if _, wErr := dst.Write(buf[:n]); wErr != nil {
						pumpMu.Lock()
						pumpErrs = errors.Join(pumpErrs, wErr)
						pumpMu.Unlock()
						return
					}
					if pumpCtx.Err() != nil {
						return
					}
				}
				if rErr != nil {
					if errors.Is(rErr, io.EOF) {
						sawEOF = true
						return
					}
					if !errors.Is(rErr, context.Canceled) {
						pumpMu.Lock()
						pumpErrs = errors.Join(pumpErrs, rErr)
						pumpMu.Unlock()
					}
					return
				}
			}
		})
	}
	pump(started.StdoutStreamID, stdout)
	pump(started.StderrStreamID, stderr)

	waitResp, waitErr := c.ProcWait(ctx, ProcWaitRequest{ProcID: started.ProcID})
	if waitErr != nil {
		cancelPump()
	}
	wg.Wait()
	if waitErr != nil {
		return waitResp, waitErr
	}
	return waitResp, pumpErrs
}

func (c *Client) PTYSpawn(ctx context.Context, req PTYSpawnRequest) (PTYSpawnResponse, error) {
	var resp PTYSpawnResponse
	err := c.control.Call(ctx, MethodPTYSpawn, req, &resp)
	return resp, err
}

func (c *Client) PTYAttach(ctx context.Context, req PTYAttachRequest) (*PTYAttachment, error) {
	var resp PTYAttachResponse
	if err := c.control.Call(ctx, MethodPTYAttach, req, &resp); err != nil {
		return nil, err
	}
	return &PTYAttachment{
		SessionID: resp.SessionID,
		Output:    c.OpenDataStream(resp.OutputStreamID),
		Input:     c.OpenDataStream(resp.InputStreamID),
	}, nil
}

func (c *Client) PTYDetach(ctx context.Context, req PTYDetachRequest) error {
	var resp PTYDetachResponse
	return c.control.Call(ctx, MethodPTYDetach, req, &resp)
}

func (c *Client) PTYResize(ctx context.Context, req PTYResizeRequest) error {
	var resp PTYResizeResponse
	return c.control.Call(ctx, MethodPTYResize, req, &resp)
}

func (c *Client) ProcList(ctx context.Context) (ProcListResponse, error) {
	var resp ProcListResponse
	err := c.control.Call(ctx, MethodProcList, ProcListRequest{}, &resp)
	return resp, err
}

func (c *Client) ProcKill(ctx context.Context, req ProcKillRequest) error {
	var resp ProcKillResponse
	return c.control.Call(ctx, MethodProcKill, req, &resp)
}

func (c *Client) ProcStdin(ctx context.Context, req ProcStdinRequest) error {
	var resp ProcStdinResponse
	return c.control.Call(ctx, MethodProcStdin, req, &resp)
}

func (c *Client) ProcConnect(ctx context.Context, req ProcConnectRequest) (resp ProcConnectResponse, stdoutStream, stderrStream *Stream, err error) {
	callErr := c.control.Call(ctx, MethodProcConnect, req, &resp)
	if callErr != nil {
		return ProcConnectResponse{}, nil, nil, callErr
	}
	if resp.StdoutStreamID != 0 {
		stdoutStream = c.OpenDataStream(resp.StdoutStreamID)
	}
	if resp.StderrStreamID != 0 {
		stderrStream = c.OpenDataStream(resp.StderrStreamID)
	}
	return resp, stdoutStream, stderrStream, nil
}

func (c *Client) ProcWait(ctx context.Context, req ProcWaitRequest) (ProcWaitResponse, error) {
	if c.procWaitSem != nil {
		select {
		case c.procWaitSem <- struct{}{}:
			defer func() { <-c.procWaitSem }()
		default:
			return ProcWaitResponse{}, ErrProcWaitLimitReached
		}
	}
	var resp ProcWaitResponse
	err := c.control.Call(ctx, MethodProcWait, req, &resp)
	return resp, err
}

func (c *Client) WatchSubscribe(ctx context.Context, req WatchSubscribeRequest) (WatchSubscribeResponse, *Stream, error) {
	var resp WatchSubscribeResponse
	if err := c.control.Call(ctx, MethodWatchSubscribe, req, &resp); err != nil {
		return WatchSubscribeResponse{}, nil, err
	}
	return resp, c.OpenDataStream(resp.StreamID), nil
}

func (c *Client) WatchUnsubscribe(ctx context.Context, req WatchUnsubscribeRequest) error {
	var resp WatchUnsubscribeResponse
	return c.control.Call(ctx, MethodWatchUnsubscribe, req, &resp)
}

func (c *Client) Shutdown(ctx context.Context, req ShutdownRequest) (ShutdownResponse, error) {
	var resp ShutdownResponse
	err := c.control.Call(ctx, MethodShutdown, req, &resp)
	return resp, err
}

func (c *Client) Quiesce(ctx context.Context, req QuiesceRequest) (QuiesceResponse, error) {
	var resp QuiesceResponse
	err := c.control.Call(ctx, MethodQuiesce, req, &resp)
	return resp, err
}

func (c *Client) Thaw(ctx context.Context, req ThawRequest) (ThawResponse, error) {
	var resp ThawResponse
	err := c.control.Call(ctx, MethodThaw, req, &resp)
	return resp, err
}

func (c *Client) PostRestore(ctx context.Context, req PostRestoreRequest) (PostRestoreResponse, error) {
	var resp PostRestoreResponse
	err := c.control.Call(ctx, MethodPostRestore, req, &resp)
	return resp, err
}

func (c *Client) PreviewDial(ctx context.Context, port uint16) (net.Conn, error) {
	if port == 0 {
		return nil, ErrInvalidPreviewPort
	}
	if c.data == nil {
		return nil, ErrClosed
	}
	var resp PreviewDialResponse
	if err := c.control.Call(ctx, MethodPreviewDial, PreviewDialRequest{Port: port}, &resp); err != nil {
		return nil, err
	}
	if resp.StreamID == 0 {
		return nil, ErrInvalidFrame
	}
	stream := c.OpenDataStream(resp.StreamID)
	local := streamAddr{
		network: "vsock",
		address: "stream:" + strconv.FormatUint(resp.StreamID, 10),
	}
	remote := streamAddr{
		network: "tcp",
		address: net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))),
	}
	return NewStreamConn(stream, local, remote), nil
}
