package agentproto

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	httpClient *http.Client
	dialVsock  func(ctx context.Context) (net.Conn, error)
}

func NewClient(vsockUDSPath string) *Client {
	dialer := &net.Dialer{}
	dialVsock := func(ctx context.Context) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, "unix", vsockUDSPath)
		if err != nil {
			return nil, fmt.Errorf("agentproto: dial vsock uds: %w", err)
		}
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(dl)
			defer conn.SetDeadline(time.Time{})
		}
		if _, err := fmt.Fprintf(conn, "CONNECT %d\n", VsockControlPort); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("agentproto: vsock connect write: %w", err)
		}
		var line []byte
		var b [1]byte
		for {
			if _, err := conn.Read(b[:]); err != nil {
				_ = conn.Close()
				return nil, fmt.Errorf("agentproto: vsock connect read: %w", err)
			}
			if b[0] == '\n' {
				break
			}
			line = append(line, b[0])
		}
		if !strings.HasPrefix(string(line), "OK ") {
			_ = conn.Close()
			return nil, fmt.Errorf("agentproto: vsock connect rejected: %q", string(line))
		}
		return conn, nil
	}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialVsock(ctx)
		},
	}
	return &Client{
		httpClient: &http.Client{Transport: tr},
		dialVsock:  dialVsock,
	}
}

func (c *Client) Init(ctx context.Context, req InitRequest) error {
	return c.do(ctx, http.MethodPost, "/init", req, nil)
}

func (c *Client) Exec(ctx context.Context, req ExecRequest) (ExecResponse, error) {
	var resp ExecResponse
	err := c.do(ctx, http.MethodPost, "/exec", req, &resp)
	return resp, err
}

func (c *Client) StartCommand(ctx context.Context, req CommandRequest) (ProcessInfo, error) {
	req.Background = true
	var resp ProcessInfo
	err := c.do(ctx, http.MethodPost, "/commands", req, &resp)
	return resp, err
}

func (c *Client) StreamCommand(ctx context.Context, req CommandRequest, onEvent func(CommandEvent) error) error {
	req.Background = false
	return c.do(ctx, http.MethodPost, "/commands", req, onEvent)
}

func (c *Client) ListCommands(ctx context.Context) ([]ProcessInfo, error) {
	var resp []ProcessInfo
	err := c.do(ctx, http.MethodGet, "/commands", nil, &resp)
	return resp, err
}

func (c *Client) AttachCommand(ctx context.Context, pid int, onEvent func(CommandEvent) error) error {
	return c.do(ctx, http.MethodPost, "/commands/"+strconv.Itoa(pid)+"/attach", nil, onEvent)
}

func (c *Client) SendStdin(ctx context.Context, pid int, req StdinRequest) error {
	return c.do(ctx, http.MethodPost, "/commands/"+strconv.Itoa(pid)+"/stdin", req, nil)
}

func (c *Client) KillCommand(ctx context.Context, pid int, req KillRequest) error {
	return c.do(ctx, http.MethodPost, "/commands/"+strconv.Itoa(pid)+"/kill", req, nil)
}

func (c *Client) CreatePTY(ctx context.Context, req PTYRequest) (ProcessInfo, error) {
	var resp ProcessInfo
	err := c.do(ctx, http.MethodPost, "/pty", req, &resp)
	return resp, err
}

func (c *Client) AttachPTY(ctx context.Context, pid int) (net.Conn, error) {
	conn, err := c.dialVsock(ctx)
	if err != nil {
		return nil, err
	}
	path := "/pty/" + strconv.Itoa(pid) + "/stream"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://vsock"+path, nil)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "bowl-pty")
	if err := req.Write(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		msg, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, statusError(http.MethodGet, path, resp.StatusCode, string(msg))
	}
	return &bufferedConn{Conn: conn, r: br}, nil
}

func (c *Client) ResizePTY(ctx context.Context, pid int, req PTYResizeRequest) error {
	return c.do(ctx, http.MethodPost, "/pty/"+strconv.Itoa(pid)+"/resize", req, nil)
}

func (c *Client) Metrics(ctx context.Context) (GuestMetrics, error) {
	var m GuestMetrics
	err := c.do(ctx, http.MethodGet, "/metrics", nil, &m)
	return m, err
}

func (c *Client) Shutdown(ctx context.Context) error {
	return c.do(ctx, http.MethodPost, "/shutdown", nil, nil)
}

func (c *Client) Close() error {
	c.httpClient.CloseIdleConnections()
	return nil
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://vsock"+path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return statusError(method, path, resp.StatusCode, string(msg))
	}
	if onEvent, ok := out.(func(CommandEvent) error); ok {
		dec := json.NewDecoder(resp.Body)
		for {
			var ev CommandEvent
			err := dec.Decode(&ev)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			if err := onEvent(ev); err != nil {
				return err
			}
		}
	}
	if out != nil && resp.StatusCode != http.StatusNoContent {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func statusError(method, path string, status int, msg string) error {
	text := strings.TrimSpace(msg)
	switch status {
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s %s: %s", ErrNotFound, method, path, text)
	case http.StatusBadRequest:
		return fmt.Errorf("%w: %s %s: %s", ErrInvalidInput, method, path, text)
	default:
		return fmt.Errorf("agentproto: %s %s: status %d: %s", method, path, status, text)
	}
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}
