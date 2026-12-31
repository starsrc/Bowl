package agentproto

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

type Client struct {
	httpClient *http.Client
}

func NewClient(vsockUDSPath string) *Client {
	dialer := &net.Dialer{}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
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
		},
	}
	return &Client{
		httpClient: &http.Client{Transport: tr},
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

	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("agentproto: %s %s: status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
