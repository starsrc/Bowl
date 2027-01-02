package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/websocket"

	"github.com/starsrc/bowl/internal/control/api"
)

type ListSandboxesOptions struct {
	States   []string
	Env      string
	Metadata map[string]string
}

func (c *Client) CreateSandbox(ctx context.Context, req api.CreateSandboxRequest, idempotencyKey string) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSONHeader(ctx, http.MethodPost, "/v1/sandboxes", nil, api.HeaderIdempotencyKey, idempotencyKey, req, &out)
	return out, err
}

func (c *Client) ListSandboxes(ctx context.Context, opts ListSandboxesOptions) ([]api.SandboxInfo, error) {
	q := url.Values{}
	for _, st := range opts.States {
		q.Add("state", st)
	}
	if opts.Env != "" {
		q.Set("env", opts.Env)
	}
	for k, v := range opts.Metadata {
		q.Set("metadata."+k, v)
	}
	var out []api.SandboxInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes", q, "", nil, &out)
	return out, err
}

func (c *Client) GetSandbox(ctx context.Context, id string) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes/"+url.PathEscape(id), nil, "", nil, &out)
	return out, err
}

func (c *Client) DeleteSandbox(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/sandboxes/"+url.PathEscape(id), nil, "", nil, nil)
}

func (c *Client) PauseSandbox(ctx context.Context, id string) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/pause", nil, "", nil, &out)
	return out, err
}

func (c *Client) ResumeSandbox(ctx context.Context, id string) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/resume", nil, "", nil, &out)
	return out, err
}

func (c *Client) SnapshotSandbox(ctx context.Context, id string, req api.SnapshotSandboxRequest) (api.EnvVersionInfo, error) {
	var out api.EnvVersionInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/snapshot", nil, "", req, &out)
	return out, err
}

func (c *Client) RollbackSandbox(ctx context.Context, id string, req api.RollbackSandboxRequest) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/rollback", nil, "", req, &out)
	return out, err
}

func (c *Client) UpdateSandboxNetwork(ctx context.Context, id string, req api.UpdateSandboxNetworkRequest) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPut, "/v1/sandboxes/"+url.PathEscape(id)+"/network", nil, "", req, &out)
	return out, err
}

func (c *Client) ExecSandbox(ctx context.Context, id string, req api.ExecSandboxRequest) (api.ExecSandboxResponse, error) {
	var out api.ExecSandboxResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/exec", nil, "", req, &out)
	return out, err
}

func (c *Client) StartCommand(ctx context.Context, id string, req api.StartCommandRequest) (api.ProcessInfo, error) {
	req.Background = true
	var out api.ProcessInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/commands", nil, "", req, &out)
	return out, err
}

func (c *Client) StreamCommand(ctx context.Context, id string, req api.StartCommandRequest, onEvent func(api.CommandEvent) error) error {
	req.Background = false
	return c.doCommandStream(ctx, "/v1/sandboxes/"+url.PathEscape(id)+"/commands", req, onEvent)
}

func (c *Client) ListCommands(ctx context.Context, id string) ([]api.ProcessInfo, error) {
	var out []api.ProcessInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes/"+url.PathEscape(id)+"/commands", nil, "", nil, &out)
	return out, err
}

func (c *Client) AttachCommand(ctx context.Context, id string, pid int, onEvent func(api.CommandEvent) error) error {
	return c.doCommandStream(ctx, "/v1/sandboxes/"+url.PathEscape(id)+"/commands/"+strconv.Itoa(pid)+"/attach", nil, onEvent)
}

func (c *Client) SendCommandStdin(ctx context.Context, id string, pid int, req api.CommandStdinRequest) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/commands/"+strconv.Itoa(pid)+"/stdin", nil, "", req, nil)
}

func (c *Client) KillCommand(ctx context.Context, id string, pid int, signal string) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/commands/"+strconv.Itoa(pid)+"/kill", nil, "", api.KillCommandRequest{Signal: signal}, nil)
}

func (c *Client) CreatePTY(ctx context.Context, id string, req api.CreatePTYRequest) (api.ProcessInfo, error) {
	var out api.ProcessInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/pty", nil, "", req, &out)
	return out, err
}

func (c *Client) DialPTY(ctx context.Context, id string, pid int) (io.ReadWriteCloser, error) {
	path := "/v1/sandboxes/" + url.PathEscape(id) + "/pty/" + strconv.Itoa(pid) + "/ws"
	var (
		rawConn net.Conn
		wsURL   string
		err     error
	)
	dialer := &net.Dialer{}
	if c.socketPath != "" {
		wsURL = "ws://unix" + path
		rawConn, err = dialer.DialContext(ctx, "unix", c.socketPath)
	} else {
		u, _ := url.Parse(c.baseURL + path)
		port := u.Port()
		if u.Scheme == "https" {
			u.Scheme = "wss"
			if port == "" {
				port = "443"
			}
			rawConn, err = (&tls.Dialer{NetDialer: dialer}).DialContext(ctx, "tcp", net.JoinHostPort(u.Hostname(), port))
		} else {
			u.Scheme = "ws"
			if port == "" {
				port = "80"
			}
			rawConn, err = dialer.DialContext(ctx, "tcp", net.JoinHostPort(u.Hostname(), port))
		}
		wsURL = u.String()
	}
	if err != nil {
		return nil, err
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = rawConn.SetDeadline(dl)
		defer rawConn.SetDeadline(time.Time{})
	}
	cfg, err := websocket.NewConfig(wsURL, "http://localhost")
	if err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	ws, err := websocket.NewClient(cfg, rawConn)
	if err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	ws.PayloadType = websocket.BinaryFrame
	return ws, nil
}

func (c *Client) ResizePTY(ctx context.Context, id string, pid int, cols, rows uint16) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/pty/"+strconv.Itoa(pid)+"/resize", nil, "", api.ResizePTYRequest{
		Cols: cols,
		Rows: rows,
	}, nil)
}

func (c *Client) AddSandboxSSHKey(ctx context.Context, id, publicKey string) (api.SandboxSSHKeyInfo, error) {
	var out api.SandboxSSHKeyInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/ssh-keys", nil, "", api.AddSandboxSSHKeyRequest{PublicKey: publicKey}, &out)
	return out, err
}

func (c *Client) ListSandboxSSHKeys(ctx context.Context, id string) ([]api.SandboxSSHKeyInfo, error) {
	var out []api.SandboxSSHKeyInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes/"+url.PathEscape(id)+"/ssh-keys", nil, "", nil, &out)
	return out, err
}

func (c *Client) DeleteSandboxSSHKey(ctx context.Context, id, keyID string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/sandboxes/"+url.PathEscape(id)+"/ssh-keys/"+url.PathEscape(keyID), nil, "", nil, nil)
}

func (c *Client) doCommandStream(ctx context.Context, path string, reqBody any, onEvent func(api.CommandEvent) error) error {
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.buildURL(path, nil), body)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return decodeAPIError(resp)
	}
	dec := json.NewDecoder(resp.Body)
	for {
		var ev api.CommandEvent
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

func (c *Client) SandboxMetrics(ctx context.Context, id string, startUnix, endUnix int64) ([]api.SandboxMetricPoint, error) {
	q := url.Values{}
	if startUnix > 0 {
		q.Set("start", strconv.FormatInt(startUnix, 10))
	}
	if endUnix > 0 {
		q.Set("end", strconv.FormatInt(endUnix, 10))
	}
	var out []api.SandboxMetricPoint
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes/"+url.PathEscape(id)+"/metrics", q, "", nil, &out)
	return out, err
}

func (c *Client) BatchSandboxMetrics(ctx context.Context, ids []string) (map[string]api.SandboxMetricPoint, error) {
	q := url.Values{}
	if len(ids) > 0 {
		q.Set("ids", strings.Join(ids, ","))
	}
	var out map[string]api.SandboxMetricPoint
	err := c.doJSON(ctx, http.MethodGet, "/v1/sandboxes/metrics", q, "", nil, &out)
	return out, err
}
