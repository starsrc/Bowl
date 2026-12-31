package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"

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

func (c *Client) SetSandboxTimeout(ctx context.Context, id string, timeoutSec int) (api.SandboxInfo, error) {
	var out api.SandboxInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/sandboxes/"+url.PathEscape(id)+"/timeout", nil, "", api.SetSandboxTimeoutRequest{TimeoutSec: timeoutSec}, &out)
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
