package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
)

const maxErrorBodyBytes = 1 << 20

type Options struct {
	BaseURL    string
	SocketPath string
}

type Client struct {
	baseURL    string
	socketPath string
	httpClient *http.Client
}

type APIError struct {
	StatusCode int
	Code       string
	Message    string
	RetryAfter int
	Conflicts  []api.MergeConflict
}

func (e *APIError) Error() string {
	return fmt.Sprintf("%s (HTTP %d): %s", e.Code, e.StatusCode, e.Message)
}

func New(opts Options) (*Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 128
	tr.MaxIdleConnsPerHost = 64

	if opts.BaseURL != "" {
		u, err := url.Parse(opts.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("client: invalid base URL %q", opts.BaseURL)
		}
		return &Client{
			baseURL:    strings.TrimRight(opts.BaseURL, "/"),
			httpClient: &http.Client{Transport: tr},
		}, nil
	}

	if opts.SocketPath == "" {
		return nil, errors.New("client: either BaseURL or SocketPath must be set")
	}

	dialer := &net.Dialer{}
	tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", opts.SocketPath)
	}
	tr.Proxy = nil
	return &Client{
		baseURL:    "http://unix",
		socketPath: opts.SocketPath,
		httpClient: &http.Client{Transport: tr},
	}, nil
}

func (c *Client) buildURL(path string, query url.Values) string {
	if len(query) == 0 {
		return c.baseURL + path
	}
	return c.baseURL + path + "?" + query.Encode()
}

func (c *Client) doJSON(ctx context.Context, method, path string, query url.Values, mountID string, reqBody, respBody any) error {
	return c.doJSONHeader(ctx, method, path, query, api.HeaderMountID, mountID, reqBody, respBody)
}

func (c *Client) doJSONHeader(ctx context.Context, method, path string, query url.Values, headerKey, headerVal string, reqBody, respBody any) error {
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.buildURL(path, query), body)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if headerVal != "" {
		req.Header.Set(headerKey, headerVal)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return decodeAPIError(resp)
	}
	if respBody == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(respBody)
}

func (c *Client) doMultipartOrJSON(ctx context.Context, method, path string, metadata any, contextTar io.Reader, respBody any) error {
	if contextTar == nil {
		return c.doJSON(ctx, method, path, nil, "", metadata, respBody)
	}
	metaRaw, err := json.Marshal(metadata)
	if err != nil {
		return err
	}

	pr, pw := io.Pipe()
	defer pr.Close()
	mw := multipart.NewWriter(pw)
	contentType := mw.FormDataContentType()
	go func() {
		w, err := mw.CreateFormField("metadata")
		if err == nil {
			_, err = w.Write(metaRaw)
		}
		if err == nil {
			w, err = mw.CreateFormFile("context", "context.tar")
		}
		if err == nil {
			_, err = io.Copy(w, contextTar)
		}
		if err == nil {
			err = mw.Close()
		}
		_ = pw.CloseWithError(err)
	}()

	req, err := http.NewRequestWithContext(ctx, method, c.buildURL(path, nil), pr)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return decodeAPIError(resp)
	}
	return json.NewDecoder(resp.Body).Decode(respBody)
}

func decodeAPIError(resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	retryAfter, _ := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After")))
	var env api.ErrorResponse
	if json.Unmarshal(data, &env) == nil && (env.Error.Code != "" || env.Error.Message != "") {
		return &APIError{
			StatusCode: resp.StatusCode,
			Code:       env.Error.Code,
			Message:    env.Error.Message,
			RetryAfter: retryAfter,
			Conflicts:  env.Error.Conflicts,
		}
	}
	msg := strings.TrimSpace(string(data))
	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	return &APIError{
		StatusCode: resp.StatusCode,
		Code:       api.CodeInternal,
		Message:    msg,
		RetryAfter: retryAfter,
	}
}

func addPlatformQuery(q url.Values, osName, arch string) {
	if osName != "" {
		q.Set("os", osName)
	}
	if arch != "" {
		q.Set("arch", arch)
	}
}

func (c *Client) Health(ctx context.Context) (api.HealthResponse, error) {
	var out api.HealthResponse
	err := c.doJSON(ctx, http.MethodGet, "/v1/health", nil, "", nil, &out)
	return out, err
}

func (c *Client) PullLayer(ctx context.Context, req api.PullLayerRequest) (api.LayerInfo, error) {
	var out api.LayerInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/pull", nil, "", req, &out)
	return out, err
}

func (c *Client) PushLayer(ctx context.Context, req api.PushLayerRequest) (api.PushLayerResponse, error) {
	var out api.PushLayerResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/push", nil, "", req, &out)
	return out, err
}

func (c *Client) BuildLayers(ctx context.Context, req api.BuildLayersRequest, contextTar io.Reader) ([]api.LayerInfo, error) {
	var out []api.LayerInfo
	err := c.doMultipartOrJSON(ctx, http.MethodPost, "/v1/layers/build", req, contextTar, &out)
	return out, err
}

func (c *Client) ExportLayer(ctx context.Context, req api.ExportLayerRequest) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/layers/export", nil, "", req, nil)
}

func (c *Client) ListLayers(ctx context.Context, kind string, includeCache bool) ([]api.LayerInfo, error) {
	q := url.Values{}
	if kind != "" {
		q.Set("kind", kind)
	}
	if includeCache {
		q.Set("all", "true")
	}
	var out []api.LayerInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/layers", q, "", nil, &out)
	return out, err
}

func (c *Client) GetLayer(ctx context.Context, ref, osName, arch string) (api.LayerInfo, error) {
	q := url.Values{"ref": {ref}}
	addPlatformQuery(q, osName, arch)
	var out api.LayerInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/layers/ref", q, "", nil, &out)
	return out, err
}

func (c *Client) DeleteLayer(ctx context.Context, ref, osName, arch string) error {
	q := url.Values{"ref": {ref}}
	addPlatformQuery(q, osName, arch)
	return c.doJSON(ctx, http.MethodDelete, "/v1/layers/ref", q, "", nil, nil)
}

func (c *Client) PruneLayers(ctx context.Context, includeCache bool) (api.PruneLayersResponse, error) {
	var out api.PruneLayersResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/layers/prune", nil, "", api.PruneLayersRequest{IncludeCache: includeCache}, &out)
	return out, err
}

func (c *Client) ApplyEnv(ctx context.Context, name, version string, req api.ApplyEnvRequest, contextTar io.Reader) (api.EnvVersionInfo, error) {
	var out api.EnvVersionInfo
	p := "/v1/envs/" + url.PathEscape(name) + "/" + url.PathEscape(version)
	err := c.doMultipartOrJSON(ctx, http.MethodPut, p, req, contextTar, &out)
	return out, err
}

func (c *Client) ListEnvs(ctx context.Context, name, osName, arch string) ([]api.EnvVersionInfo, error) {
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	addPlatformQuery(q, osName, arch)
	var out []api.EnvVersionInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/envs", q, "", nil, &out)
	return out, err
}

func (c *Client) GetEnv(ctx context.Context, name, version, osName, arch string) (api.EnvVersionInfo, error) {
	q := url.Values{}
	addPlatformQuery(q, osName, arch)
	var out api.EnvVersionInfo
	p := "/v1/envs/" + url.PathEscape(name) + "/" + url.PathEscape(version)
	err := c.doJSON(ctx, http.MethodGet, p, q, "", nil, &out)
	return out, err
}

func (c *Client) DeleteEnv(ctx context.Context, name, version, osName, arch string) error {
	q := url.Values{}
	addPlatformQuery(q, osName, arch)
	p := "/v1/envs/" + url.PathEscape(name)
	if version != "" {
		p += "/" + url.PathEscape(version)
	}
	return c.doJSON(ctx, http.MethodDelete, p, q, "", nil, nil)
}

func (c *Client) PruneEnvs(ctx context.Context) (api.PruneEnvsResponse, error) {
	var out api.PruneEnvsResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/envs/prune", nil, "", nil, &out)
	return out, err
}
