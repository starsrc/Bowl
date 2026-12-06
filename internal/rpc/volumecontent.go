package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	volumeContentPathPrefix = "/volumecontent"
	maxVolumeErrorBodyBytes = 8 << 10
)

type VolumeContentDirEntry struct {
	Name  string    `json:"name"`
	Type  string    `json:"type"`
	Ino   uint64    `json:"ino"`
	Mode  uint32    `json:"mode"`
	Size  uint64    `json:"size"`
	Mtime time.Time `json:"mtime"`
}

type VolumeContentDirPage struct {
	Entries    []VolumeContentDirEntry `json:"entries"`
	NextCursor string                  `json:"next_cursor"`
	Truncated  bool                    `json:"truncated"`
}

type VolumeContentReadOptions struct {
	CommitID string
	Range    string
}

type VolumeContentListOptions struct {
	CommitID string
	Cursor   string
	Limit    int
}

type VolumeContentFileResponse struct {
	Body          io.ReadCloser
	StatusCode    int
	ContentLength int64
	ContentRange  string
	ContentType   string
	Header        http.Header
}

type VolumeContentError struct {
	StatusCode   int
	Message      string
	ContentRange string
}

func (e *VolumeContentError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("volumecontent HTTP %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("volumecontent HTTP %d", e.StatusCode)
}

type VolumeContentClient struct {
	endpoint    string
	token       string
	httpClient  *http.Client
	ownedCloser idleConnCloser
}

func NewVolumeContentClient(cfg ClientConfig) (*VolumeContentClient, error) {
	endpoint, err := ResolveEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	var ownedCloser idleConnCloser
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		tr, trErr := newHTTPTransport(endpoint, cfg.TLSConfig, HTTP2ControlMaxReceiveBufferPerConnection)
		if trErr != nil {
			return nil, trErr
		}
		ownedCloser = tr
		httpClient = &http.Client{
			Transport: tr,
		}
	}
	return &VolumeContentClient{
		endpoint:    endpoint,
		token:       ResolveToken(cfg.Token),
		httpClient:  httpClient,
		ownedCloser: ownedCloser,
	}, nil
}

func (c *VolumeContentClient) CloseIdleConnections() {
	if c != nil && c.ownedCloser != nil {
		c.ownedCloser.CloseIdleConnections()
	}
}

func (c *VolumeContentClient) ReadDiskFile(
	ctx context.Context,
	diskID, branch, relPath string,
	opts VolumeContentReadOptions,
) (*VolumeContentFileResponse, error) {
	targetURL, err := c.buildDiskURL(diskID, branch, relPath, opts.CommitID, "", 0)
	if err != nil {
		return nil, err
	}
	return c.readFile(ctx, targetURL, opts.Range)
}

func (c *VolumeContentClient) ListDiskDir(
	ctx context.Context,
	diskID, branch, relPath string,
	opts VolumeContentListOptions,
) (*VolumeContentDirPage, http.Header, error) {
	targetURL, err := c.buildDiskURL(diskID, branch, relPath, opts.CommitID, opts.Cursor, opts.Limit)
	if err != nil {
		return nil, nil, err
	}
	return c.listDir(ctx, targetURL)
}

func (c *VolumeContentClient) ReadSandboxFile(
	ctx context.Context,
	sandboxID, relPath string,
	opts VolumeContentReadOptions,
) (*VolumeContentFileResponse, error) {
	targetURL, err := c.buildSandboxURL(sandboxID, relPath, opts.CommitID, "", 0)
	if err != nil {
		return nil, err
	}
	return c.readFile(ctx, targetURL, opts.Range)
}

func (c *VolumeContentClient) ListSandboxDir(
	ctx context.Context,
	sandboxID, relPath string,
	opts VolumeContentListOptions,
) (*VolumeContentDirPage, http.Header, error) {
	targetURL, err := c.buildSandboxURL(sandboxID, relPath, opts.CommitID, opts.Cursor, opts.Limit)
	if err != nil {
		return nil, nil, err
	}
	return c.listDir(ctx, targetURL)
}

func validateVolumeSegment(raw, label string) (string, error) {
	if raw == "" || raw == "." || raw == ".." || strings.ContainsRune(raw, '/') || strings.ContainsRune(raw, '\x00') {
		return "", fmt.Errorf("invalid %s %q", label, raw)
	}
	return url.PathEscape(raw), nil
}

func escapeVolumeRelPath(relPath string) (string, error) {
	trimmed := strings.Trim(relPath, "/")
	if trimmed == "" {
		return "", nil
	}
	parts := strings.Split(trimmed, "/")
	escaped := make([]string, 0, len(parts))
	for _, seg := range parts {
		enc, err := validateVolumeSegment(seg, "path segment")
		if err != nil {
			return "", err
		}
		escaped = append(escaped, enc)
	}
	return "/" + strings.Join(escaped, "/"), nil
}

func appendVolumeQuery(base, commitID, cursor string, limit int) string {
	q := url.Values{}
	if trimmed := strings.TrimSpace(commitID); trimmed != "" {
		q.Set("commit", trimmed)
	}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if encoded := q.Encode(); encoded != "" {
		return base + "?" + encoded
	}
	return base
}

func (c *VolumeContentClient) buildDiskURL(diskID, branch, relPath, commitID, cursor string, limit int) (string, error) {
	if c == nil || c.httpClient == nil {
		return "", errors.New("volume content client is not initialized")
	}
	escDisk, err := validateVolumeSegment(strings.TrimSpace(diskID), "disk_id")
	if err != nil {
		return "", err
	}
	escBranch, err := validateVolumeSegment(strings.TrimSpace(branch), "branch")
	if err != nil {
		return "", err
	}
	escRel, err := escapeVolumeRelPath(relPath)
	if err != nil {
		return "", err
	}
	raw := c.endpoint + volumeContentPathPrefix + "/disks/" + escDisk + "/branches/" + escBranch + escRel
	return appendVolumeQuery(raw, commitID, cursor, limit), nil
}

func (c *VolumeContentClient) buildSandboxURL(sandboxID, relPath, commitID, cursor string, limit int) (string, error) {
	if c == nil || c.httpClient == nil {
		return "", errors.New("volume content client is not initialized")
	}
	escSandbox, err := validateVolumeSegment(strings.TrimSpace(sandboxID), "sandbox_id")
	if err != nil {
		return "", err
	}
	escRel, err := escapeVolumeRelPath(relPath)
	if err != nil {
		return "", err
	}
	raw := c.endpoint + volumeContentPathPrefix + "/sandboxes/" + escSandbox + escRel
	return appendVolumeQuery(raw, commitID, cursor, limit), nil
}

func (c *VolumeContentClient) doRequest(ctx context.Context, targetURL, byteRange string) (body io.ReadCloser, statusCode int, contentLength int64, hdr http.Header, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, http.NoBody)
	if reqErr != nil {
		return nil, 0, 0, nil, reqErr
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if trimmedRange := strings.TrimSpace(byteRange); trimmedRange != "" {
		req.Header.Set("Range", trimmedRange)
	}
	resp, doErr := c.httpClient.Do(req)
	if doErr != nil {
		return nil, 0, 0, nil, doErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		vcErr := decodeVolumeError(resp)
		_ = resp.Body.Close()
		return nil, 0, 0, nil, vcErr
	}
	return resp.Body, resp.StatusCode, resp.ContentLength, resp.Header.Clone(), nil
}

func decodeVolumeError(resp *http.Response) *VolumeContentError {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxVolumeErrorBodyBytes))
	var parsed struct {
		Error string `json:"error"`
	}
	msg := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &parsed) == nil && parsed.Error != "" {
		msg = parsed.Error
	}
	return &VolumeContentError{
		StatusCode:   resp.StatusCode,
		Message:      msg,
		ContentRange: resp.Header.Get("Content-Range"),
	}
}

func (c *VolumeContentClient) readFile(ctx context.Context, targetURL, byteRange string) (*VolumeContentFileResponse, error) {
	body, statusCode, contentLength, hdr, err := c.doRequest(ctx, targetURL, byteRange)
	if err != nil {
		return nil, err
	}
	return &VolumeContentFileResponse{
		Body:          body,
		StatusCode:    statusCode,
		ContentLength: contentLength,
		ContentRange:  hdr.Get("Content-Range"),
		ContentType:   hdr.Get("Content-Type"),
		Header:        hdr,
	}, nil
}

func (c *VolumeContentClient) listDir(ctx context.Context, targetURL string) (*VolumeContentDirPage, http.Header, error) {
	body, _, _, hdr, err := c.doRequest(ctx, targetURL, "")
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = body.Close() }()

	var page VolumeContentDirPage
	if err := json.NewDecoder(body).Decode(&page); err != nil {
		return nil, nil, fmt.Errorf("decode volumecontent directory JSON: %w", err)
	}
	return &page, hdr, nil
}
