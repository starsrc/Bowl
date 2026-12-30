package client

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

	"github.com/starsrc/bowl/internal/control/api"
)

type PathWriteOptions struct {
	Mode         uint32
	MountID      string
	MkdirParents *bool
}

type PathDeleteOptions struct {
	MountID   string
	Recursive *bool
	OnlyDir   bool
	OnlyFile  bool
}

func (c *Client) CreateVolume(ctx context.Context, req api.CreateVolumeRequest) (api.CreateVolumeResponse, error) {
	var out api.CreateVolumeResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes", nil, req, &out)
	return out, err
}

func (c *Client) ListVolumes(ctx context.Context) ([]api.VolumeInfo, error) {
	var out []api.VolumeInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes", nil, nil, &out)
	return out, err
}

func (c *Client) GetVolume(ctx context.Context, id string) (api.VolumeInfo, error) {
	if err := requireID("volume id", id); err != nil {
		return api.VolumeInfo{}, err
	}
	var out api.VolumeInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(id), nil, nil, &out)
	return out, err
}

func (c *Client) UpdateVolumeQuota(ctx context.Context, id string, req api.UpdateQuotaRequest) (api.VolumeInfo, error) {
	if err := requireID("volume id", id); err != nil {
		return api.VolumeInfo{}, err
	}
	var out api.VolumeInfo
	err := c.doJSON(ctx, http.MethodPatch, "/v1/volumes/"+url.PathEscape(id)+"/quota", nil, req, &out)
	return out, err
}

func (c *Client) DeleteVolume(ctx context.Context, id string) error {
	if err := requireID("volume id", id); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(id), nil, nil, nil)
}

func (c *Client) CreateBranch(ctx context.Context, volID string, req api.CreateBranchRequest) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branches", nil, req, &out)
	return out, err
}

func (c *Client) ListBranches(ctx context.Context, volID string) ([]api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	var out []api.BranchInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/branches", nil, nil, &out)
	return out, err
}

func (c *Client) GetBranch(ctx context.Context, volID, name string) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/branch", q, nil, &out)
	return out, err
}

func (c *Client) DeleteBranch(ctx context.Context, volID, name string) error {
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	q := url.Values{}
	if name != "" {
		q.Set("name", name)
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/branch", q, nil, nil)
}

func (c *Client) ResetBranch(ctx context.Context, volID string, req api.ResetBranchRequest) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branch/reset", nil, req, &out)
	return out, err
}

func (c *Client) CommitVolume(ctx context.Context, volID string, req api.VolumeCommitRequest) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/commit", nil, req, &out)
	return out, err
}

func (c *Client) GetCommit(ctx context.Context, volID, commitID string) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	if err := requireID("commit id", commitID); err != nil {
		return api.CommitInfo{}, err
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/commits/"+url.PathEscape(commitID), nil, nil, &out)
	return out, err
}

func (c *Client) LogCommits(ctx context.Context, volID, ref string, limit, offset int) ([]api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if offset > 0 {
		q.Set("offset", strconv.Itoa(offset))
	}
	var out []api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/log", q, nil, &out)
	return out, err
}

func (c *Client) ResolveRef(ctx context.Context, volID, ref string) (api.CommitInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.CommitInfo{}, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/resolve", q, nil, &out)
	return out, err
}

func (c *Client) DiffVolume(ctx context.Context, volID, baseRef, targetRef, subpath string) ([]api.DiffEntryInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if baseRef != "" {
		q.Set("base", baseRef)
	}
	if targetRef != "" {
		q.Set("target", targetRef)
	}
	if subpath != "" {
		q.Set("subpath", subpath)
	}
	var out []api.DiffEntryInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/diff", q, nil, &out)
	return out, err
}

func (c *Client) MergeVolume(ctx context.Context, volID string, req api.MergeRequest) (api.MergeResponse, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.MergeResponse{}, err
	}
	var out api.MergeResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/merge", nil, req, &out)
	return out, err
}

func (c *Client) StatPath(ctx context.Context, volID, ref, path string) (api.FileAttrInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.FileAttrInfo{}, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}
	var out api.FileAttrInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/fs/stat", q, nil, &out)
	return out, err
}

func (c *Client) ReadDir(ctx context.Context, volID, ref, path string) ([]api.DirEntryInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}
	var out []api.DirEntryInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/fs/ls", q, nil, &out)
	return out, err
}

func (c *Client) ReadFile(ctx context.Context, volID, ref, path string) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, errors.New("client: nil context")
	}
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), nil)
	if err != nil {
		return nil, fmt.Errorf("client: build request: %w", err)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		return nil, decodeAPIError(resp)
	}
	return resp.Body, nil
}

func (c *Client) ReadFileRange(ctx context.Context, volID, ref, path string, off, length int64) ([]byte, int64, error) {
	if ctx == nil {
		return nil, 0, errors.New("client: nil context")
	}
	if err := requireID("volume id", volID); err != nil {
		return nil, 0, err
	}
	if off < 0 || length < 0 {
		return nil, 0, fmt.Errorf("client: invalid byte range off=%d length=%d", off, length)
	}
	if length == 0 {
		return []byte{}, 0, nil
	}
	q := url.Values{}
	if ref != "" {
		q.Set("ref", ref)
	}
	if path != "" {
		q.Set("path", path)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), nil)
	if err != nil {
		return nil, 0, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	var totalSize int64 = -1
	if cr := strings.TrimSpace(resp.Header.Get("Content-Range")); cr != "" {
		if idx := strings.LastIndexByte(cr, '/'); idx >= 0 {
			if n, err := strconv.ParseInt(strings.TrimSpace(cr[idx+1:]), 10, 64); err == nil {
				totalSize = n
			}
		}
	}

	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		if totalSize < 0 {
			totalSize = 0
		}
		return []byte{}, totalSize, nil
	}
	if resp.StatusCode >= 400 {
		return nil, 0, decodeAPIError(resp)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, err
	}
	if totalSize < 0 {
		if resp.ContentLength >= 0 {
			totalSize = resp.ContentLength
		} else {
			totalSize = int64(len(data))
		}
	}
	return data, totalSize, nil
}

func (c *Client) WriteFileStream(ctx context.Context, volID, branch, path string, body io.Reader, opts PathWriteOptions) (api.BranchInfo, error) {
	if ctx == nil {
		return api.BranchInfo{}, errors.New("client: nil context")
	}
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	q := url.Values{}
	if branch != "" {
		q.Set("branch", branch)
	}
	if path != "" {
		q.Set("path", path)
	}
	if opts.Mode != 0 {
		q.Set("mode", fmt.Sprintf("0%o", opts.Mode))
	}
	if opts.MkdirParents != nil {
		q.Set("mkdir_parents", strconv.FormatBool(*opts.MkdirParents))
	}
	if body == nil {
		body = http.NoBody
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), body)
	if err != nil {
		return api.BranchInfo{}, fmt.Errorf("client: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Accept", "application/json")
	if opts.MountID != "" {
		req.Header.Set(api.HeaderMountID, opts.MountID)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return api.BranchInfo{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 400 {
		return api.BranchInfo{}, decodeAPIError(resp)
	}
	var out api.BranchInfo
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return api.BranchInfo{}, fmt.Errorf("client: decode response: %w", err)
	}
	return out, nil
}

func (c *Client) WriteFile(ctx context.Context, volID, branch, path string, body io.Reader, opts PathWriteOptions) (api.BranchInfo, error) {
	return c.WriteFileStream(ctx, volID, branch, path, body, opts)
}

func (c *Client) DeletePath(ctx context.Context, volID, branch, path string, opts PathDeleteOptions) (api.BranchInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.BranchInfo{}, err
	}
	q := url.Values{}
	if branch != "" {
		q.Set("branch", branch)
	}
	if path != "" {
		q.Set("path", path)
	}
	if opts.Recursive != nil {
		q.Set("recursive", strconv.FormatBool(*opts.Recursive))
	}
	if opts.OnlyDir {
		q.Set("only_dir", "true")
	}
	if opts.OnlyFile {
		q.Set("only_file", "true")
	}
	var out api.BranchInfo
	err := c.doJSONWithMount(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/fs/path", q, opts.MountID, nil, &out)
	return out, err
}

func (c *Client) Mkdir(ctx context.Context, volID string, req api.MkdirRequest, mountID string) (api.FileAttrInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err := c.doJSONWithMount(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/fs/mkdir", nil, mountID, req, &out)
	return out, err
}

func (c *Client) Symlink(ctx context.Context, volID string, req api.SymlinkRequest, mountID string) (api.FileAttrInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err := c.doJSONWithMount(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/fs/symlink", nil, mountID, req, &out)
	return out, err
}

func (c *Client) Rename(ctx context.Context, volID string, req api.RenameRequest, mountID string) error {
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	return c.doJSONWithMount(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/fs/rename", nil, mountID, req, nil)
}

func (c *Client) SetAttr(ctx context.Context, volID string, req api.SetAttrRequest, mountID string) (api.FileAttrInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.FileAttrInfo{}, err
	}
	var out api.FileAttrInfo
	err := c.doJSONWithMount(ctx, http.MethodPatch, "/v1/volumes/"+url.PathEscape(volID)+"/fs/attr", nil, mountID, req, &out)
	return out, err
}

func (c *Client) AcquireMount(ctx context.Context, volID string, req api.AcquireMountRequest) (api.MountInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.MountInfo{}, err
	}
	var out api.MountInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/mounts", nil, req, &out)
	return out, err
}

func (c *Client) HeartbeatMount(ctx context.Context, volID, mountID string, req api.HeartbeatMountRequest) (api.MountInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return api.MountInfo{}, err
	}
	if err := requireID("mount id", mountID); err != nil {
		return api.MountInfo{}, err
	}
	var out api.MountInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/mounts/"+url.PathEscape(mountID)+"/heartbeat", nil, req, &out)
	return out, err
}

func (c *Client) ReleaseMount(ctx context.Context, volID, mountID string) error {
	if err := requireID("volume id", volID); err != nil {
		return err
	}
	if err := requireID("mount id", mountID); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/mounts/"+url.PathEscape(mountID), nil, nil, nil)
}

func (c *Client) ListMounts(ctx context.Context, volID string) ([]api.MountInfo, error) {
	if err := requireID("volume id", volID); err != nil {
		return nil, err
	}
	var out []api.MountInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/mounts", nil, nil, &out)
	return out, err
}
