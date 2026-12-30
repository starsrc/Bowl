package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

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
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes", nil, "", req, &out)
	return out, err
}

func (c *Client) ListVolumes(ctx context.Context) ([]api.VolumeInfo, error) {
	var out []api.VolumeInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes", nil, "", nil, &out)
	return out, err
}

func (c *Client) GetVolume(ctx context.Context, id string) (api.VolumeInfo, error) {
	var out api.VolumeInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(id), nil, "", nil, &out)
	return out, err
}

func (c *Client) UpdateVolumeQuota(ctx context.Context, id string, req api.UpdateQuotaRequest) (api.VolumeInfo, error) {
	var out api.VolumeInfo
	err := c.doJSON(ctx, http.MethodPatch, "/v1/volumes/"+url.PathEscape(id)+"/quota", nil, "", req, &out)
	return out, err
}

func (c *Client) DeleteVolume(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(id), nil, "", nil, nil)
}

func (c *Client) CreateBranch(ctx context.Context, volID string, req api.CreateBranchRequest) (api.BranchInfo, error) {
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branches", nil, "", req, &out)
	return out, err
}

func (c *Client) ListBranches(ctx context.Context, volID string) ([]api.BranchInfo, error) {
	var out []api.BranchInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/branches", nil, "", nil, &out)
	return out, err
}

func (c *Client) GetBranch(ctx context.Context, volID, name string) (api.BranchInfo, error) {
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/branch", url.Values{"name": {name}}, "", nil, &out)
	return out, err
}

func (c *Client) DeleteBranch(ctx context.Context, volID, name string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/branch", url.Values{"name": {name}}, "", nil, nil)
}

func (c *Client) ResetBranch(ctx context.Context, volID string, req api.ResetBranchRequest) (api.BranchInfo, error) {
	var out api.BranchInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/branch/reset", nil, "", req, &out)
	return out, err
}

func (c *Client) CommitVolume(ctx context.Context, volID string, req api.VolumeCommitRequest) (api.CommitInfo, error) {
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/commit", nil, "", req, &out)
	return out, err
}

func (c *Client) LogCommits(ctx context.Context, volID, ref string, limit int) ([]api.CommitInfo, error) {
	q := url.Values{"ref": {ref}}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out []api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/log", q, "", nil, &out)
	return out, err
}

func (c *Client) ResolveRef(ctx context.Context, volID, ref string) (api.CommitInfo, error) {
	var out api.CommitInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/resolve", url.Values{"ref": {ref}}, "", nil, &out)
	return out, err
}

func (c *Client) DiffVolume(ctx context.Context, volID, baseRef, targetRef, subpath string) ([]api.DiffEntryInfo, error) {
	q := url.Values{"base": {baseRef}, "target": {targetRef}}
	if subpath != "" {
		q.Set("subpath", subpath)
	}
	var out []api.DiffEntryInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/diff", q, "", nil, &out)
	return out, err
}

func (c *Client) MergeVolume(ctx context.Context, volID string, req api.MergeRequest) (api.MergeResponse, error) {
	var out api.MergeResponse
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/merge", nil, "", req, &out)
	return out, err
}

func (c *Client) StatPath(ctx context.Context, volID, ref, path string) (api.FileAttrInfo, error) {
	var out api.FileAttrInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/fs/stat", url.Values{"ref": {ref}, "path": {path}}, "", nil, &out)
	return out, err
}

func (c *Client) ReadDir(ctx context.Context, volID, ref, path string) ([]api.DirEntryInfo, error) {
	var out []api.DirEntryInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/fs/ls", url.Values{"ref": {ref}, "path": {path}}, "", nil, &out)
	return out, err
}

func (c *Client) ReadFile(ctx context.Context, volID, ref, path string) (io.ReadCloser, error) {
	q := url.Values{"ref": {ref}, "path": {path}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), nil)
	if err != nil {
		return nil, err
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

func (c *Client) ReadFileRange(ctx context.Context, volID, ref, path string, off, length int64) ([]byte, error) {
	q := url.Values{"ref": {ref}, "path": {path}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		return nil, nil
	}
	if resp.StatusCode >= 400 {
		return nil, decodeAPIError(resp)
	}
	return io.ReadAll(resp.Body)
}

func (c *Client) WriteFile(ctx context.Context, volID, branch, path string, body io.Reader, opts PathWriteOptions) (api.BranchInfo, error) {
	q := url.Values{"branch": {branch}, "path": {path}}
	if opts.Mode != 0 {
		q.Set("mode", fmt.Sprintf("0%o", opts.Mode))
	}
	if opts.MkdirParents != nil {
		q.Set("mkdir_parents", strconv.FormatBool(*opts.MkdirParents))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), body)
	if err != nil {
		return api.BranchInfo{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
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
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

func (c *Client) WriteFileAt(ctx context.Context, volID, branch, path string, offset int64, body io.Reader, opts PathWriteOptions) (api.BranchInfo, error) {
	q := url.Values{
		"branch": {branch},
		"path":   {path},
		"offset": {strconv.FormatInt(offset, 10)},
	}
	if opts.Mode != 0 {
		q.Set("mode", fmt.Sprintf("0%o", opts.Mode))
	}
	if opts.MkdirParents != nil {
		q.Set("mkdir_parents", strconv.FormatBool(*opts.MkdirParents))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.buildURL("/v1/volumes/"+url.PathEscape(volID)+"/fs/file", q), body)
	if err != nil {
		return api.BranchInfo{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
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
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

func (c *Client) DeletePath(ctx context.Context, volID, branch, path string, opts PathDeleteOptions) (api.BranchInfo, error) {
	q := url.Values{"branch": {branch}, "path": {path}}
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
	err := c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/fs/path", q, opts.MountID, nil, &out)
	return out, err
}

func (c *Client) Mkdir(ctx context.Context, volID string, req api.MkdirRequest, mountID string) (api.FileAttrInfo, error) {
	var out api.FileAttrInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/fs/mkdir", nil, mountID, req, &out)
	return out, err
}

func (c *Client) Symlink(ctx context.Context, volID string, req api.SymlinkRequest, mountID string) (api.FileAttrInfo, error) {
	var out api.FileAttrInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/fs/symlink", nil, mountID, req, &out)
	return out, err
}

func (c *Client) Rename(ctx context.Context, volID string, req api.RenameRequest, mountID string) error {
	return c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/fs/rename", nil, mountID, req, nil)
}

func (c *Client) SetAttr(ctx context.Context, volID string, req api.SetAttrRequest, mountID string) (api.FileAttrInfo, error) {
	var out api.FileAttrInfo
	err := c.doJSON(ctx, http.MethodPatch, "/v1/volumes/"+url.PathEscape(volID)+"/fs/attr", nil, mountID, req, &out)
	return out, err
}

func (c *Client) AcquireMount(ctx context.Context, volID string, req api.AcquireMountRequest) (api.MountInfo, error) {
	var out api.MountInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/mounts", nil, "", req, &out)
	return out, err
}

func (c *Client) HeartbeatMount(ctx context.Context, volID, mountID string, req api.HeartbeatMountRequest) (api.MountInfo, error) {
	var out api.MountInfo
	err := c.doJSON(ctx, http.MethodPost, "/v1/volumes/"+url.PathEscape(volID)+"/mounts/"+url.PathEscape(mountID)+"/heartbeat", nil, "", req, &out)
	return out, err
}

func (c *Client) ReleaseMount(ctx context.Context, volID, mountID string) error {
	return c.doJSON(ctx, http.MethodDelete, "/v1/volumes/"+url.PathEscape(volID)+"/mounts/"+url.PathEscape(mountID), nil, "", nil, nil)
}

func (c *Client) ListMounts(ctx context.Context, volID string) ([]api.MountInfo, error) {
	var out []api.MountInfo
	err := c.doJSON(ctx, http.MethodGet, "/v1/volumes/"+url.PathEscape(volID)+"/mounts", nil, "", nil, &out)
	return out, err
}
