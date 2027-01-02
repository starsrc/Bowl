package client

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
)

func vfsPath(volID, suffix string) string {
	return "/v1/volumes/" + url.PathEscape(volID) + "/vfs/" + suffix
}

func (c *Client) VFSLookup(ctx context.Context, volID, mountID string, parent uint64, name string) (api.VFSAttr, error) {
	var out api.VFSAttr
	q := url.Values{"parent": {strconv.FormatUint(parent, 10)}, "name": {name}}
	err := c.doJSON(ctx, http.MethodGet, vfsPath(volID, "lookup"), q, mountID, nil, &out)
	return out, err
}

func (c *Client) VFSGetAttr(ctx context.Context, volID, mountID string, ino uint64) (api.VFSAttr, error) {
	var out api.VFSAttr
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}}
	err := c.doJSON(ctx, http.MethodGet, vfsPath(volID, "attr"), q, mountID, nil, &out)
	return out, err
}

func (c *Client) VFSSetAttr(ctx context.Context, volID, mountID string, ino uint64, req api.VFSSetAttrRequest) (api.VFSAttr, error) {
	var out api.VFSAttr
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}}
	err := c.doJSON(ctx, http.MethodPatch, vfsPath(volID, "attr"), q, mountID, req, &out)
	return out, err
}

func (c *Client) VFSReadDir(ctx context.Context, volID, mountID string, ino uint64, plus bool) ([]api.VFSDirEntry, error) {
	var out []api.VFSDirEntry
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}, "plus": {strconv.FormatBool(plus)}}
	err := c.doJSON(ctx, http.MethodGet, vfsPath(volID, "readdir"), q, mountID, nil, &out)
	return out, err
}

func (c *Client) VFSCreate(ctx context.Context, volID, mountID string, req api.VFSCreateRequest) (api.VFSAttr, error) {
	var out api.VFSAttr
	err := c.doJSON(ctx, http.MethodPost, vfsPath(volID, "create"), nil, mountID, req, &out)
	return out, err
}

func (c *Client) VFSMkdir(ctx context.Context, volID, mountID string, req api.VFSMkdirRequest) (api.VFSAttr, error) {
	var out api.VFSAttr
	err := c.doJSON(ctx, http.MethodPost, vfsPath(volID, "mkdir"), nil, mountID, req, &out)
	return out, err
}

func (c *Client) VFSSymlink(ctx context.Context, volID, mountID string, req api.VFSSymlinkRequest) (api.VFSAttr, error) {
	var out api.VFSAttr
	err := c.doJSON(ctx, http.MethodPost, vfsPath(volID, "symlink"), nil, mountID, req, &out)
	return out, err
}

func (c *Client) VFSLink(ctx context.Context, volID, mountID string, req api.VFSLinkRequest) (api.VFSAttr, error) {
	var out api.VFSAttr
	err := c.doJSON(ctx, http.MethodPost, vfsPath(volID, "link"), nil, mountID, req, &out)
	return out, err
}

func (c *Client) VFSRename(ctx context.Context, volID, mountID string, req api.VFSRenameRequest) error {
	return c.doJSON(ctx, http.MethodPost, vfsPath(volID, "rename"), nil, mountID, req, nil)
}

func (c *Client) VFSUnlink(ctx context.Context, volID, mountID string, parent uint64, name string) error {
	return c.doJSON(ctx, http.MethodPost, vfsPath(volID, "unlink"), nil, mountID, api.VFSEntryRequest{Parent: parent, Name: name}, nil)
}

func (c *Client) VFSRmdir(ctx context.Context, volID, mountID string, parent uint64, name string) error {
	return c.doJSON(ctx, http.MethodPost, vfsPath(volID, "rmdir"), nil, mountID, api.VFSEntryRequest{Parent: parent, Name: name}, nil)
}

func (c *Client) VFSReadLink(ctx context.Context, volID, mountID string, ino uint64) (string, error) {
	var out api.VFSReadLinkResponse
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}}
	err := c.doJSON(ctx, http.MethodGet, vfsPath(volID, "readlink"), q, mountID, nil, &out)
	return out.Target, err
}

func (c *Client) VFSGetXattr(ctx context.Context, volID, mountID string, ino uint64, name string) ([]byte, error) {
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}, "name": {name}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL(vfsPath(volID, "xattr"), q), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set(api.HeaderMountID, mountID)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, decodeAPIError(resp)
	}
	return io.ReadAll(resp.Body)
}

func (c *Client) VFSSetXattr(ctx context.Context, volID, mountID string, ino uint64, name string, value []byte, flags uint32) error {
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}, "name": {name}}
	if flags != 0 {
		q.Set("flags", strconv.FormatUint(uint64(flags), 10))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL(vfsPath(volID, "xattr"), q), bytes.NewReader(value))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(api.HeaderMountID, mountID)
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
	return nil
}

func (c *Client) VFSRemoveXattr(ctx context.Context, volID, mountID string, ino uint64, name string) error {
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}, "name": {name}}
	return c.doJSON(ctx, http.MethodDelete, vfsPath(volID, "xattr"), q, mountID, nil, nil)
}

func (c *Client) VFSListXattr(ctx context.Context, volID, mountID string, ino uint64) ([]string, error) {
	var out []string
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}}
	err := c.doJSON(ctx, http.MethodGet, vfsPath(volID, "xattrs"), q, mountID, nil, &out)
	return out, err
}

func (c *Client) VFSFlock(ctx context.Context, volID, mountID string, req api.VFSFlockRequest) error {
	return c.doJSON(ctx, http.MethodPost, vfsPath(volID, "flock"), nil, mountID, req, nil)
}

func (c *Client) VFSGetlk(ctx context.Context, volID, mountID string, req api.VFSGetlkRequest) (api.VFSPlock, error) {
	var out api.VFSPlock
	err := c.doJSON(ctx, http.MethodPost, vfsPath(volID, "getlk"), nil, mountID, req, &out)
	return out, err
}

func (c *Client) VFSSetlk(ctx context.Context, volID, mountID string, req api.VFSSetlkRequest) error {
	return c.doJSON(ctx, http.MethodPost, vfsPath(volID, "setlk"), nil, mountID, req, nil)
}

func (c *Client) VFSOpen(ctx context.Context, volID, mountID string, ino uint64) (api.VFSAttr, error) {
	var out api.VFSAttr
	err := c.doJSON(ctx, http.MethodPost, vfsPath(volID, "open"), nil, mountID, api.VFSInoRequest{Ino: ino}, &out)
	return out, err
}

func (c *Client) VFSRelease(ctx context.Context, volID, mountID string, ino uint64) error {
	return c.doJSON(ctx, http.MethodPost, vfsPath(volID, "release"), nil, mountID, api.VFSInoRequest{Ino: ino}, nil)
}

func (c *Client) VFSReadData(ctx context.Context, volID, mountID string, ino uint64, offset, length int64) ([]byte, error) {
	q := url.Values{
		"ino":    {strconv.FormatUint(ino, 10)},
		"offset": {strconv.FormatInt(offset, 10)},
		"length": {strconv.FormatInt(length, 10)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL(vfsPath(volID, "data"), q), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set(api.HeaderMountID, mountID)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, decodeAPIError(resp)
	}
	return io.ReadAll(resp.Body)
}

func (c *Client) VFSWriteData(ctx context.Context, volID, mountID string, ino uint64, offset int64, body io.Reader) (api.VFSAttr, error) {
	q := url.Values{
		"ino":    {strconv.FormatUint(ino, 10)},
		"offset": {strconv.FormatInt(offset, 10)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.buildURL(vfsPath(volID, "data"), q), body)
	if err != nil {
		return api.VFSAttr{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(api.HeaderMountID, mountID)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return api.VFSAttr{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 400 {
		return api.VFSAttr{}, decodeAPIError(resp)
	}
	var out api.VFSAttr
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

func (c *Client) VFSWriteRanges(ctx context.Context, volID, mountID string, ino uint64, ranges []api.VFSWriteRange) (api.VFSAttr, error) {
	var buf bytes.Buffer
	var hdr [16]byte
	for _, rg := range ranges {
		binary.LittleEndian.PutUint64(hdr[0:8], uint64(rg.Offset))
		binary.LittleEndian.PutUint64(hdr[8:16], uint64(len(rg.Data)))
		buf.Write(hdr[:])
		buf.Write(rg.Data)
	}
	q := url.Values{"ino": {strconv.FormatUint(ino, 10)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.buildURL(vfsPath(volID, "data"), q), &buf)
	if err != nil {
		return api.VFSAttr{}, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(api.HeaderMountID, mountID)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return api.VFSAttr{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 400 {
		return api.VFSAttr{}, decodeAPIError(resp)
	}
	var out api.VFSAttr
	return out, json.NewDecoder(resp.Body).Decode(&out)
}
