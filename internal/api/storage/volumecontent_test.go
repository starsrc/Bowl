package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
)

type stubSandboxResolver struct {
	workspaces map[string]SandboxWorkspace
}

func (r stubSandboxResolver) ResolveSandboxWorkspace(_ context.Context, sandboxID string) (SandboxWorkspace, error) {
	ws, ok := r.workspaces[sandboxID]
	if !ok {
		return SandboxWorkspace{}, ErrSandboxNotFound
	}
	return ws, nil
}

func seedVolumeContentFixture(t *testing.T, node *disk.NodeStore) (diskID, commit1ID uuid.UUID, largePayload []byte) {
	t.Helper()
	ctx := context.Background()

	dInfo, err := node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:     "vc-test-disk",
		MaxBytes: 64 << 20,
		Kind:     disk.KindWorkspace,
	})
	require.NoError(t, err)
	diskID = uuid.MustParse(dInfo.DiskID)

	largePayload = make([]byte, (2<<20)+12345)
	for i := range largePayload {
		largePayload[i] = byte((i*31 + 7) % 251)
	}

	err = node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		f1, cErr := ds.Create(ctx, "main", disk.RootIno, "hello.txt", disk.ModeRegular|0o644, 0, 0)
		if cErr != nil {
			return cErr
		}
		if _, wErr := ds.Write(ctx, "main", f1.Ino, 0, []byte("v1-hello-world")); wErr != nil {
			return wErr
		}

		sub, mErr := ds.Mkdir(ctx, "main", disk.RootIno, "dir", disk.ModeDir|0o755, 0, 0)
		if mErr != nil {
			return mErr
		}
		for _, name := range []string{"a.txt", "b.txt", "c.txt", "d.txt", "e.txt"} {
			cf, cfErr := ds.Create(ctx, "main", sub.Ino, name, disk.ModeRegular|0o644, 0, 0)
			if cfErr != nil {
				return cfErr
			}
			if _, wErr := ds.Write(ctx, "main", cf.Ino, 0, []byte("content-"+name)); wErr != nil {
				return wErr
			}
		}

		big, bErr := ds.Create(ctx, "main", disk.RootIno, "big.bin", disk.ModeRegular|0o644, 0, 0)
		if bErr != nil {
			return bErr
		}
		if _, wErr := ds.Write(ctx, "main", big.Ino, 0, largePayload); wErr != nil {
			return wErr
		}

		if _, sErr := ds.Symlink(ctx, "main", disk.RootIno, "escape-link", "/etc/passwd", 0, 0); sErr != nil {
			return sErr
		}
		if _, sErr := ds.Symlink(ctx, "main", disk.RootIno, "dir-link", "dir", 0, 0); sErr != nil {
			return sErr
		}
		if _, sErr := ds.Symlink(ctx, "main", disk.RootIno, "loop-a", "loop-b", 0, 0); sErr != nil {
			return sErr
		}
		if _, sErr := ds.Symlink(ctx, "main", disk.RootIno, "loop-b", "loop-a", 0, 0); sErr != nil {
			return sErr
		}
		return nil
	})
	require.NoError(t, err)

	cmt, err := node.Commit(ctx, diskID, "main", "v1")
	require.NoError(t, err)
	commit1ID = cmt.ID

	err = node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		_, f1, lErr := ds.Lookup(ctx, "main", disk.RootIno, "hello.txt")
		if lErr != nil {
			return lErr
		}
		if _, wErr := ds.Write(ctx, "main", f1.Ino, 0, []byte("v2-updated-val")); wErr != nil {
			return wErr
		}
		return nil
	})
	require.NoError(t, err)

	return diskID, commit1ID, largePayload
}

func TestC5Step34_VolumeContent_GivenUnauthenticatedRequest_ThenRejectsWith401(t *testing.T) {
	t.Parallel()

	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	diskID, _, _ := seedVolumeContentFixture(t, node)
	const token = "vc-secret-token"

	srv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   config.AuthConfig{TokenVal: token},
		Node:   node,
	})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	for _, rawPath := range []string{
		"/volumecontent/disks/" + diskID.String() + "/branches/main/hello.txt",
		"/volumecontent/disks/" + diskID.String() + "/branches/main/dir/../hello.txt",
		"/volumecontent/sandboxes/sb-1/hello.txt",
	} {
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, ts.URL+rawPath, http.NoBody)
		require.NoError(t, reqErr)
		resp, doErr := ts.Client().Do(req)
		require.NoError(t, doErr)
		body, _ := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusUnauthorized, resp.StatusCode, "GET %s must fail closed with 401", rawPath)
		require.NotContains(t, string(body), token)
	}
}

func TestC5Step34_VolumeContent_GivenFileCommitRangeHeadAndSecurityHeaders_ThenStreamsAndEnforcesHeaders(t *testing.T) {
	t.Parallel()

	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	diskID, commit1ID, largePayload := seedVolumeContentFixture(t, node)
	const token = "vc-file-token"

	srv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   config.AuthConfig{TokenVal: token},
		Node:   node,
	})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	doReq := func(method, urlPath, rangeHdr string) *http.Response {
		t.Helper()
		req, reqErr := http.NewRequestWithContext(context.Background(), method, ts.URL+urlPath, http.NoBody)
		require.NoError(t, reqErr)
		req.Header.Set("Authorization", "Bearer "+token)
		if rangeHdr != "" {
			req.Header.Set("Range", rangeHdr)
		}
		resp, doErr := ts.Client().Do(req)
		require.NoError(t, doErr)
		return resp
	}

	assertSecurityHeaders := func(resp *http.Response) {
		t.Helper()
		require.Equal(t, "nosniff", resp.Header.Get("X-Content-Type-Options"))
		require.Equal(t, "sandbox", resp.Header.Get("Content-Security-Policy"))
		require.Contains(t, resp.Header.Get("Content-Disposition"), "attachment")
	}

	liveResp := doReq(http.MethodGet, "/volumecontent/disks/"+diskID.String()+"/branches/main/hello.txt", "")
	liveBody, err := io.ReadAll(liveResp.Body)
	require.NoError(t, err)
	require.NoError(t, liveResp.Body.Close())
	require.Equal(t, http.StatusOK, liveResp.StatusCode)
	require.Equal(t, "v2-updated-val", string(liveBody))
	assertSecurityHeaders(liveResp)
	require.Equal(t, "bytes", liveResp.Header.Get("Accept-Ranges"))

	commitResp := doReq(http.MethodGet, "/volumecontent/disks/"+diskID.String()+"/branches/main/hello.txt?commit="+commit1ID.String(), "")
	commitBody, err := io.ReadAll(commitResp.Body)
	require.NoError(t, err)
	require.NoError(t, commitResp.Body.Close())
	require.Equal(t, http.StatusOK, commitResp.StatusCode)
	require.Equal(t, "v1-hello-world", string(commitBody))
	assertSecurityHeaders(commitResp)

	bigResp := doReq(http.MethodGet, "/volumecontent/disks/"+diskID.String()+"/branches/main/big.bin", "")
	bigBody, err := io.ReadAll(bigResp.Body)
	require.NoError(t, err)
	require.NoError(t, bigResp.Body.Close())
	require.Equal(t, http.StatusOK, bigResp.StatusCode)
	require.Equal(t, strconv.Itoa(len(largePayload)), bigResp.Header.Get("Content-Length"))
	require.True(t, bytes.Equal(largePayload, bigBody))
	assertSecurityHeaders(bigResp)

	headResp := doReq(http.MethodHead, "/volumecontent/disks/"+diskID.String()+"/branches/main/big.bin", "")
	headBody, err := io.ReadAll(headResp.Body)
	require.NoError(t, err)
	require.NoError(t, headResp.Body.Close())
	require.Equal(t, http.StatusOK, headResp.StatusCode)
	require.Empty(t, headBody)
	require.Equal(t, strconv.Itoa(len(largePayload)), headResp.Header.Get("Content-Length"))
	assertSecurityHeaders(headResp)

	rangeResp := doReq(http.MethodGet, "/volumecontent/disks/"+diskID.String()+"/branches/main/big.bin", "bytes=1048570-1048590")
	rangeBody, err := io.ReadAll(rangeResp.Body)
	require.NoError(t, err)
	require.NoError(t, rangeResp.Body.Close())
	require.Equal(t, http.StatusPartialContent, rangeResp.StatusCode)
	require.Equal(t, largePayload[1048570:1048591], rangeBody)
	require.Equal(t, "bytes 1048570-1048590/"+strconv.Itoa(len(largePayload)), rangeResp.Header.Get("Content-Range"))
	assertSecurityHeaders(rangeResp)

	suffixResp := doReq(http.MethodGet, "/volumecontent/disks/"+diskID.String()+"/branches/main/hello.txt", "bytes=-5")
	suffixBody, err := io.ReadAll(suffixResp.Body)
	require.NoError(t, err)
	require.NoError(t, suffixResp.Body.Close())
	require.Equal(t, http.StatusPartialContent, suffixResp.StatusCode)
	require.Equal(t, "d-val", string(suffixBody))

	badRangeResp := doReq(http.MethodGet, "/volumecontent/disks/"+diskID.String()+"/branches/main/hello.txt", "bytes=9999-")
	require.NoError(t, badRangeResp.Body.Close())
	require.Equal(t, http.StatusRequestedRangeNotSatisfiable, badRangeResp.StatusCode)
	require.Equal(t, "bytes */14", badRangeResp.Header.Get("Content-Range"))
}

func TestC5Step34_VolumeContent_GivenDirectoryAndTraversalAndSymlinks_ThenPaginatesAndRejectsEscapes(t *testing.T) {
	t.Parallel()

	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	diskID, _, _ := seedVolumeContentFixture(t, node)
	const token = "vc-dir-token"

	srv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   config.AuthConfig{TokenVal: token},
		Node:   node,
	})
	require.NoError(t, err)

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	get := func(urlPath string) (int, []byte) {
		t.Helper()
		req, reqErr := http.NewRequestWithContext(context.Background(), http.MethodGet, ts.URL+urlPath, http.NoBody)
		require.NoError(t, reqErr)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, doErr := ts.Client().Do(req)
		require.NoError(t, doErr)
		body, readErr := io.ReadAll(resp.Body)
		require.NoError(t, readErr)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode, body
	}

	var gotNames []string
	cursor := ""
	for pageNum := range 10 {
		q := "?limit=2"
		if cursor != "" {
			q += "&cursor=" + cursor
		}
		code, body := get("/volumecontent/disks/" + diskID.String() + "/branches/main/dir" + q)
		require.Equal(t, http.StatusOK, code, "page %d body=%s", pageNum, string(body))
		var page VolumeContentDirPage
		require.NoError(t, json.Unmarshal(body, &page))
		for _, e := range page.Entries {
			gotNames = append(gotNames, e.Name)
		}
		if !page.Truncated {
			require.Empty(t, page.NextCursor)
			break
		}
		require.NotEmpty(t, page.NextCursor)
		cursor = page.NextCursor
	}
	require.Equal(t, []string{"a.txt", "b.txt", "c.txt", "d.txt", "e.txt"}, gotNames)

	for _, badPath := range []string{
		"/volumecontent/disks/" + diskID.String() + "/branches/main/dir/../hello.txt",
		"/volumecontent/disks/" + diskID.String() + "/branches/main/%2e%2e/hello.txt",
		"/volumecontent/disks/" + diskID.String() + "/branches/main/./hello.txt",
		"/volumecontent/disks/" + diskID.String() + "/branches/main/dir%2fa.txt",
	} {
		code, _ := get(badPath)
		require.Equal(t, http.StatusBadRequest, code, "traversal path %s must be rejected with 400", badPath)
	}

	for _, symlinkPath := range []string{
		"/volumecontent/disks/" + diskID.String() + "/branches/main/escape-link",
		"/volumecontent/disks/" + diskID.String() + "/branches/main/dir-link/a.txt",
		"/volumecontent/disks/" + diskID.String() + "/branches/main/loop-a",
	} {
		code, _ := get(symlinkPath)
		require.Equal(t, http.StatusForbidden, code, "symlink path %s must be rejected with 403 NOFOLLOW", symlinkPath)
	}
}

func TestC5Step34_VolumeContent_GivenSandboxRoute_ThenResolvesWithoutVMBootAndHandlesStorageOnly(t *testing.T) {
	t.Parallel()

	node, err := disk.OpenNode(disk.NodeOptions{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close(context.Background())) })

	diskID, _, _ := seedVolumeContentFixture(t, node)
	const token = "vc-sandbox-token"

	storageOnlySrv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   config.AuthConfig{TokenVal: token},
		Node:   node,
	})
	require.NoError(t, err)
	tsOnly := httptest.NewServer(storageOnlySrv.Handler())
	t.Cleanup(tsOnly.Close)

	reqDisk, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tsOnly.URL+"/volumecontent/disks/"+diskID.String()+"/branches/main/hello.txt", http.NoBody)
	require.NoError(t, err)
	reqDisk.Header.Set("Authorization", "Bearer "+token)
	respDisk, err := tsOnly.Client().Do(reqDisk)
	require.NoError(t, err)
	bodyDisk, _ := io.ReadAll(respDisk.Body)
	require.NoError(t, respDisk.Body.Close())
	require.Equal(t, http.StatusOK, respDisk.StatusCode)
	require.Equal(t, "v2-updated-val", string(bodyDisk))

	reqDisabledSB, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tsOnly.URL+"/volumecontent/sandboxes/sb-1/hello.txt", http.NoBody)
	require.NoError(t, err)
	reqDisabledSB.Header.Set("Authorization", "Bearer "+token)
	respDisabledSB, err := tsOnly.Client().Do(reqDisabledSB)
	require.NoError(t, err)
	bodyDisabledSB, _ := io.ReadAll(respDisabledSB.Body)
	require.NoError(t, respDisabledSB.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, respDisabledSB.StatusCode)
	require.Contains(t, string(bodyDisabledSB), "BOWL_COMPUTE_ENABLED")

	computeSrv, err := New(Params{
		Config: config.ServerConfig{},
		Auth:   config.AuthConfig{TokenVal: token},
		Node:   node,
		SandboxResolver: stubSandboxResolver{
			workspaces: map[string]SandboxWorkspace{
				"sb-1": {DiskID: diskID, Branch: "main"},
			},
		},
	})
	require.NoError(t, err)
	tsCompute := httptest.NewServer(computeSrv.Handler())
	t.Cleanup(tsCompute.Close)

	reqSB, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tsCompute.URL+"/volumecontent/sandboxes/sb-1/hello.txt", http.NoBody)
	require.NoError(t, err)
	reqSB.Header.Set("Authorization", "Bearer "+token)
	respSB, err := tsCompute.Client().Do(reqSB)
	require.NoError(t, err)
	bodySB, _ := io.ReadAll(respSB.Body)
	require.NoError(t, respSB.Body.Close())
	require.Equal(t, http.StatusOK, respSB.StatusCode)
	require.Equal(t, "v2-updated-val", string(bodySB))

	reqMissing, err := http.NewRequestWithContext(context.Background(), http.MethodGet, tsCompute.URL+"/volumecontent/sandboxes/sb-unknown/hello.txt", http.NoBody)
	require.NoError(t, err)
	reqMissing.Header.Set("Authorization", "Bearer "+token)
	respMissing, err := tsCompute.Client().Do(reqMissing)
	require.NoError(t, err)
	require.NoError(t, respMissing.Body.Close())
	require.Equal(t, http.StatusNotFound, respMissing.StatusCode)

	reqPost, err := http.NewRequestWithContext(context.Background(), http.MethodPost, tsOnly.URL+"/volumecontent/disks/"+diskID.String()+"/branches/main/hello.txt", http.NoBody)
	require.NoError(t, err)
	reqPost.Header.Set("Authorization", "Bearer "+token)
	respPost, err := tsOnly.Client().Do(reqPost)
	require.NoError(t, err)
	require.NoError(t, respPost.Body.Close())
	require.Equal(t, http.StatusMethodNotAllowed, respPost.StatusCode)
	require.Equal(t, "GET, HEAD", respPost.Header.Get("Allow"))
}
