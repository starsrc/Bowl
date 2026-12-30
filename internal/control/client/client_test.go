package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

func TestNewValidation(t *testing.T) {
	if _, err := client.New(client.Options{}); err == nil {
		t.Fatalf("expected error when neither BaseURL nor SocketPath is set")
	}
	if _, err := client.New(client.Options{BaseURL: "ftp://example.com"}); err == nil {
		t.Fatalf("expected error for unsupported scheme")
	}
	if _, err := client.New(client.Options{BaseURL: "http://"}); err == nil {
		t.Fatalf("expected error for empty host")
	}
	if _, err := client.New(client.Options{BaseURL: "http://127.0.0.1:8080/"}); err != nil {
		t.Fatalf("unexpected error for valid BaseURL: %v", err)
	}
	if _, err := client.New(client.Options{SocketPath: "/tmp/bowl-test.sock"}); err != nil {
		t.Fatalf("unexpected error for valid SocketPath: %v", err)
	}
}

func TestUDSTransport(t *testing.T) {
	tmpDir, err := os.MkdirTemp("/tmp", "bowl-uds-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	sockPath := filepath.Join(tmpDir, "bowld.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.HealthResponse{
			Status:   "ok",
			Database: "ok",
		})
	})

	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	c, err := client.New(client.Options{
		SocketPath: sockPath,
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	got, err := c.Health(context.Background())
	if err != nil {
		t.Fatalf("Health over UDS: %v", err)
	}
	if got.Status != "ok" || got.Database != "ok" {
		t.Fatalf("unexpected health response: %+v", got)
	}
}

func TestQueryEncodingWithSlashes(t *testing.T) {
	var (
		gotBranch   string
		gotBase     string
		gotTarget   string
		gotSubpath  string
		gotStatRef  string
		gotStatPath string
	)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/volumes/{id}/branch", func(w http.ResponseWriter, r *http.Request) {
		gotBranch = r.URL.Query().Get("name")
		writeJSON(t, w, http.StatusOK, api.BranchInfo{VolumeID: r.PathValue("id"), Name: gotBranch})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/diff", func(w http.ResponseWriter, r *http.Request) {
		gotBase = r.URL.Query().Get("base")
		gotTarget = r.URL.Query().Get("target")
		gotSubpath = r.URL.Query().Get("subpath")
		writeJSON(t, w, http.StatusOK, []api.DiffEntryInfo{{Path: "/etc/app.conf", Kind: "modified"}})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/fs/stat", func(w http.ResponseWriter, r *http.Request) {
		gotStatRef = r.URL.Query().Get("ref")
		gotStatPath = r.URL.Query().Get("path")
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{Kind: "regular", Mode: 0o644, Size: 128})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	const (
		branchName  = "feat/auth/v2"
		otherBranch = "releases/v1.0.0"
		filePath    = "/etc/my app/config.toml"
	)

	if _, err := c.GetBranch(ctx, "vol-1", branchName); err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if gotBranch != branchName {
		t.Fatalf("GetBranch name=%q, want %q", gotBranch, branchName)
	}

	if _, err := c.DiffVolume(ctx, "vol-1", branchName, otherBranch, "/src/pkg"); err != nil {
		t.Fatalf("DiffVolume: %v", err)
	}
	if gotBase != branchName || gotTarget != otherBranch || gotSubpath != "/src/pkg" {
		t.Fatalf("DiffVolume mismatch: base=%q target=%q subpath=%q", gotBase, gotTarget, gotSubpath)
	}

	if _, err := c.StatPath(ctx, "vol-1", branchName, filePath); err != nil {
		t.Fatalf("StatPath: %v", err)
	}
	if gotStatRef != branchName || gotStatPath != filePath {
		t.Fatalf("StatPath mismatch: ref=%q path=%q", gotStatRef, gotStatPath)
	}
}

func TestStructuredAPIErrors(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes/{id}/merge", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusConflict, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:    api.CodeConflict,
				Message: "merge conflict on 2 paths",
				Conflicts: []api.MergeConflict{
					{Path: "/a.txt", Reason: "both_modified"},
					{Path: "/b.txt", Reason: "type_mismatch"},
				},
			},
		})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusConflict, api.ErrorResponse{
			Error: api.ErrorBody{
				Code:    api.CodeMountActive,
				Message: "branch main is mounted rw by holder h-1",
			},
		})
	})
	mux.HandleFunc("GET /v1/volumes/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream proxy unavailable"))
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	_, err = c.MergeVolume(ctx, "vol-1", api.MergeRequest{TargetBranch: "main", SourceRef: "feat/a"})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeConflict {
		t.Fatalf("unexpected error fields: %+v", apiErr)
	}
	wantConflicts := []api.MergeConflict{
		{Path: "/a.txt", Reason: "both_modified"},
		{Path: "/b.txt", Reason: "type_mismatch"},
	}
	if !reflect.DeepEqual(apiErr.Conflicts, wantConflicts) {
		t.Fatalf("conflicts mismatch: got %+v, want %+v", apiErr.Conflicts, wantConflicts)
	}

	err = c.DeleteVolume(ctx, "vol-1")
	apiErr = nil
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeMountActive {
		t.Fatalf("unexpected mount_active error: %+v", apiErr)
	}

	_, err = c.GetVolume(ctx, "vol-1")
	apiErr = nil
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *client.APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusBadGateway || apiErr.Message != "upstream proxy unavailable" {
		t.Fatalf("unexpected plain-text fallback error: %+v", apiErr)
	}
}

func TestBinaryFileStreaming(t *testing.T) {
	payload := []byte{0x00, 0x01, 0x02, 0x7f, 0x80, 0xfe, 0xff, 'h', 'e', 'l', 'l', 'o', '\n'}
	var stored []byte
	var gotMode, gotBranch, gotPath, gotContentType, gotMountID, gotMkdirParents, gotRange string

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/volumes/{id}/fs/file", func(w http.ResponseWriter, r *http.Request) {
		gotBranch = r.URL.Query().Get("branch")
		gotPath = r.URL.Query().Get("path")
		gotMode = r.URL.Query().Get("mode")
		gotMkdirParents = r.URL.Query().Get("mkdir_parents")
		gotMountID = r.Header.Get(api.HeaderMountID)
		gotContentType = r.Header.Get("Content-Type")
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read upload body: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		stored = data
		writeJSON(t, w, http.StatusOK, api.BranchInfo{
			VolumeID: r.PathValue("id"),
			Name:     gotBranch,
			CommitID: "c-base-1",
			Dirty:    true,
			Usage:    api.UsageInfo{Bytes: int64(len(data)), Files: 1},
		})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/fs/file", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("path") == "/missing" {
			writeJSON(t, w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Message: "file not found"},
			})
			return
		}
		if rng := r.Header.Get("Range"); rng != "" {
			gotRange = rng
			if rng == "bytes=100-109" {
				w.Header().Set("Content-Range", "bytes */13")
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			slice := stored[7:12]
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Range", "bytes 7-11/13")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(stored)
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	mkdirFalse := false
	br, err := c.WriteFile(ctx, "vol-1", "feat/bin", "/bin/tool", bytes.NewReader(payload), client.PathWriteOptions{
		Mode:         0o755,
		MountID:      "mnt-1",
		MkdirParents: &mkdirFalse,
	})
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if br.Name != "feat/bin" || !br.Dirty || br.Usage.Bytes != int64(len(payload)) || br.Usage.Files != 1 {
		t.Fatalf("WriteFile branch mismatch: %+v", br)
	}
	if gotBranch != "feat/bin" || gotPath != "/bin/tool" || gotMode != "0755" || gotContentType != "application/octet-stream" || gotMountID != "mnt-1" || gotMkdirParents != "false" {
		t.Fatalf("WriteFile headers/query mismatch: branch=%q path=%q mode=%q ct=%q mount=%q mkdir=%q", gotBranch, gotPath, gotMode, gotContentType, gotMountID, gotMkdirParents)
	}
	if !bytes.Equal(stored, payload) {
		t.Fatalf("WriteFile payload mismatch: got %x, want %x", stored, payload)
	}

	rc, err := c.ReadFile(ctx, "vol-1", "feat/bin", "/bin/tool")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("ReadFile payload mismatch: got %x, want %x", got, payload)
	}

	part, total, err := c.ReadFileRange(ctx, "vol-1", "feat/bin", "/bin/tool", 7, 5)
	if err != nil {
		t.Fatalf("ReadFileRange: %v", err)
	}
	if gotRange != "bytes=7-11" || string(part) != "hello" || total != 13 {
		t.Fatalf("ReadFileRange mismatch: range=%q part=%q total=%d", gotRange, string(part), total)
	}

	eofPart, eofTotal, err := c.ReadFileRange(ctx, "vol-1", "feat/bin", "/bin/tool", 100, 10)
	if err != nil || len(eofPart) != 0 || eofTotal != 13 {
		t.Fatalf("ReadFileRange EOF mismatch: part=%x total=%d err=%v", eofPart, eofTotal, err)
	}

	_, err = c.ReadFile(ctx, "vol-1", "feat/bin", "/missing")
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound || apiErr.Code != api.CodeNotFound {
		t.Fatalf("expected 404 not_found from ReadFile, got %v", err)
	}
}

func TestAllResourceGroupRoutesAndDTOs(t *testing.T) {
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusCreated, api.CreateVolumeResponse{
			Volume: api.VolumeInfo{ID: "vol-1", CreatedAt: now, UpdatedAt: now},
			Commit: api.CommitInfo{ID: "c-1", CreatedAt: now},
		})
	})
	mux.HandleFunc("GET /v1/volumes", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.VolumeInfo{{ID: "vol-1"}})
	})
	mux.HandleFunc("PATCH /v1/volumes/{id}/quota", func(w http.ResponseWriter, r *http.Request) {
		var req api.UpdateQuotaRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.VolumeInfo{ID: r.PathValue("id"), Quota: api.QuotaInfo{MaxBytes: req.MaxBytes, MaxFiles: req.MaxFiles}})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/branches", func(w http.ResponseWriter, r *http.Request) {
		var req api.CreateBranchRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.BranchInfo{VolumeID: r.PathValue("id"), Name: req.Name})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/branches", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.BranchInfo{{VolumeID: r.PathValue("id"), Name: "main"}})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/branch", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /v1/volumes/{id}/branch/reset", func(w http.ResponseWriter, r *http.Request) {
		var req api.ResetBranchRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.BranchInfo{VolumeID: r.PathValue("id"), Name: req.Name})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/commit", func(w http.ResponseWriter, r *http.Request) {
		var req api.VolumeCommitRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.CommitInfo{ID: "c-3", VolumeID: r.PathValue("id"), Message: req.Message, Author: req.Author})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/commits/{commit_id}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: r.PathValue("commit_id")})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/log", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("limit") != "10" || r.URL.Query().Get("offset") != "2" {
			t.Errorf("unexpected log query: %s", r.URL.RawQuery)
		}
		writeJSON(t, w, http.StatusOK, []api.CommitInfo{{ID: "c-2"}})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/resolve", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.CommitInfo{ID: "c-2"})
	})
	mux.HandleFunc("GET /v1/volumes/{id}/fs/ls", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.DirEntryInfo{{Name: "etc", Kind: "dir", Mode: 0o755}})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/fs/path", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("branch") != "main" || r.URL.Query().Get("path") != "/tmp/x" || r.URL.Query().Get("recursive") != "false" || r.URL.Query().Get("only_file") != "true" || r.Header.Get(api.HeaderMountID) != "m-1" {
			t.Errorf("unexpected delete path request: query=%s mount=%q", r.URL.RawQuery, r.Header.Get(api.HeaderMountID))
		}
		writeJSON(t, w, http.StatusOK, api.BranchInfo{VolumeID: r.PathValue("id"), Name: "main", Dirty: true})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/fs/mkdir", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(api.HeaderMountID) != "m-1" {
			t.Errorf("unexpected mkdir mount header: %q", r.Header.Get(api.HeaderMountID))
		}
		var req api.MkdirRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Kind: "dir", Mode: req.Mode})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/fs/symlink", func(w http.ResponseWriter, r *http.Request) {
		var req api.SymlinkRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.FileAttrInfo{Kind: "symlink", SymlinkTarget: req.Target})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/fs/rename", func(w http.ResponseWriter, r *http.Request) {
		var req api.RenameRequest
		decodeJSON(t, r, &req)
		if req.OldPath != "/a" || req.NewPath != "/b" {
			t.Errorf("unexpected rename req: %+v", req)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("PATCH /v1/volumes/{id}/fs/attr", func(w http.ResponseWriter, r *http.Request) {
		var req api.SetAttrRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusOK, api.FileAttrInfo{Kind: "regular", Mode: *req.Mode})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts", func(w http.ResponseWriter, r *http.Request) {
		var req api.AcquireMountRequest
		decodeJSON(t, r, &req)
		writeJSON(t, w, http.StatusCreated, api.MountInfo{ID: "m-1", VolumeID: r.PathValue("id"), Branch: req.Branch, Mode: "rw", Mountpoint: req.Mountpoint})
	})
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, api.MountInfo{ID: r.PathValue("mount_id"), VolumeID: r.PathValue("id"), Mode: "rw"})
	})
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/volumes/{id}/mounts", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, []api.MountInfo{{ID: "m-1", Mode: "rw", Mountpoint: "/mnt/work"}})
	})

	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	c, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	if _, err := c.CreateVolume(ctx, api.CreateVolumeRequest{Name: "v1"}); err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if vols, err := c.ListVolumes(ctx); err != nil || len(vols) != 1 {
		t.Fatalf("ListVolumes: %+v, %v", vols, err)
	}
	if v, err := c.UpdateVolumeQuota(ctx, "vol-1", api.UpdateQuotaRequest{MaxBytes: 1024, MaxFiles: 10}); err != nil || v.Quota.MaxBytes != 1024 {
		t.Fatalf("UpdateVolumeQuota: %+v, %v", v, err)
	}
	if _, err := c.CreateBranch(ctx, "vol-1", api.CreateBranchRequest{Name: "feat/1", FromRef: "main"}); err != nil {
		t.Fatalf("CreateBranch: %v", err)
	}
	if _, err := c.ListBranches(ctx, "vol-1"); err != nil {
		t.Fatalf("ListBranches: %v", err)
	}
	if err := c.DeleteBranch(ctx, "vol-1", "feat/1"); err != nil {
		t.Fatalf("DeleteBranch: %v", err)
	}
	if _, err := c.ResetBranch(ctx, "vol-1", api.ResetBranchRequest{Name: "main", TargetRef: "c-1", Prune: true}); err != nil {
		t.Fatalf("ResetBranch: %v", err)
	}
	if ci, err := c.CommitVolume(ctx, "vol-1", api.VolumeCommitRequest{Branch: "main", Message: "snap", Author: "alice"}); err != nil || ci.ID != "c-3" || ci.Message != "snap" {
		t.Fatalf("CommitVolume: %+v, %v", ci, err)
	}
	if _, err := c.GetCommit(ctx, "vol-1", "c-2"); err != nil {
		t.Fatalf("GetCommit: %v", err)
	}
	if _, err := c.LogCommits(ctx, "vol-1", "main", 10, 2); err != nil {
		t.Fatalf("LogCommits: %v", err)
	}
	if _, err := c.ResolveRef(ctx, "vol-1", "main"); err != nil {
		t.Fatalf("ResolveRef: %v", err)
	}
	if _, err := c.ReadDir(ctx, "vol-1", "main", "/"); err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	recFalse := false
	if delBr, err := c.DeletePath(ctx, "vol-1", "main", "/tmp/x", client.PathDeleteOptions{MountID: "m-1", Recursive: &recFalse, OnlyFile: true}); err != nil || delBr.Name != "main" || !delBr.Dirty {
		t.Fatalf("DeletePath: %+v, %v", delBr, err)
	}
	if attr, err := c.Mkdir(ctx, "vol-1", api.MkdirRequest{Branch: "main", Path: "/d", Mode: 0o755}, "m-1"); err != nil || attr.Kind != "dir" {
		t.Fatalf("Mkdir: %+v, %v", attr, err)
	}
	if attr, err := c.Symlink(ctx, "vol-1", api.SymlinkRequest{Branch: "main", Path: "/l", Target: "/t"}, "m-1"); err != nil || attr.SymlinkTarget != "/t" {
		t.Fatalf("Symlink: %+v, %v", attr, err)
	}
	if err := c.Rename(ctx, "vol-1", api.RenameRequest{Branch: "main", OldPath: "/a", NewPath: "/b"}, "m-1"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	mode := uint32(0o600)
	if attr, err := c.SetAttr(ctx, "vol-1", api.SetAttrRequest{Branch: "main", Path: "/b", Mode: &mode}, "m-1"); err != nil || attr.Mode != 0o600 {
		t.Fatalf("SetAttr: %+v, %v", attr, err)
	}
	if m, err := c.AcquireMount(ctx, "vol-1", api.AcquireMountRequest{Branch: "main", Mountpoint: "/mnt/work", Mode: "rw", TTL: "30s"}); err != nil || m.ID != "m-1" || m.Mountpoint != "/mnt/work" {
		t.Fatalf("AcquireMount: %+v, %v", m, err)
	}
	if m, err := c.HeartbeatMount(ctx, "vol-1", "m-1", api.HeartbeatMountRequest{TTL: "30s"}); err != nil || m.ID != "m-1" {
		t.Fatalf("HeartbeatMount: %+v, %v", m, err)
	}
	if err := c.ReleaseMount(ctx, "vol-1", "m-1"); err != nil {
		t.Fatalf("ReleaseMount: %v", err)
	}
	if _, err := c.ListMounts(ctx, "vol-1"); err != nil {
		t.Fatalf("ListMounts: %v", err)
	}

	if _, err := c.GetVolume(ctx, ""); err == nil {
		t.Fatalf("expected error for empty volume id")
	}
	var nilCtx context.Context
	if _, err := c.Health(nilCtx); err == nil {
		t.Fatalf("expected error for nil context")
	}
}

func TestOmitZeroTimestamps(t *testing.T) {
	raw, err := json.Marshal(api.FileAttrInfo{
		Kind: "regular",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, field := range []string{"mtime", "ctime"} {
		if bytes.Contains(raw, []byte(field)) {
			t.Fatalf("expected zero %s to be omitted, got: %s", field, string(raw))
		}
	}
}

func writeJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode json: %v", err)
	}
}

func decodeJSON(t *testing.T, r *http.Request, dst any) {
	t.Helper()
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		t.Errorf("decode json: %v", err)
	}
}
