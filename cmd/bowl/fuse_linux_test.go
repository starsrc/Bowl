//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

type memEntry struct {
	kind   string
	mode   uint32
	data   []byte
	target string
	mtime  time.Time
}

type mockFuseServer struct {
	mu       sync.Mutex
	entries  map[string]*memEntry
	released bool
}

func newMockFuseServer() *mockFuseServer {
	return &mockFuseServer{
		entries: map[string]*memEntry{
			"/": {kind: "dir", mode: 0o755, mtime: time.Now()},
		},
	}
}

func (m *mockFuseServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/mounts":
		var req api.AcquireMountRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mode := req.Mode
		if mode == "" {
			if req.CommitID != "" {
				mode = "ro"
			} else {
				mode = "rw"
			}
		}
		branch := req.Branch
		if branch == "" && req.CommitID == "" {
			branch = "main"
		}
		now := time.Now().UTC()
		writeJSONResp(w, http.StatusCreated, api.MountInfo{
			ID:          "mnt-1",
			VolumeID:    "vol-1",
			Branch:      branch,
			CommitID:    req.CommitID,
			Mode:        mode,
			Mountpoint:  req.Mountpoint,
			CreatedAt:   now,
			HeartbeatAt: now,
			ExpiresAt:   now.Add(30 * time.Second),
		})
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/mounts/mnt-1/heartbeat":
		now := time.Now().UTC()
		writeJSONResp(w, http.StatusOK, api.MountInfo{
			ID:          "mnt-1",
			VolumeID:    "vol-1",
			Branch:      "main",
			Mode:        "rw",
			HeartbeatAt: now,
			ExpiresAt:   now.Add(30 * time.Second),
		})
	case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/mounts/mnt-1":
		m.released = true
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/fs/stat":
		p := path.Clean("/" + r.URL.Query().Get("path"))
		e, ok := m.entries[p]
		if !ok {
			writeJSONResp(w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Message: "not found"},
			})
			return
		}
		writeJSONResp(w, http.StatusOK, api.FileAttrInfo{
			Kind:          e.kind,
			Mode:          e.mode,
			Size:          int64(len(e.data)),
			Mtime:         e.mtime,
			Ctime:         e.mtime,
			SymlinkTarget: e.target,
		})
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/fs/ls":
		dir := path.Clean("/" + r.URL.Query().Get("path"))
		if _, ok := m.entries[dir]; !ok {
			writeJSONResp(w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Message: "not found"},
			})
			return
		}
		var out []api.DirEntryInfo
		for p, e := range m.entries {
			if p == "/" || path.Dir(p) != dir {
				continue
			}
			out = append(out, api.DirEntryInfo{
				Name:          path.Base(p),
				Kind:          e.kind,
				Mode:          e.mode,
				Size:          int64(len(e.data)),
				Mtime:         e.mtime,
				Ctime:         e.mtime,
				SymlinkTarget: e.target,
			})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		writeJSONResp(w, http.StatusOK, out)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/fs/file":
		p := path.Clean("/" + r.URL.Query().Get("path"))
		e, ok := m.entries[p]
		if !ok {
			writeJSONResp(w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Message: "not found"},
			})
			return
		}
		total := len(e.data)
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
			start, _ := strconv.Atoi(parts[0])
			end, _ := strconv.Atoi(parts[1])
			if start >= total {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if end >= total {
				end = total - 1
			}
			slice := e.data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(e.data)
	case r.Method == http.MethodPut && r.URL.Path == "/v1/volumes/vol-1/fs/file":
		p := path.Clean("/" + r.URL.Query().Get("path"))
		body, _ := io.ReadAll(r.Body)
		mode := uint32(0o644)
		if rawMode := r.URL.Query().Get("mode"); rawMode != "" {
			if parsed, err := strconv.ParseUint(rawMode, 0, 32); err == nil {
				mode = uint32(parsed)
			}
		}
		m.entries[p] = &memEntry{kind: "regular", mode: mode, data: body, mtime: time.Now()}
		writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "main", Dirty: true})
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/fs/mkdir":
		var req api.MkdirRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		p := path.Clean("/" + req.Path)
		mode := req.Mode
		if mode == 0 {
			mode = 0o755
		}
		now := time.Now()
		m.entries[p] = &memEntry{kind: "dir", mode: mode, mtime: now}
		writeJSONResp(w, http.StatusCreated, api.FileAttrInfo{Kind: "dir", Mode: mode, Mtime: now, Ctime: now})
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/fs/rename":
		var req api.RenameRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		oldP := path.Clean("/" + req.OldPath)
		newP := path.Clean("/" + req.NewPath)
		m.entries[newP] = m.entries[oldP]
		delete(m.entries, oldP)
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/fs/path":
		p := path.Clean("/" + r.URL.Query().Get("path"))
		delete(m.entries, p)
		writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "main", Dirty: true})
	default:
		http.NotFound(w, r)
	}
}

func TestFuseMountHappyPath(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse unavailable")
	}

	mock := newMockFuseServer()
	srv := httptest.NewServer(mock)
	defer srv.Close()

	c, err := client.New(client.Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	rwDir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- runFuseMount(ctx, c, fuseMountOptions{
			VolumeID:   "vol-1",
			Branch:     "main",
			Mode:       "rw",
			Mountpoint: rwDir,
			Foreground: true,
		}, func(_ api.MountInfo) {
			close(ready)
		})
	}()

	select {
	case <-ready:
	case err := <-errCh:
		t.Skipf("FUSE mount unavailable in this environment: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for FUSE mount")
	}

	subDir := filepath.Join(rwDir, "sub")
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	fPath := filepath.Join(subDir, "hello.txt")
	if err := os.WriteFile(fPath, []byte("hello fuse"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, err := os.ReadFile(fPath)
	if err != nil || string(got) != "hello fuse" {
		t.Fatalf("read: got=%q err=%v", got, err)
	}

	renamed := filepath.Join(subDir, "world.txt")
	if err := os.Rename(fPath, renamed); err != nil {
		t.Fatalf("rename: %v", err)
	}

	roDir := t.TempDir()
	roCtx, roCancel := context.WithCancel(t.Context())
	roReady := make(chan struct{})
	roErrCh := make(chan error, 1)
	go func() {
		roErrCh <- runFuseMount(roCtx, c, fuseMountOptions{
			VolumeID:   "vol-1",
			Branch:     "main",
			Mode:       "ro",
			Mountpoint: roDir,
			Foreground: true,
		}, func(_ api.MountInfo) {
			close(roReady)
		})
	}()
	select {
	case <-roReady:
	case err := <-roErrCh:
		cancel()
		t.Fatalf("RO mount failed: %v", err)
	case <-time.After(5 * time.Second):
		roCancel()
		cancel()
		t.Fatal("timed out waiting for RO FUSE mount")
	}

	roData, err := os.ReadFile(filepath.Join(roDir, "sub", "world.txt"))
	if err != nil || string(roData) != "hello fuse" {
		t.Fatalf("RO read: got=%q err=%v", roData, err)
	}

	roCancel()
	if err := <-roErrCh; err != nil {
		t.Fatalf("RO unmount error: %v", err)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("RW unmount error: %v", err)
	}

	mock.mu.Lock()
	released := mock.released
	mock.mu.Unlock()
	if !released {
		t.Fatal("expected mount lease to be released on unmount")
	}
}
