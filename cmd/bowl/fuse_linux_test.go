//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
)

type memNode struct {
	attr     api.VFSAttr
	data     []byte
	children map[string]uint64
}

type mockFuseServer struct {
	mu       sync.Mutex
	nextIno  uint64
	nodes    map[uint64]*memNode
	released bool
}

func newMockFuseServer() *mockFuseServer {
	now := time.Now().UnixNano()
	return &mockFuseServer{
		nextIno: 2,
		nodes: map[uint64]*memNode{
			1: {
				attr:     api.VFSAttr{Ino: 1, Kind: "dir", Mode: 0o755, Nlink: 2, MtimeNs: now, CtimeNs: now},
				children: make(map[string]uint64),
			},
		},
	}
}

func (m *mockFuseServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	q := r.URL.Query()
	parseU64 := func(k string) uint64 {
		v, _ := strconv.ParseUint(q.Get(k), 10, 64)
		return v
	}
	notFound := func() {
		writeJSONResp(w, http.StatusNotFound, api.ErrorResponse{
			Error: api.ErrorBody{Code: api.CodeNotFound, Message: "not found"},
		})
	}

	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/mounts":
		var req api.AcquireMountRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		now := time.Now().UTC()
		writeJSONResp(w, http.StatusCreated, api.MountInfo{
			ID:          "mnt-1",
			VolumeID:    "vol-1",
			Branch:      req.Branch,
			CommitID:    req.CommitID,
			Mode:        req.Mode,
			Mountpoint:  req.Mountpoint,
			CreatedAt:   now,
			HeartbeatAt: now,
			ExpiresAt:   now.Add(30 * time.Second),
		})
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/mounts/mnt-1/heartbeat":
		now := time.Now().UTC()
		writeJSONResp(w, http.StatusOK, api.MountInfo{
			ID: "mnt-1", VolumeID: "vol-1", Branch: "main", Mode: "rw",
			HeartbeatAt: now, ExpiresAt: now.Add(30 * time.Second),
		})
	case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/mounts/mnt-1":
		m.released = true
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/vfs/lookup":
		parent, ok := m.nodes[parseU64("parent")]
		if !ok {
			notFound()
			return
		}
		childIno, ok := parent.children[q.Get("name")]
		if !ok {
			notFound()
			return
		}
		writeJSONResp(w, http.StatusOK, m.nodes[childIno].attr)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/vfs/attr":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		writeJSONResp(w, http.StatusOK, n.attr)
	case r.Method == http.MethodPatch && r.URL.Path == "/v1/volumes/vol-1/vfs/attr":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		var req api.VFSSetAttrRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Mode != nil {
			n.attr.Mode = *req.Mode
		}
		if req.Size != nil {
			sz := int(*req.Size)
			if sz < len(n.data) {
				n.data = n.data[:sz]
			} else if sz > len(n.data) {
				n.data = append(n.data, make([]byte, sz-len(n.data))...)
			}
			n.attr.Size = *req.Size
		}
		if req.MtimeNs != nil {
			n.attr.MtimeNs = *req.MtimeNs
		}
		writeJSONResp(w, http.StatusOK, n.attr)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/mkdir":
		var req api.VFSMkdirRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		ino := m.nextIno
		m.nextIno++
		now := time.Now().UnixNano()
		n := &memNode{
			attr:     api.VFSAttr{Ino: ino, Kind: "dir", Mode: req.Mode, Nlink: 2, MtimeNs: now, CtimeNs: now},
			children: make(map[string]uint64),
		}
		m.nodes[ino] = n
		m.nodes[req.Parent].children[req.Name] = ino
		writeJSONResp(w, http.StatusCreated, n.attr)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/create":
		var req api.VFSCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		ino := m.nextIno
		m.nextIno++
		now := time.Now().UnixNano()
		n := &memNode{
			attr: api.VFSAttr{Ino: ino, Kind: "regular", Mode: req.Mode, Nlink: 1, MtimeNs: now, CtimeNs: now},
		}
		m.nodes[ino] = n
		m.nodes[req.Parent].children[req.Name] = ino
		writeJSONResp(w, http.StatusCreated, n.attr)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/rename":
		var req api.VFSRenameRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		ino := m.nodes[req.OldParent].children[req.OldName]
		delete(m.nodes[req.OldParent].children, req.OldName)
		m.nodes[req.NewParent].children[req.NewName] = ino
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/open":
		var req api.VFSInoRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		n, ok := m.nodes[req.Ino]
		if !ok {
			notFound()
			return
		}
		writeJSONResp(w, http.StatusOK, n.attr)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/release":
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/vfs/data":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		off, _ := strconv.Atoi(q.Get("offset"))
		length, _ := strconv.Atoi(q.Get("length"))
		w.WriteHeader(http.StatusOK)
		if off < len(n.data) {
			_, _ = w.Write(n.data[off:min(off+length, len(n.data))])
		}
	case r.Method == http.MethodPatch && r.URL.Path == "/v1/volumes/vol-1/vfs/data":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		for {
			var hdr [16]byte
			_, err := io.ReadFull(r.Body, hdr[:])
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			off := int(binary.LittleEndian.Uint64(hdr[0:8]))
			length := int(binary.LittleEndian.Uint64(hdr[8:16]))
			buf := make([]byte, length)
			if _, err := io.ReadFull(r.Body, buf); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if end := off + length; end > len(n.data) {
				n.data = append(n.data, make([]byte, end-len(n.data))...)
			}
			copy(n.data[off:], buf)
		}
		n.attr.Size = int64(len(n.data))
		writeJSONResp(w, http.StatusOK, n.attr)
	default:
		http.NotFound(w, r)
	}
}

func TestFuseMount(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse unavailable")
	}

	mock := newMockFuseServer()
	srv := httptest.NewServer(mock)
	t.Cleanup(srv.Close)

	startMount := func(dir, mode string) (context.CancelFunc, <-chan int, *bytes.Buffer) {
		ctx, cancel := context.WithCancel(t.Context())
		pr, pw := io.Pipe()
		var errBuf bytes.Buffer
		done := make(chan int, 1)
		go func() {
			defer pw.Close()
			done <- run(ctx, []string{"--host", srv.URL, "-q", "vol", "mount", "vol-1", dir, "--branch", "main", "--mode", mode, "--foreground"}, deps{
				stdin:     bytes.NewReader(nil),
				stdout:    pw,
				stderr:    &errBuf,
				lookupEnv: func(string) (string, bool) { return "", false },
			})
		}()

		ready := make(chan error, 1)
		go func() {
			_, err := bufio.NewReader(pr).ReadString('\n')
			ready <- err
		}()
		select {
		case err := <-ready:
			if err != nil {
				t.Skipf("FUSE mount unavailable: %v (stderr=%q)", err, errBuf.String())
			}
		case code := <-done:
			t.Skipf("FUSE mount unavailable: exit=%d stderr=%q", code, errBuf.String())
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatal("timed out waiting for FUSE mount")
		}
		return cancel, done, &errBuf
	}

	rwDir := t.TempDir()
	rwCancel, rwDone, rwErr := startMount(rwDir, "rw")

	subDir := filepath.Join(rwDir, "sub")
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	fPath := filepath.Join(subDir, "hello.txt")
	if err := os.WriteFile(fPath, []byte("hello fuse"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got, err := os.ReadFile(fPath); err != nil || string(got) != "hello fuse" {
		t.Fatalf("read: got=%q err=%v", got, err)
	}
	if err := os.Rename(fPath, filepath.Join(subDir, "world.txt")); err != nil {
		t.Fatalf("rename: %v", err)
	}

	roDir := t.TempDir()
	roCancel, roDone, roErr := startMount(roDir, "ro")
	if got, err := os.ReadFile(filepath.Join(roDir, "sub", "world.txt")); err != nil || string(got) != "hello fuse" {
		t.Fatalf("RO read: got=%q err=%v", got, err)
	}

	roCancel()
	if code := <-roDone; code != exitOK {
		t.Fatalf("RO unmount: exit=%d stderr=%q", code, roErr.String())
	}
	rwCancel()
	if code := <-rwDone; code != exitOK {
		t.Fatalf("RW unmount: exit=%d stderr=%q", code, rwErr.String())
	}

	mock.mu.Lock()
	released := mock.released
	mock.mu.Unlock()
	if !released {
		t.Fatal("expected mount lease to be released on unmount")
	}
}
