//go:build linux

package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
)

type memNode struct {
	attr     api.VFSAttr
	data     []byte
	children map[string]uint64
}

type mockFuseServer struct {
	mu          sync.Mutex
	nextIno     uint64
	nodes       map[uint64]*memNode
	released    bool
	patchRanges [][]api.VFSWriteRange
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
	case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/vfs/readdir":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		out := make([]api.VFSDirEntry, 0, len(n.children))
		for name, childIno := range n.children {
			a := m.nodes[childIno].attr
			out = append(out, api.VFSDirEntry{Name: name, Ino: childIno, Kind: a.Kind, Attr: &a})
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		writeJSONResp(w, http.StatusOK, out)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/mkdir":
		var req api.VFSMkdirRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		parent := m.nodes[req.Parent]
		ino := m.nextIno
		m.nextIno++
		now := time.Now().UnixNano()
		n := &memNode{
			attr:     api.VFSAttr{Ino: ino, Kind: "dir", Mode: req.Mode, Nlink: 2, MtimeNs: now, CtimeNs: now},
			children: make(map[string]uint64),
		}
		m.nodes[ino] = n
		parent.children[req.Name] = ino
		writeJSONResp(w, http.StatusCreated, n.attr)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/create":
		var req api.VFSCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		parent := m.nodes[req.Parent]
		ino := m.nextIno
		m.nextIno++
		now := time.Now().UnixNano()
		n := &memNode{
			attr: api.VFSAttr{Ino: ino, Kind: "regular", Mode: req.Mode, Nlink: 1, MtimeNs: now, CtimeNs: now},
		}
		m.nodes[ino] = n
		parent.children[req.Name] = ino
		writeJSONResp(w, http.StatusCreated, n.attr)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/vfs/rename":
		var req api.VFSRenameRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		oldP := m.nodes[req.OldParent]
		newP := m.nodes[req.NewParent]
		ino := oldP.children[req.OldName]
		delete(oldP.children, req.OldName)
		newP.children[req.NewName] = ino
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
			end := min(off+length, len(n.data))
			_, _ = w.Write(n.data[off:end])
		}
	case r.Method == http.MethodPut && r.URL.Path == "/v1/volumes/vol-1/vfs/data":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		off, _ := strconv.Atoi(q.Get("offset"))
		body, _ := io.ReadAll(r.Body)
		if end := off + len(body); end > len(n.data) {
			n.data = append(n.data, make([]byte, end-len(n.data))...)
		}
		copy(n.data[off:], body)
		n.attr.Size = int64(len(n.data))
		writeJSONResp(w, http.StatusOK, n.attr)
	case r.Method == http.MethodPatch && r.URL.Path == "/v1/volumes/vol-1/vfs/data":
		n, ok := m.nodes[parseU64("ino")]
		if !ok {
			notFound()
			return
		}
		var batch []api.VFSWriteRange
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
			off := int64(binary.LittleEndian.Uint64(hdr[0:8]))
			length := int64(binary.LittleEndian.Uint64(hdr[8:16]))
			buf := make([]byte, length)
			if _, err := io.ReadFull(r.Body, buf); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if end := int(off + length); end > len(n.data) {
				n.data = append(n.data, make([]byte, end-len(n.data))...)
			}
			copy(n.data[off:], buf)
			batch = append(batch, api.VFSWriteRange{Offset: off, Data: buf})
		}
		n.attr.Size = int64(len(n.data))
		m.patchRanges = append(m.patchRanges, batch)
		writeJSONResp(w, http.StatusOK, n.attr)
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

func TestFuseDirtyRangeCoalesceAndTruncate(t *testing.T) {
	mock := newMockFuseServer()
	srv := httptest.NewServer(mock)
	defer srv.Close()

	c, err := client.New(client.Options{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	fs := newBowlFS(c, api.MountInfo{ID: "mnt-1", VolumeID: "vol-1", Branch: "main", Mode: "rw"})

	var created fuse.CreateOut
	if st := fs.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o644}, "data.bin", &created); !st.Ok() {
		t.Fatalf("Create: %v", st)
	}
	ino := created.NodeId

	for _, w := range []struct {
		off  uint64
		data string
	}{
		{10, "world"},
		{0, "hello"},
		{3, "LO_"},
		{12, "RLD!"},
	} {
		if _, st := fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Offset: w.off}, []byte(w.data)); !st.Ok() {
			t.Fatalf("Write(%d): %v", w.off, st)
		}
	}
	if st := fs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: ino}}); !st.Ok() {
		t.Fatalf("Flush: %v", st)
	}

	mock.mu.Lock()
	batches := slices.Clone(mock.patchRanges)
	mock.mu.Unlock()
	if len(batches) != 1 {
		t.Fatalf("expected 1 PATCH /vfs/data batch, got %d", len(batches))
	}
	firstBatch := batches[0]
	if len(firstBatch) != 2 || firstBatch[0].Offset != 0 || string(firstBatch[0].Data) != "helLO_" || firstBatch[1].Offset != 10 || string(firstBatch[1].Data) != "woRLD!" {
		t.Fatalf("unexpected coalesced batch: %+v", firstBatch)
	}

	res, st := fs.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: ino}, Offset: 0, Size: 16}, make([]byte, 16))
	if !st.Ok() {
		t.Fatalf("Read: %v", st)
	}
	got, st := res.Bytes(make([]byte, 16))
	if !st.Ok() || string(got) != "helLO_\x00\x00\x00\x00woRLD!" {
		t.Fatalf("Read = %q (status %v)", got, st)
	}

	if _, st := fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Offset: 4}, []byte("XZZ")); !st.Ok() {
		t.Fatalf("Write(4): %v", st)
	}
	if _, st := fs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: ino}, Offset: 8}, []byte("DISCARD")); !st.Ok() {
		t.Fatalf("Write(8): %v", st)
	}
	var attrOut fuse.AttrOut
	setIn := &fuse.SetAttrIn{}
	setIn.NodeId = ino
	setIn.Valid = fuse.FATTR_SIZE
	setIn.Size = 5
	if st := fs.SetAttr(nil, setIn, &attrOut); !st.Ok() {
		t.Fatalf("SetAttr(Size=5): %v", st)
	}

	mock.mu.Lock()
	batches = slices.Clone(mock.patchRanges)
	mock.mu.Unlock()
	if len(batches) != 2 || len(batches[1]) != 1 || batches[1][0].Offset != 4 || string(batches[1][0].Data) != "X" {
		t.Fatalf("expected truncated dirty upload [{4 X}], got batches=%+v", batches)
	}
	if attrOut.Size != 5 {
		t.Fatalf("expected size 5, got %d", attrOut.Size)
	}

	res, st = fs.Read(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: ino}, Offset: 0, Size: 16}, make([]byte, 16))
	if !st.Ok() {
		t.Fatalf("Read after truncate: %v", st)
	}
	got, st = res.Bytes(make([]byte, 16))
	if !st.Ok() || string(got) != "helLX" {
		t.Fatalf("Read after truncate = %q (status %v)", got, st)
	}

	fs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: ino}})
}
