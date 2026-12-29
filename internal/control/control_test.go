package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/control/client"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume"
)

type mockVolumeStore struct {
	mu        sync.Mutex
	seq       int
	volumes   map[volume.VolumeID]volume.Volume
	branches  map[volume.VolumeID]map[string]volume.Branch
	commits   map[volume.VolumeID]map[volume.CommitID]volume.Commit
	mounts    map[volume.VolumeID][]volume.Mount
	files     map[string][]byte
	fileModes map[string]uint32
	lastWrite struct {
		branch string
		path   string
		mode   uint32
		data   []byte
	}
	lastMergeSubpath string
	mergeErr         error
	diffEntries      []volume.DiffEntry
	forceErr         error
}

func newMockVolumeStore() *mockVolumeStore {
	return &mockVolumeStore{
		volumes:   make(map[volume.VolumeID]volume.Volume),
		branches:  make(map[volume.VolumeID]map[string]volume.Branch),
		commits:   make(map[volume.VolumeID]map[volume.CommitID]volume.Commit),
		mounts:    make(map[volume.VolumeID][]volume.Mount),
		files:     make(map[string][]byte),
		fileModes: make(map[string]uint32),
	}
}

func (m *mockVolumeStore) nextID(prefix string) string {
	m.seq++
	return fmt.Sprintf("%s-%d", prefix, m.seq)
}

func (m *mockVolumeStore) Stats() volume.Stats { return volume.Stats{} }

func (m *mockVolumeStore) CreateVolume(_ context.Context, opts volume.CreateOptions) (volume.Volume, volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.forceErr != nil {
		return volume.Volume{}, volume.Commit{}, m.forceErr
	}
	kind := opts.Kind
	if kind == "" {
		kind = volume.KindData
	}
	if kind == volume.KindRootfs && opts.Composed == nil {
		return volume.Volume{}, volume.Commit{}, fmt.Errorf("%w: composed source required", volume.ErrInvalidInput)
	}
	id := opts.ID
	if id == "" {
		id = volume.VolumeID(m.nextID("vol"))
	}
	if _, exists := m.volumes[id]; exists {
		return volume.Volume{}, volume.Commit{}, volume.ErrAlreadyExists
	}
	defBranch := opts.DefaultBranch
	if defBranch == "" {
		defBranch = volume.DefaultBranchName
	}
	now := time.Now().UTC()
	var imgRef string
	var layerRefs []string
	var runtimeJSON []byte
	var usage volume.Usage
	var baseTree volume.TreeID = "tree-init"
	if opts.Composed != nil {
		imgRef = opts.Composed.ImageRef
		layerRefs = slices.Clone(opts.Composed.LayerRefs)
		runtimeJSON = bytes.Clone(opts.Composed.RuntimeJSON)
		usage = opts.Composed.BaseUsage
		baseTree = opts.Composed.BaseTreeID
	}
	vol := volume.Volume{
		ID:            id,
		Name:          opts.Name,
		Kind:          kind,
		ImageRef:      imgRef,
		LayerRefs:     layerRefs,
		RuntimeJSON:   runtimeJSON,
		DefaultBranch: defBranch,
		Quota:         opts.Quota,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	cid := volume.CommitID(m.nextID("commit"))
	commit := volume.Commit{
		ID:        cid,
		VolumeID:  id,
		TreeID:    baseTree,
		ParentIDs: []volume.CommitID{},
		Message:   opts.Message,
		Author:    opts.Author,
		Usage:     usage,
		CreatedAt: now,
	}
	m.volumes[id] = vol
	m.commits[id] = map[volume.CommitID]volume.Commit{cid: commit}
	m.branches[id] = map[string]volume.Branch{
		defBranch: {
			VolumeID:  id,
			Name:      defBranch,
			CommitID:  cid,
			CreatedAt: now,
			UpdatedAt: now,
		},
	}
	return vol, commit, nil
}

func (m *mockVolumeStore) GetVolume(_ context.Context, id volume.VolumeID) (volume.Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.forceErr != nil {
		return volume.Volume{}, m.forceErr
	}
	v, ok := m.volumes[id]
	if !ok {
		return volume.Volume{}, volume.ErrNotFound
	}
	return v, nil
}

func (m *mockVolumeStore) ListVolumes(_ context.Context) ([]volume.Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]volume.Volume, 0, len(m.volumes))
	for _, v := range m.volumes {
		out = append(out, v)
	}
	return out, nil
}

func (m *mockVolumeStore) UpdateQuota(_ context.Context, id volume.VolumeID, q volume.Quota) (volume.Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.volumes[id]
	if !ok {
		return volume.Volume{}, volume.ErrNotFound
	}
	v.Quota = q
	v.UpdatedAt = time.Now().UTC()
	m.volumes[id] = v
	return v, nil
}

func (m *mockVolumeStore) DeleteVolume(_ context.Context, id volume.VolumeID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[id]; !ok {
		return volume.ErrNotFound
	}
	delete(m.volumes, id)
	delete(m.branches, id)
	delete(m.commits, id)
	delete(m.mounts, id)
	return nil
}

func (m *mockVolumeStore) CreateBranch(_ context.Context, volID volume.VolumeID, name, fromRef string) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	branches, ok := m.branches[volID]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	if _, exists := branches[name]; exists {
		return volume.Branch{}, volume.ErrAlreadyExists
	}
	cid := volume.CommitID(fromRef)
	if b, ok := branches[fromRef]; ok {
		if b.HasUncommittedUpper {
			return volume.Branch{}, volume.ErrUpperDirty
		}
		cid = b.CommitID
	}
	now := time.Now().UTC()
	br := volume.Branch{
		VolumeID:  volID,
		Name:      name,
		CommitID:  cid,
		CreatedAt: now,
		UpdatedAt: now,
	}
	branches[name] = br
	return br, nil
}

func (m *mockVolumeStore) GetBranch(_ context.Context, volID volume.VolumeID, name string) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][name]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	return br, nil
}

func (m *mockVolumeStore) ListBranches(_ context.Context, volID volume.VolumeID) ([]volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	branches, ok := m.branches[volID]
	if !ok {
		return nil, volume.ErrNotFound
	}
	out := make([]volume.Branch, 0, len(branches))
	for _, b := range branches {
		out = append(out, b)
	}
	return out, nil
}

func (m *mockVolumeStore) ResetBranch(_ context.Context, volID volume.VolumeID, name, targetRef string, _ volume.ResetBranchOptions) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][name]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	br.CommitID = volume.CommitID(targetRef)
	br.HasUncommittedUpper = false
	br.UpperBytes = 0
	br.UpperFiles = 0
	br.UpdatedAt = time.Now().UTC()
	m.branches[volID][name] = br
	return br, nil
}

func (m *mockVolumeStore) CommitBranch(_ context.Context, volID volume.VolumeID, branch string, opts volume.CommitOptions) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	vol, ok := m.volumes[volID]
	if !ok {
		return volume.Commit{}, volume.ErrNotFound
	}
	if branch == "" {
		branch = vol.DefaultBranch
	}
	br, ok := m.branches[volID][branch]
	if !ok {
		return volume.Commit{}, volume.ErrNotFound
	}
	now := time.Now().UTC()
	cid := volume.CommitID(m.nextID("commit"))
	c := volume.Commit{
		ID:        cid,
		VolumeID:  volID,
		TreeID:    volume.TreeID(m.nextID("tree")),
		ParentIDs: []volume.CommitID{br.CommitID},
		Message:   opts.Message,
		Author:    opts.Author,
		Usage:     volume.Usage{Bytes: br.UpperBytes, Files: br.UpperFiles},
		CreatedAt: now,
	}
	m.commits[volID][cid] = c
	br.CommitID = cid
	br.HasUncommittedUpper = false
	br.UpperBytes = 0
	br.UpperFiles = 0
	br.UpdatedAt = now
	m.branches[volID][branch] = br
	return c, nil
}

func (m *mockVolumeStore) DeleteBranch(_ context.Context, volID volume.VolumeID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.volumes[volID]
	if !ok {
		return volume.ErrNotFound
	}
	if name == v.DefaultBranch {
		return volume.ErrProtectedBranch
	}
	if _, ok := m.branches[volID][name]; !ok {
		return volume.ErrNotFound
	}
	delete(m.branches[volID], name)
	return nil
}

func (m *mockVolumeStore) GetCommit(_ context.Context, volID volume.VolumeID, commitID volume.CommitID) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.commits[volID][commitID]
	if !ok {
		return volume.Commit{}, volume.ErrNotFound
	}
	return c, nil
}

func (m *mockVolumeStore) Log(_ context.Context, volID volume.VolumeID, _ string, opts volume.LogOptions) ([]volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	commits, ok := m.commits[volID]
	if !ok {
		return nil, volume.ErrNotFound
	}
	out := make([]volume.Commit, 0, len(commits))
	for _, c := range commits {
		out = append(out, c)
	}
	if opts.Offset > 0 && opts.Offset < len(out) {
		out = out[opts.Offset:]
	}
	if opts.Limit > 0 && opts.Limit < len(out) {
		out = out[:opts.Limit]
	}
	return out, nil
}

func (m *mockVolumeStore) ResolveRef(_ context.Context, volID volume.VolumeID, ref string) (volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if br, ok := m.branches[volID][ref]; ok {
		return m.commits[volID][br.CommitID], nil
	}
	if c, ok := m.commits[volID][volume.CommitID(ref)]; ok {
		return c, nil
	}
	return volume.Commit{}, volume.ErrNotFound
}

func (m *mockVolumeStore) Diff(_ context.Context, volID volume.VolumeID, _, _, _ string) ([]volume.DiffEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[volID]; !ok {
		return nil, volume.ErrNotFound
	}
	return slices.Clone(m.diffEntries), nil
}

func (m *mockVolumeStore) Merge(_ context.Context, volID volume.VolumeID, targetBranch, _ string, opts volume.MergeOptions) (volume.MergeResult, error) {
	return m.doMerge(volID, targetBranch, "", opts)
}

func (m *mockVolumeStore) MergeSubpath(_ context.Context, volID volume.VolumeID, targetBranch, _, subpath string, opts volume.MergeOptions) (volume.MergeResult, error) {
	return m.doMerge(volID, targetBranch, subpath, opts)
}

func (m *mockVolumeStore) doMerge(volID volume.VolumeID, targetBranch, subpath string, opts volume.MergeOptions) (volume.MergeResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastMergeSubpath = subpath
	if m.mergeErr != nil {
		return volume.MergeResult{}, m.mergeErr
	}
	br, ok := m.branches[volID][targetBranch]
	if !ok {
		return volume.MergeResult{}, volume.ErrNotFound
	}
	now := time.Now().UTC()
	cid := volume.CommitID(m.nextID("merge"))
	c := volume.Commit{
		ID:            cid,
		VolumeID:      volID,
		TreeID:        volume.TreeID(m.nextID("tree")),
		ParentIDs:     []volume.CommitID{br.CommitID},
		MergedSubpath: subpath,
		Message:       opts.Message,
		Author:        opts.Author,
		CreatedAt:     now,
	}
	m.commits[volID][cid] = c
	br.CommitID = cid
	m.branches[volID][targetBranch] = br
	return volume.MergeResult{Commit: c}, nil
}

func (m *mockVolumeStore) StatPath(_ context.Context, volID volume.VolumeID, ref, path string) (volume.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[string(volID)+":"+ref+":"+path]
	if !ok {
		return volume.Attr{}, volume.ErrNotFound
	}
	mode := m.fileModes[string(volID)+":"+ref+":"+path]
	if mode == 0 {
		mode = 0o644
	}
	return volume.Attr{
		Ino:   7,
		Kind:  volume.EntryKindRegular,
		Mode:  mode,
		Nlink: 1,
		Size:  int64(len(data)),
	}, nil
}

func (m *mockVolumeStore) ReadDir(_ context.Context, volID volume.VolumeID, ref, path string) ([]volume.DirEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[volID]; !ok {
		return nil, volume.ErrNotFound
	}
	prefix := string(volID) + ":" + ref + ":"
	var entries []volume.DirEntry
	for k := range m.files {
		if after, ok := strings.CutPrefix(k, prefix); ok {
			p := after
			if path == "/" || strings.HasPrefix(p, strings.TrimRight(path, "/")+"/") {
				entries = append(entries, volume.DirEntry{
					Name: filepath.Base(p),
					Ino:  7,
					Kind: volume.EntryKindRegular,
				})
			}
		}
	}
	return entries, nil
}

func (m *mockVolumeStore) ReadFile(_ context.Context, volID volume.VolumeID, ref, path string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[string(volID)+":"+ref+":"+path]
	if !ok {
		return nil, volume.ErrNotFound
	}
	return slices.Clone(data), nil
}

func (m *mockVolumeStore) WriteFile(_ context.Context, volID volume.VolumeID, branch, path string, data []byte, opts volume.WritePathOptions) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][branch]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	key := string(volID) + ":" + branch + ":" + path
	m.files[key] = slices.Clone(data)
	m.fileModes[key] = opts.Mode
	m.lastWrite.branch = branch
	m.lastWrite.path = path
	m.lastWrite.mode = opts.Mode
	m.lastWrite.data = slices.Clone(data)

	now := time.Now().UTC()
	br.HasUncommittedUpper = true
	br.UpperBytes += int64(len(data))
	br.UpperFiles++
	br.UpdatedAt = now
	m.branches[volID][branch] = br
	return br, nil
}

func (m *mockVolumeStore) DeletePath(_ context.Context, volID volume.VolumeID, branch, path string) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	br, ok := m.branches[volID][branch]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	key := string(volID) + ":" + branch + ":" + path
	data, ok := m.files[key]
	if !ok {
		return volume.Branch{}, volume.ErrNotFound
	}
	delete(m.files, key)
	delete(m.fileModes, key)

	now := time.Now().UTC()
	br.HasUncommittedUpper = true
	br.UpperBytes = max(0, br.UpperBytes-int64(len(data)))
	br.UpperFiles = max(0, br.UpperFiles-1)
	br.UpdatedAt = now
	m.branches[volID][branch] = br
	return br, nil
}

func (m *mockVolumeStore) ListMounts(_ context.Context, volID volume.VolumeID) ([]volume.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[volID]; !ok {
		return nil, volume.ErrNotFound
	}
	return slices.Clone(m.mounts[volID]), nil
}

type testHarness struct {
	svc       *Service
	volumes   *mockVolumeStore
	tcpClient *client.Client
	udsClient *client.Client
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	volumes := newMockVolumeStore()

	workDir, err := os.MkdirTemp("/tmp", "bowl-ctrl-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(workDir) })

	svc, err := New(Options{
		Volumes: volumes,
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	handler := NewHTTPHandler(svc)
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)

	tcpCli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New TCP: %v", err)
	}

	sockPath := filepath.Join(workDir, "bowld.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("net.Listen unix: %v", err)
	}
	udsSrv := &http.Server{Handler: handler}
	go func() { _ = udsSrv.Serve(ln) }()
	t.Cleanup(func() {
		_ = udsSrv.Close()
		_ = ln.Close()
	})

	udsCli, err := client.New(client.Options{SocketPath: sockPath})
	if err != nil {
		t.Fatalf("client.New UDS: %v", err)
	}

	return &testHarness{
		svc:       svc,
		volumes:   volumes,
		tcpClient: tcpCli,
		udsClient: udsCli,
	}
}

func TestSystemHealthRoundTrip(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	for name, cli := range map[string]*client.Client{"tcp": h.tcpClient, "uds": h.udsClient} {
		t.Run(name, func(t *testing.T) {
			health, err := cli.Health(ctx)
			if err != nil {
				t.Fatalf("Health: %v", err)
			}
			if health.Status != "ok" {
				t.Fatalf("unexpected health: %+v", health)
			}
		})
	}
}

func TestVolumesRoundTripBinaryAndGuards(t *testing.T) {
	h := newTestHarness(t)
	ctx := context.Background()

	firstResp, err := h.tcpClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name: "data-vol-1",
		Kind: "data",
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if firstResp.Volume.Kind != "data" {
		t.Fatalf("unexpected volume: %+v", firstResp.Volume)
	}

	secondResp, err := h.udsClient.CreateVolume(ctx, api.CreateVolumeRequest{
		Name: "data-vol-2",
	})
	if err != nil {
		t.Fatalf("CreateVolume second: %v", err)
	}

	volID := secondResp.Volume.ID

	vols, err := h.tcpClient.ListVolumes(ctx)
	if err != nil || len(vols) != 2 {
		t.Fatalf("ListVolumes: len=%d err=%v", len(vols), err)
	}
	gotVol, err := h.tcpClient.GetVolume(ctx, volID)
	if err != nil || gotVol.ID != volID {
		t.Fatalf("GetVolume: %+v err=%v", gotVol, err)
	}
	updatedVol, err := h.tcpClient.UpdateVolumeQuota(ctx, volID, api.UpdateQuotaRequest{MaxBytes: 10 << 20, MaxFiles: 500})
	if err != nil || updatedVol.Quota.MaxBytes != 10<<20 || updatedVol.Quota.MaxFiles != 500 {
		t.Fatalf("UpdateVolumeQuota: %+v err=%v", updatedVol, err)
	}

	payload := []byte{0x00, 0x01, 0x02, 0xff, 'h', 'i', '\n', 0x00}
	brFirst, err := h.tcpClient.WriteFile(ctx, volID, "main", "/dir/bin.dat", bytes.NewReader(payload), client.PathWriteOptions{
		Mode: 0o755,
	})
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if brFirst.Name != "main" || !brFirst.HasUncommittedUpper || brFirst.UpperBytes != int64(len(payload)) || brFirst.UpperFiles != 1 || brFirst.CommitID != secondResp.Commit.ID {
		t.Fatalf("WriteFile branch: %+v", brFirst)
	}
	if h.volumes.lastWrite.mode != 0o755 || !bytes.Equal(h.volumes.lastWrite.data, payload) {
		t.Fatalf("WriteFile recorded mode=%o data=%v", h.volumes.lastWrite.mode, h.volumes.lastWrite.data)
	}

	_, err = h.tcpClient.CreateBranch(ctx, volID, api.CreateBranchRequest{Name: "blocked-dirty", FromRef: "main"})
	var dirtyErr *client.APIError
	if !errors.As(err, &dirtyErr) || dirtyErr.StatusCode != http.StatusConflict || dirtyErr.Code != api.CodeConflict {
		t.Fatalf("expected 409 conflict creating branch from dirty upper, got %v", err)
	}

	cFirst, err := h.tcpClient.CommitVolume(ctx, volID, api.VolumeCommitRequest{
		Message: "m1",
		Author:  "alice",
	})
	if err != nil {
		t.Fatalf("CommitVolume: %v", err)
	}
	if cFirst.Message != "m1" || cFirst.Author != "alice" {
		t.Fatalf("CommitVolume commit: %+v", cFirst)
	}

	rc, err := h.udsClient.ReadFile(ctx, volID, "main", "/dir/bin.dat")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	gotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(gotBytes, payload) {
		t.Fatalf("ReadFile bytes mismatch: got=%v want=%v err=%v", gotBytes, payload, err)
	}

	attr, err := h.tcpClient.StatPath(ctx, volID, "main", "/dir/bin.dat")
	if err != nil || attr.Mode != 0o755 || attr.Size != int64(len(payload)) || attr.Kind != "regular" {
		t.Fatalf("StatPath: %+v err=%v", attr, err)
	}
	entries, err := h.tcpClient.ReadDir(ctx, volID, "main", "/dir")
	if err != nil || len(entries) != 1 || entries[0].Name != "bin.dat" {
		t.Fatalf("ReadDir: %+v err=%v", entries, err)
	}

	cGot, err := h.tcpClient.GetCommit(ctx, volID, cFirst.ID)
	if err != nil || cGot.ID != cFirst.ID {
		t.Fatalf("GetCommit: %+v err=%v", cGot, err)
	}

	if _, err := h.tcpClient.WriteFile(ctx, volID, "main", "/dir/bin2.dat", bytes.NewReader([]byte("v2")), client.PathWriteOptions{}); err != nil {
		t.Fatalf("WriteFile second: %v", err)
	}
	cSecond, err := h.tcpClient.CommitVolume(ctx, volID, api.VolumeCommitRequest{
		Branch:  "main",
		Message: "m2",
	})
	if err != nil || cSecond.Message != "m2" {
		t.Fatalf("CommitVolume second: %+v err=%v", cSecond, err)
	}

	br, err := h.tcpClient.CreateBranch(ctx, volID, api.CreateBranchRequest{Name: "feat/auth", FromRef: "main"})
	if err != nil || br.Name != "feat/auth" {
		t.Fatalf("CreateBranch: %+v err=%v", br, err)
	}
	branches, err := h.tcpClient.ListBranches(ctx, volID)
	if err != nil || len(branches) != 2 {
		t.Fatalf("ListBranches: len=%d err=%v", len(branches), err)
	}
	gotBr, err := h.tcpClient.GetBranch(ctx, volID, "feat/auth")
	if err != nil || gotBr.Name != "feat/auth" {
		t.Fatalf("GetBranch: %+v err=%v", gotBr, err)
	}
	if _, err := h.tcpClient.ResetBranch(ctx, volID, api.ResetBranchRequest{Name: "feat/auth", TargetRef: cFirst.ID, Prune: true}); err != nil {
		t.Fatalf("ResetBranch: %v", err)
	}

	resolved, err := h.tcpClient.ResolveRef(ctx, volID, "feat/auth")
	if err != nil || resolved.ID != cFirst.ID {
		t.Fatalf("ResolveRef(feat/auth): %+v err=%v", resolved, err)
	}
	resolvedMain, err := h.tcpClient.ResolveRef(ctx, volID, "main")
	if err != nil || resolvedMain.ID != cSecond.ID {
		t.Fatalf("ResolveRef(main): %+v err=%v", resolvedMain, err)
	}
	commits, err := h.tcpClient.LogCommits(ctx, volID, "main", 2, 0)
	if err != nil || len(commits) != 2 {
		t.Fatalf("LogCommits: len=%d err=%v", len(commits), err)
	}

	h.volumes.diffEntries = []volume.DiffEntry{
		{Path: "/a.txt", Kind: volume.DiffAdded, NewKind: volume.EntryKindRegular},
		{Path: "/b.txt", Kind: volume.DiffDeleted, OldKind: volume.EntryKindRegular},
	}
	diff, err := h.tcpClient.DiffVolume(ctx, volID, "feat/auth", "main", "/a.txt")
	if err != nil || len(diff) != 2 || diff[0].OldKind != "" || diff[0].NewKind != "regular" || diff[1].OldKind != "regular" || diff[1].NewKind != "" {
		t.Fatalf("DiffVolume: %+v err=%v", diff, err)
	}

	mergeResp, err := h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{
		TargetBranch: "main",
		SourceRef:    "feat/auth",
		Subpath:      "/dir",
	})
	if err != nil || mergeResp.Commit.MergedSubpath != "/dir" {
		t.Fatalf("MergeVolume subpath: %+v err=%v", mergeResp, err)
	}

	h.volumes.mergeErr = &volume.ConflictError{
		Conflicts: []volume.Conflict{
			{Path: "/a.txt", Reason: volume.ConflictBothModified},
			{Path: "/b.txt", Reason: volume.ConflictTypeMismatch},
		},
	}
	_, err = h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/auth"})
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict || apiErr.Code != api.CodeConflict {
		t.Fatalf("expected 409 conflict, got %v", err)
	}
	wantConflicts := []api.MergeConflict{
		{Path: "/a.txt", Reason: "both_modified"},
		{Path: "/b.txt", Reason: "type_mismatch"},
	}
	if !reflect.DeepEqual(apiErr.Conflicts, wantConflicts) {
		t.Fatalf("conflicts mismatch: got %+v want %+v", apiErr.Conflicts, wantConflicts)
	}
	h.volumes.mergeErr = nil

	now := time.Now().UTC()
	h.volumes.mounts[volume.VolumeID(volID)] = []volume.Mount{
		{
			ID:        "mnt-rw-active",
			VolumeID:  volume.VolumeID(volID),
			Branch:    "main",
			Mode:      volume.MountModeRW,
			HolderID:  "holder-guard-1",
			ExpiresAt: now.Add(time.Minute),
		},
		{
			ID:        "mnt-ro-active",
			VolumeID:  volume.VolumeID(volID),
			Branch:    "feat/auth",
			Mode:      volume.MountModeRO,
			HolderID:  "holder-ro-1",
			ExpiresAt: now.Add(time.Minute),
		},
		{
			ID:        "mnt-rw-expired",
			VolumeID:  volume.VolumeID(volID),
			Branch:    "feat/auth",
			Mode:      volume.MountModeRW,
			HolderID:  "holder-exp-1",
			ExpiresAt: now.Add(-time.Minute),
		},
	}

	mounts, err := h.tcpClient.ListMounts(ctx, volID)
	if err != nil || len(mounts) != 3 {
		t.Fatalf("ListMounts: len=%d err=%v", len(mounts), err)
	}

	assertMountActive := func(t *testing.T, op string, err error) {
		t.Helper()
		var ae *client.APIError
		if !errors.As(err, &ae) || ae.StatusCode != http.StatusConflict || ae.Code != api.CodeMountActive {
			t.Fatalf("%s: expected 409 mount_active, got %v", op, err)
		}
		if !strings.Contains(ae.Message, "holder-guard-1") {
			t.Fatalf("%s: expected holder id in message, got %q", op, ae.Message)
		}
	}

	_, err = h.tcpClient.WriteFile(ctx, volID, "main", "/blocked", strings.NewReader("x"), client.PathWriteOptions{Mode: 0o644})
	assertMountActive(t, "WriteFile", err)
	_, err = h.tcpClient.DeletePath(ctx, volID, "main", "/dir/bin.dat")
	assertMountActive(t, "DeletePath", err)
	_, err = h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/auth"})
	assertMountActive(t, "MergeVolume", err)
	_, err = h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{TargetBranch: "main", SourceRef: "feat/auth", Subpath: "/dir"})
	assertMountActive(t, "MergeVolume subpath", err)
	_, err = h.tcpClient.CommitVolume(ctx, volID, api.VolumeCommitRequest{Branch: "main"})
	assertMountActive(t, "CommitVolume", err)

	if _, err := h.tcpClient.WriteFile(ctx, volID, "feat/auth", "/allowed", strings.NewReader("ok"), client.PathWriteOptions{Mode: 0o644}); err != nil {
		t.Fatalf("WriteFile on branch with only RO + expired RW mount should succeed: %v", err)
	}

	h.volumes.mounts[volume.VolumeID(volID)] = nil
	delBr, err := h.tcpClient.DeletePath(ctx, volID, "main", "/dir/bin.dat")
	if err != nil || !delBr.HasUncommittedUpper || delBr.Name != "main" {
		t.Fatalf("DeletePath after mount cleared: %+v err=%v", delBr, err)
	}
	if err := h.tcpClient.DeleteBranch(ctx, volID, "feat/auth"); err != nil {
		t.Fatalf("DeleteBranch: %v", err)
	}
	if err := h.tcpClient.DeleteVolume(ctx, firstResp.Volume.ID); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
}

func TestErrorMappingCoverage(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"invalid_input_ctrl", errInvalidInput, http.StatusBadRequest, api.CodeInvalidInput},
		{"invalid_input_vol", volume.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput},
		{"invalid_input_obj", objectstore.ErrInvalidInput, http.StatusBadRequest, api.CodeInvalidInput},
		{"read_only_vol", volume.ErrReadOnly, http.StatusForbidden, api.CodeForbidden},
		{"protected_branch", volume.ErrProtectedBranch, http.StatusForbidden, api.CodeForbidden},
		{"not_found_vol", volume.ErrNotFound, http.StatusNotFound, api.CodeNotFound},
		{"not_found_obj", objectstore.ErrNotFound, http.StatusNotFound, api.CodeNotFound},
		{"already_exists", volume.ErrAlreadyExists, http.StatusConflict, api.CodeAlreadyExists},
		{"conflict_error", &volume.ConflictError{Conflicts: []volume.Conflict{{Path: "/x", Reason: volume.ConflictBothAdded}}}, http.StatusConflict, api.CodeConflict},
		{"conflict_sentinel", volume.ErrConflict, http.StatusConflict, api.CodeConflict},
		{"upper_closed", volume.ErrUpperClosed, http.StatusConflict, api.CodeConflict},
		{"upper_dirty", volume.ErrUpperDirty, http.StatusConflict, api.CodeConflict},
		{"mount_active", volume.ErrMountActive, http.StatusConflict, api.CodeMountActive},
		{"quota_exceeded", volume.ErrQuotaExceeded, http.StatusRequestEntityTooLarge, api.CodeQuotaExceeded},
		{"integrity_mismatch_vol", volume.ErrIntegrityMismatch, http.StatusUnprocessableEntity, api.CodeIntegrityMismatch},
		{"integrity_mismatch_obj", objectstore.ErrIntegrityMismatch, http.StatusUnprocessableEntity, api.CodeIntegrityMismatch},
		{"unsupported", errUnsupported, http.StatusNotImplemented, api.CodeUnsupported},
		{"unknown_internal", errors.New("boom"), http.StatusInternalServerError, api.CodeInternal},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, body := mapError(tc.err)
			if status != tc.wantStatus || body.Code != tc.wantCode {
				t.Fatalf("mapError(%v) = (%d, %q), want (%d, %q)", tc.err, status, body.Code, tc.wantStatus, tc.wantCode)
			}
		})
	}
}

func TestAPIResponsesExcludeLayerID(t *testing.T) {
	now := time.Now().UTC()
	commitRaw, err := json.Marshal(commitToAPI(volume.Commit{
		ID:        "cmt-1",
		VolumeID:  "vol-1",
		TreeID:    "tree-secret-1",
		ParentIDs: []volume.CommitID{},
		CreatedAt: now,
	}))
	if err != nil {
		t.Fatalf("json.Marshal(CommitInfo): %v", err)
	}
	if strings.Contains(string(commitRaw), "layer_id") || strings.Contains(string(commitRaw), "tree_id") {
		t.Fatalf("CommitInfo JSON leaked internal id: %s", commitRaw)
	}

	mountRaw, err := json.Marshal(mountToAPI(volume.Mount{
		ID:           "mnt-1",
		VolumeID:     "vol-1",
		Branch:       "main",
		CommitID:     "cmt-1",
		TreeID:       "tree-secret-1",
		PinnedTreeID: "tree-secret-2",
		Mode:         volume.MountModeRO,
		HolderID:     "holder-1",
		CreatedAt:    now,
		HeartbeatAt:  now,
		ExpiresAt:    now.Add(time.Minute),
	}))
	if err != nil {
		t.Fatalf("json.Marshal(MountInfo): %v", err)
	}
	if strings.Contains(string(mountRaw), "layer_id") || strings.Contains(string(mountRaw), "tree_id") {
		t.Fatalf("MountInfo JSON leaked internal id: %s", mountRaw)
	}
}

func TestNilOptionalModulesReturn501(t *testing.T) {
	svc, err := New(Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)

	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	ctx := context.Background()

	_, err = cli.ListVolumes(ctx)
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusNotImplemented || ae.Code != api.CodeUnsupported {
		t.Fatalf("ListVolumes: expected 501 unsupported, got %v", err)
	}
}

func TestPostgresEndToEndOptional(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	tmpDir := t.TempDir()

	objStore, err := objectstore.New(ctx, objectstore.Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	volStore, err := volume.New(ctx, volume.Options{
		DB:           pool,
		Objects:      objStore,
		BlockDataDir: filepath.Join(tmpDir, "blocks"),
	})
	if err != nil {
		t.Fatalf("volume.New: %v", err)
	}
	t.Cleanup(func() { _ = volStore.Close() })

	svc, err := New(Options{
		DB:      pool,
		Volumes: volStore,
	})
	if err != nil {
		t.Fatalf("control.New: %v", err)
	}

	ts := httptest.NewServer(NewHTTPHandler(svc))
	t.Cleanup(ts.Close)
	cli, err := client.New(client.Options{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	health, err := cli.Health(ctx)
	if err != nil || health.Database != "ok" {
		t.Fatalf("Health with PG: %+v err=%v", health, err)
	}

	created, err := cli.CreateVolume(ctx, api.CreateVolumeRequest{Name: "pg-vol"})
	if err != nil || created.Commit.ID == "" {
		t.Fatalf("CreateVolume PG: %+v err=%v", created, err)
	}
	brWrite, err := cli.WriteFile(ctx, created.Volume.ID, "main", "/hello.txt", strings.NewReader("world"), client.PathWriteOptions{
		Mode: 0o644,
	})
	if err != nil || !brWrite.HasUncommittedUpper || brWrite.CommitID != created.Commit.ID || brWrite.UpperBytes == 0 || brWrite.UpperFiles == 0 {
		t.Fatalf("WriteFile PG: %+v err=%v", brWrite, err)
	}
	rc, err := cli.ReadFile(ctx, created.Volume.ID, "main", "/hello.txt")
	if err != nil {
		t.Fatalf("ReadFile PG (uncommitted upper): %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != "world" {
		t.Fatalf("ReadFile PG = %q, want world", string(got))
	}

	c1, err := cli.CommitVolume(ctx, created.Volume.ID, api.VolumeCommitRequest{
		Message: "init",
		Author:  "tester",
	})
	if err != nil || c1.ID == "" || c1.ID == created.Commit.ID || c1.Message != "init" {
		t.Fatalf("CommitVolume PG: %+v err=%v", c1, err)
	}
	brCommitted, err := cli.GetBranch(ctx, created.Volume.ID, "main")
	if err != nil || brCommitted.HasUncommittedUpper || brCommitted.CommitID != c1.ID {
		t.Fatalf("GetBranch after commit PG: %+v err=%v", brCommitted, err)
	}

	delBr, err := cli.DeletePath(ctx, created.Volume.ID, "main", "/hello.txt")
	if err != nil || !delBr.HasUncommittedUpper || delBr.CommitID != c1.ID {
		t.Fatalf("DeletePath PG: %+v err=%v", delBr, err)
	}
	c2, err := cli.CommitVolume(ctx, created.Volume.ID, api.VolumeCommitRequest{
		Branch:  "main",
		Message: "cleanup",
	})
	if err != nil || c2.ID == "" || c2.ID == c1.ID {
		t.Fatalf("CommitVolume after delete PG: %+v err=%v", c2, err)
	}
}
