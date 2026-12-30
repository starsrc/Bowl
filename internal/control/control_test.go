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
		branch       string
		path         string
		mode         uint32
		mountID      volume.MountID
		mkdirParents bool
		data         []byte
	}
	lastDelete  volume.DeletePathOptions
	mergeErr    error
	diffEntries []volume.DiffEntry
	forceErr    error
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

func (m *mockVolumeStore) checkWriterLocked(volID volume.VolumeID, branch string, mountID volume.MountID) error {
	now := time.Now().UTC()
	var activeRW *volume.Mount
	for i := range m.mounts[volID] {
		mt := &m.mounts[volID][i]
		if mt.Branch == branch && mt.Mode == volume.MountModeRW && mt.ExpiresAt.After(now) {
			activeRW = mt
			break
		}
	}
	if activeRW != nil {
		if mountID == activeRW.ID {
			return nil
		}
		return volume.ErrMountActive
	}
	if mountID != "" {
		return volume.ErrMountActive
	}
	return nil
}

func (m *mockVolumeStore) CreateVolume(_ context.Context, opts volume.CreateOptions) (volume.Volume, volume.Commit, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.forceErr != nil {
		return volume.Volume{}, volume.Commit{}, m.forceErr
	}
	id := volume.VolumeID(m.nextID("vol"))
	now := time.Now().UTC()
	vol := volume.Volume{
		ID:            id,
		Name:          opts.Name,
		DefaultBranch: volume.DefaultBranchName,
		Quota:         opts.Quota,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	cid := volume.CommitID(m.nextID("commit"))
	commit := volume.Commit{
		ID:        cid,
		VolumeID:  id,
		ParentIDs: []volume.CommitID{},
		CreatedAt: now,
	}
	m.volumes[id] = vol
	m.commits[id] = map[volume.CommitID]volume.Commit{cid: commit}
	m.branches[id] = map[string]volume.Branch{
		volume.DefaultBranchName: {
			VolumeID:  id,
			Name:      volume.DefaultBranchName,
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
	br.Dirty = false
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
	if opts.ExpectedParent != "" && br.CommitID != opts.ExpectedParent {
		return volume.Commit{}, volume.ErrConflict
	}
	now := time.Now().UTC()
	cid := volume.CommitID(m.nextID("commit"))
	c := volume.Commit{
		ID:        cid,
		VolumeID:  volID,
		ParentIDs: []volume.CommitID{br.CommitID},
		Message:   opts.Message,
		Author:    opts.Author,
		Usage:     br.Usage,
		CreatedAt: now,
	}
	m.commits[volID][cid] = c
	br.CommitID = cid
	br.Dirty = false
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
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.mergeErr != nil {
		return volume.MergeResult{}, m.mergeErr
	}
	if err := m.checkWriterLocked(volID, targetBranch, ""); err != nil {
		return volume.MergeResult{}, err
	}
	br, ok := m.branches[volID][targetBranch]
	if !ok {
		return volume.MergeResult{}, volume.ErrNotFound
	}
	if br.Dirty {
		return volume.MergeResult{}, volume.ErrDirtyWorkingTree
	}
	now := time.Now().UTC()
	cid := volume.CommitID(m.nextID("merge"))
	c := volume.Commit{
		ID:        cid,
		VolumeID:  volID,
		ParentIDs: []volume.CommitID{br.CommitID},
		Message:   opts.Message,
		Author:    opts.Author,
		CreatedAt: now,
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
		Kind: volume.KindRegular,
		Mode: mode,
		Size: int64(len(data)),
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
	for k, data := range m.files {
		if after, ok := strings.CutPrefix(k, prefix); ok {
			p := after
			if path == "/" || strings.HasPrefix(p, strings.TrimRight(path, "/")+"/") {
				entries = append(entries, volume.DirEntry{
					Name: filepath.Base(p),
					Kind: volume.KindRegular,
					Mode: m.fileModes[k],
					Size: int64(len(data)),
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

func (m *mockVolumeStore) ReadFileRange(_ context.Context, volID volume.VolumeID, ref, path string, off, length int64) ([]byte, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[string(volID)+":"+ref+":"+path]
	if !ok {
		return nil, 0, volume.ErrNotFound
	}
	total := int64(len(data))
	if off >= total || length == 0 {
		return []byte{}, total, nil
	}
	end := min(total, off+length)
	return slices.Clone(data[off:end]), total, nil
}

func (m *mockVolumeStore) WriteFile(ctx context.Context, volID volume.VolumeID, branch, path string, data []byte, opts volume.WritePathOptions) (volume.Branch, error) {
	return m.WriteFileStream(ctx, volID, branch, path, bytes.NewReader(data), opts)
}

func (m *mockVolumeStore) WriteFileStream(_ context.Context, volID volume.VolumeID, branch, path string, r io.Reader, opts volume.WritePathOptions) (volume.Branch, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return volume.Branch{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkWriterLocked(volID, branch, opts.MountID); err != nil {
		return volume.Branch{}, err
	}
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
	m.lastWrite.mountID = opts.MountID
	m.lastWrite.mkdirParents = opts.MkdirParents
	m.lastWrite.data = slices.Clone(data)

	now := time.Now().UTC()
	br.Dirty = true
	br.Usage.Bytes += int64(len(data))
	br.Usage.Files++
	br.UpdatedAt = now
	m.branches[volID][branch] = br
	return br, nil
}

func (m *mockVolumeStore) DeletePath(_ context.Context, volID volume.VolumeID, branch, path string, opts volume.DeletePathOptions) (volume.Branch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkWriterLocked(volID, branch, opts.MountID); err != nil {
		return volume.Branch{}, err
	}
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
	m.lastDelete = opts

	now := time.Now().UTC()
	br.Dirty = true
	br.Usage.Bytes = max(0, br.Usage.Bytes-int64(len(data)))
	br.Usage.Files = max(0, br.Usage.Files-1)
	br.UpdatedAt = now
	m.branches[volID][branch] = br
	return br, nil
}

func (m *mockVolumeStore) Mkdir(_ context.Context, volID volume.VolumeID, branch, _ string, mode uint32, mountID volume.MountID) (volume.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkWriterLocked(volID, branch, mountID); err != nil {
		return volume.Attr{}, err
	}
	if mode == 0 {
		mode = 0o755
	}
	return volume.Attr{Kind: volume.KindDir, Mode: mode}, nil
}

func (m *mockVolumeStore) Symlink(_ context.Context, volID volume.VolumeID, branch, _, target string, mountID volume.MountID) (volume.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkWriterLocked(volID, branch, mountID); err != nil {
		return volume.Attr{}, err
	}
	return volume.Attr{Kind: volume.KindSymlink, Mode: 0o777, SymlinkTarget: target}, nil
}

func (m *mockVolumeStore) Rename(_ context.Context, volID volume.VolumeID, branch, oldPath, newPath string, mountID volume.MountID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkWriterLocked(volID, branch, mountID); err != nil {
		return err
	}
	oldKey := string(volID) + ":" + branch + ":" + oldPath
	data, ok := m.files[oldKey]
	if !ok {
		return volume.ErrNotFound
	}
	newKey := string(volID) + ":" + branch + ":" + newPath
	m.files[newKey] = data
	m.fileModes[newKey] = m.fileModes[oldKey]
	delete(m.files, oldKey)
	delete(m.fileModes, oldKey)
	return nil
}

func (m *mockVolumeStore) SetAttr(_ context.Context, volID volume.VolumeID, branch, path string, opts volume.SetAttrOptions) (volume.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkWriterLocked(volID, branch, opts.MountID); err != nil {
		return volume.Attr{}, err
	}
	key := string(volID) + ":" + branch + ":" + path
	data, ok := m.files[key]
	if !ok {
		return volume.Attr{}, volume.ErrNotFound
	}
	if opts.Mode != nil {
		m.fileModes[key] = *opts.Mode
	}
	if opts.Size != nil && *opts.Size < int64(len(data)) {
		m.files[key] = data[:*opts.Size]
		data = m.files[key]
	}
	return volume.Attr{Kind: volume.KindRegular, Mode: m.fileModes[key], Size: int64(len(data))}, nil
}

func (m *mockVolumeStore) AcquireMount(_ context.Context, opts volume.AcquireMountOptions) (volume.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.volumes[opts.VolumeID]; !ok {
		return volume.Mount{}, volume.ErrNotFound
	}
	mode := opts.Mode
	if mode == "" {
		if opts.Branch != "" {
			mode = volume.MountModeRW
		} else {
			mode = volume.MountModeRO
		}
	}
	now := time.Now().UTC()
	if mode == volume.MountModeRW {
		for _, mt := range m.mounts[opts.VolumeID] {
			if mt.Branch == opts.Branch && mt.Mode == volume.MountModeRW && mt.ExpiresAt.After(now) {
				return volume.Mount{}, volume.ErrMountActive
			}
		}
	}
	ttl := opts.TTL
	if ttl == 0 {
		ttl = volume.DefaultMountTTL
	}
	mt := volume.Mount{
		ID:          volume.MountID(m.nextID("mnt")),
		VolumeID:    opts.VolumeID,
		Branch:      opts.Branch,
		CommitID:    opts.CommitID,
		Mode:        mode,
		Mountpoint:  opts.Mountpoint,
		CreatedAt:   now,
		HeartbeatAt: now,
		ExpiresAt:   now.Add(ttl),
	}
	m.mounts[opts.VolumeID] = append(m.mounts[opts.VolumeID], mt)
	return mt, nil
}

func (m *mockVolumeStore) HeartbeatMount(_ context.Context, volID volume.VolumeID, mountID volume.MountID, ttl time.Duration) (volume.Mount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ttl == 0 {
		ttl = volume.DefaultMountTTL
	}
	now := time.Now().UTC()
	for i := range m.mounts[volID] {
		if m.mounts[volID][i].ID == mountID {
			m.mounts[volID][i].HeartbeatAt = now
			m.mounts[volID][i].ExpiresAt = now.Add(ttl)
			return m.mounts[volID][i], nil
		}
	}
	return volume.Mount{}, volume.ErrNotFound
}

func (m *mockVolumeStore) ReleaseMount(_ context.Context, volID volume.VolumeID, mountID volume.MountID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := m.mounts[volID]
	for i := range list {
		if list[i].ID == mountID {
			m.mounts[volID] = append(list[:i], list[i+1:]...)
			return nil
		}
	}
	return nil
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
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if firstResp.Volume.Name != "data-vol-1" {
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
	if brFirst.Name != "main" || !brFirst.Dirty || brFirst.Usage.Bytes != int64(len(payload)) || brFirst.Usage.Files != 1 || brFirst.CommitID != secondResp.Commit.ID {
		t.Fatalf("WriteFile branch: %+v", brFirst)
	}
	if h.volumes.lastWrite.mode != 0o755 || !h.volumes.lastWrite.mkdirParents || !bytes.Equal(h.volumes.lastWrite.data, payload) {
		t.Fatalf("WriteFile recorded mode=%o mkdir=%v data=%v", h.volumes.lastWrite.mode, h.volumes.lastWrite.mkdirParents, h.volumes.lastWrite.data)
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

	part, total, err := h.tcpClient.ReadFileRange(ctx, volID, "main", "/dir/bin.dat", 4, 2)
	if err != nil || string(part) != "hi" || total != int64(len(payload)) {
		t.Fatalf("ReadFileRange: part=%q total=%d err=%v", string(part), total, err)
	}
	eofPart, eofTotal, err := h.tcpClient.ReadFileRange(ctx, volID, "main", "/dir/bin.dat", 100, 10)
	if err != nil || len(eofPart) != 0 || eofTotal != int64(len(payload)) {
		t.Fatalf("ReadFileRange EOF: part=%v total=%d err=%v", eofPart, eofTotal, err)
	}

	attr, err := h.tcpClient.StatPath(ctx, volID, "main", "/dir/bin.dat")
	if err != nil || attr.Mode != 0o755 || attr.Size != int64(len(payload)) || attr.Kind != "regular" {
		t.Fatalf("StatPath: %+v err=%v", attr, err)
	}
	entries, err := h.tcpClient.ReadDir(ctx, volID, "main", "/dir")
	if err != nil || len(entries) != 1 || entries[0].Name != "bin.dat" {
		t.Fatalf("ReadDir: %+v err=%v", entries, err)
	}

	if dAttr, err := h.tcpClient.Mkdir(ctx, volID, api.MkdirRequest{Branch: "main", Path: "/sub", Mode: 0o750}, ""); err != nil || dAttr.Kind != "dir" || dAttr.Mode != 0o750 {
		t.Fatalf("Mkdir: %+v err=%v", dAttr, err)
	}
	if sAttr, err := h.tcpClient.Symlink(ctx, volID, api.SymlinkRequest{Branch: "main", Path: "/link", Target: "/dir/bin.dat"}, ""); err != nil || sAttr.SymlinkTarget != "/dir/bin.dat" {
		t.Fatalf("Symlink: %+v err=%v", sAttr, err)
	}
	if err := h.tcpClient.Rename(ctx, volID, api.RenameRequest{Branch: "main", OldPath: "/dir/bin.dat", NewPath: "/dir/bin-renamed.dat"}, ""); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	newMode := uint32(0o600)
	if aAttr, err := h.tcpClient.SetAttr(ctx, volID, api.SetAttrRequest{Branch: "main", Path: "/dir/bin-renamed.dat", Mode: &newMode}, ""); err != nil || aAttr.Mode != 0o600 {
		t.Fatalf("SetAttr: %+v err=%v", aAttr, err)
	}

	cGot, err := h.tcpClient.GetCommit(ctx, volID, cFirst.ID)
	if err != nil || cGot.ID != cFirst.ID {
		t.Fatalf("GetCommit: %+v err=%v", cGot, err)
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
	commits, err := h.tcpClient.LogCommits(ctx, volID, "main", 2, 0)
	if err != nil || len(commits) == 0 {
		t.Fatalf("LogCommits: len=%d err=%v", len(commits), err)
	}

	h.volumes.diffEntries = []volume.DiffEntry{
		{Path: "/a.txt", Kind: volume.DiffAdd, NewKind: volume.KindRegular},
		{Path: "/b.txt", Kind: volume.DiffDelete, OldKind: volume.KindRegular},
	}
	diff, err := h.tcpClient.DiffVolume(ctx, volID, "feat/auth", "main", "/a.txt")
	if err != nil || len(diff) != 2 || diff[0].OldKind != "" || diff[0].NewKind != "regular" || diff[1].OldKind != "regular" || diff[1].NewKind != "" {
		t.Fatalf("DiffVolume: %+v err=%v", diff, err)
	}

	if _, err := h.tcpClient.MergeVolume(ctx, volID, api.MergeRequest{
		TargetBranch: "main",
		SourceRef:    "feat/auth",
	}); err != nil {
		t.Fatalf("MergeVolume: %v", err)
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

	mnt, err := h.tcpClient.AcquireMount(ctx, volID, api.AcquireMountRequest{
		Branch:     "main",
		Mode:       "rw",
		Mountpoint: "/mnt/work",
		TTL:        "30s",
	})
	if err != nil || mnt.ID == "" || mnt.Mountpoint != "/mnt/work" || mnt.Mode != "rw" {
		t.Fatalf("AcquireMount: %+v err=%v", mnt, err)
	}
	renewed, err := h.tcpClient.HeartbeatMount(ctx, volID, mnt.ID, api.HeartbeatMountRequest{TTL: "45s"})
	if err != nil || renewed.ID != mnt.ID {
		t.Fatalf("HeartbeatMount: %+v err=%v", renewed, err)
	}
	mounts, err := h.tcpClient.ListMounts(ctx, volID)
	if err != nil || len(mounts) != 1 {
		t.Fatalf("ListMounts: len=%d err=%v", len(mounts), err)
	}

	_, err = h.tcpClient.WriteFile(ctx, volID, "main", "/blocked", strings.NewReader("x"), client.PathWriteOptions{Mode: 0o644})
	var mountErr *client.APIError
	if !errors.As(err, &mountErr) || mountErr.StatusCode != http.StatusConflict || mountErr.Code != api.CodeMountActive {
		t.Fatalf("unmounted WriteFile during RW mount: expected 409 mount_active, got %v", err)
	}

	mkdirFalse := false
	if _, err := h.tcpClient.WriteFileStream(ctx, volID, "main", "/mounted.txt", strings.NewReader("via-fuse"), client.PathWriteOptions{
		Mode:         0o644,
		MountID:      mnt.ID,
		MkdirParents: &mkdirFalse,
	}); err != nil {
		t.Fatalf("WriteFileStream with MountID: %v", err)
	}
	if h.volumes.lastWrite.mountID != volume.MountID(mnt.ID) || h.volumes.lastWrite.mkdirParents {
		t.Fatalf("unexpected write opts: %+v", h.volumes.lastWrite)
	}

	if _, err := h.tcpClient.CommitVolume(ctx, volID, api.VolumeCommitRequest{Branch: "main", Message: "live-commit"}); err != nil {
		t.Fatalf("live CommitVolume during RW mount: %v", err)
	}

	if err := h.tcpClient.ReleaseMount(ctx, volID, mnt.ID); err != nil {
		t.Fatalf("ReleaseMount: %v", err)
	}

	delBr, err := h.tcpClient.DeletePath(ctx, volID, "main", "/dir/bin-renamed.dat", client.PathDeleteOptions{})
	if err != nil || !delBr.Dirty || delBr.Name != "main" {
		t.Fatalf("DeletePath after mount released: %+v err=%v", delBr, err)
	}
	if !h.volumes.lastDelete.Recursive {
		t.Fatalf("expected default DeletePath recursive=true")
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
		{"protected_branch", volume.ErrProtectedBranch, http.StatusForbidden, api.CodeForbidden},
		{"not_found_vol", volume.ErrNotFound, http.StatusNotFound, api.CodeNotFound},
		{"not_found_obj", objectstore.ErrNotFound, http.StatusNotFound, api.CodeNotFound},
		{"already_exists", volume.ErrAlreadyExists, http.StatusConflict, api.CodeAlreadyExists},
		{"conflict_error", &volume.ConflictError{Conflicts: []volume.Conflict{{Path: "/x", Reason: volume.ConflictBothAdded}}}, http.StatusConflict, api.CodeConflict},
		{"conflict_sentinel", volume.ErrConflict, http.StatusConflict, api.CodeConflict},
		{"dirty_working_tree", volume.ErrDirtyWorkingTree, http.StatusConflict, api.CodeConflict},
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
		ID:          "mnt-1",
		VolumeID:    "vol-1",
		Branch:      "main",
		CommitID:    "cmt-1",
		Mode:        volume.MountModeRO,
		Mountpoint:  "/mnt/ro",
		CreatedAt:   now,
		HeartbeatAt: now,
		ExpiresAt:   now.Add(time.Minute),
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

	objStore, err := objectstore.New(objectstore.Options{DataDir: tmpDir})
	if err != nil {
		t.Fatalf("objectstore.New: %v", err)
	}
	volStore, err := volume.New(ctx, volume.Options{
		DB:      pool,
		Objects: objStore,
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
	brWrite, err := cli.WriteFile(ctx, created.Volume.ID, "main", "/hello.txt", strings.NewReader("hello world"), client.PathWriteOptions{
		Mode: 0o644,
	})
	if err != nil || !brWrite.Dirty || brWrite.CommitID != created.Commit.ID || brWrite.Usage.Bytes == 0 || brWrite.Usage.Files == 0 {
		t.Fatalf("WriteFile PG: %+v err=%v", brWrite, err)
	}
	part, total, err := cli.ReadFileRange(ctx, created.Volume.ID, "main", "/hello.txt", 6, 5)
	if err != nil || string(part) != "world" || total != 11 {
		t.Fatalf("ReadFileRange PG = %q total=%d err=%v", string(part), total, err)
	}

	mnt, err := cli.AcquireMount(ctx, created.Volume.ID, api.AcquireMountRequest{
		Branch:     "main",
		Mode:       "rw",
		Mountpoint: "/mnt/pg",
		TTL:        "30s",
	})
	if err != nil || mnt.ID == "" {
		t.Fatalf("AcquireMount PG: %+v err=%v", mnt, err)
	}
	c1, err := cli.CommitVolume(ctx, created.Volume.ID, api.VolumeCommitRequest{
		Message: "live-init",
		Author:  "tester",
	})
	if err != nil || c1.ID == "" || c1.ID == created.Commit.ID || c1.Message != "live-init" {
		t.Fatalf("CommitVolume PG: %+v err=%v", c1, err)
	}
	if err := cli.ReleaseMount(ctx, created.Volume.ID, mnt.ID); err != nil {
		t.Fatalf("ReleaseMount PG: %v", err)
	}
	brCommitted, err := cli.GetBranch(ctx, created.Volume.ID, "main")
	if err != nil || brCommitted.Dirty || brCommitted.CommitID != c1.ID {
		t.Fatalf("GetBranch after commit PG: %+v err=%v", brCommitted, err)
	}

	delBr, err := cli.DeletePath(ctx, created.Volume.ID, "main", "/hello.txt", client.PathDeleteOptions{})
	if err != nil || !delBr.Dirty || delBr.CommitID != c1.ID {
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
