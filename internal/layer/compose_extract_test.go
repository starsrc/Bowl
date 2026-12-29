package layer

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/pg/pgtest"
	"github.com/starsrc/bowl/internal/volume"
)

type mockNode struct {
	Attr          volume.Attr
	Data          []byte
	SymlinkTarget string
	Xattrs        map[string][]byte
	InodeID       uint64
}

type mockTree struct {
	nodes     map[string]*mockNode
	nextInode uint64
}

func newMockTree() *mockTree {
	return &mockTree{
		nodes: map[string]*mockNode{
			"/": {
				Attr:    volume.Attr{Kind: volume.EntryKindDir, Mode: 0o755},
				InodeID: 1,
			},
		},
		nextInode: 2,
	}
}

func (t *mockTree) clone() *mockTree {
	cp := &mockTree{
		nodes:     make(map[string]*mockNode, len(t.nodes)),
		nextInode: t.nextInode,
	}
	for k, n := range t.nodes {
		cp.nodes[k] = &mockNode{
			Attr:          n.Attr,
			Data:          slices.Clone(n.Data),
			SymlinkTarget: n.SymlinkTarget,
			Xattrs:        cloneXattrs(n.Xattrs),
			InodeID:       n.InodeID,
		}
	}
	return cp
}

func (t *mockTree) usage() volume.Usage {
	var u volume.Usage
	for p, n := range t.nodes {
		if p == "/" {
			continue
		}
		u.Files++
		if n.Attr.Kind == volume.EntryKindRegular {
			u.Bytes += int64(len(n.Data))
		}
	}
	return u
}

type mockTreeWriter struct {
	tree *mockTree
}

func (w *mockTreeWriter) Stat(_ context.Context, p string) (volume.Attr, bool, error) {
	n, ok := w.tree.nodes[p]
	if !ok {
		return volume.Attr{}, false, nil
	}
	return n.Attr, true, nil
}

func (w *mockTreeWriter) MkdirAll(_ context.Context, p string, mode, uid, gid uint32) error {
	if p == "/" {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	cur := ""
	for _, seg := range parts {
		if seg == "" {
			continue
		}
		cur += "/" + seg
		if existing, ok := w.tree.nodes[cur]; ok {
			if existing.Attr.Kind != volume.EntryKindDir {
				return fmt.Errorf("%w: %s is not dir", volume.ErrInvalidInput, cur)
			}
			continue
		}
		id := w.tree.nextInode
		w.tree.nextInode++
		w.tree.nodes[cur] = &mockNode{
			Attr:    volume.Attr{Kind: volume.EntryKindDir, Mode: mode, UID: uid, GID: gid},
			InodeID: id,
		}
	}
	return nil
}

func (w *mockTreeWriter) Mkdir(_ context.Context, p string, meta EntryMeta) error {
	if existing, ok := w.tree.nodes[p]; ok && existing.Attr.Kind == volume.EntryKindDir {
		existing.Attr.Mode = meta.Mode
		existing.Attr.UID = meta.UID
		existing.Attr.GID = meta.GID
		if meta.Mtime != nil {
			existing.Attr.Mtime = *meta.Mtime
		}
		if len(meta.Xattrs) > 0 {
			existing.Xattrs = cloneXattrs(meta.Xattrs)
		}
		return nil
	}
	id := w.tree.nextInode
	w.tree.nextInode++
	attr := volume.Attr{Kind: volume.EntryKindDir, Mode: meta.Mode, UID: meta.UID, GID: meta.GID}
	if meta.Mtime != nil {
		attr.Mtime = *meta.Mtime
	}
	w.tree.nodes[p] = &mockNode{Attr: attr, Xattrs: cloneXattrs(meta.Xattrs), InodeID: id}
	return nil
}

func (w *mockTreeWriter) WriteFile(_ context.Context, p string, r io.Reader, size int64, meta EntryMeta) error {
	var data []byte
	if r != nil && size > 0 {
		var err error
		data, err = io.ReadAll(io.LimitReader(r, size))
		if err != nil {
			return err
		}
	}
	id := w.tree.nextInode
	w.tree.nextInode++
	attr := volume.Attr{
		Kind: volume.EntryKindRegular,
		Mode: meta.Mode,
		UID:  meta.UID,
		GID:  meta.GID,
		Size: int64(len(data)),
	}
	if meta.Mtime != nil {
		attr.Mtime = *meta.Mtime
	}
	w.tree.nodes[p] = &mockNode{
		Attr:    attr,
		Data:    data,
		Xattrs:  cloneXattrs(meta.Xattrs),
		InodeID: id,
	}
	return nil
}

func (w *mockTreeWriter) Symlink(_ context.Context, p, target string, meta EntryMeta) error {
	id := w.tree.nextInode
	w.tree.nextInode++
	attr := volume.Attr{Kind: volume.EntryKindSymlink, Mode: meta.Mode, UID: meta.UID, GID: meta.GID}
	if meta.Mtime != nil {
		attr.Mtime = *meta.Mtime
	}
	w.tree.nodes[p] = &mockNode{
		Attr:          attr,
		SymlinkTarget: target,
		Xattrs:        cloneXattrs(meta.Xattrs),
		InodeID:       id,
	}
	return nil
}

func (w *mockTreeWriter) Mknod(_ context.Context, p string, kind volume.EntryKind, meta EntryMeta) error {
	id := w.tree.nextInode
	w.tree.nextInode++
	attr := volume.Attr{Kind: kind, Mode: meta.Mode, UID: meta.UID, GID: meta.GID, Rdev: meta.Rdev}
	if meta.Mtime != nil {
		attr.Mtime = *meta.Mtime
	}
	w.tree.nodes[p] = &mockNode{Attr: attr, Xattrs: cloneXattrs(meta.Xattrs), InodeID: id}
	return nil
}

func (w *mockTreeWriter) Link(_ context.Context, p, targetPath string) error {
	target, ok := w.tree.nodes[targetPath]
	if !ok {
		return volume.ErrNotFound
	}
	w.tree.nodes[p] = &mockNode{
		Attr:          target.Attr,
		Data:          slices.Clone(target.Data),
		SymlinkTarget: target.SymlinkTarget,
		Xattrs:        cloneXattrs(target.Xattrs),
		InodeID:       target.InodeID,
	}
	return nil
}

func (w *mockTreeWriter) Remove(_ context.Context, p string) error {
	prefix := p + "/"
	for k := range w.tree.nodes {
		if k == p || strings.HasPrefix(k, prefix) {
			delete(w.tree.nodes, k)
		}
	}
	return nil
}

func (w *mockTreeWriter) ClearDir(_ context.Context, p string) error {
	prefix := p + "/"
	if p == "/" {
		prefix = "/"
	}
	for k := range w.tree.nodes {
		if k == p {
			continue
		}
		if strings.HasPrefix(k, prefix) {
			delete(w.tree.nodes, k)
		}
	}
	return nil
}

func (w *mockTreeWriter) Flush(_ context.Context) error {
	return nil
}

type mockVolumeBackend struct {
	mu               sync.Mutex
	trees            map[volume.TreeID]*mockTree
	commits          map[string]volume.TreeID
	reclaimed        []volume.TreeID
	materializeCalls atomic.Int64
	materializeDelay time.Duration
	seq              atomic.Int64
}

func newMockVolumeBackend() *mockVolumeBackend {
	return &mockVolumeBackend{
		trees:   make(map[volume.TreeID]*mockTree),
		commits: make(map[string]volume.TreeID),
	}
}

func (m *mockVolumeBackend) putCommit(volID volume.VolumeID, ref string, treeID volume.TreeID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commits[string(volID)+":"+ref] = treeID
}

func (m *mockVolumeBackend) getTree(treeID volume.TreeID) *mockTree {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.trees[treeID]
}

func (m *mockVolumeBackend) MaterializeTree(ctx context.Context, baseTreeID volume.TreeID, apply func(w TreeWriter) error) (volume.TreeID, volume.Usage, error) {
	m.materializeCalls.Add(1)
	if m.materializeDelay > 0 {
		select {
		case <-time.After(m.materializeDelay):
		case <-ctx.Done():
			return "", volume.Usage{}, ctx.Err()
		}
	}

	m.mu.Lock()
	var working *mockTree
	if baseTreeID == "" {
		working = newMockTree()
	} else {
		base, ok := m.trees[baseTreeID]
		if !ok {
			m.mu.Unlock()
			return "", volume.Usage{}, volume.ErrNotFound
		}
		working = base.clone()
	}
	m.mu.Unlock()

	if err := apply(&mockTreeWriter{tree: working}); err != nil {
		return "", volume.Usage{}, err
	}

	id := volume.TreeID(fmt.Sprintf("tree_%04d", m.seq.Add(1)))
	m.mu.Lock()
	m.trees[id] = working
	m.mu.Unlock()
	return id, working.usage(), nil
}

func (m *mockVolumeBackend) ReclaimCachedTree(_ context.Context, treeID volume.TreeID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reclaimed = append(m.reclaimed, treeID)
	delete(m.trees, treeID)
	return nil
}

func (m *mockVolumeBackend) ExportTree(_ context.Context, req ExportTreeRequest, visit func(ExportedEntry) error) (ExportTreeResult, error) {
	m.mu.Lock()
	targetID, ok := m.commits[string(req.VolumeID)+":"+req.Ref]
	if !ok {
		m.mu.Unlock()
		return ExportTreeResult{}, volume.ErrNotFound
	}
	target := m.trees[targetID].clone()
	var base *mockTree
	var baseID volume.TreeID
	if req.Mode == ExtractModeDiff {
		var bok bool
		baseID, bok = m.commits[string(req.VolumeID)+":"+req.BaseRef]
		if !bok {
			m.mu.Unlock()
			return ExportTreeResult{}, volume.ErrNotFound
		}
		base = m.trees[baseID].clone()
	}
	m.mu.Unlock()

	switch req.Mode {
	case ExtractModeWhole:
		if err := visitMockSubtree(target, "/", visit); err != nil {
			return ExportTreeResult{}, err
		}
	case ExtractModeSubpath:
		if _, exists := target.nodes[req.Subpath]; !exists {
			return ExportTreeResult{}, volume.ErrNotFound
		}
		if err := visitMockSubtree(target, req.Subpath, visit); err != nil {
			return ExportTreeResult{}, err
		}
	case ExtractModeDiff:
		scope := req.Subpath
		if scope == "" {
			scope = "/"
		}
		allPaths := make(map[string]struct{})
		for p := range base.nodes {
			if p != "/" && hasPathPrefix(p, scope) {
				allPaths[p] = struct{}{}
			}
		}
		for p := range target.nodes {
			if p != "/" && hasPathPrefix(p, scope) {
				allPaths[p] = struct{}{}
			}
		}
		sorted := make([]string, 0, len(allPaths))
		for p := range allPaths {
			sorted = append(sorted, p)
		}
		slices.Sort(sorted)
		for _, p := range sorted {
			bn, inBase := base.nodes[p]
			tn, inTarget := target.nodes[p]
			if inBase && !inTarget {
				if err := visit(ExportedEntry{Path: p, Whiteout: true}); err != nil {
					return ExportTreeResult{}, err
				}
				continue
			}
			if !inTarget {
				continue
			}
			if inBase && bn.Attr.Kind == tn.Attr.Kind && bytes.Equal(bn.Data, tn.Data) && bn.SymlinkTarget == tn.SymlinkTarget && bn.Attr.Mode == tn.Attr.Mode {
				continue
			}
			if err := visitMockNode(p, tn, "", visit); err != nil {
				return ExportTreeResult{}, err
			}
		}
	}
	return ExportTreeResult{
		CommitID:     "cmt_" + string(targetID),
		BaseCommitID: string(baseID),
	}, nil
}

func visitMockSubtree(tree *mockTree, scope string, visit func(ExportedEntry) error) error {
	paths := make([]string, 0, len(tree.nodes))
	for p := range tree.nodes {
		if p == "/" {
			continue
		}
		if hasPathPrefix(p, scope) {
			paths = append(paths, p)
		}
	}
	slices.SortFunc(paths, cmp.Compare[string])
	seenInode := make(map[uint64]string)
	for _, p := range paths {
		n := tree.nodes[p]
		var hardlink string
		if n.Attr.Kind == volume.EntryKindRegular {
			if first, ok := seenInode[n.InodeID]; ok {
				hardlink = first
			} else {
				seenInode[n.InodeID] = p
			}
		}
		if err := visitMockNode(p, n, hardlink, visit); err != nil {
			return err
		}
	}
	return nil
}

func visitMockNode(p string, n *mockNode, hardlink string, visit func(ExportedEntry) error) error {
	dataCopy := slices.Clone(n.Data)
	ee := ExportedEntry{
		Path:          p,
		Attr:          n.Attr,
		SymlinkTarget: n.SymlinkTarget,
		HardlinkPath:  hardlink,
		Xattrs:        cloneXattrs(n.Xattrs),
	}
	if n.Attr.Kind == volume.EntryKindRegular && hardlink == "" {
		ee.Open = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(dataCopy)), nil
		}
	}
	return visit(ee)
}

func cloneXattrs(in map[string][]byte) map[string][]byte {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string][]byte, len(in))
	for k, v := range in {
		out[k] = slices.Clone(v)
	}
	return out
}

func regEntry(p string, data string, mode uint32) PackEntry {
	b := []byte(data)
	return PackEntry{
		Path: p,
		Kind: TarEntryRegular,
		Mode: mode,
		Size: int64(len(b)),
		Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b)), nil },
	}
}

func addStandardOCIImage(
	t *testing.T,
	store *Store,
	ref string,
	osName string,
	arch string,
	env []string,
	workdir string,
	user string,
	layerEntrySets [][]PackEntry,
) ArtifactRecord {
	t.Helper()
	ctx := t.Context()
	blobs := store.Blobs()

	layerDescs := make([]ocispec.Descriptor, len(layerEntrySets))
	diffIDs := make([]digest.Digest, len(layerEntrySets))
	for i, entries := range layerEntrySets {
		var buf bytes.Buffer
		diffID, err := WriteDeterministicTar(ctx, &buf, "zstd", entries)
		if err != nil {
			t.Fatalf("WriteDeterministicTar(%d): %v", i, err)
		}
		desc, err := blobs.PutBytes(ctx, MediaTypeLayerTarZstd, buf.Bytes())
		if err != nil {
			t.Fatalf("PutBytes(layer %d): %v", i, err)
		}
		layerDescs[i] = desc
		diffIDs[i] = diffID
	}

	img := ocispec.Image{
		Platform: ocispec.Platform{OS: osName, Architecture: arch},
		Config: ocispec.ImageConfig{
			Env:        env,
			WorkingDir: workdir,
			User:       user,
		},
		RootFS: ocispec.RootFS{
			Type:    "layers",
			DiffIDs: diffIDs,
		},
	}
	cfgRaw, err := json.Marshal(img)
	if err != nil {
		t.Fatalf("marshal img config: %v", err)
	}
	cfgDesc, err := blobs.PutBytes(ctx, MediaTypeOCIImageConfig, cfgRaw)
	if err != nil {
		t.Fatalf("PutBytes(img config): %v", err)
	}
	manifest := ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageManifest,
		Config:    cfgDesc,
		Layers:    layerDescs,
	}
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	manifestDesc, err := blobs.PutBytes(ctx, MediaTypeOCIImageManifest, manifestRaw)
	if err != nil {
		t.Fatalf("PutBytes(manifest): %v", err)
	}
	name, ver := splitRefFallback(ref)
	parsed, err := ParseManifestFromBlobs(ctx, blobs, manifestDesc, name, ver)
	if err != nil {
		t.Fatalf("ParseManifestFromBlobs: %v", err)
	}
	rec, err := store.RecordArtifact(ctx, parsed, ref, "", nil)
	if err != nil {
		t.Fatalf("RecordArtifact: %v", err)
	}
	return rec
}

func addBowlArtifact(t *testing.T, store *Store, ref string, cfg Config, entries []PackEntry) ArtifactRecord {
	t.Helper()
	ctx := t.Context()
	var buf bytes.Buffer
	diffID, err := WriteDeterministicTar(ctx, &buf, "zstd", entries)
	if err != nil {
		t.Fatalf("WriteDeterministicTar(%s): %v", ref, err)
	}
	layerDesc, err := store.Blobs().PutBytes(ctx, MediaTypeLayerTarZstd, buf.Bytes())
	if err != nil {
		t.Fatalf("PutBytes(%s): %v", ref, err)
	}
	packed, err := PackArtifactManifest(ctx, store.Blobs(), cfg, []ocispec.Descriptor{layerDesc}, nil)
	if err != nil {
		t.Fatalf("PackArtifactManifest(%s): %v", ref, err)
	}
	parsed := ParsedArtifact{
		ManifestDigest:  packed.ManifestDesc.Digest,
		ManifestSize:    packed.ManifestDesc.Size,
		MediaType:       MediaTypeOCIImageManifest,
		ArtifactType:    MediaTypeBowlLayerArtifact,
		ConfigDigest:    packed.ConfigDesc.Digest,
		ConfigMediaType: MediaTypeBowlLayerConfig,
		Config:          packed.Config,
		Layers:          packed.Layers,
		Annotations:     packed.Manifest.Annotations,
	}
	rec, err := store.RecordArtifact(ctx, parsed, ref, "", map[digest.Digest]digest.Digest{
		layerDesc.Digest: diffID,
	})
	if err != nil {
		t.Fatalf("RecordArtifact(%s): %v", ref, err)
	}
	return rec
}

func TestComposeLongestPrefixCacheRuntimeAndWhiteouts(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	volBackend := newMockVolumeBackend()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
		Volumes: volBackend,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	addStandardOCIImage(
		t,
		store,
		"oci://ubuntu:24.04",
		"linux",
		"amd64",
		[]string{"PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"},
		"/workspace",
		"1000:1000",
		[][]PackEntry{
			{
				regEntry("/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2", "glibc-ld", 0o755),
				regEntry("/etc/old.conf", "remove-me", 0o644),
				regEntry("/etc/conf.d/a.conf", "old-a", 0o644),
				regEntry("/usr/bin/orig", "bin-data", 0o755),
				{Path: "/usr/bin/hard", Kind: TarEntryHardlink, LinkTarget: "/usr/bin/orig"},
			},
			{
				{Path: "/etc/old.conf", Kind: TarEntryWhiteout},
				{Path: "/etc/conf.d", Kind: TarEntryOpaqueDir},
				regEntry("/etc/conf.d/b.conf", "new-b", 0o644),
			},
		},
	)

	addBowlArtifact(t, store, "local://uv:0.6.12", Config{
		Schema:  SchemaVersion,
		Kind:    KindTool,
		Name:    "uv",
		Version: "0.6.12",
		Prefix:  "/opt/bowl/tools/uv",
		Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIStatic},
		Runtime: &RuntimeConfig{
			Path: []string{"/opt/bowl/tools/uv/bin"},
			Env:  map[string]string{"UV_CACHE_DIR": "/tmp/uv"},
		},
	}, []PackEntry{
		regEntry("/opt/bowl/tools/uv/bin/uv", "uv-bin", 0o755),
		{Path: "/opt/bowl/tools/uv/bin/uvx", Kind: TarEntrySymlink, Mode: 0o777, LinkTarget: "uv"},
	})

	addBowlArtifact(t, store, "local://python:3.12", Config{
		Schema:  SchemaVersion,
		Kind:    KindTool,
		Name:    "python",
		Version: "3.12",
		Prefix:  "/opt/bowl/tools/python",
		Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIGlibc},
		Runtime: &RuntimeConfig{
			Path: []string{"/opt/bowl/tools/python/bin"},
			Env:  map[string]string{"PYTHONUNBUFFERED": "1"},
		},
	}, []PackEntry{
		regEntry("/opt/bowl/tools/python/bin/python3", "py-bin", 0o755),
	})

	addBowlArtifact(t, store, "local://skills:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "skills",
		Version: "1.0",
		Prefix:  "/workspace/skills",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/skills/SKILL.md", "skill-doc", 0o644),
	})

	res1, err := store.Compose(ctx, ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []LayerMount{
			{Ref: "local://uv:0.6.12"},
			{Ref: "local://skills:1.0", MountPath: "/workspace/custom-skills"},
		},
	})
	if err != nil {
		t.Fatalf("Compose(1) error = %v", err)
	}
	if res1.CacheHit || res1.DetectedABI != ABIGlibc {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if got := volBackend.materializeCalls.Load(); got != 2 {
		t.Fatalf("materializeCalls after Compose(1) = %d, want 2 (rootfs checkpoint + stack top)", got)
	}

	tree1 := volBackend.getTree(res1.TreeID)
	if _, ok := tree1.nodes["/etc/old.conf"]; ok {
		t.Fatalf("whiteout failed to remove /etc/old.conf")
	}
	if _, ok := tree1.nodes["/etc/conf.d/a.conf"]; ok {
		t.Fatalf("opaque dir failed to clear /etc/conf.d/a.conf")
	}
	if string(tree1.nodes["/etc/conf.d/b.conf"].Data) != "new-b" {
		t.Fatalf("expected /etc/conf.d/b.conf == new-b")
	}
	if string(tree1.nodes["/usr/bin/hard"].Data) != "bin-data" {
		t.Fatalf("expected hardlink /usr/bin/hard == bin-data")
	}
	if string(tree1.nodes["/opt/bowl/tools/uv/bin/uv"].Data) != "uv-bin" {
		t.Fatalf("expected uv binary")
	}
	if tree1.nodes["/opt/bowl/tools/uv/bin/uvx"].SymlinkTarget != "uv" {
		t.Fatalf("expected uvx symlink")
	}
	if string(tree1.nodes["/workspace/custom-skills/SKILL.md"].Data) != "skill-doc" {
		t.Fatalf("expected remapped data file")
	}
	wantPath := []string{"/opt/bowl/tools/uv/bin", "/usr/local/bin", "/usr/bin", "/bin"}
	if !slices.Equal(res1.Runtime.Path, wantPath) {
		t.Fatalf("runtime.Path = %v, want %v", res1.Runtime.Path, wantPath)
	}

	res2, err := store.Compose(ctx, ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []LayerMount{
			{Ref: "local://python:3.12"},
		},
	})
	if err != nil {
		t.Fatalf("Compose(2) error = %v", err)
	}
	if res2.CacheHit || res2.HitPrefixLen != 2 {
		t.Fatalf("Compose(2) expected partial prefix hit of length 2 (rootfs blobs), got %+v", res2)
	}
	if got := volBackend.materializeCalls.Load(); got != 3 {
		t.Fatalf("materializeCalls after Compose(2) = %d, want 3 (reused rootfs checkpoint)", got)
	}

	res3, err := store.Compose(ctx, ComposeSpec{
		Rootfs: "oci://ubuntu:24.04",
		Layers: []LayerMount{
			{Ref: "local://uv:0.6.12"},
			{Ref: "local://skills:1.0", MountPath: "/workspace/custom-skills"},
		},
		EnvOverrides: map[string]string{"UV_CACHE_DIR": "/custom/cache"},
	})
	if err != nil {
		t.Fatalf("Compose(3) error = %v", err)
	}
	if !res3.CacheHit || res3.TreeID != res1.TreeID {
		t.Fatalf("Compose(3) expected full hit returning %s, got %+v", res1.TreeID, res3)
	}
	if res3.Runtime.Env["UV_CACHE_DIR"] != "/custom/cache" {
		t.Fatalf("EnvOverrides not applied on cache hit: %+v", res3.Runtime.Env)
	}
	if got := volBackend.materializeCalls.Load(); got != 3 {
		t.Fatalf("materializeCalls after full hit = %d, want 3", got)
	}

	pruneRes, err := store.Prune(ctx, PruneOptions{KeepComposeEntries: 1})
	if err != nil {
		t.Fatalf("Prune(KeepComposeEntries: 1) error = %v", err)
	}
	if pruneRes.EvictedComposeEntries != 2 {
		t.Fatalf("EvictedComposeEntries = %d, want 2", pruneRes.EvictedComposeEntries)
	}
	volBackend.mu.Lock()
	reclaimedCount := len(volBackend.reclaimed)
	volBackend.mu.Unlock()
	if reclaimedCount != 2 {
		t.Fatalf("ReclaimCachedTree calls = %d, want 2", reclaimedCount)
	}
}

func TestComposeColdCacheRootfsABIGate(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	volBackend := newMockVolumeBackend()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
		Volumes: volBackend,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	addStandardOCIImage(
		t,
		store,
		"oci://alpine:3.21",
		"linux",
		"amd64",
		[]string{"PATH=/usr/local/bin:/usr/bin:/bin"},
		"/",
		"",
		[][]PackEntry{
			{regEntry("/lib/ld-musl-x86_64.so.1", "musl-ld", 0o755)},
		},
	)

	addBowlArtifact(t, store, "local://glibc-tool:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindTool,
		Name:    "glibc-tool",
		Version: "1.0",
		Prefix:  "/opt/bowl/tools/glibc-tool",
		Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIGlibc},
	}, []PackEntry{
		regEntry("/opt/bowl/tools/glibc-tool/bin/app", "elf", 0o755),
	})

	addBowlArtifact(t, store, "local://static-tool:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindTool,
		Name:    "static-tool",
		Version: "1.0",
		Prefix:  "/opt/bowl/tools/static-tool",
		Compat:  Compat{OS: "linux", Arch: "amd64", ABI: ABIStatic},
	}, []PackEntry{
		regEntry("/opt/bowl/tools/static-tool/bin/app", "static-elf", 0o755),
	})

	if _, err := store.Compose(ctx, ComposeSpec{
		Rootfs: "oci://alpine:3.21",
		Layers: []LayerMount{{Ref: "local://glibc-tool:1.0"}},
	}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("Compose(alpine + glibc-tool) = %v, want ErrIncompatible", err)
	}
	if got := volBackend.materializeCalls.Load(); got != 1 {
		t.Fatalf("materializeCalls = %d, want 1 (only rootfs checkpoint materialized before ABI gate)", got)
	}

	alpineRec, err := store.Get(ctx, "oci://alpine:3.21")
	if err != nil || alpineRec.DetectedABI != ABIMusl {
		t.Fatalf("alpine DetectedABI = (%q, %v), want musl", alpineRec.DetectedABI, err)
	}

	res, err := store.Compose(ctx, ComposeSpec{
		Rootfs: "oci://alpine:3.21",
		Layers: []LayerMount{{Ref: "local://static-tool:1.0"}},
	})
	if err != nil {
		t.Fatalf("Compose(alpine + static-tool) error = %v", err)
	}
	if res.HitPrefixLen != 1 {
		t.Fatalf("expected reuse of cached alpine checkpoint (HitPrefixLen=1), got %+v", res)
	}
	if got := volBackend.materializeCalls.Load(); got != 2 {
		t.Fatalf("materializeCalls = %d, want 2", got)
	}
}

func TestComposeSingleflightConcurrency(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	volBackend := newMockVolumeBackend()
	volBackend.materializeDelay = 40 * time.Millisecond

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
		Volumes: volBackend,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	addBowlArtifact(t, store, "local://data:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "data",
		Version: "1.0",
		Prefix:  "/workspace/data",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/data/file.txt", "concurrent", 0o644),
	})

	const workers = 6
	results := make([]ComposeResult, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = store.Compose(ctx, ComposeSpec{
				Layers: []LayerMount{{Ref: "local://data:1.0"}},
			})
		}(i)
	}
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d err = %v", i, errs[i])
		}
		if results[i].TreeID != results[0].TreeID {
			t.Fatalf("worker %d TreeID = %s != %s", i, results[i].TreeID, results[0].TreeID)
		}
	}
	if got := volBackend.materializeCalls.Load(); got != 1 {
		t.Fatalf("singleflight materializeCalls = %d, want 1", got)
	}
}

func TestComposeConflictStrategiesAndExtractModes(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	volBackend := newMockVolumeBackend()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
		Volumes: volBackend,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	addBowlArtifact(t, store, "local://base-data:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "base-data",
		Version: "1.0",
		Prefix:  "/workspace/app",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/app/config.txt", "v1", 0o644),
		regEntry("/workspace/app/remove.txt", "gone", 0o644),
	})

	addBowlArtifact(t, store, "local://upper-data:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "upper-data",
		Version: "1.0",
		Prefix:  "/workspace/app",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/app/config.txt", "v2", 0o644),
	})

	if _, err := store.Compose(ctx, ComposeSpec{
		Layers: []LayerMount{
			{Ref: "local://base-data:1.0"},
			{Ref: "local://upper-data:1.0", Strategy: StrategyStrict},
		},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("strict collision err = %v, want ErrConflict", err)
	}

	overRes, err := store.Compose(ctx, ComposeSpec{
		Layers: []LayerMount{
			{Ref: "local://base-data:1.0"},
			{Ref: "local://upper-data:1.0", Strategy: StrategyOverwrite},
		},
	})
	if err != nil {
		t.Fatalf("overwrite compose error = %v", err)
	}
	if string(volBackend.getTree(overRes.TreeID).nodes["/workspace/app/config.txt"].Data) != "v2" {
		t.Fatalf("overwrite did not update config.txt")
	}

	baseTreeID, _, err := volBackend.MaterializeTree(ctx, "", func(w TreeWriter) error {
		if err := w.MkdirAll(ctx, "/lib", 0o755, 0, 0); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/lib/ld-musl-x86_64.so.1", strings.NewReader("musl"), 4, EntryMeta{Mode: 0o755}); err != nil {
			return err
		}
		if err := w.MkdirAll(ctx, "/opt/bowl/tools/demo/bin", 0o755, 0, 0); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/opt/bowl/tools/demo/bin/demo", strings.NewReader("demo-v1"), 7, EntryMeta{Mode: 0o755}); err != nil {
			return err
		}
		if err := w.MkdirAll(ctx, "/workspace/app", 0o755, 0, 0); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/workspace/app/keep.txt", strings.NewReader("keep"), 4, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		return w.WriteFile(ctx, "/workspace/app/drop.txt", strings.NewReader("drop"), 4, EntryMeta{Mode: 0o644})
	})
	if err != nil {
		t.Fatalf("seed base tree: %v", err)
	}

	targetTreeID, _, err := volBackend.MaterializeTree(ctx, baseTreeID, func(w TreeWriter) error {
		if err := w.Remove(ctx, "/workspace/app/drop.txt"); err != nil {
			return err
		}
		return w.WriteFile(ctx, "/workspace/app/added.txt", strings.NewReader("added"), 5, EntryMeta{Mode: 0o644})
	})
	if err != nil {
		t.Fatalf("seed target tree: %v", err)
	}

	volID := volume.VolumeID("vol_01j9extracttest")
	volBackend.putCommit(volID, "base", baseTreeID)
	volBackend.putCommit(volID, "head", targetTreeID)

	subRec, err := store.Extract(ctx, ExtractOptions{
		VolumeID: volID,
		Ref:      "head",
		Mode:     ExtractModeSubpath,
		Subpath:  "/opt/bowl/tools/demo",
		Name:     "demo",
		Version:  "1.0.0",
		Compat:   Compat{OS: "linux", Arch: "amd64", ABI: ABIStatic},
		Runtime:  &RuntimeConfig{Path: []string{"/opt/bowl/tools/demo/bin"}},
	})
	if err != nil {
		t.Fatalf("Extract(subpath) error = %v", err)
	}
	if subRec.Config.Kind != KindTool || subRec.Config.Provenance == nil || subRec.Config.Provenance.ExtractMode != ExtractModeSubpath {
		t.Fatalf("unexpected subpath extract record: %+v", subRec)
	}

	wholeRec, err := store.Extract(ctx, ExtractOptions{
		VolumeID: volID,
		Ref:      "base",
		Mode:     ExtractModeWhole,
		Name:     "myrootfs",
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("Extract(whole) error = %v", err)
	}
	if wholeRec.Config.Kind != KindRootfs || wholeRec.DetectedABI != ABIMusl {
		t.Fatalf("unexpected whole extract record: %+v", wholeRec)
	}

	diffRec, err := store.Extract(ctx, ExtractOptions{
		VolumeID: volID,
		Ref:      "head",
		BaseRef:  "base",
		Mode:     ExtractModeDiff,
		Subpath:  "/workspace/app",
		Name:     "app-patch",
		Version:  "1.0.0",
	})
	if err != nil {
		t.Fatalf("Extract(diff) error = %v", err)
	}
	if diffRec.Config.Kind != KindData || diffRec.Config.Prefix != "/workspace/app" {
		t.Fatalf("unexpected diff extract record: %+v", diffRec)
	}

	roundtrip, err := store.Compose(ctx, ComposeSpec{
		Rootfs: "local://myrootfs:1.0.0",
		Layers: []LayerMount{
			{Ref: "local://app-patch:1.0.0", Strategy: StrategyPatch},
		},
	})
	if err != nil {
		t.Fatalf("Compose(whole + diff patch) error = %v", err)
	}
	rtTree := volBackend.getTree(roundtrip.TreeID)
	if _, exists := rtTree.nodes["/workspace/app/drop.txt"]; exists {
		t.Fatalf("diff patch failed to delete /workspace/app/drop.txt")
	}
	if string(rtTree.nodes["/workspace/app/added.txt"].Data) != "added" {
		t.Fatalf("diff patch missing /workspace/app/added.txt")
	}
	if string(rtTree.nodes["/workspace/app/keep.txt"].Data) != "keep" {
		t.Fatalf("diff patch lost /workspace/app/keep.txt")
	}

	suidTreeID, _, err := volBackend.MaterializeTree(ctx, "", func(w TreeWriter) error {
		if err := w.MkdirAll(ctx, "/opt/bowl/tools/evil", 0o755, 0, 0); err != nil {
			return err
		}
		return w.WriteFile(ctx, "/opt/bowl/tools/evil/su", strings.NewReader("x"), 1, EntryMeta{Mode: 0o4755})
	})
	if err != nil {
		t.Fatalf("seed suid tree: %v", err)
	}
	volBackend.putCommit(volID, "evil", suidTreeID)
	if _, err := store.Extract(ctx, ExtractOptions{
		VolumeID: volID,
		Ref:      "evil",
		Mode:     ExtractModeSubpath,
		Subpath:  "/opt/bowl/tools/evil",
		Name:     "evil",
		Version:  "1.0.0",
		Compat:   Compat{OS: "linux", Arch: "amd64", ABI: ABIStatic},
	}); !errors.Is(err, ErrPolicyViolation) {
		t.Fatalf("Extract(setuid tool) = %v, want ErrPolicyViolation", err)
	}
}
