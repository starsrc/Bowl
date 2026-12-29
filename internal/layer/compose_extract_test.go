package layer

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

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

func (t *mockTree) mkdirAll(p string) {
	if p == "/" {
		return
	}
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	cur := ""
	for _, seg := range parts {
		if seg == "" {
			continue
		}
		cur += "/" + seg
		if _, ok := t.nodes[cur]; ok {
			continue
		}
		id := t.nextInode
		t.nextInode++
		t.nodes[cur] = &mockNode{
			Attr:    volume.Attr{Kind: volume.EntryKindDir, Mode: 0o755},
			InodeID: id,
		}
	}
}

func (t *mockTree) putFile(p, content string, mode uint32) {
	if idx := strings.LastIndex(p, "/"); idx > 0 {
		t.mkdirAll(p[:idx])
	}
	data := []byte(content)
	id := t.nextInode
	t.nextInode++
	t.nodes[p] = &mockNode{
		Attr: volume.Attr{
			Kind: volume.EntryKindRegular,
			Mode: mode,
			Size: int64(len(data)),
		},
		Data:    data,
		InodeID: id,
	}
}

func (t *mockTree) link(p, target string) {
	if idx := strings.LastIndex(p, "/"); idx > 0 {
		t.mkdirAll(p[:idx])
	}
	n := t.nodes[target]
	t.nodes[p] = &mockNode{
		Attr:          n.Attr,
		Data:          slices.Clone(n.Data),
		SymlinkTarget: n.SymlinkTarget,
		Xattrs:        cloneXattrs(n.Xattrs),
		InodeID:       n.InodeID,
	}
}

func (t *mockTree) remove(p string) {
	prefix := p + "/"
	for k := range t.nodes {
		if k == p || strings.HasPrefix(k, prefix) {
			delete(t.nodes, k)
		}
	}
}

type mockVolumeBackend struct {
	mu      sync.Mutex
	commits map[string]*mockTree
}

func newMockVolumeBackend() *mockVolumeBackend {
	return &mockVolumeBackend{
		commits: make(map[string]*mockTree),
	}
}

func (m *mockVolumeBackend) putCommit(volID volume.VolumeID, ref string, tree *mockTree) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.commits[string(volID)+":"+ref] = tree.clone()
}

func (m *mockVolumeBackend) ExportTree(_ context.Context, req ExportTreeRequest, visit func(ExportedEntry) error) (ExportTreeResult, error) {
	m.mu.Lock()
	target, ok := m.commits[string(req.VolumeID)+":"+req.Ref]
	if !ok {
		m.mu.Unlock()
		return ExportTreeResult{}, volume.ErrNotFound
	}
	target = target.clone()
	var base *mockTree
	if req.Mode == ExtractModeDiff {
		b, bok := m.commits[string(req.VolumeID)+":"+req.BaseRef]
		if !bok {
			m.mu.Unlock()
			return ExportTreeResult{}, volume.ErrNotFound
		}
		base = b.clone()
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
		CommitID:     "cmt_" + req.Ref,
		BaseCommitID: req.BaseRef,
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

func unpackArtifactFiles(t *testing.T, store *Store, rec ArtifactRecord, strategy ConflictStrategy) (map[string]string, []SanitizedEntry, UnpackSummary) {
	t.Helper()
	ctx := t.Context()
	if len(rec.LayerDigests) != 1 {
		t.Fatalf("expected 1 layer blob, got %d", len(rec.LayerDigests))
	}
	metaMap, err := store.GetBlobMeta(ctx, rec.LayerDigests)
	if err != nil {
		t.Fatalf("GetBlobMeta: %v", err)
	}
	meta := metaMap[rec.LayerDigests[0]]
	rc, err := store.Blobs().Open(ctx, rec.LayerDigests[0])
	if err != nil {
		t.Fatalf("Blobs.Open: %v", err)
	}
	defer rc.Close()

	files := make(map[string]string)
	var entries []SanitizedEntry
	opts := SanitizeOptionsForLayer(rec.Config.Kind, rec.Config.Prefix, rec.Config.Prefix, strategy)
	summary, err := StreamTar(ctx, rc, meta.MediaType, opts, func(entry SanitizedEntry, body io.Reader) error {
		entries = append(entries, entry)
		if body != nil {
			raw, err := io.ReadAll(body)
			if err != nil {
				return err
			}
			files[entry.Path] = string(raw)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("StreamTar: %v", err)
	}
	return files, entries, summary
}

func TestExtractModesAndPolicy(t *testing.T) {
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

	baseTree := newMockTree()
	baseTree.putFile("/lib/ld-musl-x86_64.so.1", "musl", 0o755)
	baseTree.putFile("/opt/bowl/tools/demo/bin/demo", "demo-v1", 0o755)
	baseTree.link("/opt/bowl/tools/demo/bin/demo-hard", "/opt/bowl/tools/demo/bin/demo")
	baseTree.putFile("/workspace/app/keep.txt", "keep", 0o644)
	baseTree.putFile("/workspace/app/drop.txt", "drop", 0o644)

	headTree := baseTree.clone()
	headTree.remove("/workspace/app/drop.txt")
	headTree.putFile("/workspace/app/added.txt", "added", 0o644)

	volID := volume.VolumeID("vol_01j9extracttest")
	volBackend.putCommit(volID, "base", baseTree)
	volBackend.putCommit(volID, "head", headTree)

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
	subFiles, subEntries, _ := unpackArtifactFiles(t, store, subRec, StrategyStrict)
	if subFiles["/opt/bowl/tools/demo/bin/demo"] != "demo-v1" {
		t.Fatalf("subpath extracted file mismatch: %+v", subFiles)
	}
	var sawHardlink bool
	for _, e := range subEntries {
		if e.Kind == TarEntryHardlink && e.Path == "/opt/bowl/tools/demo/bin/demo-hard" && e.LinkTarget == "/opt/bowl/tools/demo/bin/demo" {
			sawHardlink = true
		}
	}
	if !sawHardlink {
		t.Fatalf("subpath extract missing hardlink entry: %+v", subEntries)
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
	wholeFiles, _, wholeSummary := unpackArtifactFiles(t, store, wholeRec, "")
	if wholeSummary.DetectedABI != ABIMusl || wholeFiles["/workspace/app/keep.txt"] != "keep" {
		t.Fatalf("unexpected whole unpack: summary=%+v files=%+v", wholeSummary, wholeFiles)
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
	diffFiles, diffEntries, _ := unpackArtifactFiles(t, store, diffRec, StrategyPatch)
	if diffFiles["/workspace/app/added.txt"] != "added" {
		t.Fatalf("diff missing added.txt: %+v", diffFiles)
	}
	var sawWhiteout bool
	for _, e := range diffEntries {
		if e.Kind == TarEntryWhiteout && e.WhiteoutTarget == "/workspace/app/drop.txt" {
			sawWhiteout = true
		}
	}
	if !sawWhiteout {
		t.Fatalf("diff missing whiteout for /workspace/app/drop.txt: %+v", diffEntries)
	}

	suidTree := newMockTree()
	suidTree.putFile("/opt/bowl/tools/evil/su", "x", 0o4755)
	volBackend.putCommit(volID, "evil", suidTree)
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

func TestGetBlobMetaAndRecordDetectedABI(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	ociRec := addStandardOCIImage(
		t,
		store,
		"oci://ubuntu:24.04",
		"linux",
		"amd64",
		[]string{"PATH=/usr/bin:/bin"},
		"/",
		"",
		[][]PackEntry{
			{regEntry("/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2", "glibc-ld", 0o755)},
			{regEntry("/etc/hello", "world", 0o644)},
		},
	)
	if ociRec.DetectedABI != "" {
		t.Fatalf("expected cold OCI artifact DetectedABI empty, got %q", ociRec.DetectedABI)
	}

	emptyMeta, err := store.GetBlobMeta(ctx, nil)
	if err != nil || emptyMeta == nil || len(emptyMeta) != 0 {
		t.Fatalf("GetBlobMeta(nil) = (%+v, %v), want empty non-nil map", emptyMeta, err)
	}

	missingDigest := digest.FromBytes([]byte("does-not-exist"))
	metaMap, err := store.GetBlobMeta(ctx, []digest.Digest{
		ociRec.LayerDigests[0],
		ociRec.LayerDigests[0],
		ociRec.LayerDigests[1],
		missingDigest,
	})
	if err != nil {
		t.Fatalf("GetBlobMeta() error = %v", err)
	}
	if len(metaMap) != 2 {
		t.Fatalf("len(metaMap) = %d, want 2", len(metaMap))
	}
	b0 := metaMap[ociRec.LayerDigests[0]]
	if b0.Digest != ociRec.LayerDigests[0] || b0.MediaType != MediaTypeLayerTarZstd || b0.Size <= 0 || b0.DiffID == "" || b0.DetectedABI != "" || b0.CreatedAt.IsZero() {
		t.Fatalf("unexpected BlobRecord[0]: %+v", b0)
	}
	if _, ok := metaMap[missingDigest]; ok {
		t.Fatalf("missing digest unexpectedly present in metaMap")
	}

	if _, err := store.GetBlobMeta(nil, ociRec.LayerDigests); !errors.Is(err, ErrNilContext) {
		t.Fatalf("GetBlobMeta(nil ctx) = %v, want ErrNilContext", err)
	}
	if _, err := store.GetBlobMeta(ctx, []digest.Digest{"bad-digest"}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("GetBlobMeta(bad digest) = %v, want ErrInvalidInput", err)
	}

	if err := store.RecordDetectedABI(ctx, ociRec.LayerDigests[0], []digest.Digest{ociRec.Digest}, ABIGlibc); err != nil {
		t.Fatalf("RecordDetectedABI() error = %v", err)
	}

	metaAfter, err := store.GetBlobMeta(ctx, []digest.Digest{ociRec.LayerDigests[0]})
	if err != nil {
		t.Fatalf("GetBlobMeta(after) error = %v", err)
	}
	if metaAfter[ociRec.LayerDigests[0]].DetectedABI != ABIGlibc {
		t.Fatalf("blob DetectedABI = %q, want glibc", metaAfter[ociRec.LayerDigests[0]].DetectedABI)
	}
	if metaAfter[ociRec.LayerDigests[0]].DiffID != b0.DiffID {
		t.Fatalf("RecordDetectedABI clobbered DiffID: got %s want %s", metaAfter[ociRec.LayerDigests[0]].DiffID, b0.DiffID)
	}
	artAfter, err := store.Get(ctx, "oci://ubuntu:24.04")
	if err != nil || artAfter.DetectedABI != ABIGlibc {
		t.Fatalf("artifact DetectedABI = (%q, %v), want glibc", artAfter.DetectedABI, err)
	}

	if err := store.RecordDetectedABI(ctx, ociRec.LayerDigests[1], nil, ABIUnknown); err != nil {
		t.Fatalf("RecordDetectedABI(blob only) error = %v", err)
	}
	metaBlob1, err := store.GetBlobMeta(ctx, []digest.Digest{ociRec.LayerDigests[1]})
	if err != nil || metaBlob1[ociRec.LayerDigests[1]].DetectedABI != ABIUnknown {
		t.Fatalf("blob[1] DetectedABI = (%q, %v), want unknown", metaBlob1[ociRec.LayerDigests[1]].DetectedABI, err)
	}

	if err := store.RecordDetectedABI(ctx, "", []digest.Digest{ociRec.Digest}, ABIMusl); err != nil {
		t.Fatalf("RecordDetectedABI(artifact only) error = %v", err)
	}
	artMusl, err := store.Get(ctx, ociRec.Digest.String())
	if err != nil || artMusl.DetectedABI != ABIMusl {
		t.Fatalf("artifact DetectedABI after override = (%q, %v), want musl", artMusl.DetectedABI, err)
	}

	if err := store.RecordDetectedABI(nil, ociRec.LayerDigests[0], nil, ABIGlibc); !errors.Is(err, ErrNilContext) {
		t.Fatalf("RecordDetectedABI(nil ctx) = %v, want ErrNilContext", err)
	}
	if err := store.RecordDetectedABI(ctx, ociRec.LayerDigests[0], nil, ABIAny); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RecordDetectedABI(ABIAny) = %v, want ErrInvalidInput", err)
	}
	if err := store.RecordDetectedABI(ctx, "bad", nil, ABIGlibc); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RecordDetectedABI(bad blob digest) = %v, want ErrInvalidInput", err)
	}
	if err := store.RecordDetectedABI(ctx, "", []digest.Digest{"bad"}, ABIGlibc); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("RecordDetectedABI(bad art digest) = %v, want ErrInvalidInput", err)
	}
}

func TestPruneUnreferencedArtifactsAndBlobs(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	keepRec := addBowlArtifact(t, store, "local://keep:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "keep",
		Version: "1.0",
		Prefix:  "/workspace/keep",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/keep/a.txt", "keep-me", 0o644),
	})

	dropRec := addBowlArtifact(t, store, "local://drop:1.0", Config{
		Schema:  SchemaVersion,
		Kind:    KindData,
		Name:    "drop",
		Version: "1.0",
		Prefix:  "/workspace/drop",
		Compat:  Compat{OS: "any", Arch: "any", ABI: ABIAny},
	}, []PackEntry{
		regEntry("/workspace/drop/b.txt", "drop-me", 0o644),
	})

	if err := store.Delete(ctx, "local://drop:1.0"); err != nil {
		t.Fatalf("Delete(ref) error = %v", err)
	}

	res, err := store.Prune(ctx, PruneOptions{})
	if err != nil {
		t.Fatalf("Prune() error = %v", err)
	}
	if res.DeletedArtifacts != 1 || res.DeletedBlobs != 3 || res.ReclaimedBytes <= 0 {
		t.Fatalf("unexpected Prune result: %+v", res)
	}

	if _, err := store.Get(ctx, dropRec.Digest.String()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dropped artifact still found: %v", err)
	}
	if got, err := store.Get(ctx, keepRec.Digest.String()); err != nil || got.Digest != keepRec.Digest {
		t.Fatalf("kept artifact missing after Prune: (%+v, %v)", got, err)
	}
	if exists, err := store.Blobs().Exists(ctx, keepRec.LayerDigests[0]); err != nil || !exists {
		t.Fatalf("kept layer blob missing after Prune: (%v, %v)", exists, err)
	}
	if exists, err := store.Blobs().Exists(ctx, dropRec.LayerDigests[0]); err != nil || exists {
		t.Fatalf("dropped layer blob still present after Prune: (%v, %v)", exists, err)
	}
}
