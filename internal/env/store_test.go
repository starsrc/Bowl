package env_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg/pgtest"
)

type fakeLayerStore struct {
	mu          sync.Mutex
	artifacts   map[digest.Digest]layer.ArtifactRecord
	refs        map[string]digest.Digest
	blobs       map[digest.Digest][]byte
	blobMeta    map[digest.Digest]env.BlobMeta
	openCounts  map[digest.Digest]int
	abiRecorded []abiRecordCall
}

type abiRecordCall struct {
	blob      digest.Digest
	artifacts []digest.Digest
	abi       layer.ABI
}

func newFakeLayerStore() *fakeLayerStore {
	return &fakeLayerStore{
		artifacts:  make(map[digest.Digest]layer.ArtifactRecord),
		refs:       make(map[string]digest.Digest),
		blobs:      make(map[digest.Digest][]byte),
		blobMeta:   make(map[digest.Digest]env.BlobMeta),
		openCounts: make(map[digest.Digest]int),
	}
}

func (f *fakeLayerStore) addTarBlob(t *testing.T, entries []layer.PackEntry) (digest.Digest, env.BlobMeta) {
	t.Helper()
	var buf bytes.Buffer
	diffID, err := layer.WriteDeterministicTar(t.Context(), &buf, "zstd", entries)
	if err != nil {
		t.Fatalf("WriteDeterministicTar() error = %v", err)
	}
	raw := buf.Bytes()
	dgst := digest.FromBytes(raw)
	meta := env.BlobMeta{
		Digest:    dgst,
		MediaType: layer.MediaTypeLayerTarZstd,
		Size:      int64(len(raw)),
		DiffID:    diffID,
	}
	f.mu.Lock()
	f.blobs[dgst] = raw
	f.blobMeta[dgst] = meta
	f.mu.Unlock()
	return dgst, meta
}

func (f *fakeLayerStore) addArtifact(t *testing.T, ref string, cfg layer.Config, layerDigests []digest.Digest, detectedABI layer.ABI) layer.ArtifactRecord {
	t.Helper()
	if err := layer.ValidateConfig(&cfg); err != nil {
		t.Fatalf("ValidateConfig(%s) error = %v", ref, err)
	}
	var seed strings.Builder
	seed.WriteString(cfg.Name)
	seed.WriteString(":")
	seed.WriteString(cfg.Version)
	seed.WriteString(":")
	seed.WriteString(cfg.Prefix)
	for _, ld := range layerDigests {
		seed.WriteString(":")
		seed.WriteString(ld.String())
	}
	artDigest := digest.FromString(seed.String())

	var rt layer.RuntimeConfig
	if cfg.Runtime != nil {
		rt = *cfg.Runtime
	}
	rec := layer.ArtifactRecord{
		Digest:       artDigest,
		MediaType:    layer.MediaTypeOCIImageManifest,
		ArtifactType: layer.MediaTypeBowlLayerArtifact,
		Config:       cfg,
		Runtime:      rt,
		LayerDigests: layerDigests,
		DetectedABI:  detectedABI,
	}
	f.mu.Lock()
	f.artifacts[artDigest] = rec
	if ref != "" {
		f.refs[ref] = artDigest
	}
	f.mu.Unlock()
	return rec
}

func (f *fakeLayerStore) tag(ref string, dgst digest.Digest) {
	f.mu.Lock()
	f.refs[ref] = dgst
	f.mu.Unlock()
}

func (f *fakeLayerStore) openCount(dgst digest.Digest) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.openCounts[dgst]
}

func (f *fakeLayerStore) Get(_ context.Context, refOrDigest string) (layer.ArtifactRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.HasPrefix(refOrDigest, "sha256:") {
		rec, ok := f.artifacts[digest.Digest(refOrDigest)]
		if !ok {
			return layer.ArtifactRecord{}, layer.ErrNotFound
		}
		return rec, nil
	}
	dgst, ok := f.refs[refOrDigest]
	if !ok {
		return layer.ArtifactRecord{}, layer.ErrNotFound
	}
	return f.artifacts[dgst], nil
}

func (f *fakeLayerStore) GetBlobMeta(_ context.Context, digests []digest.Digest) (map[digest.Digest]env.BlobMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[digest.Digest]env.BlobMeta, len(digests))
	for _, d := range digests {
		if m, ok := f.blobMeta[d]; ok {
			out[d] = m
		}
	}
	return out, nil
}

func (f *fakeLayerStore) RecordDetectedABI(_ context.Context, blobDigest digest.Digest, artifactDigests []digest.Digest, abi layer.ABI) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.abiRecorded = append(f.abiRecorded, abiRecordCall{
		blob:      blobDigest,
		artifacts: append([]digest.Digest(nil), artifactDigests...),
		abi:       abi,
	})
	if m, ok := f.blobMeta[blobDigest]; ok {
		m.DetectedABI = abi
		f.blobMeta[blobDigest] = m
	}
	for _, ad := range artifactDigests {
		if a, ok := f.artifacts[ad]; ok {
			a.DetectedABI = abi
			f.artifacts[ad] = a
		}
	}
	return nil
}

func (f *fakeLayerStore) OpenBlob(_ context.Context, dgst digest.Digest) (io.ReadCloser, error) {
	f.mu.Lock()
	raw, ok := f.blobs[dgst]
	if ok {
		f.openCounts[dgst]++
	}
	f.mu.Unlock()
	if !ok {
		return nil, layer.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (f *fakeLayerStore) BlobSize(_ context.Context, dgst digest.Digest) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, ok := f.blobs[dgst]
	if !ok {
		return 0, layer.ErrNotFound
	}
	return int64(len(raw)), nil
}

func regularEntry(p string, content []byte, mode uint32, xattrs map[string][]byte) layer.PackEntry {
	data := append([]byte(nil), content...)
	return layer.PackEntry{
		Path:    p,
		Kind:    layer.TarEntryRegular,
		Mode:    mode,
		Size:    int64(len(data)),
		ModTime: time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC),
		Xattrs:  xattrs,
		Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(data)), nil
		},
	}
}

type testHarness struct {
	pool       *pgxpool.Pool
	objectsDir string
	objects    *objectstore.Store
	layers     *fakeLayerStore
	store      *env.Store
	now        *atomic.Int64
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	objectsDir := filepath.Join(t.TempDir(), "objects")
	objects, err := objectstore.New(ctx, objectstore.Options{DataDir: objectsDir})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	layers := newFakeLayerStore()
	nowNs := &atomic.Int64{}
	nowNs.Store(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC).UnixNano())

	store, err := env.New(ctx, env.Options{
		DB:              pool,
		Objects:         objects,
		Layers:          layers,
		CacheDir:        filepath.Join(t.TempDir(), "cache"),
		MaxCachedImages: 4,
		Now: func() time.Time {
			return time.Unix(0, nowNs.Load()).UTC()
		},
	})
	if err != nil {
		t.Fatalf("env.New() error = %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close() error = %v", err)
		}
	})
	return &testHarness{
		pool:       pool,
		objectsDir: objectsDir,
		objects:    objects,
		layers:     layers,
		store:      store,
		now:        nowNs,
	}
}

func (h *testHarness) advance(d time.Duration) {
	h.now.Add(int64(d))
}

func (h *testHarness) countRows(t *testing.T, table string) int64 {
	t.Helper()
	var n int64
	if err := h.pool.QueryRow(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func (h *testHarness) countObjectFiles(t *testing.T) int {
	t.Helper()
	root := filepath.Join(h.objectsDir, "objects")
	count := 0
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			count++
		}
		return nil
	})
	return count
}

type ext4Inspector struct {
	r  io.ReaderAt
	sb ext4meta.Superblock
	gd []ext4meta.GroupDesc
}

func inspectExt4(t *testing.T, r io.ReaderAt) *ext4Inspector {
	t.Helper()
	sbBuf := make([]byte, ext4meta.SuperblockSize)
	if _, err := r.ReadAt(sbBuf, ext4meta.SuperblockOffset); err != nil {
		t.Fatalf("read superblock: %v", err)
	}
	sb, err := ext4meta.DecodeSuperblock(sbBuf)
	if err != nil {
		t.Fatalf("decode superblock: %v", err)
	}
	numGroups := (uint64(sb.BlocksCount) + uint64(sb.BlocksPerGroup) - 1) / uint64(sb.BlocksPerGroup)
	gdtRaw := make([]byte, numGroups*ext4meta.GroupDescSize)
	if _, err := r.ReadAt(gdtRaw, ext4meta.BlockSize); err != nil {
		t.Fatalf("read gdt: %v", err)
	}
	gds := make([]ext4meta.GroupDesc, numGroups)
	for i := range numGroups {
		gds[i], err = ext4meta.DecodeGroupDesc(gdtRaw[i*ext4meta.GroupDescSize : (i+1)*ext4meta.GroupDescSize])
		if err != nil {
			t.Fatalf("decode gd %d: %v", i, err)
		}
	}
	return &ext4Inspector{r: r, sb: sb, gd: gds}
}

func (ins *ext4Inspector) readBlock(t *testing.T, lba uint64) []byte {
	t.Helper()
	blk := make([]byte, ext4meta.BlockSize)
	if _, err := ins.r.ReadAt(blk, int64(lba)*ext4meta.BlockSize); err != nil {
		t.Fatalf("readBlock(%d): %v", lba, err)
	}
	return blk
}

func (ins *ext4Inspector) readInode(t *testing.T, ino uint32) ext4meta.RawInode {
	t.Helper()
	gIdx := (ino - 1) / ins.sb.InodesPerGroup
	local := (ino - 1) % ins.sb.InodesPerGroup
	off := int64(ins.gd[gIdx].InodeTable())*ext4meta.BlockSize + int64(local)*int64(ins.sb.InodeSize)
	buf := make([]byte, ins.sb.InodeSize)
	if _, err := ins.r.ReadAt(buf, off); err != nil {
		t.Fatalf("readInode(%d): %v", ino, err)
	}
	raw, err := ext4meta.DecodeInode(buf)
	if err != nil {
		t.Fatalf("DecodeInode(%d): %v", ino, err)
	}
	return raw
}

func (ins *ext4Inspector) collectLeaves(t *testing.T, block []byte) []ext4meta.ExtentLeaf {
	t.Helper()
	hdr, err := ext4meta.DecodeExtentHeader(block[:ext4meta.ExtentHeaderSize])
	if err != nil {
		t.Fatalf("DecodeExtentHeader: %v", err)
	}
	if hdr.Depth == 0 {
		out := make([]ext4meta.ExtentLeaf, 0, hdr.Entries)
		for i := range hdr.Entries {
			off := ext4meta.ExtentHeaderSize + int(i)*ext4meta.ExtentEntrySize
			lf, err := ext4meta.DecodeExtentLeaf(block[off : off+ext4meta.ExtentEntrySize])
			if err != nil {
				t.Fatalf("DecodeExtentLeaf: %v", err)
			}
			out = append(out, lf)
		}
		return out
	}
	var out []ext4meta.ExtentLeaf
	for i := range hdr.Entries {
		off := ext4meta.ExtentHeaderSize + int(i)*ext4meta.ExtentEntrySize
		idx, err := ext4meta.DecodeExtentIndex(block[off : off+ext4meta.ExtentEntrySize])
		if err != nil {
			t.Fatalf("DecodeExtentIndex: %v", err)
		}
		child := ins.readBlock(t, idx.LeafBlock)
		out = append(out, ins.collectLeaves(t, child)...)
	}
	return out
}

func (ins *ext4Inspector) readInodeData(t *testing.T, raw ext4meta.RawInode) []byte {
	t.Helper()
	if raw.Size == 0 {
		return nil
	}
	if ext4meta.ModeToKind(raw.Mode) == ext4meta.KindSymlink && raw.Size <= ext4meta.FastSymlinkMaxLen {
		return append([]byte(nil), raw.Block[:raw.Size]...)
	}
	leaves := ins.collectLeaves(t, raw.Block[:])
	out := make([]byte, raw.Size)
	for _, lf := range leaves {
		for b := range uint64(lf.Length) {
			blk := ins.readBlock(t, lf.PhysicalBlock+b)
			dstOff := (uint64(lf.LogicalBlock) + b) * ext4meta.BlockSize
			if dstOff >= raw.Size {
				break
			}
			copy(out[dstOff:], blk)
		}
	}
	return out
}

func (ins *ext4Inspector) lookup(t *testing.T, p string) (uint32, ext4meta.RawInode, bool) {
	t.Helper()
	cleaned := path.Clean(p)
	curIno := ext4meta.RootIno
	cur := ins.readInode(t, curIno)
	if cleaned == "/" {
		return curIno, cur, true
	}
	for seg := range strings.SplitSeq(strings.TrimPrefix(cleaned, "/"), "/") {
		if seg == "" {
			continue
		}
		if ext4meta.ModeToKind(cur.Mode) != ext4meta.KindDir {
			return 0, ext4meta.RawInode{}, false
		}
		dirBytes := ins.readInodeData(t, cur)
		found := uint32(0)
		for off := 0; off < len(dirBytes); off += ext4meta.BlockSize {
			entries, err := ext4meta.ParseDirBlock(dirBytes[off : off+ext4meta.BlockSize])
			if err != nil {
				t.Fatalf("ParseDirBlock(%s): %v", p, err)
			}
			for _, e := range entries {
				if e.Name == seg {
					found = e.Inode
					break
				}
			}
			if found != 0 {
				break
			}
		}
		if found == 0 {
			return 0, ext4meta.RawInode{}, false
		}
		curIno = found
		cur = ins.readInode(t, curIno)
	}
	return curIno, cur, true
}

func (ins *ext4Inspector) readXattrs(t *testing.T, raw ext4meta.RawInode) map[string][]byte {
	t.Helper()
	if raw.FileACLLo != 0 {
		x, err := ext4meta.ParseExternalXattrBlock(ins.readBlock(t, uint64(raw.FileACLLo)))
		if err != nil {
			t.Fatalf("ParseExternalXattrBlock: %v", err)
		}
		return x
	}
	x, err := ext4meta.ParseInlineXattrs(raw.InlineBody)
	if err != nil {
		t.Fatalf("ParseInlineXattrs: %v", err)
	}
	return x
}

func TestRecipeLifecycleAndVersioning(t *testing.T) {
	h := newTestHarness(t)
	ctx := t.Context()

	rootfsBlob1, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/etc/version", []byte("v1"), 0o644, nil),
	})
	rootfsBlob2, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/etc/version", []byte("v2"), 0o644, nil),
	})
	toolBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/opt/bowl/tools/rg/bin/rg", []byte("ripgrep-bin"), 0o755, nil),
	})

	rootfsV1 := h.layers.addArtifact(t, "alpine:latest", layer.Config{
		Schema:  layer.SchemaVersion,
		Kind:    layer.KindRootfs,
		Name:    "alpine",
		Version: "3.20",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIMusl},
		Runtime: &layer.RuntimeConfig{
			Workdir: "/work",
			Env:     map[string]string{"LANG": "C.UTF-8"},
		},
	}, []digest.Digest{rootfsBlob1}, layer.ABIMusl)

	rootfsV2 := h.layers.addArtifact(t, "alpine:3.21", layer.Config{
		Schema:  layer.SchemaVersion,
		Kind:    layer.KindRootfs,
		Name:    "alpine",
		Version: "3.21",
		Prefix:  "/",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIMusl},
	}, []digest.Digest{rootfsBlob2}, layer.ABIMusl)

	h.layers.addArtifact(t, "tool/rg:14", layer.Config{
		Schema:  layer.SchemaVersion,
		Kind:    layer.KindTool,
		Name:    "rg",
		Version: "14.0",
		Prefix:  "/opt/bowl/tools/rg",
		Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIStatic},
		Runtime: &layer.RuntimeConfig{
			Path: []string{"/opt/bowl/tools/rg/bin"},
			Env:  map[string]string{"RG_HOME": "/opt/bowl/tools/rg"},
		},
	}, []digest.Digest{toolBlob}, "")

	rec, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{
		Name:        "dev-box",
		Description: "development environment",
	})
	if err != nil {
		t.Fatalf("CreateRecipe() error = %v", err)
	}
	if rec.ID == "" || rec.LatestVersion != 0 || rec.ActiveVersion != 0 {
		t.Fatalf("unexpected created recipe: %+v", rec)
	}
	if _, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: "dev-box"}); !errors.Is(err, env.ErrAlreadyExists) {
		t.Errorf("duplicate CreateRecipe error = %v, want ErrAlreadyExists", err)
	}

	byID, err := h.store.GetRecipe(ctx, string(rec.ID))
	if err != nil || byID.Name != "dev-box" {
		t.Fatalf("GetRecipe(id) = (%+v, %v)", byID, err)
	}
	byName, err := h.store.GetRecipe(ctx, "dev-box")
	if err != nil || byName.ID != rec.ID {
		t.Fatalf("GetRecipe(name) = (%+v, %v)", byName, err)
	}

	v1, err := h.store.PublishVersion(ctx, "dev-box", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "alpine:latest",
			Layers: []layer.LayerMount{{Ref: "tool/rg:14"}},
			EnvOverrides: map[string]string{
				"FOO": "bar",
			},
		},
		Message: "initial",
		Author:  "alice",
	})
	if err != nil {
		t.Fatalf("PublishVersion(v1) error = %v", err)
	}
	if v1.Version != 1 || v1.StackDigest == "" || len(v1.ArtifactDigests) != 2 || v1.ArtifactDigests[0] != rootfsV1.Digest {
		t.Fatalf("unexpected v1: %+v", v1)
	}
	if v1.Runtime.Workdir != "/work" || v1.Runtime.Env["FOO"] != "bar" || v1.Runtime.Env["RG_HOME"] != "/opt/bowl/tools/rg" {
		t.Errorf("merged runtime mismatch: %+v", v1.Runtime)
	}
	if len(v1.Runtime.Path) == 0 || v1.Runtime.Path[0] != "/opt/bowl/tools/rg/bin" {
		t.Errorf("expected tool PATH prepended, got %v", v1.Runtime.Path)
	}

	h.layers.tag("alpine:latest", rootfsV2.Digest)
	v2, err := h.store.PublishVersion(ctx, string(rec.ID), env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "alpine:latest",
			Layers: []layer.LayerMount{{Ref: "tool/rg:14"}},
		},
		Activate: false,
		Message:  "upgrade alpine",
	})
	if err != nil {
		t.Fatalf("PublishVersion(v2) error = %v", err)
	}
	if v2.Version != 2 || v2.ArtifactDigests[0] != rootfsV2.Digest || v2.StackDigest == v1.StackDigest {
		t.Fatalf("unexpected v2: %+v", v2)
	}

	gotActive, err := h.store.GetVersion(ctx, "dev-box", 0)
	if err != nil || gotActive.Version != 1 {
		t.Fatalf("GetVersion(active) = (%+v, %v), want v1", gotActive, err)
	}

	imgV1, err := h.store.OpenReadOnlyImage(ctx, "dev-box", 1)
	if err != nil {
		t.Fatalf("OpenReadOnlyImage(v1) error = %v", err)
	}
	defer imgV1.Release()
	ins1 := inspectExt4(t, imgV1)
	_, verInode, ok := ins1.lookup(t, "/etc/version")
	if !ok {
		t.Fatalf("/etc/version missing in v1")
	}
	if got := string(ins1.readInodeData(t, verInode)); got != "v1" {
		t.Errorf("v1 /etc/version = %q, want %q (must use pinned artifact digest)", got, "v1")
	}

	updated, err := h.store.SetActiveVersion(ctx, "dev-box", 2)
	if err != nil || updated.ActiveVersion != 2 || updated.LatestVersion != 2 {
		t.Fatalf("SetActiveVersion(2) = (%+v, %v)", updated, err)
	}
	if _, err := h.store.SetActiveVersion(ctx, "dev-box", 99); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("SetActiveVersion(99) error = %v, want ErrNotFound", err)
	}
	rolledBack, err := h.store.SetActiveVersion(ctx, "dev-box", 1)
	if err != nil || rolledBack.ActiveVersion != 1 {
		t.Fatalf("SetActiveVersion(1) rollback = (%+v, %v)", rolledBack, err)
	}

	versions, err := h.store.ListVersions(ctx, "dev-box")
	if err != nil || len(versions) != 2 {
		t.Fatalf("ListVersions() = (%d, %v), want 2", len(versions), err)
	}
	recipes, err := h.store.ListRecipes(ctx)
	if err != nil || len(recipes) != 1 {
		t.Fatalf("ListRecipes() = (%d, %v), want 1", len(recipes), err)
	}

	if err := h.store.DeleteRecipe(ctx, "dev-box"); err != nil {
		t.Fatalf("DeleteRecipe() error = %v", err)
	}
	if _, err := h.store.GetRecipe(ctx, "dev-box"); !errors.Is(err, env.ErrNotFound) {
		t.Errorf("GetRecipe after delete = %v, want ErrNotFound", err)
	}
}

func TestPerBlobDedupUnpackAndInMemoryMerge(t *testing.T) {
	h := newTestHarness(t)
	ctx := t.Context()

	largePayload := bytes.Repeat([]byte("bowl-rootfs-payload-line\n"), 512)

	baseBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		{Path: "/etc", Kind: layer.TarEntryDir, Mode: 0o755},
		regularEntry("/etc/keep.txt", []byte("keep-me"), 0o644, map[string][]byte{"user.tag": []byte("base")}),
		regularEntry("/etc/obsolete.txt", []byte("gone"), 0o644, nil),
		regularEntry("/etc/large.bin", largePayload, 0o644, nil),
		{Path: "/etc/large-link.bin", Kind: layer.TarEntryHardlink, LinkTarget: "/etc/large.bin"},
		{Path: "/etc/link.sym", Kind: layer.TarEntrySymlink, Mode: 0o777, LinkTarget: "keep.txt"},
		{Path: "/var/tmp", Kind: layer.TarEntryDir, Mode: 0o755},
		regularEntry("/var/tmp/stale.txt", []byte("stale"), 0o644, nil),
	})
	patchRootfsBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		{Path: "/etc/obsolete.txt", Kind: layer.TarEntryWhiteout},
		{Path: "/var/tmp", Kind: layer.TarEntryOpaqueDir},
		regularEntry("/var/tmp/clean.txt", []byte("clean"), 0o644, nil),
	})
	dataBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		{Path: "/data", Kind: layer.TarEntryDir, Mode: 0o755},
		regularEntry("/data/hello.txt", []byte("hello-from-data"), 0o644, nil),
	})

	h.layers.addArtifact(t, "base:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindRootfs, Name: "base", Version: "1", Prefix: "/",
		Compat: layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, []digest.Digest{baseBlob, patchRootfsBlob}, layer.ABIGlibc)

	h.layers.addArtifact(t, "data:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindData, Name: "data", Version: "1", Prefix: "/data",
		Compat: layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
	}, []digest.Digest{dataBlob}, "")

	if _, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: "r1"}); err != nil {
		t.Fatalf("CreateRecipe(r1) error = %v", err)
	}
	if _, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: "r2"}); err != nil {
		t.Fatalf("CreateRecipe(r2) error = %v", err)
	}
	if _, err := h.store.PublishVersion(ctx, "r1", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "base:1",
			Layers: []layer.LayerMount{{Ref: "data:1", MountPath: "/mnt/one", Strategy: layer.StrategyStrict}},
		},
	}); err != nil {
		t.Fatalf("PublishVersion(r1) error = %v", err)
	}
	if _, err := h.store.PublishVersion(ctx, "r2", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "base:1",
			Layers: []layer.LayerMount{{Ref: "data:1", MountPath: "/mnt/two", Strategy: layer.StrategyStrict}},
		},
	}); err != nil {
		t.Fatalf("PublishVersion(r2) error = %v", err)
	}

	var wg sync.WaitGroup
	prepResults := make([]env.PreparedImage, 4)
	prepErrs := make([]error, 4)
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			prepResults[idx], prepErrs[idx] = h.store.PrepareImage(ctx, "r1", 1)
		}(i)
	}
	wg.Wait()
	for i, e := range prepErrs {
		if e != nil {
			t.Fatalf("concurrent PrepareImage[%d] error = %v", i, e)
		}
	}

	hit, err := h.store.PrepareImage(ctx, "r1", 1)
	if err != nil || !hit.CacheHit {
		t.Fatalf("second PrepareImage(r1) = (%+v, %v), want CacheHit=true", hit, err)
	}

	prep2, err := h.store.PrepareImage(ctx, "r2", 1)
	if err != nil || prep2.CacheHit {
		t.Fatalf("PrepareImage(r2) = (%+v, %v), want CacheHit=false", prep2, err)
	}
	for name, dgst := range map[string]digest.Digest{
		"baseBlob":        baseBlob,
		"patchRootfsBlob": patchRootfsBlob,
		"dataBlob":        dataBlob,
	} {
		if got := h.layers.openCount(dgst); got != 1 {
			t.Errorf("blob %s opened %d times across 2 recipes & 4 concurrent callers, want 1", name, got)
		}
	}

	img1, err := h.store.OpenReadOnlyImage(ctx, "r1", 1)
	if err != nil {
		t.Fatalf("OpenReadOnlyImage(r1) error = %v", err)
	}
	defer img1.Release()

	ins1 := inspectExt4(t, img1)
	if _, _, ok := ins1.lookup(t, "/etc/obsolete.txt"); ok {
		t.Errorf("/etc/obsolete.txt should be deleted by whiteout")
	}
	if _, _, ok := ins1.lookup(t, "/var/tmp/stale.txt"); ok {
		t.Errorf("/var/tmp/stale.txt should be cleared by opaque dir")
	}
	if _, cleanIno, ok := ins1.lookup(t, "/var/tmp/clean.txt"); !ok || string(ins1.readInodeData(t, cleanIno)) != "clean" {
		t.Errorf("/var/tmp/clean.txt mismatch")
	}
	if _, keepIno, ok := ins1.lookup(t, "/etc/keep.txt"); !ok {
		t.Fatalf("/etc/keep.txt missing")
	} else {
		if string(ins1.readInodeData(t, keepIno)) != "keep-me" {
			t.Errorf("/etc/keep.txt content mismatch")
		}
		xattrs := ins1.readXattrs(t, keepIno)
		if string(xattrs["user.tag"]) != "base" {
			t.Errorf("/etc/keep.txt xattr user.tag = %q, want base", string(xattrs["user.tag"]))
		}
	}
	largeInoNum, largeIno, ok := ins1.lookup(t, "/etc/large.bin")
	largeLinkNum, _, ok2 := ins1.lookup(t, "/etc/large-link.bin")
	if !ok || !ok2 || largeInoNum != largeLinkNum || largeIno.LinksCount != 2 {
		t.Fatalf("hardlink /etc/large.bin (%d) & /etc/large-link.bin (%d) mismatch (nlink=%d)", largeInoNum, largeLinkNum, largeIno.LinksCount)
	}
	if !bytes.Equal(ins1.readInodeData(t, largeIno), largePayload) {
		t.Errorf("/etc/large.bin bytes mismatch")
	}
	if _, symIno, ok := ins1.lookup(t, "/etc/link.sym"); !ok || string(ins1.readInodeData(t, symIno)) != "keep.txt" {
		t.Errorf("/etc/link.sym mismatch")
	}
	if _, mntIno, ok := ins1.lookup(t, "/mnt/one/hello.txt"); !ok || string(ins1.readInodeData(t, mntIno)) != "hello-from-data" {
		t.Errorf("/mnt/one/hello.txt mismatch")
	}

	img2, err := h.store.OpenReadOnlyImage(ctx, "r2", 1)
	if err != nil {
		t.Fatalf("OpenReadOnlyImage(r2) error = %v", err)
	}
	defer img2.Release()
	ins2 := inspectExt4(t, img2)
	if _, mntIno, ok := ins2.lookup(t, "/mnt/two/hello.txt"); !ok || string(ins2.readInodeData(t, mntIno)) != "hello-from-data" {
		t.Errorf("/mnt/two/hello.txt mismatch")
	}
	if _, _, ok := ins2.lookup(t, "/mnt/one/hello.txt"); ok {
		t.Errorf("/mnt/one/hello.txt should not exist in r2")
	}
}

func TestColdCacheABIGating(t *testing.T) {
	h := newTestHarness(t)
	ctx := t.Context()

	muslRootfsBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		{Path: "/lib", Kind: layer.TarEntryDir, Mode: 0o755},
		regularEntry("/lib/ld-musl-x86_64.so.1", []byte("musl-loader"), 0o755, nil),
	})
	glibcToolBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/opt/bowl/tools/gtool/bin/gtool", []byte("glibc-bin"), 0o755, nil),
	})
	muslToolBlob, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/opt/bowl/tools/mtool/bin/mtool", []byte("musl-bin"), 0o755, nil),
	})

	h.layers.addArtifact(t, "cold-rootfs:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindRootfs, Name: "cold-rootfs", Version: "1", Prefix: "/",
		Compat: layer.Compat{OS: "linux", Arch: "amd64"},
	}, []digest.Digest{muslRootfsBlob}, "")

	h.layers.addArtifact(t, "gtool:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindTool, Name: "gtool", Version: "1", Prefix: "/opt/bowl/tools/gtool",
		Compat: layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, []digest.Digest{glibcToolBlob}, "")

	h.layers.addArtifact(t, "mtool:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindTool, Name: "mtool", Version: "1", Prefix: "/opt/bowl/tools/mtool",
		Compat: layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIMusl},
	}, []digest.Digest{muslToolBlob}, "")

	if _, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: "bad-abi"}); err != nil {
		t.Fatalf("CreateRecipe(bad-abi) error = %v", err)
	}
	if _, err := h.store.PublishVersion(ctx, "bad-abi", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "cold-rootfs:1",
			Layers: []layer.LayerMount{{Ref: "gtool:1"}},
		},
	}); err != nil {
		t.Fatalf("PublishVersion(bad-abi cold) error = %v", err)
	}

	if _, err := h.store.PrepareImage(ctx, "bad-abi", 1); !errors.Is(err, env.ErrIncompatible) {
		t.Fatalf("PrepareImage(bad-abi) error = %v, want ErrIncompatible", err)
	}
	if got := h.layers.openCount(glibcToolBlob); got != 0 {
		t.Errorf("glibcToolBlob opened %d times, want 0 (must gate before tool unpack)", got)
	}
	if got := h.countRows(t, "env.images"); got != 0 {
		t.Errorf("env.images count = %d, want 0 after ABI rejection", got)
	}

	if _, err := h.store.PublishVersion(ctx, "bad-abi", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "cold-rootfs:1",
			Layers: []layer.LayerMount{{Ref: "gtool:1"}},
		},
	}); !errors.Is(err, env.ErrIncompatible) {
		t.Errorf("warm PublishVersion(bad-abi) error = %v, want ErrIncompatible", err)
	}

	if _, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: "good-abi"}); err != nil {
		t.Fatalf("CreateRecipe(good-abi) error = %v", err)
	}
	if _, err := h.store.PublishVersion(ctx, "good-abi", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{
			Rootfs: "cold-rootfs:1",
			Layers: []layer.LayerMount{{Ref: "mtool:1"}},
		},
	}); err != nil {
		t.Fatalf("PublishVersion(good-abi) error = %v", err)
	}
	prep, err := h.store.PrepareImage(ctx, "good-abi", 1)
	if err != nil {
		t.Fatalf("PrepareImage(good-abi) error = %v", err)
	}
	if prep.DetectedABI != layer.ABIMusl {
		t.Errorf("DetectedABI = %q, want %q", prep.DetectedABI, layer.ABIMusl)
	}
	if got := h.layers.openCount(muslRootfsBlob); got != 1 {
		t.Errorf("muslRootfsBlob opened %d times, want 1", got)
	}
}

func TestPruneImagesAndPruneUnusedBlobs(t *testing.T) {
	h := newTestHarness(t)
	ctx := t.Context()

	blobA, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/a.txt", []byte("alpha-data"), 0o644, nil),
	})
	blobB, _ := h.layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/b.txt", []byte("beta-data"), 0o644, nil),
	})
	h.layers.addArtifact(t, "ra:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindRootfs, Name: "ra", Version: "1", Prefix: "/",
		Compat: layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIMusl},
	}, []digest.Digest{blobA}, layer.ABIMusl)
	h.layers.addArtifact(t, "rb:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindRootfs, Name: "rb", Version: "1", Prefix: "/",
		Compat: layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIMusl},
	}, []digest.Digest{blobB}, layer.ABIMusl)

	for _, pair := range [][2]string{{"rec-a", "ra:1"}, {"rec-b", "rb:1"}} {
		if _, err := h.store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: pair[0]}); err != nil {
			t.Fatalf("CreateRecipe(%s) error = %v", pair[0], err)
		}
		if _, err := h.store.PublishVersion(ctx, pair[0], env.PublishVersionOptions{
			Spec: layer.ComposeSpec{Rootfs: pair[1]},
		}); err != nil {
			t.Fatalf("PublishVersion(%s) error = %v", pair[0], err)
		}
	}

	if _, err := h.store.PrepareImage(ctx, "rec-a", 1); err != nil {
		t.Fatalf("PrepareImage(rec-a) error = %v", err)
	}
	h.advance(10 * time.Minute)
	if _, err := h.store.PrepareImage(ctx, "rec-b", 1); err != nil {
		t.Fatalf("PrepareImage(rec-b) error = %v", err)
	}

	if h.countRows(t, "env.images") != 2 || h.countRows(t, "env.blob_manifests") != 2 {
		t.Fatalf("expected 2 images and 2 blob_manifests")
	}
	initialObjects := h.countObjectFiles(t)
	if initialObjects == 0 {
		t.Fatalf("expected non-zero objectstore files")
	}

	res, err := h.store.PruneImages(ctx, env.PruneImagesOptions{})
	if err != nil || res.DeletedImages != 0 {
		t.Fatalf("PruneImages(default) = (%+v, %v), want 0 deleted", res, err)
	}

	blobRes, err := h.store.PruneUnusedBlobs(ctx)
	if err != nil || blobRes.DeletedBlobs != 0 {
		t.Fatalf("PruneUnusedBlobs(in use) = (%+v, %v), want 0 deleted", blobRes, err)
	}

	res, err = h.store.PruneImages(ctx, env.PruneImagesOptions{
		IncludeReferenced: true,
		KeepEntries:       1,
	})
	if err != nil || res.DeletedImages != 1 || res.FreedObjects == 0 {
		t.Fatalf("PruneImages(KeepEntries=1) = (%+v, %v), want 1 deleted", res, err)
	}
	if got := h.countRows(t, "env.images"); got != 1 {
		t.Fatalf("env.images = %d, want 1 after KeepEntries=1", got)
	}

	if _, err := h.store.PrepareImage(ctx, "rec-a", 1); err != nil {
		t.Fatalf("re-PrepareImage(rec-a) error = %v", err)
	}
	if err := h.store.DeleteRecipe(ctx, "rec-a"); err != nil {
		t.Fatalf("DeleteRecipe(rec-a) error = %v", err)
	}
	res, err = h.store.PruneImages(ctx, env.PruneImagesOptions{})
	if err != nil || res.DeletedImages != 1 || res.FreedObjects == 0 {
		t.Fatalf("PruneImages(unreferenced) = (%+v, %v), want 1 deleted", res, err)
	}

	blobRes, err = h.store.PruneUnusedBlobs(ctx)
	if err != nil || blobRes.DeletedBlobs != 1 || blobRes.FreedObjects == 0 {
		t.Fatalf("PruneUnusedBlobs(after image prune) = (%+v, %v), want 1 deleted", blobRes, err)
	}
	if h.countRows(t, "env.pending_object_deletes") != 0 {
		t.Errorf("expected pending_object_deletes to be swept empty")
	}

	h.advance(2 * time.Hour)
	res, err = h.store.PruneImages(ctx, env.PruneImagesOptions{
		IncludeReferenced: true,
		MaxAge:            time.Hour,
	})
	if err != nil || res.DeletedImages != 1 {
		t.Fatalf("PruneImages(MaxAge) = (%+v, %v), want 1 deleted", res, err)
	}
	blobRes, err = h.store.PruneUnusedBlobs(ctx)
	if err != nil || blobRes.DeletedBlobs != 1 {
		t.Fatalf("PruneUnusedBlobs(all) = (%+v, %v), want 1 deleted", blobRes, err)
	}
	if got := h.countRows(t, "env.object_refs"); got != 0 {
		t.Errorf("env.object_refs = %d, want 0", got)
	}
	if got := h.countRows(t, "env.pending_object_deletes"); got != 0 {
		t.Errorf("env.pending_object_deletes = %d, want 0", got)
	}
	if got := h.countObjectFiles(t); got != 0 {
		t.Errorf("objectstore files on disk = %d, want 0", got)
	}

	imgB, err := h.store.OpenReadOnlyImage(ctx, "rec-b", 1)
	if err != nil {
		t.Fatalf("OpenReadOnlyImage(rec-b after full prune) error = %v", err)
	}
	defer imgB.Release()
	insB := inspectExt4(t, imgB)
	_, bIno, ok := insB.lookup(t, "/b.txt")
	if !ok || string(insB.readInodeData(t, bIno)) != "beta-data" {
		t.Errorf("rebuilt rec-b /b.txt mismatch")
	}
	var magicBuf [2]byte
	if _, err := imgB.ReadAt(magicBuf[:], ext4meta.SuperblockOffset+0x38); err != nil {
		t.Fatalf("ReadAt magic: %v", err)
	}
	if binary.LittleEndian.Uint16(magicBuf[:]) != ext4meta.SuperMagic {
		t.Errorf("unexpected ext4 magic")
	}
}

func TestPendingDeleteGrace(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	objectsDir := filepath.Join(t.TempDir(), "objects")
	objects, err := objectstore.New(ctx, objectstore.Options{DataDir: objectsDir})
	if err != nil {
		t.Fatalf("objectstore.New() error = %v", err)
	}
	layers := newFakeLayerStore()
	nowNs := &atomic.Int64{}
	nowNs.Store(time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC).UnixNano())

	if _, err := env.New(ctx, env.Options{
		DB:                 pool,
		Objects:            objects,
		Layers:             layers,
		CacheDir:           filepath.Join(t.TempDir(), "cache-bad"),
		PendingDeleteGrace: -time.Second,
	}); !errors.Is(err, env.ErrInvalidInput) {
		t.Fatalf("env.New(negative grace) = %v, want ErrInvalidInput", err)
	}

	store, err := env.New(ctx, env.Options{
		DB:                 pool,
		Objects:            objects,
		Layers:             layers,
		CacheDir:           filepath.Join(t.TempDir(), "cache"),
		PendingDeleteGrace: 30 * time.Second,
		Now: func() time.Time {
			return time.Unix(0, nowNs.Load()).UTC()
		},
	})
	if err != nil {
		t.Fatalf("env.New() error = %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	h := &testHarness{
		pool:       pool,
		objectsDir: objectsDir,
		objects:    objects,
		layers:     layers,
		store:      store,
		now:        nowNs,
	}

	blobGrace, _ := layers.addTarBlob(t, []layer.PackEntry{
		regularEntry("/hello.txt", []byte("grace-data"), 0o644, nil),
	})
	layers.addArtifact(t, "oci://grace:1", layer.Config{
		Schema: layer.SchemaVersion, Kind: layer.KindRootfs, Name: "grace", Version: "1", Prefix: "/",
		Compat: layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
	}, []digest.Digest{blobGrace}, layer.ABIGlibc)

	if _, err := store.CreateRecipe(ctx, env.CreateRecipeOptions{Name: "rec-grace"}); err != nil {
		t.Fatalf("CreateRecipe() error = %v", err)
	}
	if _, err := store.PublishVersion(ctx, "rec-grace", env.PublishVersionOptions{
		Spec: layer.ComposeSpec{Rootfs: "oci://grace:1"},
	}); err != nil {
		t.Fatalf("PublishVersion() error = %v", err)
	}
	if _, err := store.PrepareImage(ctx, "rec-grace", 1); err != nil {
		t.Fatalf("PrepareImage() error = %v", err)
	}
	if err := store.DeleteRecipe(ctx, "rec-grace"); err != nil {
		t.Fatalf("DeleteRecipe() error = %v", err)
	}

	if res, err := store.PruneImages(ctx, env.PruneImagesOptions{}); err != nil || res.DeletedImages != 1 || res.FreedObjects == 0 {
		t.Fatalf("PruneImages() = (%+v, %v), want 1 deleted", res, err)
	}
	if res, err := store.PruneUnusedBlobs(ctx); err != nil || res.DeletedBlobs != 1 || res.FreedObjects == 0 {
		t.Fatalf("PruneUnusedBlobs() = (%+v, %v), want 1 deleted", res, err)
	}
	if got := h.countRows(t, "env.pending_object_deletes"); got == 0 {
		t.Fatalf("expected pending_object_deletes > 0 during grace period")
	}
	if got := h.countObjectFiles(t); got == 0 {
		t.Fatalf("expected object files preserved on disk during grace period")
	}

	h.advance(15 * time.Second)
	if _, err := store.PruneImages(ctx, env.PruneImagesOptions{}); err != nil {
		t.Fatalf("PruneImages(mid-grace) error = %v", err)
	}
	if got := h.countRows(t, "env.pending_object_deletes"); got == 0 {
		t.Fatalf("expected pending_object_deletes still > 0 at 15s < 30s grace")
	}

	h.advance(20 * time.Second)
	if _, err := store.PruneImages(ctx, env.PruneImagesOptions{}); err != nil {
		t.Fatalf("PruneImages(after-grace) error = %v", err)
	}
	if got := h.countRows(t, "env.pending_object_deletes"); got != 0 {
		t.Fatalf("env.pending_object_deletes = %d after grace period, want 0", got)
	}
	if got := h.countObjectFiles(t); got != 0 {
		t.Fatalf("object files on disk = %d after grace period, want 0", got)
	}
}
