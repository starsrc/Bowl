package layer_test

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/pkg/pg/pgtest"
)

func newTestStore(t *testing.T) *layer.Store {
	t.Helper()
	st, err := layer.New(t.Context(), layer.Options{
		DB:      pgtest.OpenPool(t),
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return st
}

func packToolForArch(t *testing.T, st *layer.Store, name, version, arch, ref string) layer.ArtifactRecord {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name+"-"+arch)
	binDir := filepath.Join(dir, "opt", "bowl", "tools", name, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, name), []byte(name+"-"+arch+"-bin"), 0o755); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	rec, err := st.PackDir(t.Context(), layer.PackDirOptions{
		Dir: dir,
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindTool,
			Name:    name,
			Version: version,
			Prefix:  "/opt/bowl/tools/" + name,
			Compat:  layer.Compat{OS: "linux", Arch: arch, ABI: layer.ABIStatic},
			Runtime: &layer.RuntimeConfig{
				Path: []string{"/opt/bowl/tools/" + name + "/bin"},
			},
		},
		Ref:       ref,
		CreatedAt: time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("PackDir(%s/%s) error = %v", name, arch, err)
	}
	return rec
}

func TestParseConfigAndValidate(t *testing.T) {
	cfg, err := layer.ParseConfigJSON([]byte(`{
		"schema": "bowl.layer/v1",
		"kind": "tool",
		"name": "uv",
		"version": "0.6.12",
		"prefix": "/opt/bowl/tools/uv",
		"compat": {"os": "linux", "arch": "amd64", "abi": "static"},
		"runtime": {"path": ["/opt/bowl/tools/uv/bin"], "env": {"UV_CACHE_DIR": "/tmp/uv"}},
		"created_at": "2026-12-29T07:30:00Z"
	}`))
	if err != nil || cfg.Name != "uv" || cfg.Prefix != "/opt/bowl/tools/uv" {
		t.Fatalf("ParseConfigJSON() = (%+v, %v)", cfg, err)
	}
	if err := layer.ValidateConfig(&cfg); err != nil {
		t.Fatalf("ValidateConfig() error = %v", err)
	}
	if err := layer.ValidateToolPrefix("/opt/bowl/tools/uv"); err != nil {
		t.Fatalf("ValidateToolPrefix() error = %v", err)
	}
	if err := layer.ValidateDataPrefix("/workspace/skills"); err != nil {
		t.Fatalf("ValidateDataPrefix() error = %v", err)
	}
	if err := layer.ValidateEnvVar("UV_CACHE_DIR", "/tmp/uv"); err != nil {
		t.Fatalf("ValidateEnvVar() error = %v", err)
	}
	if got := layer.DefaultPlatform(); got != (layer.Platform{OS: "linux", Arch: runtime.GOARCH}) {
		t.Fatalf("DefaultPlatform() = %+v", got)
	}
	if err := layer.ValidateUserRef("local://uv:0.6.12"); err != nil {
		t.Fatalf("ValidateUserRef(valid) error = %v", err)
	}
	if err := layer.ValidateUserRef(layer.CacheRefPrefix + "block/abc"); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("ValidateUserRef(cache://) = %v, want ErrInvalidInput", err)
	}
}

func TestCheckABICompatibility(t *testing.T) {
	if err := layer.CheckABICompatibility(layer.ABIGlibc, layer.ABIGlibc); err != nil {
		t.Fatalf("glibc/glibc error = %v", err)
	}
	if err := layer.CheckABICompatibility(layer.ABIMusl, layer.ABIStatic); err != nil {
		t.Fatalf("musl/static error = %v", err)
	}
	if err := layer.CheckABICompatibility(layer.ABIGlibc, layer.ABIAny); err != nil {
		t.Fatalf("glibc/any error = %v", err)
	}
}

func TestTarRoundTripAndPolicy(t *testing.T) {
	ctx := t.Context()
	fixedTime := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)
	entries := []layer.TarEntry{
		{
			Path:    "/opt/bowl/tools/uv/bin/uv",
			Kind:    layer.TarEntryRegular,
			Mode:    0o755,
			Size:    6,
			ModTime: fixedTime,
			Xattrs:  map[string][]byte{"user.test": []byte("ok")},
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte("uv-bin"))), nil },
		},
		{
			Path:    "/opt/bowl/tools/uv/bin",
			Kind:    layer.TarEntryDir,
			Mode:    0o755,
			ModTime: fixedTime,
		},
	}

	var buf bytes.Buffer
	diffID, err := layer.WriteDeterministicTar(ctx, &buf, "zstd", entries)
	if err != nil {
		t.Fatalf("WriteDeterministicTar() error = %v", err)
	}

	var seen []layer.TarEntry
	var gotBody string
	gotDiff, _, err := layer.StreamTar(ctx, bytes.NewReader(buf.Bytes()), layer.MediaTypeLayerTarZstd, func(entry layer.TarEntry, body io.Reader) error {
		seen = append(seen, entry)
		if body != nil {
			b, err := io.ReadAll(body)
			if err != nil {
				return err
			}
			gotBody = string(b)
		}
		return nil
	})
	if err != nil || gotDiff != diffID || len(seen) != 2 || gotBody != "uv-bin" || string(seen[1].Xattrs["user.test"]) != "ok" {
		t.Fatalf("StreamTar() = (diff=%s, entries=%d, body=%q, err=%v)", gotDiff, len(seen), gotBody, err)
	}

	if got := layer.DetectDynamicLinkerABI("/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"); got != layer.ABIGlibc {
		t.Fatalf("DetectDynamicLinkerABI(glibc) = %q, want glibc", got)
	}
	if got := layer.DetectDynamicLinkerABI("/lib/ld-musl-x86_64.so.1"); got != layer.ABIMusl {
		t.Fatalf("DetectDynamicLinkerABI(musl) = %q, want musl", got)
	}

	p, link, skip, err := layer.EnforceEntryPolicy(
		layer.KindData,
		"/workspace/skills",
		"/mnt/skills",
		true,
		layer.TarEntry{Path: "/workspace/skills/a-link", Kind: layer.TarEntryHardlink, LinkTarget: "/workspace/skills/a"},
	)
	if err != nil || skip || p != "/mnt/skills/a-link" || link != "/mnt/skills/a" {
		t.Fatalf("EnforceEntryPolicy() = (%q, %q, %v, %v)", p, link, skip, err)
	}
}

func TestPackDirGetListTagDeletePrune(t *testing.T) {
	ctx := t.Context()
	st := newTestStore(t)
	amd64 := layer.Platform{OS: "linux", Arch: "amd64"}

	rec := packToolForArch(t, st, "uv", "0.6.12", "amd64", "local://uv:0.6.12")
	if rec.ArtifactType != layer.MediaTypeBowlLayerArtifact || rec.Config.Prefix != "/opt/bowl/tools/uv" || !slices.Contains(rec.Refs, "local://uv:0.6.12") {
		t.Fatalf("unexpected packed record: %+v", rec)
	}

	if err := st.Tag(ctx, "local://uv:latest", layer.Platform{}, rec.Digest); err != nil {
		t.Fatalf("Tag() error = %v", err)
	}
	got, err := st.Get(ctx, "local://uv:latest", amd64)
	if err != nil || got.Digest != rec.Digest || len(got.Refs) != 2 {
		t.Fatalf("Get() = (%+v, %v)", got, err)
	}

	list, err := st.List(ctx, layer.ListOptions{Kind: layer.KindTool})
	if err != nil || len(list) != 1 || list[0].Digest != rec.Digest {
		t.Fatalf("List(tool) = (%+v, %v)", list, err)
	}

	rc, err := st.OpenBlob(ctx, rec.LayerDigests[0])
	if err != nil {
		t.Fatalf("OpenBlob() error = %v", err)
	}
	data, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || len(data) == 0 {
		t.Fatalf("read blob = (%d bytes, %v)", len(data), err)
	}

	if err := st.Delete(ctx, "local://uv:0.6.12", amd64); err != nil {
		t.Fatalf("Delete(ref1, platform) error = %v", err)
	}
	if err := st.Delete(ctx, "local://uv:latest", layer.Platform{}); err != nil {
		t.Fatalf("Delete(ref2, all) error = %v", err)
	}

	res, err := st.Prune(ctx, layer.PruneOptions{})
	if err != nil || res.DeletedArtifacts != 1 || res.DeletedBlobs != 3 || res.ReclaimedBytes <= 0 {
		t.Fatalf("Prune() = (%+v, %v)", res, err)
	}
	if _, err := st.Get(ctx, rec.Digest.String(), layer.Platform{}); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Get() after Prune = %v, want ErrNotFound", err)
	}
}

func TestPackDirRootfsHardlinkAndBaseLayers(t *testing.T) {
	ctx := t.Context()
	st := newTestStore(t)

	baseDir := filepath.Join(t.TempDir(), "base")
	if err := os.MkdirAll(filepath.Join(baseDir, "etc"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	origFile := filepath.Join(baseDir, "etc", "a")
	if err := os.WriteFile(origFile, []byte("hello"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := os.Link(origFile, filepath.Join(baseDir, "etc", "b")); err != nil {
		t.Fatalf("hardlink: %v", err)
	}

	baseRec, err := st.PackDir(ctx, layer.PackDirOptions{
		Dir: baseDir,
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindRootfs,
			Name:    "debian",
			Version: "base",
			Prefix:  "/",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
		},
		Ref: "local://debian:base",
	})
	if err != nil {
		t.Fatalf("PackDir(base) error = %v", err)
	}

	rc, err := st.OpenBlob(ctx, baseRec.LayerDigests[0])
	if err != nil {
		t.Fatalf("OpenBlob() error = %v", err)
	}
	var foundHardlink bool
	_, _, err = layer.StreamTar(ctx, rc, layer.MediaTypeLayerTarZstd, func(entry layer.TarEntry, body io.Reader) error {
		if entry.Path == "/etc/b" && entry.Kind == layer.TarEntryHardlink && entry.LinkTarget == "/etc/a" {
			foundHardlink = true
		}
		if body != nil {
			_, _ = io.Copy(io.Discard, body)
		}
		return nil
	})
	_ = rc.Close()
	if err != nil || !foundHardlink {
		t.Fatalf("StreamTar(base) hardlink=%v err=%v", foundHardlink, err)
	}

	meta, err := st.GetBlobMeta(ctx, baseRec.LayerDigests)
	if err != nil {
		t.Fatalf("GetBlobMeta() error = %v", err)
	}
	baseBlob := meta[baseRec.LayerDigests[0]]
	derivedRec, err := st.PackDir(ctx, layer.PackDirOptions{
		Dir: "",
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindRootfs,
			Name:    "debian",
			Version: "derived",
			Prefix:  "/",
			Compat:  layer.Compat{OS: "linux", Arch: "amd64", ABI: layer.ABIGlibc},
		},
		BaseLayers: []ocispec.Descriptor{{
			MediaType: baseBlob.MediaType,
			Digest:    baseBlob.Digest,
			Size:      baseBlob.Size,
		}},
		BaseDiffIDs: []digest.Digest{baseBlob.DiffID},
		Ref:         "local://debian:derived",
	})
	if err != nil || len(derivedRec.LayerDigests) != 2 || derivedRec.LayerDigests[0] != baseRec.LayerDigests[0] {
		t.Fatalf("PackDir(derived) = (%+v, %v)", derivedRec, err)
	}
}

func TestMultiArchGetExportImportAndCachePrune(t *testing.T) {
	ctx := t.Context()
	st := newTestStore(t)

	amd64Rec := packToolForArch(t, st, "uv", "1.0.0", "amd64", "local://uv:1.0.0")
	arm64Rec := packToolForArch(t, st, "uv", "1.0.0", "arm64", "local://uv:1.0.0")

	gotAMD64, err := st.Get(ctx, "local://uv:1.0.0", layer.Platform{OS: "linux", Arch: "amd64"})
	if err != nil || gotAMD64.Digest != amd64Rec.Digest {
		t.Fatalf("Get(amd64) = (%+v, %v)", gotAMD64, err)
	}
	gotARM64, err := st.Get(ctx, "local://uv:1.0.0", layer.Platform{OS: "linux", Arch: "arm64"})
	if err != nil || gotARM64.Digest != arm64Rec.Digest {
		t.Fatalf("Get(arm64) = (%+v, %v)", gotARM64, err)
	}
	if _, err := st.Get(ctx, "local://uv:1.0.0", layer.Platform{OS: "linux", Arch: "riscv64"}); !errors.Is(err, layer.ErrIncompatible) {
		t.Fatalf("Get(riscv64) = %v, want ErrIncompatible", err)
	}

	dataRec, err := st.PackDir(ctx, layer.PackDirOptions{
		Config: layer.Config{
			Schema:  layer.SchemaVersion,
			Kind:    layer.KindData,
			Name:    "prompts",
			Version: "v1",
			Prefix:  "/workspace/prompts",
			Compat:  layer.Compat{OS: "any", Arch: "any", ABI: layer.ABIAny},
		},
		Ref: "local://prompts:v1",
	})
	if err != nil {
		t.Fatalf("PackDir(data) error = %v", err)
	}
	if got, err := st.Get(ctx, "local://prompts:v1", layer.Platform{OS: "linux", Arch: "arm64"}); err != nil || got.Digest != dataRec.Digest {
		t.Fatalf("Get(data, arm64) = (%+v, %v)", got, err)
	}

	tarPath := filepath.Join(t.TempDir(), "uv-multi.oci.tar")
	if err := st.ExportOCILayout(ctx, "local://uv:1.0.0", tarPath); err != nil {
		t.Fatalf("ExportOCILayout(multi) error = %v", err)
	}
	var idx ocispec.Index
	f, err := os.Open(tarPath)
	if err != nil {
		t.Fatalf("open tar: %v", err)
	}
	for tr := tar.NewReader(f); ; {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		if hdr.Name == ocispec.ImageIndexFile {
			if err := json.NewDecoder(tr).Decode(&idx); err != nil {
				t.Fatalf("decode index.json: %v", err)
			}
			break
		}
	}
	_ = f.Close()
	if len(idx.Manifests) != 2 || idx.Manifests[0].Platform == nil || idx.Manifests[1].Platform == nil {
		t.Fatalf("unexpected multi-arch index.json: %+v", idx)
	}

	dstStore := newTestStore(t)
	if _, err := dstStore.ImportOCILayout(ctx, tarPath, layer.ImportOptions{
		Platform: layer.Platform{OS: "linux", Arch: "arm64"},
		Ref:      "cache://forbidden",
	}); !errors.Is(err, layer.ErrInvalidInput) {
		t.Fatalf("ImportOCILayout(cache://) = %v, want ErrInvalidInput", err)
	}
	importedARM, err := dstStore.ImportOCILayout(ctx, tarPath, layer.ImportOptions{
		Platform: layer.Platform{OS: "linux", Arch: "arm64"},
		Ref:      "local://uv:1.0.0",
	})
	if err != nil || importedARM.Digest != arm64Rec.Digest {
		t.Fatalf("ImportOCILayout(arm64) = (%+v, %v)", importedARM, err)
	}

	cacheOnly := packToolForArch(t, st, "tmpcache", "v1", "amd64", layer.CacheRefPrefix+"block/only")
	if err := st.Tag(ctx, layer.CacheRefPrefix+"block/shared", layer.Platform{}, amd64Rec.Digest); err != nil {
		t.Fatalf("Tag(cache) error = %v", err)
	}

	visible, err := st.List(ctx, layer.ListOptions{Kind: layer.KindTool, IncludeCache: false})
	if err != nil || len(visible) != 2 {
		t.Fatalf("List(IncludeCache=false) len=%d err=%v, want 2", len(visible), err)
	}
	for _, r := range visible {
		if r.Digest == cacheOnly.Digest {
			t.Fatalf("cache-only artifact leaked into default List()")
		}
		for _, ref := range r.Refs {
			if strings.HasPrefix(ref, layer.CacheRefPrefix) {
				t.Fatalf("cache ref %q leaked into default List()", ref)
			}
		}
	}

	allTools, err := st.List(ctx, layer.ListOptions{Kind: layer.KindTool, IncludeCache: true})
	if err != nil || len(allTools) != 3 {
		t.Fatalf("List(IncludeCache=true) len=%d err=%v, want 3", len(allTools), err)
	}

	pruned, err := st.Prune(ctx, layer.PruneOptions{IncludeCache: true})
	if err != nil || pruned.DeletedArtifacts != 1 {
		t.Fatalf("Prune(IncludeCache=true) = (%+v, %v), want DeletedArtifacts=1", pruned, err)
	}
	if _, err := st.Get(ctx, cacheOnly.Digest.String(), layer.Platform{}); !errors.Is(err, layer.ErrNotFound) {
		t.Fatalf("Get(cacheOnly) after Prune = %v, want ErrNotFound", err)
	}
}

func TestBlobMetaAndDetectedABI(t *testing.T) {
	ctx := t.Context()
	st := newTestStore(t)

	rec := packToolForArch(t, st, "uv", "0.6.12", "amd64", "local://uv:0.6.12")
	layerDigest := rec.LayerDigests[0]

	meta, err := st.GetBlobMeta(ctx, []digest.Digest{layerDigest})
	if err != nil || len(meta) != 1 {
		t.Fatalf("GetBlobMeta() = (%+v, %v)", meta, err)
	}
	b := meta[layerDigest]
	if b.Digest != layerDigest || b.MediaType != layer.MediaTypeLayerTarZstd || b.Size <= 0 || b.DiffID == "" || b.CreatedAt.IsZero() {
		t.Fatalf("unexpected BlobRecord: %+v", b)
	}

	if err := st.RecordDetectedABI(ctx, layerDigest, []digest.Digest{rec.Digest}, layer.ABIGlibc); err != nil {
		t.Fatalf("RecordDetectedABI() error = %v", err)
	}
	metaAfter, err := st.GetBlobMeta(ctx, []digest.Digest{layerDigest})
	if err != nil || metaAfter[layerDigest].DetectedABI != layer.ABIGlibc {
		t.Fatalf("blob DetectedABI = (%+v, %v), want glibc", metaAfter, err)
	}
	artAfter, err := st.Get(ctx, rec.Digest.String(), layer.Platform{})
	if err != nil || artAfter.DetectedABI != layer.ABIGlibc {
		t.Fatalf("artifact DetectedABI = (%q, %v), want glibc", artAfter.DetectedABI, err)
	}
}

func TestPullAndPushRegistry(t *testing.T) {
	ctx := t.Context()

	type manifestItem struct {
		mediaType string
		data      []byte
		dgst      digest.Digest
	}
	var (
		mu        sync.Mutex
		blobs     = make(map[digest.Digest][]byte)
		manifests = make(map[string]manifestItem)
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trimmed := strings.TrimPrefix(r.URL.Path, "/v2/")
		if idx := strings.LastIndex(trimmed, "/manifests/"); idx >= 0 {
			repo, ref := trimmed[:idx], trimmed[idx+len("/manifests/"):]
			switch r.Method {
			case http.MethodHead, http.MethodGet:
				mu.Lock()
				item, ok := manifests[repo+"|"+ref]
				mu.Unlock()
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", item.mediaType)
				w.Header().Set("Docker-Content-Digest", item.dgst.String())
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(item.data)))
				w.WriteHeader(http.StatusOK)
				if r.Method == http.MethodGet {
					_, _ = w.Write(item.data)
				}
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				d := digest.FromBytes(body)
				item := manifestItem{mediaType: r.Header.Get("Content-Type"), data: body, dgst: d}
				mu.Lock()
				manifests[repo+"|"+ref] = item
				manifests[repo+"|"+d.String()] = item
				mu.Unlock()
				w.Header().Set("Docker-Content-Digest", d.String())
				w.WriteHeader(http.StatusCreated)
			}
			return
		}
		if idx := strings.LastIndex(trimmed, "/blobs/uploads"); idx >= 0 {
			repo := trimmed[:idx]
			switch r.Method {
			case http.MethodPost:
				w.Header().Set("Location", fmt.Sprintf("/v2/%s/blobs/uploads/1", repo))
				w.WriteHeader(http.StatusAccepted)
			case http.MethodPut:
				data, _ := io.ReadAll(r.Body)
				d := digest.FromBytes(data)
				mu.Lock()
				blobs[d] = data
				mu.Unlock()
				w.Header().Set("Docker-Content-Digest", d.String())
				w.WriteHeader(http.StatusCreated)
			}
			return
		}
		if idx := strings.LastIndex(trimmed, "/blobs/"); idx >= 0 {
			d := digest.Digest(trimmed[idx+len("/blobs/"):])
			mu.Lock()
			data, ok := blobs[d]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Docker-Content-Digest", d.String())
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(data)
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	storeA := newTestStore(t)
	packedAMD := packToolForArch(t, storeA, "uv", "0.6.12", "amd64", "local://uv:0.6.12")
	targetRef := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/starsrc/bowl-tool-uv:0.6.12"

	pushedDigest, err := storeA.Push(ctx, "local://uv:0.6.12", targetRef, layer.PushOptions{
		PlainHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil || pushedDigest != packedAMD.Digest {
		t.Fatalf("Push(single) = (%s, %v), want %s", pushedDigest, err, packedAMD.Digest)
	}

	packedARM := packToolForArch(t, storeA, "uv", "0.6.12", "arm64", "local://uv:0.6.12")
	multiRef := "oci://" + strings.TrimPrefix(srv.URL, "http://") + "/starsrc/bowl-tool-uv:multi"
	indexDigest, err := storeA.Push(ctx, "local://uv:0.6.12", multiRef, layer.PushOptions{
		PlainHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil || indexDigest == packedAMD.Digest || indexDigest == packedARM.Digest {
		t.Fatalf("Push(multi) = (%s, %v)", indexDigest, err)
	}

	storeB := newTestStore(t)
	pulledARM, err := storeB.Pull(ctx, multiRef, layer.PullOptions{
		Platform:   layer.Platform{OS: "linux", Arch: "arm64"},
		PlainHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil || pulledARM.Digest != packedARM.Digest || pulledARM.Config.Name != "uv" {
		t.Fatalf("Pull(multi, arm64) = (%+v, %v), want digest %s", pulledARM, err, packedARM.Digest)
	}
}

func TestExportAndImportOCILayout(t *testing.T) {
	ctx := t.Context()
	storeA := newTestStore(t)
	packed := packToolForArch(t, storeA, "uv", "0.6.12", "amd64", "local://uv:0.6.12")

	tarPath := filepath.Join(t.TempDir(), "uv.oci.tar")
	if err := storeA.ExportOCILayout(ctx, "local://uv:0.6.12", tarPath); err != nil {
		t.Fatalf("ExportOCILayout() error = %v", err)
	}

	storeB := newTestStore(t)
	imported, err := storeB.ImportOCILayout(ctx, tarPath, layer.ImportOptions{
		Platform:     layer.Platform{OS: "linux", Arch: "amd64"},
		PinnedDigest: packed.Digest,
		Ref:          "local://uv:imported",
	})
	if err != nil || imported.Digest != packed.Digest || !slices.Contains(imported.Refs, "local://uv:imported") {
		t.Fatalf("ImportOCILayout() = (%+v, %v), want digest %s", imported, err, packed.Digest)
	}
}

func TestPullGitHubRelease(t *testing.T) {
	ctx := t.Context()
	srcStore := newTestStore(t)
	packed := packToolForArch(t, srcStore, "rg", "14.1.0", "amd64", "local://rg:14.1.0")

	tarPath := filepath.Join(t.TempDir(), "rg-14.1.0-linux-amd64.oci.tar")
	if err := srcStore.ExportOCILayout(ctx, "local://rg:14.1.0", tarPath); err != nil {
		t.Fatalf("ExportOCILayout() error = %v", err)
	}
	tarBytes, err := os.ReadFile(tarPath)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gh-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/repos/starsrc/bowl-tool-rg/releases/tags/v14.1.0":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v14.1.0",
				"assets": []map[string]string{
					{
						"name":                 "rg-14.1.0-linux-amd64.oci.tar",
						"browser_download_url": srv.URL + "/downloads/rg.oci.tar",
					},
				},
			})
		case "/downloads/rg.oci.tar":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(tarBytes)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dstStore := newTestStore(t)
	pulled, err := dstStore.Pull(ctx, "gh://starsrc/bowl-tool-rg@v14.1.0@"+packed.Digest.String(), layer.PullOptions{
		Platform:      layer.Platform{OS: "linux", Arch: "amd64"},
		HTTPClient:    srv.Client(),
		GitHubBaseURL: srv.URL,
		GitHubToken:   "gh-token",
	})
	if err != nil || pulled.Digest != packed.Digest || pulled.Config.Name != "rg" {
		t.Fatalf("Pull(gh) = (%+v, %v), want digest %s", pulled, err, packed.Digest)
	}
}
