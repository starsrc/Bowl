package layer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/pg/pgtest"
)

type mockManifestEntry struct {
	mediaType string
	data      []byte
	dgst      digest.Digest
}

type mockOCIRegistry struct {
	mu           sync.Mutex
	blobs        map[digest.Digest][]byte
	manifests    map[string]mockManifestEntry
	uploads      map[string]*bytes.Buffer
	blobGetCount map[digest.Digest]int
	uploadSeq    atomic.Int64
	requireUser  string
	requirePass  string
}

func newMockOCIRegistry(user, pass string) *mockOCIRegistry {
	return &mockOCIRegistry{
		blobs:        make(map[digest.Digest][]byte),
		manifests:    make(map[string]mockManifestEntry),
		uploads:      make(map[string]*bytes.Buffer),
		blobGetCount: make(map[digest.Digest]int),
		requireUser:  user,
		requirePass:  pass,
	}
}

func (r *mockOCIRegistry) putBlob(data []byte) digest.Digest {
	r.mu.Lock()
	defer r.mu.Unlock()
	d := digest.FromBytes(data)
	cp := make([]byte, len(data))
	copy(cp, data)
	r.blobs[d] = cp
	return d
}

func (r *mockOCIRegistry) putManifest(repo, ref, mediaType string, data []byte) ocispec.Descriptor {
	r.mu.Lock()
	defer r.mu.Unlock()
	d := digest.FromBytes(data)
	cp := make([]byte, len(data))
	copy(cp, data)
	entry := mockManifestEntry{mediaType: mediaType, data: cp, dgst: d}
	r.manifests[repo+"|"+d.String()] = entry
	if ref != "" {
		r.manifests[repo+"|"+ref] = entry
	}
	return ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    d,
		Size:      int64(len(cp)),
	}
}

func (r *mockOCIRegistry) getBlobFetchCount(d digest.Digest) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.blobGetCount[d]
}

func (r *mockOCIRegistry) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if r.requireUser != "" || r.requirePass != "" {
			u, p, ok := req.BasicAuth()
			if !ok || u != r.requireUser || p != r.requirePass {
				w.Header().Set("WWW-Authenticate", `Basic realm="mock-registry"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}

		if req.URL.Path == "/v2/" || req.URL.Path == "/v2" {
			w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
			w.WriteHeader(http.StatusOK)
			return
		}

		if !strings.HasPrefix(req.URL.Path, "/v2/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		trimmed := strings.TrimPrefix(req.URL.Path, "/v2/")

		if idx := strings.LastIndex(trimmed, "/manifests/"); idx >= 0 {
			repo := trimmed[:idx]
			ref := trimmed[idx+len("/manifests/"):]
			r.handleManifest(w, req, repo, ref)
			return
		}
		if idx := strings.LastIndex(trimmed, "/blobs/uploads"); idx >= 0 {
			repo := trimmed[:idx]
			tail := strings.TrimPrefix(trimmed[idx+len("/blobs/uploads"):], "/")
			r.handleUpload(w, req, repo, tail)
			return
		}
		if idx := strings.LastIndex(trimmed, "/blobs/"); idx >= 0 {
			dgstStr := trimmed[idx+len("/blobs/"):]
			r.handleBlob(w, req, digest.Digest(dgstStr))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
}

func (r *mockOCIRegistry) handleManifest(w http.ResponseWriter, req *http.Request, repo, ref string) {
	switch req.Method {
	case http.MethodHead, http.MethodGet:
		r.mu.Lock()
		entry, ok := r.manifests[repo+"|"+ref]
		r.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", entry.mediaType)
		w.Header().Set("Docker-Content-Digest", entry.dgst.String())
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(entry.data)))
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodGet {
			_, _ = w.Write(entry.data)
		}
	case http.MethodPut:
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		mt := req.Header.Get("Content-Type")
		if mt == "" {
			mt = MediaTypeOCIImageManifest
		}
		desc := r.putManifest(repo, ref, mt, body)
		w.Header().Set("Docker-Content-Digest", desc.Digest.String())
		w.WriteHeader(http.StatusCreated)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (r *mockOCIRegistry) handleBlob(w http.ResponseWriter, req *http.Request, d digest.Digest) {
	r.mu.Lock()
	data, ok := r.blobs[d]
	if ok && req.Method == http.MethodGet {
		r.blobGetCount[d]++
	}
	r.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Docker-Content-Digest", d.String())
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(http.StatusOK)
	if req.Method == http.MethodGet {
		_, _ = w.Write(data)
	}
}

func (r *mockOCIRegistry) handleUpload(w http.ResponseWriter, req *http.Request, repo, uploadID string) {
	switch req.Method {
	case http.MethodPost:
		dgstStr := req.URL.Query().Get("digest")
		if dgstStr != "" {
			body, err := io.ReadAll(req.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			got := digest.FromBytes(body)
			if got.String() != dgstStr {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			r.putBlob(body)
			w.Header().Set("Docker-Content-Digest", got.String())
			w.WriteHeader(http.StatusCreated)
			return
		}
		id := fmt.Sprintf("up-%d", r.uploadSeq.Add(1))
		r.mu.Lock()
		r.uploads[id] = &bytes.Buffer{}
		r.mu.Unlock()
		w.Header().Set("Location", fmt.Sprintf("/v2/%s/blobs/uploads/%s", repo, id))
		w.Header().Set("Range", "0-0")
		w.WriteHeader(http.StatusAccepted)
	case http.MethodPatch:
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		r.mu.Lock()
		buf, ok := r.uploads[uploadID]
		if ok {
			_, _ = buf.Write(body)
		}
		size := 0
		if ok {
			size = buf.Len()
		}
		r.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Location", fmt.Sprintf("/v2/%s/blobs/uploads/%s", repo, uploadID))
		w.Header().Set("Range", fmt.Sprintf("0-%d", max(size-1, 0)))
		w.WriteHeader(http.StatusAccepted)
	case http.MethodPut:
		dgstStr := req.URL.Query().Get("digest")
		tailBody, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		r.mu.Lock()
		buf, ok := r.uploads[uploadID]
		if ok {
			_, _ = buf.Write(tailBody)
			delete(r.uploads, uploadID)
		}
		r.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		data := buf.Bytes()
		got := digest.FromBytes(data)
		if dgstStr != "" && got.String() != dgstStr {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.putBlob(data)
		w.Header().Set("Docker-Content-Digest", got.String())
		w.WriteHeader(http.StatusCreated)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestNormalizeOCIRefAndParseGitHubRef(t *testing.T) {
	cases := []struct {
		raw       string
		wantCanon string
		wantReg   string
		wantRepo  string
		wantRef   string
	}{
		{"ubuntu:24.04", "oci://ubuntu:24.04", "docker.io", "library/ubuntu", "24.04"},
		{"oci://alpine", "oci://alpine", "docker.io", "library/alpine", "latest"},
		{"org/app:v1", "oci://org/app:v1", "docker.io", "org/app", "v1"},
		{"oci://ghcr.io/starsrc/bowl-tool-uv:0.6.12", "oci://ghcr.io/starsrc/bowl-tool-uv:0.6.12", "ghcr.io", "starsrc/bowl-tool-uv", "0.6.12"},
		{"127.0.0.1:5000/test/img:1.0", "oci://127.0.0.1:5000/test/img:1.0", "127.0.0.1:5000", "test/img", "1.0"},
	}
	for _, tc := range cases {
		canon, parsed, err := normalizeOCIRef(tc.raw)
		if err != nil {
			t.Fatalf("normalizeOCIRef(%q) error = %v", tc.raw, err)
		}
		if canon != tc.wantCanon || parsed.Registry != tc.wantReg || parsed.Repository != tc.wantRepo || parsed.Reference != tc.wantRef {
			t.Fatalf("normalizeOCIRef(%q) = (%q, %+v), want (%q, %s/%s:%s)", tc.raw, canon, parsed, tc.wantCanon, tc.wantReg, tc.wantRepo, tc.wantRef)
		}
	}

	gh, err := parseGitHubRef("gh://starsrc/bowl-tool-uv@v0.6.12")
	if err != nil || gh.Owner != "starsrc" || gh.Repo != "bowl-tool-uv" || gh.Tag != "v0.6.12" || gh.PinnedDigest != "" {
		t.Fatalf("parseGitHubRef() = (%+v, %v)", gh, err)
	}
	pin := digest.FromBytes([]byte("manifest"))
	ghPinned, err := parseGitHubRef("gh://starsrc/bowl-tool-uv@v0.6.12@" + pin.String())
	if err != nil || ghPinned.PinnedDigest != pin {
		t.Fatalf("parseGitHubRef(pinned) = (%+v, %v)", ghPinned, err)
	}
	if _, err := parseGitHubRef("gh://bad-ref-no-tag"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("parseGitHubRef(invalid) = %v, want ErrInvalidInput", err)
	}
}

func TestRegistryPullMultiArchAndCrossImageBlobDedup(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	reg := newMockOCIRegistry("tester", "secret")
	srv := httptest.NewServer(reg.handler())
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")

	var sharedBuf bytes.Buffer
	sharedDiff, err := WriteDeterministicTar(ctx, &sharedBuf, "zstd", []PackEntry{
		regEntry("/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2", "glibc", 0o755),
	})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(shared): %v", err)
	}
	sharedDigest := reg.putBlob(sharedBuf.Bytes())
	sharedDesc := ocispec.Descriptor{
		MediaType: MediaTypeLayerTarZstd,
		Digest:    sharedDigest,
		Size:      int64(sharedBuf.Len()),
	}

	var amd64TopBuf bytes.Buffer
	amd64Diff, err := WriteDeterministicTar(ctx, &amd64TopBuf, "zstd", []PackEntry{
		regEntry("/etc/arch", "amd64", 0o644),
	})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(amd64): %v", err)
	}
	amd64TopDigest := reg.putBlob(amd64TopBuf.Bytes())
	amd64TopDesc := ocispec.Descriptor{
		MediaType: MediaTypeLayerTarZstd,
		Digest:    amd64TopDigest,
		Size:      int64(amd64TopBuf.Len()),
	}

	var arm64TopBuf bytes.Buffer
	arm64Diff, err := WriteDeterministicTar(ctx, &arm64TopBuf, "zstd", []PackEntry{
		regEntry("/etc/arch", "arm64", 0o644),
	})
	if err != nil {
		t.Fatalf("WriteDeterministicTar(arm64): %v", err)
	}
	arm64TopDigest := reg.putBlob(arm64TopBuf.Bytes())
	arm64TopDesc := ocispec.Descriptor{
		MediaType: MediaTypeLayerTarZstd,
		Digest:    arm64TopDigest,
		Size:      int64(arm64TopBuf.Len()),
	}

	amd64ImgCfg, _ := json.Marshal(ocispec.Image{
		Platform: ocispec.Platform{OS: "linux", Architecture: "amd64"},
		Config:   ocispec.ImageConfig{Env: []string{"PATH=/usr/bin:/bin"}},
		RootFS:   ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{sharedDiff, amd64Diff}},
	})
	amd64CfgDesc := ocispec.Descriptor{
		MediaType: MediaTypeOCIImageConfig,
		Digest:    reg.putBlob(amd64ImgCfg),
		Size:      int64(len(amd64ImgCfg)),
	}
	amd64ManifestRaw, _ := json.Marshal(ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageManifest,
		Config:    amd64CfgDesc,
		Layers:    []ocispec.Descriptor{sharedDesc, amd64TopDesc},
	})
	amd64ManifestDesc := reg.putManifest("base/ubuntu", "", MediaTypeOCIImageManifest, amd64ManifestRaw)
	amd64ManifestDesc.Platform = &ocispec.Platform{OS: "linux", Architecture: "amd64"}

	arm64ImgCfg, _ := json.Marshal(ocispec.Image{
		Platform: ocispec.Platform{OS: "linux", Architecture: "arm64"},
		Config:   ocispec.ImageConfig{Env: []string{"PATH=/usr/bin:/bin"}},
		RootFS:   ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{sharedDiff, arm64Diff}},
	})
	arm64CfgDesc := ocispec.Descriptor{
		MediaType: MediaTypeOCIImageConfig,
		Digest:    reg.putBlob(arm64ImgCfg),
		Size:      int64(len(arm64ImgCfg)),
	}
	arm64ManifestRaw, _ := json.Marshal(ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageManifest,
		Config:    arm64CfgDesc,
		Layers:    []ocispec.Descriptor{sharedDesc, arm64TopDesc},
	})
	arm64ManifestDesc := reg.putManifest("base/ubuntu", "", MediaTypeOCIImageManifest, arm64ManifestRaw)
	arm64ManifestDesc.Platform = &ocispec.Platform{OS: "linux", Architecture: "arm64"}

	indexRaw, _ := json.Marshal(ocispec.Index{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageIndex,
		Manifests: []ocispec.Descriptor{amd64ManifestDesc, arm64ManifestDesc},
	})
	reg.putManifest("base/ubuntu", "24.04", MediaTypeOCIImageIndex, indexRaw)

	var appTopBuf bytes.Buffer
	appDiff, _ := WriteDeterministicTar(ctx, &appTopBuf, "zstd", []PackEntry{
		regEntry("/etc/app", "v1", 0o644),
	})
	appTopDesc := ocispec.Descriptor{
		MediaType: MediaTypeLayerTarZstd,
		Digest:    reg.putBlob(appTopBuf.Bytes()),
		Size:      int64(appTopBuf.Len()),
	}
	appCfgRaw, _ := json.Marshal(ocispec.Image{
		Platform: ocispec.Platform{OS: "linux", Architecture: "arm64"},
		Config:   ocispec.ImageConfig{Env: []string{"PATH=/usr/bin:/bin"}},
		RootFS:   ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{sharedDiff, appDiff}},
	})
	appCfgDesc := ocispec.Descriptor{
		MediaType: MediaTypeOCIImageConfig,
		Digest:    reg.putBlob(appCfgRaw),
		Size:      int64(len(appCfgRaw)),
	}
	appManifestRaw, _ := json.Marshal(ocispec.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageManifest,
		Config:    appCfgDesc,
		Layers:    []ocispec.Descriptor{sharedDesc, appTopDesc},
	})
	reg.putManifest("base/app", "1.0", MediaTypeOCIImageManifest, appManifestRaw)

	store, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers"),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	pullOpts := PullOptions{
		OS:         "linux",
		Arch:       "arm64",
		PlainHTTP:  true,
		HTTPClient: srv.Client(),
		Username:   "tester",
		Password:   "secret",
	}

	rec1, err := store.Pull(ctx, "oci://"+host+"/base/ubuntu:24.04", pullOpts)
	if err != nil {
		t.Fatalf("Pull(multi-arch arm64) error = %v", err)
	}
	if rec1.Digest != arm64ManifestDesc.Digest || rec1.Config.Compat.Arch != "arm64" {
		t.Fatalf("unexpected arm64 pulled record: %+v", rec1)
	}
	if got := reg.getBlobFetchCount(sharedDigest); got != 1 {
		t.Fatalf("shared blob GET count after first pull = %d, want 1", got)
	}

	rec2, err := store.Pull(ctx, host+"/base/app:1.0", pullOpts)
	if err != nil {
		t.Fatalf("Pull(second image sharing blob) error = %v", err)
	}
	if len(rec2.LayerDigests) != 2 || rec2.LayerDigests[0] != sharedDigest {
		t.Fatalf("unexpected rec2 layers: %+v", rec2.LayerDigests)
	}
	if got := reg.getBlobFetchCount(sharedDigest); got != 1 {
		t.Fatalf("shared blob GET count after second pull = %d, want 1 (cross-image dedup)", got)
	}
}

func TestRegistryPushPullBowlArtifactRoundTrip(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	reg := newMockOCIRegistry("", "")
	srv := httptest.NewServer(reg.handler())
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")

	fixedNow := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)
	storeA, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "layers-a"),
		Now:     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("New(storeA) error = %v", err)
	}

	srcDir := filepath.Join(t.TempDir(), "uv-tool")
	if err := os.MkdirAll(filepath.Join(srcDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "bin", "uv"), []byte("uv-binary-payload"), 0o755); err != nil {
		t.Fatalf("write uv: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, DefaultManifestFilename), []byte(`schema: bowl.layer/v1
kind: tool
name: uv
version: 0.6.12
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  path:
    - /opt/bowl/tools/uv/bin
`), 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	packed, err := storeA.Pack(ctx, PackOptions{Dir: srcDir, CreatedAt: fixedNow})
	if err != nil {
		t.Fatalf("Pack() error = %v", err)
	}

	targetRef := "oci://" + host + "/starsrc/bowl-tool-uv:0.6.12"
	pushedDigest, err := storeA.Push(ctx, "local://uv:0.6.12", targetRef, PushOptions{
		PlainHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	if pushedDigest != packed.Digest.String() {
		t.Fatalf("pushed digest = %s, want %s", pushedDigest, packed.Digest)
	}

	poolB := pgtest.OpenPool(t)
	storeB, err := New(ctx, Options{
		DB:      poolB,
		DataDir: filepath.Join(t.TempDir(), "layers-b"),
	})
	if err != nil {
		t.Fatalf("New(storeB) error = %v", err)
	}

	pulled, err := storeB.Pull(ctx, targetRef, PullOptions{
		OS:         "linux",
		Arch:       "amd64",
		PlainHTTP:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("Pull(pushed artifact) error = %v", err)
	}
	if pulled.Digest != packed.Digest || pulled.ConfigDigest != packed.ConfigDigest {
		t.Fatalf("round-trip digest mismatch: got (%s, %s) want (%s, %s)", pulled.Digest, pulled.ConfigDigest, packed.Digest, packed.ConfigDigest)
	}
	if pulled.ArtifactType != MediaTypeBowlLayerArtifact || pulled.Config.Prefix != "/opt/bowl/tools/uv" {
		t.Fatalf("unexpected pulled bowl artifact: %+v", pulled)
	}
	if len(pulled.LayerDigests) != 1 || pulled.LayerDigests[0] != packed.LayerDigests[0] {
		t.Fatalf("layer digest mismatch: got %v want %v", pulled.LayerDigests, packed.LayerDigests)
	}
}

func TestPullGitHubReleaseOCITarAndTamperDetection(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	fixedNow := time.Date(2026, 12, 29, 7, 30, 0, 0, time.UTC)
	srcStore, err := New(ctx, Options{
		DB:      pool,
		DataDir: filepath.Join(t.TempDir(), "src-layers"),
		Now:     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("New(srcStore) error = %v", err)
	}

	toolDir := filepath.Join(t.TempDir(), "rg-tool")
	if err := os.MkdirAll(filepath.Join(toolDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(toolDir, "bin", "rg"), []byte("ripgrep-bin"), 0o755); err != nil {
		t.Fatalf("write rg: %v", err)
	}
	if err := os.WriteFile(filepath.Join(toolDir, DefaultManifestFilename), []byte(`schema: bowl.layer/v1
kind: tool
name: rg
version: 14.1.0
compat:
  os: linux
  arch: amd64
  abi: static
runtime:
  path:
    - /opt/bowl/tools/rg/bin
`), 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	packed, err := srcStore.Pack(ctx, PackOptions{Dir: toolDir, CreatedAt: fixedNow})
	if err != nil {
		t.Fatalf("Pack() error = %v", err)
	}

	validTarPath := filepath.Join(t.TempDir(), "rg-14.1.0-linux-amd64.oci.tar")
	if err := srcStore.ExportOCILayout(ctx, "local://rg:14.1.0", validTarPath); err != nil {
		t.Fatalf("ExportOCILayout() error = %v", err)
	}
	validTarBytes, err := os.ReadFile(validTarPath)
	if err != nil {
		t.Fatalf("ReadFile(validTar): %v", err)
	}

	tamperedTarPath := filepath.Join(t.TempDir(), "rg-tampered.oci.tar")
	if err := tamperTarBlob(validTarPath, tamperedTarPath, packed.LayerDigests[0].Encoded()); err != nil {
		t.Fatalf("tamperTarBlob() error = %v", err)
	}
	tamperedTarBytes, err := os.ReadFile(tamperedTarPath)
	if err != nil {
		t.Fatalf("ReadFile(tamperedTar): %v", err)
	}

	var serveTampered atomic.Bool
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gh-secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/repos/starsrc/bowl-tool-rg/releases/tags/v14.1.0":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(githubReleaseResponse{
				TagName: "v14.1.0",
				Assets: []githubReleaseAsset{
					{
						Name:               "rg-14.1.0-linux-arm64.oci.tar",
						BrowserDownloadURL: srv.URL + "/downloads/wrong-arch.oci.tar",
					},
					{
						Name:               "rg-14.1.0-linux-amd64.oci.tar",
						BrowserDownloadURL: srv.URL + "/downloads/rg-14.1.0-linux-amd64.oci.tar",
					},
				},
			})
		case "/downloads/rg-14.1.0-linux-amd64.oci.tar":
			w.Header().Set("Content-Type", "application/octet-stream")
			if serveTampered.Load() {
				_, _ = w.Write(tamperedTarBytes)
				return
			}
			_, _ = w.Write(validTarBytes)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	poolDst := pgtest.OpenPool(t)
	dstStore, err := New(ctx, Options{
		DB:      poolDst,
		DataDir: filepath.Join(t.TempDir(), "dst-layers"),
	})
	if err != nil {
		t.Fatalf("New(dstStore) error = %v", err)
	}

	ghOpts := PullOptions{
		OS:            "linux",
		Arch:          "amd64",
		HTTPClient:    srv.Client(),
		GitHubBaseURL: srv.URL,
		GitHubToken:   "gh-secret-token",
	}

	pinnedRef := "gh://starsrc/bowl-tool-rg@v14.1.0@" + packed.Digest.String()
	pulled, err := dstStore.Pull(ctx, pinnedRef, ghOpts)
	if err != nil {
		t.Fatalf("Pull(gh pinned valid) error = %v", err)
	}
	if pulled.Digest != packed.Digest || pulled.Config.Name != "rg" {
		t.Fatalf("unexpected gh pulled record: %+v", pulled)
	}

	wrongPinRef := "gh://starsrc/bowl-tool-rg@v14.1.0@" + digest.FromBytes([]byte("wrong-pin")).String()
	if _, err := dstStore.Pull(ctx, wrongPinRef, ghOpts); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("Pull(gh wrong pin) = %v, want ErrIntegrityMismatch", err)
	}

	serveTampered.Store(true)
	if _, err := dstStore.Pull(ctx, "gh://starsrc/bowl-tool-rg@v14.1.0", ghOpts); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("Pull(gh tampered warm cache) = %v, want ErrIntegrityMismatch", err)
	}

	poolCold := pgtest.OpenPool(t)
	coldStore, err := New(ctx, Options{
		DB:      poolCold,
		DataDir: filepath.Join(t.TempDir(), "cold-layers"),
	})
	if err != nil {
		t.Fatalf("New(coldStore) error = %v", err)
	}
	if _, err := coldStore.Pull(ctx, "gh://starsrc/bowl-tool-rg@v14.1.0", ghOpts); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("Pull(gh tampered cold cache) = %v, want ErrIntegrityMismatch", err)
	}
}
