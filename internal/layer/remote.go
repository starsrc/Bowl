package layer

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/credentials"

	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type PullOptions struct {
	Platform      Platform
	PlainHTTP     bool
	HTTPClient    *http.Client
	Username      string
	Password      string
	GitHubBaseURL string
	GitHubToken   string
}

type PushOptions struct {
	PlainHTTP  bool
	HTTPClient *http.Client
	Username   string
	Password   string
}

type ImportOptions struct {
	Platform     Platform
	PinnedDigest digest.Digest
	Ref          string
}

func (s *Store) Pull(ctx context.Context, ref string, opts PullOptions) (ArtifactRecord, error) {
	trimmed := strings.TrimSpace(ref)
	if strings.HasPrefix(trimmed, "gh://") {
		rest := strings.TrimPrefix(trimmed, "gh://")
		var pinned digest.Digest
		if idx := strings.Index(rest, "@sha256:"); idx >= 0 {
			pinned = digest.Digest(rest[idx+1:])
			rest = rest[:idx]
		}
		repoPart, tag, ok := strings.Cut(rest, "@")
		owner, repoName, ok2 := strings.Cut(repoPart, "/")
		if !ok || !ok2 || owner == "" || repoName == "" || tag == "" || strings.Contains(repoName, "/") || strings.Contains(tag, "/") {
			return ArtifactRecord{}, fmt.Errorf("%w: invalid github reference %q", ErrInvalidInput, ref)
		}

		baseURL := strings.TrimRight(strings.TrimSpace(opts.GitHubBaseURL), "/")
		if baseURL == "" {
			baseURL = "https://api.github.com"
		}
		client := opts.HTTPClient
		if client == nil {
			client = http.DefaultClient
		}

		releaseURL := fmt.Sprintf("%s/repos/%s/%s/releases/tags/%s", baseURL, url.PathEscape(owner), url.PathEscape(repoName), url.PathEscape(tag))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, releaseURL, nil)
		if err != nil {
			return ArtifactRecord{}, err
		}
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("User-Agent", "bowl")
		if opts.GitHubToken != "" {
			req.Header.Set("Authorization", "Bearer "+opts.GitHubToken)
		}
		resp, err := client.Do(req)
		if err != nil {
			return ArtifactRecord{}, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return ArtifactRecord{}, fmt.Errorf("layer: github release %s returned HTTP %d", trimmed, resp.StatusCode)
		}

		type ghAsset struct {
			Name               string `json:"name"`
			BrowserDownloadURL string `json:"browser_download_url"`
		}
		var release struct {
			Assets []ghAsset `json:"assets"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&release); err != nil {
			return ArtifactRecord{}, fmt.Errorf("%w: decode github release: %w", ErrInvalidInput, err)
		}

		var candidates []ghAsset
		for _, a := range release.Assets {
			if strings.HasSuffix(strings.ToLower(a.Name), ".oci.tar") {
				candidates = append(candidates, a)
			}
		}
		if len(candidates) == 0 {
			return ArtifactRecord{}, fmt.Errorf("%w: no .oci.tar asset in %s", ErrNotFound, trimmed)
		}
		asset := candidates[0]
		if len(candidates) > 1 {
			def := DefaultPlatform()
			wantOS, wantArch := opts.Platform.OS, opts.Platform.Arch
			if wantOS == "" || wantOS == "any" {
				wantOS = def.OS
			}
			if wantArch == "" || wantArch == "any" {
				wantArch = def.Arch
			}
			idx := -1
			for _, needle := range []string{strings.ToLower(wantOS + "-" + wantArch), strings.ToLower(wantArch)} {
				if idx = slices.IndexFunc(candidates, func(a ghAsset) bool {
					return strings.Contains(strings.ToLower(a.Name), needle)
				}); idx >= 0 {
					break
				}
			}
			if idx < 0 {
				return ArtifactRecord{}, fmt.Errorf("%w: no .oci.tar asset matching %s/%s in %s", ErrIncompatible, wantOS, wantArch, trimmed)
			}
			asset = candidates[idx]
		}

		dlReq, err := http.NewRequestWithContext(ctx, http.MethodGet, asset.BrowserDownloadURL, nil)
		if err != nil {
			return ArtifactRecord{}, err
		}
		dlReq.Header.Set("User-Agent", "bowl")
		if opts.GitHubToken != "" {
			dlReq.Header.Set("Authorization", "Bearer "+opts.GitHubToken)
		}
		dlResp, err := client.Do(dlReq)
		if err != nil {
			return ArtifactRecord{}, err
		}
		defer dlResp.Body.Close()
		if dlResp.StatusCode != http.StatusOK {
			return ArtifactRecord{}, fmt.Errorf("layer: download github asset returned HTTP %d", dlResp.StatusCode)
		}

		tmp, err := os.CreateTemp(s.ingestDir, "gh-oci-*.tar")
		if err != nil {
			return ArtifactRecord{}, err
		}
		tmpPath := tmp.Name()
		defer os.Remove(tmpPath)
		if _, err := io.Copy(tmp, dlResp.Body); err != nil {
			_ = tmp.Close()
			return ArtifactRecord{}, err
		}
		if err := tmp.Close(); err != nil {
			return ArtifactRecord{}, err
		}
		return s.ImportOCILayout(ctx, tmpPath, ImportOptions{
			Platform:     opts.Platform,
			PinnedDigest: pinned,
			Ref:          trimmed,
		})
	}

	canonicalRef, parsedRef, repo, err := newRemoteRepository(trimmed, opts.PlainHTTP, opts.HTTPClient, opts.Username, opts.Password)
	if err != nil {
		return ArtifactRecord{}, err
	}

	rootDesc, err := repo.Resolve(ctx, parsedRef.Reference)
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return ArtifactRecord{}, fmt.Errorf("%w: %s", ErrNotFound, trimmed)
		}
		return ArtifactRecord{}, err
	}

	manifestDesc := rootDesc
	if rootDesc.MediaType == MediaTypeOCIImageIndex || rootDesc.MediaType == MediaTypeDockerManifestListV2 {
		rc, err := repo.Fetch(ctx, rootDesc)
		if err != nil {
			return ArtifactRecord{}, err
		}
		vr := content.NewVerifyReader(rc, rootDesc)
		idxRaw, readErr := io.ReadAll(vr)
		verifyErr := vr.Verify()
		_ = rc.Close()
		if readErr != nil || verifyErr != nil {
			return ArtifactRecord{}, fmt.Errorf("%w: verify index %s", ErrIntegrityMismatch, rootDesc.Digest)
		}
		var idx ocispec.Index
		if err := json.Unmarshal(idxRaw, &idx); err != nil {
			return ArtifactRecord{}, fmt.Errorf("%w: decode image index: %w", ErrInvalidInput, err)
		}
		if manifestDesc, err = selectIndexManifest(idx, opts.Platform); err != nil {
			return ArtifactRecord{}, err
		}
	}

	fetchMissing := func(desc ocispec.Descriptor) error {
		exists, err := s.blobs.Exists(ctx, desc)
		if err != nil || exists {
			return err
		}
		rc, err := repo.Fetch(ctx, desc)
		if err != nil {
			if errors.Is(err, errdef.ErrNotFound) {
				return fmt.Errorf("%w: %s", ErrNotFound, desc.Digest)
			}
			return err
		}
		defer rc.Close()
		return s.putBlobVerified(ctx, desc, rc)
	}

	if err := fetchMissing(manifestDesc); err != nil {
		return ArtifactRecord{}, err
	}
	manifestRaw, err := s.readBlob(ctx, manifestDesc.Digest)
	if err != nil {
		return ArtifactRecord{}, err
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: decode manifest: %w", ErrInvalidInput, err)
	}
	for _, desc := range append([]ocispec.Descriptor{manifest.Config}, manifest.Layers...) {
		if err := fetchMissing(desc); err != nil {
			return ArtifactRecord{}, err
		}
	}

	fallbackVersion := parsedRef.Reference
	if strings.HasPrefix(fallbackVersion, "sha256:") {
		fallbackVersion = ""
	}
	parsed, err := s.parseManifestFromBlobs(ctx, manifestDesc, parsedRef.Repository, fallbackVersion)
	if err != nil {
		return ArtifactRecord{}, err
	}
	return s.recordArtifact(ctx, parsed, canonicalRef, "", nil)
}

func (s *Store) Push(ctx context.Context, localRef, targetRef string, opts PushOptions) (digest.Digest, error) {
	var targets []sqlcgen.ListRefsByRefRow
	if strings.HasPrefix(localRef, "sha256:") {
		targets = []sqlcgen.ListRefsByRefRow{{Digest: localRef}}
	} else {
		if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
			var err error
			targets, err = sqlcgen.New(tx).ListRefsByRef(ctx, localRef)
			return err
		}); err != nil {
			return "", err
		}
		if len(targets) == 0 {
			return "", ErrNotFound
		}
	}

	_, parsedTarget, repo, err := newRemoteRepository(targetRef, opts.PlainHTTP, opts.HTTPClient, opts.Username, opts.Password)
	if err != nil {
		return "", err
	}

	pushedBlobs := make(map[digest.Digest]struct{})
	pushBlobs := func(manifest ocispec.Manifest) error {
		for _, desc := range append([]ocispec.Descriptor{manifest.Config}, manifest.Layers...) {
			if _, ok := pushedBlobs[desc.Digest]; ok {
				continue
			}
			exists, err := repo.Blobs().Exists(ctx, desc)
			if err != nil {
				return err
			}
			if !exists {
				rc, err := s.OpenBlob(ctx, desc.Digest)
				if err != nil {
					return err
				}
				pushErr := repo.Blobs().Push(ctx, desc, rc)
				_ = rc.Close()
				if pushErr != nil {
					return pushErr
				}
			}
			pushedBlobs[desc.Digest] = struct{}{}
		}
		return nil
	}

	indexManifests := make([]ocispec.Descriptor, 0, len(targets))
	for _, t := range targets {
		rec, err := s.Get(ctx, t.Digest, Platform{})
		if err != nil {
			return "", err
		}
		manifestRaw, err := s.readBlob(ctx, rec.Digest)
		if err != nil {
			return "", err
		}
		var manifest ocispec.Manifest
		if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
			return "", fmt.Errorf("%w: decode manifest %s: %w", ErrIntegrityMismatch, rec.Digest, err)
		}
		if err := pushBlobs(manifest); err != nil {
			return "", err
		}
		desc := ocispec.Descriptor{MediaType: rec.MediaType, Digest: rec.Digest, Size: int64(len(manifestRaw))}
		if len(targets) == 1 {
			if err := repo.Manifests().PushReference(ctx, desc, bytes.NewReader(manifestRaw), parsedTarget.Reference); err != nil {
				return "", err
			}
			return rec.Digest, nil
		}
		desc.Platform = &ocispec.Platform{OS: t.Os, Architecture: t.Arch}
		if err := repo.Manifests().Push(ctx, desc, bytes.NewReader(manifestRaw)); err != nil {
			return "", err
		}
		indexManifests = append(indexManifests, desc)
	}

	indexBytes, err := json.Marshal(ocispec.Index{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageIndex,
		Manifests: indexManifests,
	})
	if err != nil {
		return "", err
	}
	indexDesc := ocispec.Descriptor{
		MediaType: MediaTypeOCIImageIndex,
		Digest:    digest.FromBytes(indexBytes),
		Size:      int64(len(indexBytes)),
	}
	if err := repo.Manifests().PushReference(ctx, indexDesc, bytes.NewReader(indexBytes), parsedTarget.Reference); err != nil {
		return "", err
	}
	return indexDesc.Digest, nil
}

func (s *Store) ExportOCILayout(ctx context.Context, refOrDigest, destPath string) error {
	var targets []sqlcgen.ListRefsByRefRow
	if strings.HasPrefix(refOrDigest, "sha256:") {
		targets = []sqlcgen.ListRefsByRefRow{{Digest: refOrDigest}}
	} else {
		if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
			var err error
			targets, err = sqlcgen.New(tx).ListRefsByRef(ctx, refOrDigest)
			return err
		}); err != nil {
			return err
		}
		if len(targets) == 0 {
			return ErrNotFound
		}
	}

	type exportItem struct {
		desc        ocispec.Descriptor
		manifestRaw []byte
		manifest    ocispec.Manifest
	}
	items := make([]exportItem, 0, len(targets))
	indexManifests := make([]ocispec.Descriptor, 0, len(targets))
	multi := len(targets) > 1

	for _, t := range targets {
		rec, err := s.Get(ctx, t.Digest, Platform{})
		if err != nil {
			return err
		}
		manifestRaw, err := s.readBlob(ctx, rec.Digest)
		if err != nil {
			return err
		}
		var manifest ocispec.Manifest
		if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
			return fmt.Errorf("%w: decode manifest %s: %w", ErrInvalidInput, rec.Digest, err)
		}
		desc := ocispec.Descriptor{MediaType: rec.MediaType, Digest: rec.Digest, Size: int64(len(manifestRaw))}
		if multi {
			desc.Platform = &ocispec.Platform{OS: t.Os, Architecture: t.Arch}
		} else if !strings.HasPrefix(refOrDigest, "sha256:") {
			desc.Annotations = map[string]string{ocispec.AnnotationRefName: refOrDigest}
		}
		items = append(items, exportItem{desc: desc, manifestRaw: manifestRaw, manifest: manifest})
		indexManifests = append(indexManifests, desc)
	}

	layoutBytes, err := json.Marshal(ocispec.ImageLayout{Version: ocispec.ImageLayoutVersion})
	if err != nil {
		return err
	}
	indexBytes, err := json.Marshal(ocispec.Index{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: MediaTypeOCIImageIndex,
		Manifests: indexManifests,
	})
	if err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	f, err := os.Create(destPath)
	if err != nil {
		return err
	}
	tw := tar.NewWriter(f)

	writeBytes := func(name string, data []byte) error {
		if err := tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg,
			Name:     name,
			Mode:     0o644,
			Size:     int64(len(data)),
			Format:   tar.FormatPAX,
		}); err != nil {
			return err
		}
		_, err := tw.Write(data)
		return err
	}

	if err := writeBytes(ocispec.ImageLayoutFile, layoutBytes); err != nil {
		_ = f.Close()
		return err
	}
	if err := writeBytes(ocispec.ImageIndexFile, indexBytes); err != nil {
		_ = f.Close()
		return err
	}

	seen := make(map[digest.Digest]struct{})
	for _, item := range items {
		if _, ok := seen[item.desc.Digest]; !ok {
			seen[item.desc.Digest] = struct{}{}
			if err := writeBytes("blobs/sha256/"+item.desc.Digest.Encoded(), item.manifestRaw); err != nil {
				_ = f.Close()
				return err
			}
		}
		for _, desc := range append([]ocispec.Descriptor{item.manifest.Config}, item.manifest.Layers...) {
			if _, ok := seen[desc.Digest]; ok {
				continue
			}
			seen[desc.Digest] = struct{}{}
			if err := tw.WriteHeader(&tar.Header{
				Typeflag: tar.TypeReg,
				Name:     "blobs/sha256/" + desc.Digest.Encoded(),
				Mode:     0o644,
				Size:     desc.Size,
				Format:   tar.FormatPAX,
			}); err != nil {
				_ = f.Close()
				return err
			}
			rc, err := s.OpenBlob(ctx, desc.Digest)
			if err != nil {
				_ = f.Close()
				return err
			}
			_, copyErr := io.Copy(tw, rc)
			_ = rc.Close()
			if copyErr != nil {
				_ = f.Close()
				return copyErr
			}
		}
	}
	if err := tw.Close(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (s *Store) ImportOCILayout(ctx context.Context, tarPath string, opts ImportOptions) (ArtifactRecord, error) {
	if opts.Ref != "" {
		if err := ValidateUserRef(opts.Ref); err != nil {
			return ArtifactRecord{}, err
		}
	}

	roStore, err := oci.NewFromTar(ctx, tarPath)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: open oci tar: %w", ErrInvalidInput, err)
	}

	f, err := os.Open(tarPath)
	if err != nil {
		return ArtifactRecord{}, err
	}
	var index ocispec.Index
	for tr := tar.NewReader(f); ; {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = f.Close()
			return ArtifactRecord{}, fmt.Errorf("%w: read oci tar: %w", ErrInvalidInput, err)
		}
		if strings.TrimPrefix(path.Clean("/"+hdr.Name), "/") == ocispec.ImageIndexFile {
			if err := json.NewDecoder(tr).Decode(&index); err != nil {
				_ = f.Close()
				return ArtifactRecord{}, fmt.Errorf("%w: decode index.json: %w", ErrInvalidInput, err)
			}
			break
		}
	}
	_ = f.Close()
	if len(index.Manifests) == 0 {
		return ArtifactRecord{}, fmt.Errorf("%w: missing or empty index.json", ErrInvalidInput)
	}

	var manifestDesc ocispec.Descriptor
	switch {
	case opts.PinnedDigest != "":
		idx := slices.IndexFunc(index.Manifests, func(d ocispec.Descriptor) bool {
			return d.Digest == opts.PinnedDigest
		})
		if idx < 0 {
			return ArtifactRecord{}, fmt.Errorf("%w: pinned digest %s not found", ErrIntegrityMismatch, opts.PinnedDigest)
		}
		manifestDesc = index.Manifests[idx]
	case len(index.Manifests) == 1:
		manifestDesc = index.Manifests[0]
	default:
		if manifestDesc, err = selectIndexManifest(index, opts.Platform); err != nil {
			return ArtifactRecord{}, err
		}
	}

	rc, err := roStore.Fetch(ctx, manifestDesc)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: fetch %s: %w", ErrIntegrityMismatch, manifestDesc.Digest, err)
	}
	vr := content.NewVerifyReader(rc, manifestDesc)
	manifestRaw, readErr := io.ReadAll(vr)
	verifyErr := vr.Verify()
	_ = rc.Close()
	if readErr != nil || verifyErr != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: verify manifest %s", ErrIntegrityMismatch, manifestDesc.Digest)
	}

	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: decode manifest: %w", ErrInvalidInput, err)
	}

	for _, desc := range append([]ocispec.Descriptor{manifest.Config}, manifest.Layers...) {
		exists, err := s.blobs.Exists(ctx, desc)
		if err != nil {
			return ArtifactRecord{}, err
		}
		if exists {
			continue
		}
		rc, err := roStore.Fetch(ctx, desc)
		if err != nil {
			return ArtifactRecord{}, fmt.Errorf("%w: fetch %s: %w", ErrIntegrityMismatch, desc.Digest, err)
		}
		putErr := s.putBlobVerified(ctx, desc, rc)
		_ = rc.Close()
		if putErr != nil {
			return ArtifactRecord{}, putErr
		}
	}
	if err := s.putBlobVerified(ctx, manifestDesc, bytes.NewReader(manifestRaw)); err != nil {
		return ArtifactRecord{}, err
	}

	refName := manifestDesc.Annotations[ocispec.AnnotationRefName]
	refHint := refName
	if refHint == "" {
		refHint = strings.TrimSpace(opts.Ref)
	}
	for _, prefix := range []string{"local://", "oci://", "gh://"} {
		refHint = strings.TrimPrefix(refHint, prefix)
	}
	if idx := strings.IndexByte(refHint, '@'); idx >= 0 {
		refHint = refHint[:idx]
	}
	fallbackName, fallbackVersion := refHint, ""
	if c := strings.LastIndexByte(refHint, ':'); c > strings.LastIndexByte(refHint, '/') {
		fallbackName, fallbackVersion = refHint[:c], refHint[c+1:]
	}

	parsed, err := s.parseManifestFromBlobs(ctx, manifestDesc, fallbackName, fallbackVersion)
	if err != nil {
		return ArtifactRecord{}, err
	}
	ref := opts.Ref
	if ref == "" {
		if refName != "" {
			ref = refName
		} else {
			ref = fmt.Sprintf("local://%s:%s", parsed.config.Name, parsed.config.Version)
		}
	}
	if err := ValidateUserRef(ref); err != nil {
		return ArtifactRecord{}, err
	}
	return s.recordArtifact(ctx, parsed, ref, "", nil)
}

func (s *Store) parseManifestFromBlobs(
	ctx context.Context,
	manifestDesc ocispec.Descriptor,
	fallbackName string,
	fallbackVersion string,
) (parsedArtifact, error) {
	raw, err := s.readBlob(ctx, manifestDesc.Digest)
	if err != nil {
		return parsedArtifact{}, err
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return parsedArtifact{}, fmt.Errorf("%w: unmarshal manifest: %w", ErrInvalidInput, err)
	}
	cfgRaw, err := s.readBlob(ctx, manifest.Config.Digest)
	if err != nil {
		return parsedArtifact{}, err
	}

	if manifest.ArtifactType == MediaTypeBowlLayerArtifact || manifest.Config.MediaType == MediaTypeBowlLayerConfig {
		cfg, err := ParseConfigJSON(cfgRaw)
		if err != nil {
			return parsedArtifact{}, err
		}
		return parsedArtifact{
			manifestDigest:  manifestDesc.Digest,
			manifestSize:    int64(len(raw)),
			mediaType:       MediaTypeOCIImageManifest,
			artifactType:    MediaTypeBowlLayerArtifact,
			configDigest:    manifest.Config.Digest,
			configMediaType: manifest.Config.MediaType,
			configSize:      int64(len(cfgRaw)),
			config:          cfg,
			layers:          manifest.Layers,
		}, nil
	}

	var img ocispec.Image
	if err := json.Unmarshal(cfgRaw, &img); err != nil {
		return parsedArtifact{}, fmt.Errorf("%w: unmarshal image config: %w", ErrInvalidInput, err)
	}
	osName, arch := strings.TrimSpace(img.OS), strings.TrimSpace(img.Architecture)
	if osName == "" || arch == "" {
		return parsedArtifact{}, fmt.Errorf("%w: image config missing os or architecture", ErrInvalidInput)
	}

	name := strings.ToLower(strings.TrimSpace(fallbackName))
	if idx := strings.LastIndexByte(name, '/'); idx >= 0 {
		name = name[idx+1:]
	}
	version := strings.TrimSpace(fallbackVersion)
	if version == "" {
		version = manifestDesc.Digest.Encoded()[:12]
	}

	rt := &RuntimeConfig{User: strings.TrimSpace(img.Config.User)}
	if wd := strings.TrimSpace(img.Config.WorkingDir); wd != "" {
		rt.Workdir = path.Clean(wd)
	}
	env := make(map[string]string)
	for _, entry := range img.Config.Env {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			return parsedArtifact{}, fmt.Errorf("%w: invalid image env %q", ErrInvalidInput, entry)
		}
		if k == "PATH" {
			for _, p := range strings.Split(v, ":") {
				if p != "" {
					rt.Path = append(rt.Path, path.Clean(p))
				}
			}
			continue
		}
		env[k] = v
	}
	if len(env) > 0 {
		rt.Env = env
	}
	if len(rt.Path) == 0 && len(rt.Env) == 0 && rt.Workdir == "" && rt.User == "" {
		rt = nil
	}

	var createdAt string
	if img.Created != nil && !img.Created.IsZero() {
		createdAt = img.Created.UTC().Format(time.RFC3339)
	}
	cfg := Config{
		Schema:    SchemaVersion,
		Kind:      KindRootfs,
		Name:      name,
		Version:   version,
		Prefix:    "/",
		Compat:    Compat{OS: osName, Arch: arch, ABI: ABIAny},
		Runtime:   rt,
		CreatedAt: createdAt,
	}
	if err := ValidateConfig(&cfg); err != nil {
		return parsedArtifact{}, err
	}
	mediaType := manifest.MediaType
	if mediaType == "" {
		mediaType = manifestDesc.MediaType
	}
	if mediaType == "" {
		mediaType = MediaTypeOCIImageManifest
	}
	return parsedArtifact{
		manifestDigest:  manifestDesc.Digest,
		manifestSize:    int64(len(raw)),
		mediaType:       mediaType,
		configDigest:    manifest.Config.Digest,
		configMediaType: manifest.Config.MediaType,
		configSize:      int64(len(cfgRaw)),
		config:          cfg,
		layers:          manifest.Layers,
		diffIDs:         img.RootFS.DiffIDs,
	}, nil
}

func selectIndexManifest(index ocispec.Index, target Platform) (ocispec.Descriptor, error) {
	def := DefaultPlatform()
	wantOS, wantArch := strings.TrimSpace(target.OS), strings.TrimSpace(target.Arch)
	if wantOS == "" {
		wantOS = def.OS
	}
	if wantArch == "" {
		wantArch = def.Arch
	}
	for _, candidate := range [3][2]string{{wantOS, wantArch}, {wantOS, "any"}, {"any", "any"}} {
		for _, desc := range index.Manifests {
			if desc.Platform != nil && desc.Platform.OS == candidate[0] && desc.Platform.Architecture == candidate[1] {
				return desc, nil
			}
		}
	}
	return ocispec.Descriptor{}, fmt.Errorf("%w: no manifest matching %s/%s", ErrIncompatible, wantOS, wantArch)
}

func newRemoteRepository(
	rawRef string,
	plainHTTP bool,
	httpClient *http.Client,
	username string,
	password string,
) (string, registry.Reference, *remote.Repository, error) {
	bare := strings.TrimPrefix(strings.TrimSpace(rawRef), "oci://")
	normalized := bare
	if slashIdx := strings.IndexByte(bare, '/'); slashIdx < 0 {
		normalized = "docker.io/library/" + bare
	} else if first := bare[:slashIdx]; first != "localhost" && !strings.ContainsAny(first, ".:") {
		normalized = "docker.io/" + bare
	}

	parsed, err := registry.ParseReference(normalized)
	if err != nil {
		return "", registry.Reference{}, nil, fmt.Errorf("%w: parse oci reference %q: %w", ErrInvalidInput, rawRef, err)
	}
	if parsed.Reference == "" {
		parsed.Reference = "latest"
	}

	repo, err := remote.NewRepository(parsed.Registry + "/" + parsed.Repository)
	if err != nil {
		return "", registry.Reference{}, nil, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	repo.PlainHTTP = plainHTTP

	client := &auth.Client{
		Client: httpClient,
		Header: http.Header{"User-Agent": {"bowl"}},
		Cache:  auth.NewCache(),
	}
	if client.Client == nil {
		client.Client = auth.DefaultClient.Client
	}
	if username != "" || password != "" {
		client.Credential = auth.StaticCredential(parsed.Registry, auth.Credential{
			Username: username,
			Password: password,
		})
	} else {
		credStore, err := credentials.NewStoreFromDocker(credentials.StoreOptions{})
		if err != nil {
			return "", registry.Reference{}, nil, fmt.Errorf("layer: load docker credentials: %w", err)
		}
		client.Credential = credentials.Credential(credStore)
	}
	repo.Client = client
	return "oci://" + bare, parsed, repo, nil
}
