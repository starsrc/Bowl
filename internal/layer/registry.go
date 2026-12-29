package layer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/credentials"
)

type PullOptions struct {
	OS            string
	Arch          string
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

func (s *Store) Pull(ctx context.Context, ref string, opts PullOptions) (ArtifactRecord, error) {
	if ctx == nil {
		return ArtifactRecord{}, ErrNilContext
	}
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return ArtifactRecord{}, fmt.Errorf("%w: pull reference must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return ArtifactRecord{}, err
	}
	if strings.HasPrefix(trimmed, "gh://") {
		return s.pullGitHubRelease(ctx, trimmed, opts)
	}
	if strings.HasPrefix(trimmed, "local://") || strings.HasPrefix(trimmed, "sha256:") {
		return ArtifactRecord{}, fmt.Errorf("%w: cannot pull local or bare digest reference %q", ErrInvalidInput, trimmed)
	}
	return s.pullRegistry(ctx, trimmed, opts)
}

func (s *Store) Push(ctx context.Context, localRef, targetRef string, opts PushOptions) (string, error) {
	if ctx == nil {
		return "", ErrNilContext
	}
	if strings.TrimSpace(localRef) == "" {
		return "", fmt.Errorf("%w: localRef must not be empty", ErrInvalidInput)
	}
	if strings.TrimSpace(targetRef) == "" {
		return "", fmt.Errorf("%w: targetRef must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	rec, err := s.Get(ctx, localRef)
	if err != nil {
		return "", err
	}
	_, parsedTarget, err := normalizeOCIRef(targetRef)
	if err != nil {
		return "", err
	}

	repo, err := newRemoteRepository(parsedTarget, opts.PlainHTTP, opts.HTTPClient, opts.Username, opts.Password)
	if err != nil {
		return "", err
	}

	manifestRaw, err := s.blobs.ReadAll(ctx, rec.Digest, maxManifestBytes)
	if err != nil {
		return "", err
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return "", fmt.Errorf("%w: decode local manifest %s: %w", ErrIntegrityMismatch, rec.Digest, err)
	}

	if err := s.pushBlobIfMissing(ctx, repo, manifest.Config); err != nil {
		return "", err
	}
	for _, layerDesc := range manifest.Layers {
		if err := s.pushBlobIfMissing(ctx, repo, layerDesc); err != nil {
			return "", err
		}
	}

	mt := manifest.MediaType
	if mt == "" {
		mt = rec.MediaType
	}
	if mt == "" {
		mt = MediaTypeOCIImageManifest
	}
	manifestDesc := ocispec.Descriptor{
		MediaType: mt,
		Digest:    rec.Digest,
		Size:      int64(len(manifestRaw)),
	}
	if err := repo.Manifests().PushReference(ctx, manifestDesc, bytes.NewReader(manifestRaw), parsedTarget.Reference); err != nil {
		return "", fmt.Errorf("layer: push manifest %s to %s: %w", rec.Digest, targetRef, err)
	}
	return rec.Digest.String(), nil
}

func (s *Store) pullRegistry(ctx context.Context, rawRef string, opts PullOptions) (ArtifactRecord, error) {
	canonicalRef, parsedRef, err := normalizeOCIRef(rawRef)
	if err != nil {
		return ArtifactRecord{}, err
	}
	repo, err := newRemoteRepository(parsedRef, opts.PlainHTTP, opts.HTTPClient, opts.Username, opts.Password)
	if err != nil {
		return ArtifactRecord{}, err
	}

	rootDesc, err := repo.Resolve(ctx, parsedRef.Reference)
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return ArtifactRecord{}, fmt.Errorf("%w: %s", ErrNotFound, rawRef)
		}
		return ArtifactRecord{}, fmt.Errorf("layer: resolve %s: %w", rawRef, err)
	}

	targetPlatform := resolveTargetPlatform(opts.OS, opts.Arch)
	manifestDesc := rootDesc
	if isIndexMediaType(rootDesc.MediaType) {
		idxRaw, err := fetchVerifiedFromRepo(ctx, repo, rootDesc, maxIndexBytes)
		if err != nil {
			return ArtifactRecord{}, err
		}
		var idx ocispec.Index
		if err := json.Unmarshal(idxRaw, &idx); err != nil {
			return ArtifactRecord{}, fmt.Errorf("%w: decode remote image index: %w", ErrInvalidInput, err)
		}
		manifestDesc, err = SelectIndexManifest(idx, targetPlatform)
		if err != nil {
			return ArtifactRecord{}, err
		}
	}

	if err := s.fetchBlobIfMissing(ctx, repo, manifestDesc); err != nil {
		return ArtifactRecord{}, err
	}
	manifestRaw, err := s.blobs.ReadAll(ctx, manifestDesc.Digest, maxManifestBytes)
	if err != nil {
		return ArtifactRecord{}, err
	}
	var manifest ocispec.Manifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: decode remote manifest: %w", ErrInvalidInput, err)
	}

	if err := s.fetchBlobIfMissing(ctx, repo, manifest.Config); err != nil {
		return ArtifactRecord{}, err
	}
	for _, layerDesc := range manifest.Layers {
		if err := s.fetchBlobIfMissing(ctx, repo, layerDesc); err != nil {
			return ArtifactRecord{}, err
		}
	}

	fallbackName, fallbackVersion := splitRefFallback(parsedRef.Repository + ":" + parsedRef.Reference)
	if strings.HasPrefix(parsedRef.Reference, "sha256:") {
		fallbackName = parsedRef.Repository
		fallbackVersion = ""
	}
	parsed, err := ParseManifestFromBlobs(ctx, s.blobs, manifestDesc, fallbackName, fallbackVersion)
	if err != nil {
		return ArtifactRecord{}, err
	}
	return s.RecordArtifact(ctx, parsed, canonicalRef, "", nil)
}

func (s *Store) fetchBlobIfMissing(ctx context.Context, repo *remote.Repository, desc ocispec.Descriptor) error {
	if err := validateSHA256Digest(desc.Digest); err != nil {
		return err
	}
	if desc.Size < 0 {
		return fmt.Errorf("%w: descriptor %s has negative size %d", ErrIntegrityMismatch, desc.Digest, desc.Size)
	}
	exists, err := s.blobs.Exists(ctx, desc.Digest)
	if err != nil {
		return err
	}
	if exists {
		size, sizeErr := s.blobs.Size(ctx, desc.Digest)
		if sizeErr != nil {
			return sizeErr
		}
		if desc.Size > 0 && size != desc.Size {
			return fmt.Errorf("%w: cached blob %s size %d != remote %d", ErrIntegrityMismatch, desc.Digest, size, desc.Size)
		}
		return nil
	}

	rc, err := repo.Fetch(ctx, desc)
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return fmt.Errorf("%w: remote blob %s", ErrNotFound, desc.Digest)
		}
		return fmt.Errorf("layer: fetch remote blob %s: %w", desc.Digest, err)
	}
	defer rc.Close()

	return s.blobs.PutVerified(ctx, desc, rc)
}

func (s *Store) pushBlobIfMissing(ctx context.Context, repo *remote.Repository, desc ocispec.Descriptor) error {
	if err := validateSHA256Digest(desc.Digest); err != nil {
		return err
	}
	exists, err := repo.Blobs().Exists(ctx, desc)
	if err != nil {
		return fmt.Errorf("layer: check remote blob %s: %w", desc.Digest, err)
	}
	if exists {
		return nil
	}
	rc, err := s.blobs.Open(ctx, desc.Digest)
	if err != nil {
		return err
	}
	defer rc.Close()

	if err := repo.Blobs().Push(ctx, desc, rc); err != nil {
		return fmt.Errorf("layer: push blob %s: %w", desc.Digest, err)
	}
	return nil
}

func fetchVerifiedFromRepo(ctx context.Context, repo *remote.Repository, desc ocispec.Descriptor, maxBytes int64) ([]byte, error) {
	if err := validateSHA256Digest(desc.Digest); err != nil {
		return nil, err
	}
	if desc.Size < 0 || desc.Size > maxBytes {
		return nil, fmt.Errorf("%w: remote descriptor %s has invalid size %d", ErrIntegrityMismatch, desc.Digest, desc.Size)
	}
	rc, err := repo.Fetch(ctx, desc)
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return nil, fmt.Errorf("%w: remote descriptor %s", ErrNotFound, desc.Digest)
		}
		return nil, fmt.Errorf("layer: fetch %s: %w", desc.Digest, err)
	}
	defer rc.Close()

	vr := content.NewVerifyReader(rc, desc)
	raw, err := io.ReadAll(io.LimitReader(vr, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read remote %s: %w", ErrIntegrityMismatch, desc.Digest, err)
	}
	if err := vr.Verify(); err != nil {
		return nil, fmt.Errorf("%w: verify remote %s: %w", ErrIntegrityMismatch, desc.Digest, err)
	}
	return raw, nil
}

func normalizeOCIRef(raw string) (string, registry.Reference, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.IndexByte(trimmed, 0) >= 0 {
		return "", registry.Reference{}, fmt.Errorf("%w: invalid oci reference %q", ErrInvalidInput, raw)
	}
	bare := strings.TrimPrefix(trimmed, "oci://")
	if bare == "" || strings.Contains(bare, "://") {
		return "", registry.Reference{}, fmt.Errorf("%w: invalid oci reference %q", ErrInvalidInput, raw)
	}

	normalized := bare
	slashIdx := strings.IndexByte(bare, '/')
	if slashIdx < 0 {
		normalized = "docker.io/library/" + bare
	} else {
		first := bare[:slashIdx]
		if !isRegistryHost(first) {
			normalized = "docker.io/" + bare
		}
	}

	parsed, err := registry.ParseReference(normalized)
	if err != nil {
		return "", registry.Reference{}, fmt.Errorf("%w: parse oci reference %q: %w", ErrInvalidInput, raw, err)
	}
	if parsed.Reference == "" {
		parsed.Reference = "latest"
	}
	if strings.HasPrefix(parsed.Reference, "sha256:") {
		if err := validateSHA256Digest(digest.Digest(parsed.Reference)); err != nil {
			return "", registry.Reference{}, err
		}
	}
	return "oci://" + bare, parsed, nil
}

func isRegistryHost(seg string) bool {
	return seg == "localhost" || strings.ContainsAny(seg, ".:")
}

func newRemoteRepository(
	parsed registry.Reference,
	plainHTTP bool,
	httpClient *http.Client,
	username string,
	password string,
) (*remote.Repository, error) {
	repo, err := remote.NewRepository(parsed.Registry + "/" + parsed.Repository)
	if err != nil {
		return nil, fmt.Errorf("%w: create remote repository %s/%s: %w", ErrInvalidInput, parsed.Registry, parsed.Repository, err)
	}
	repo.PlainHTTP = plainHTTP

	client := &auth.Client{
		Client: httpClient,
		Header: http.Header{
			"User-Agent": {"bowl"},
		},
		Cache: auth.NewCache(),
	}
	if client.Client == nil {
		client.Client = auth.DefaultClient.Client
	}
	if username != "" || password != "" {
		client.Credential = auth.StaticCredential(parsed.Registry, auth.Credential{
			Username: username,
			Password: password,
		})
	} else if credStore, credErr := credentials.NewStoreFromDocker(credentials.StoreOptions{}); credErr == nil {
		client.Credential = credentials.Credential(credStore)
	}
	repo.Client = client
	return repo, nil
}

func resolveTargetPlatform(osName, arch string) Platform {
	wantOS := strings.TrimSpace(osName)
	if wantOS == "" || wantOS == "any" {
		wantOS = "linux"
	}
	wantArch := strings.TrimSpace(arch)
	if wantArch == "" || wantArch == "any" {
		wantArch = runtime.GOARCH
	}
	return Platform{OS: wantOS, Arch: wantArch}
}
