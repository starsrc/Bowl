package layer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/opencontainers/go-digest"
)

const (
	defaultGitHubAPIBase = "https://api.github.com"
	maxGitHubMetadataLen = 2 << 20
)

type githubRef struct {
	Owner        string
	Repo         string
	Tag          string
	PinnedDigest digest.Digest
}

type githubReleaseResponse struct {
	TagName string               `json:"tag_name"`
	Assets  []githubReleaseAsset `json:"assets"`
}

type githubReleaseAsset struct {
	Name               string `json:"name"`
	URL                string `json:"url"`
	BrowserDownloadURL string `json:"browser_download_url"`
}

func parseGitHubRef(raw string) (githubRef, error) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "gh://") || strings.IndexByte(trimmed, 0) >= 0 {
		return githubRef{}, fmt.Errorf("%w: invalid github reference %q", ErrInvalidInput, raw)
	}
	rest := strings.TrimPrefix(trimmed, "gh://")

	var pinned digest.Digest
	if idx := strings.Index(rest, "@sha256:"); idx >= 0 {
		pinned = digest.Digest(rest[idx+1:])
		if err := validateSHA256Digest(pinned); err != nil {
			return githubRef{}, err
		}
		rest = rest[:idx]
	}

	repoPart, tag, ok := strings.Cut(rest, "@")
	if !ok || tag == "" || strings.ContainsAny(tag, "/ \t\r\n") || tag == "." || tag == ".." {
		return githubRef{}, fmt.Errorf("%w: github reference %q must have format gh://<owner>/<repo>@<tag>", ErrInvalidInput, raw)
	}
	owner, repo, ok := strings.Cut(repoPart, "/")
	if !ok || owner == "" || repo == "" || strings.Contains(repo, "/") || owner == "." || owner == ".." || repo == "." || repo == ".." {
		return githubRef{}, fmt.Errorf("%w: github reference %q has invalid owner/repo", ErrInvalidInput, raw)
	}
	if strings.ContainsAny(owner+repo, " \t\r\n") {
		return githubRef{}, fmt.Errorf("%w: github reference %q must not contain whitespace", ErrInvalidInput, raw)
	}
	return githubRef{
		Owner:        owner,
		Repo:         repo,
		Tag:          tag,
		PinnedDigest: pinned,
	}, nil
}

func (s *Store) pullGitHubRelease(ctx context.Context, rawRef string, opts PullOptions) (ArtifactRecord, error) {
	gh, err := parseGitHubRef(rawRef)
	if err != nil {
		return ArtifactRecord{}, err
	}

	baseURL := strings.TrimRight(strings.TrimSpace(opts.GitHubBaseURL), "/")
	if baseURL == "" {
		baseURL = defaultGitHubAPIBase
	}
	client := opts.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}

	releaseURL := fmt.Sprintf(
		"%s/repos/%s/%s/releases/tags/%s",
		baseURL,
		url.PathEscape(gh.Owner),
		url.PathEscape(gh.Repo),
		url.PathEscape(gh.Tag),
	)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, releaseURL, nil)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: build github request: %w", ErrInvalidInput, err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "bowl")
	if opts.GitHubToken != "" {
		req.Header.Set("Authorization", "Bearer "+opts.GitHubToken)
	}

	resp, err := client.Do(req)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: fetch github release %s: %w", rawRef, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return ArtifactRecord{}, fmt.Errorf("%w: github release %s", ErrNotFound, rawRef)
	}
	if resp.StatusCode != http.StatusOK {
		return ArtifactRecord{}, fmt.Errorf("layer: github release %s returned HTTP %d", rawRef, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxGitHubMetadataLen+1))
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: read github release response: %w", err)
	}
	if int64(len(body)) > maxGitHubMetadataLen {
		return ArtifactRecord{}, fmt.Errorf("%w: github release metadata exceeds limit", ErrInvalidInput)
	}

	var release githubReleaseResponse
	if err := json.Unmarshal(body, &release); err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: decode github release response: %w", ErrInvalidInput, err)
	}

	targetPlatform := resolveTargetPlatform(opts.OS, opts.Arch)
	asset, ok := selectGitHubOCITarAsset(release.Assets, targetPlatform)
	if !ok {
		return ArtifactRecord{}, fmt.Errorf("%w: github release %s has no .oci.tar asset", ErrNotFound, rawRef)
	}

	downloadURL := strings.TrimSpace(asset.BrowserDownloadURL)
	useOctetAccept := false
	if downloadURL == "" {
		downloadURL = strings.TrimSpace(asset.URL)
		useOctetAccept = true
	}
	if downloadURL == "" {
		return ArtifactRecord{}, fmt.Errorf("%w: github release asset %q has no download url", ErrInvalidInput, asset.Name)
	}

	tmpPath, err := s.downloadGitHubAsset(ctx, client, downloadURL, baseURL, opts.GitHubToken, useOctetAccept)
	if err != nil {
		return ArtifactRecord{}, err
	}
	defer os.Remove(tmpPath)

	imported, err := ImportOCILayoutTar(ctx, s.blobs, tmpPath, targetPlatform, gh.PinnedDigest)
	if err != nil {
		return ArtifactRecord{}, err
	}
	return s.RecordArtifact(ctx, imported.Artifact, rawRef, "", nil)
}

func selectGitHubOCITarAsset(assets []githubReleaseAsset, target Platform) (githubReleaseAsset, bool) {
	var candidates []githubReleaseAsset
	for _, a := range assets {
		if strings.HasSuffix(strings.ToLower(a.Name), ".oci.tar") {
			candidates = append(candidates, a)
		}
	}
	if len(candidates) == 0 {
		return githubReleaseAsset{}, false
	}
	if len(candidates) == 1 {
		return candidates[0], true
	}

	osArchNeedle := strings.ToLower(target.OS + "-" + target.Arch)
	archNeedle := strings.ToLower(target.Arch)
	for _, a := range candidates {
		if strings.Contains(strings.ToLower(a.Name), osArchNeedle) {
			return a, true
		}
	}
	for _, a := range candidates {
		if strings.Contains(strings.ToLower(a.Name), archNeedle) {
			return a, true
		}
	}
	return candidates[0], true
}

func (s *Store) downloadGitHubAsset(
	ctx context.Context,
	client *http.Client,
	downloadURL string,
	apiBaseURL string,
	token string,
	useOctetAccept bool,
) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, nil)
	if err != nil {
		return "", fmt.Errorf("%w: build asset download request: %w", ErrInvalidInput, err)
	}
	req.Header.Set("User-Agent", "bowl")
	if useOctetAccept {
		req.Header.Set("Accept", "application/octet-stream")
	}
	if token != "" && sameOriginOrHost(downloadURL, apiBaseURL) {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("layer: download github asset: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return "", fmt.Errorf("%w: github asset %s", ErrNotFound, downloadURL)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("layer: download github asset returned HTTP %d", resp.StatusCode)
	}

	tmp, err := os.CreateTemp(s.blobs.ingestDir, "gh-oci-*.tar")
	if err != nil {
		return "", fmt.Errorf("layer: create temp github asset file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("layer: write github asset: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("layer: close github asset: %w", err)
	}
	return tmpPath, nil
}

func sameOriginOrHost(rawA, rawB string) bool {
	uA, errA := url.Parse(rawA)
	uB, errB := url.Parse(rawB)
	if errA != nil || errB != nil {
		return false
	}
	return strings.EqualFold(uA.Host, uB.Host)
}
