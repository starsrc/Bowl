package env

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/env/metadata"
	"github.com/starsrc/bowl/internal/env/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/pkg/idval"
	"github.com/starsrc/bowl/pkg/pg"
)

const (
	SystemAgentToolName = "bowl-agent"
	SystemAgentPrefix   = "/opt/bowl/tools/bowl-agent"
	SystemAgentBinPath  = "/opt/bowl/tools/bowl-agent/bin/bowl-agent"
)

var (
	ErrInvalidInput      = errors.New("env: invalid input")
	ErrNotFound          = errors.New("env: not found")
	ErrAlreadyExists     = errors.New("env: already exists")
	ErrConflict          = errors.New("env: conflict")
	ErrPolicyViolation   = errors.New("env: policy violation")
	ErrIncompatible      = errors.New("env: incompatible")
	ErrIntegrityMismatch = errors.New("env: integrity mismatch")
)

type LayerSource interface {
	Get(ctx context.Context, refOrDigest string, platform layer.Platform) (layer.ArtifactRecord, error)
	GetBlobMeta(ctx context.Context, digests []digest.Digest) (map[digest.Digest]layer.BlobRecord, error)
	OpenBlob(ctx context.Context, dgst digest.Digest) (io.ReadCloser, error)
	PackDir(ctx context.Context, opts layer.PackDirOptions) (layer.ArtifactRecord, error)
	Tag(ctx context.Context, ref string, platform layer.Platform, manifestDigest digest.Digest) error
}

type RunRequest struct {
	BaseImage   *Image
	Cmd         string
	Env         map[string]string
	Platform    layer.Platform
	AllowedRoot string
}

type RunResult struct {
	DiffDir string
	Cleanup func() error
}

type RunExecutor interface {
	Execute(ctx context.Context, req RunRequest) (RunResult, error)
}

type ApplyOptions struct {
	ContextDir string
	Platform   layer.Platform
	NoCache    bool
}

type BuildLayersOptions struct {
	ContextDir string
	Target     string
	Platform   layer.Platform
	NoCache    bool
}

type Options struct {
	DB                 *pgxpool.Pool
	Objects            *objectstore.Store
	Layers             LayerSource
	DiskSizeBytes      int64
	AgentLayerRef      string
	Executor           RunExecutor
	HasActiveSandboxes func(ctx context.Context, name, version string) (bool, error)
}

type bundleCacheKey struct {
	envName     string
	version     string
	os          string
	arch        string
	envfileHash string
}

type Store struct {
	db                 *pgxpool.Pool
	objects            *objectstore.Store
	layers             LayerSource
	diskSizeBytes      int64
	agentLayerRef      string
	executor           RunExecutor
	hasActiveSandboxes func(ctx context.Context, name, version string) (bool, error)

	bundleMu    sync.RWMutex
	bundleCache map[bundleCacheKey]*ext4meta.Bundle
}

type Version struct {
	EnvName         string
	Version         string
	Platform        layer.Platform
	Envfile         string
	EnvfileHash     string
	ArtifactDigests []digest.Digest
	BlobDigests     []digest.Digest
	Runtime         layer.RuntimeConfig
	DetectedABI     layer.ABI
	DiskSizeBytes   int64
	InodeCount      int64
	CreatedAt       time.Time
}

type PruneResult struct {
	DeletedBlobs int64
	FreedObjects int64
}

type applyStep struct {
	blobDigest   digest.Digest
	blobSize     int64
	mediaType    string
	kind         layer.Kind
	sourcePrefix string
	mountPath    string
	strategy     ConflictStrategy
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.Layers == nil {
		return nil, fmt.Errorf("%w: Layers must not be nil", ErrInvalidInput)
	}
	if opts.DiskSizeBytes < 0 {
		return nil, fmt.Errorf("%w: DiskSizeBytes must not be negative", ErrInvalidInput)
	}
	if err := metadata.Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	return &Store{
		db:                 opts.DB,
		objects:            opts.Objects,
		layers:             opts.Layers,
		diskSizeBytes:      opts.DiskSizeBytes,
		agentLayerRef:      opts.AgentLayerRef,
		executor:           opts.Executor,
		hasActiveSandboxes: opts.HasActiveSandboxes,
		bundleCache:        make(map[bundleCacheKey]*ext4meta.Bundle),
	}, nil
}

func (s *Store) SetExecutor(exec RunExecutor) {
	s.executor = exec
}

func (s *Store) Apply(ctx context.Context, name, version, envfile string, opts ApplyOptions) (Version, error) {
	if err := idval.Validate(name, "env name", ErrInvalidInput); err != nil {
		return Version{}, err
	}
	if err := idval.Validate(version, "version", ErrInvalidInput); err != nil {
		return Version{}, err
	}
	if version == "latest" {
		return Version{}, fmt.Errorf("%w: version %q is reserved", ErrInvalidInput, version)
	}
	spec, err := ParseEnvfile(envfile)
	if err != nil {
		return Version{}, err
	}
	targetPlatform, err := resolveTargetPlatform(opts.Platform, spec.Platform)
	if err != nil {
		return Version{}, err
	}
	spec.Platform = targetPlatform

	sum := sha256.Sum256([]byte(envfile))
	envfileHash := "sha256:" + hex.EncodeToString(sum[:])

	built, err := s.resolveBlocks(ctx, spec, opts.ContextDir, targetPlatform, opts.NoCache, len(spec.Blocks)-1)
	if err != nil {
		return Version{}, err
	}

	artifacts := make([]layer.ArtifactRecord, 0, len(built)+1)
	refs := make([]string, 0, len(built)+1)
	mountPaths := make([]string, 0, len(built)+1)
	strategies := make([]ConflictStrategy, 0, len(built)+1)
	artifactDigestStrs := make([]string, 0, len(built)+1)
	seenBlobs := make(map[digest.Digest]struct{})
	allBlobs := make([]digest.Digest, 0, len(built)+1)

	for i, rec := range built {
		blk := spec.Blocks[i]
		ref := rec.Digest.String()
		if blk.OutputRef != "" {
			ref = blk.OutputRef
		} else if blk.Ref != "" && len(blk.Ops) == 0 {
			ref = blk.Ref
		}
		if s.agentLayerRef != "" && rec.Config.Kind != layer.KindRootfs {
			effPath := blk.MountPath
			if effPath == "" {
				effPath = rec.Config.Prefix
			}
			if effPath == "/" || effPath == SystemAgentPrefix || strings.HasPrefix(effPath, SystemAgentPrefix+"/") || strings.HasPrefix(SystemAgentPrefix, effPath+"/") {
				return Version{}, fmt.Errorf("%w: layer %q occupies reserved system path %s", ErrPolicyViolation, ref, SystemAgentPrefix)
			}
		}
		artifacts = append(artifacts, rec)
		refs = append(refs, ref)
		mountPaths = append(mountPaths, blk.MountPath)
		strategies = append(strategies, blk.Strategy)
		artifactDigestStrs = append(artifactDigestStrs, rec.Digest.String())
		for _, ld := range rec.LayerDigests {
			if _, ok := seenBlobs[ld]; !ok {
				seenBlobs[ld] = struct{}{}
				allBlobs = append(allBlobs, ld)
			}
		}
	}

	if s.agentLayerRef != "" {
		agentRec, err := s.resolveAgentLayer(ctx, targetPlatform)
		if err != nil {
			return Version{}, err
		}
		artifacts = append(artifacts, agentRec)
		refs = append(refs, s.agentLayerRef)
		mountPaths = append(mountPaths, "")
		strategies = append(strategies, "")
		artifactDigestStrs = append(artifactDigestStrs, agentRec.Digest.String())
		for _, ld := range agentRec.LayerDigests {
			if _, ok := seenBlobs[ld]; !ok {
				seenBlobs[ld] = struct{}{}
				allBlobs = append(allBlobs, ld)
			}
		}
	}

	if existing, found, err := s.checkExistingVersion(ctx, name, version, targetPlatform, envfileHash, artifactDigestStrs); err != nil || found {
		return existing, err
	}

	blobMeta, err := s.layers.GetBlobMeta(ctx, allBlobs)
	if err != nil {
		return Version{}, mapLayerErr(err)
	}

	stackEntries := make([]StackEntry, len(artifacts))
	for i, rec := range artifacts {
		detectedABI := rec.DetectedABI
		if detectedABI != layer.ABIGlibc && detectedABI != layer.ABIMusl {
			for _, ld := range rec.LayerDigests {
				if meta, ok := blobMeta[ld]; ok && (meta.DetectedABI == layer.ABIGlibc || meta.DetectedABI == layer.ABIMusl) {
					detectedABI = meta.DetectedABI
					break
				}
			}
		}
		stackEntries[i] = StackEntry{
			Ref:         refs[i],
			Config:      rec.Config,
			DetectedABI: detectedABI,
			MountPath:   mountPaths[i],
			Strategy:    strategies[i],
		}
	}

	validated, err := ValidateStack(stackEntries, spec)
	if err != nil {
		return Version{}, err
	}

	steps := make([]applyStep, 0, len(allBlobs))
	rootfsLastStep := -1
	for i, ve := range validated.Entries {
		for _, ld := range artifacts[i].LayerDigests {
			meta, ok := blobMeta[ld]
			if !ok {
				return Version{}, fmt.Errorf("%w: missing blob metadata for %s", ErrNotFound, ld)
			}
			steps = append(steps, applyStep{
				blobDigest:   ld,
				blobSize:     meta.Size,
				mediaType:    meta.MediaType,
				kind:         ve.Config.Kind,
				sourcePrefix: ve.Config.Prefix,
				mountPath:    ve.MountPath,
				strategy:     ve.Strategy,
			})
			if ve.Config.Kind == layer.KindRootfs {
				rootfsLastStep = len(steps) - 1
			}
		}
	}
	if len(steps) == 0 {
		return Version{}, fmt.Errorf("%w: resolved stack has no layer blobs", ErrInvalidInput)
	}
	blobDigestStrs := make([]string, len(allBlobs))
	for i, d := range allBlobs {
		blobDigestStrs[i] = d.String()
	}
	slices.Sort(blobDigestStrs)

	fs := newMemFS(time.Now().UTC())
	detectedABI := validated.RootfsABI

	for i := 0; i <= rootfsLastStep; i++ {
		step := steps[i]
		manifest, err := s.ensureBlobManifest(ctx, step.blobDigest, step.mediaType, step.blobSize)
		if err != nil {
			return Version{}, fmt.Errorf("unpack rootfs blob %s: %w", step.blobDigest, err)
		}
		if manifest.DetectedABI == layer.ABIGlibc || manifest.DetectedABI == layer.ABIMusl {
			detectedABI = manifest.DetectedABI
		} else if detectedABI == "" || detectedABI == layer.ABIAny {
			detectedABI = layer.ABIUnknown
		}
		if err := fs.applyBlobManifest(manifest, step.kind, step.sourcePrefix, step.mountPath, step.strategy); err != nil {
			return Version{}, fmt.Errorf("merge rootfs blob %s: %w", step.blobDigest, err)
		}
	}

	if validated.NeedsABICheck {
		effectiveABI := detectedABI
		if effectiveABI == "" {
			effectiveABI = layer.ABIUnknown
		}
		for _, e := range validated.Entries[validated.RootfsEndIdx+1:] {
			if e.Config.Kind == layer.KindTool {
				if err := layer.CheckABICompatibility(effectiveABI, e.Config.Compat.ABI); err != nil {
					return Version{}, fmt.Errorf("layer %q: %w", e.Ref, mapLayerErr(err))
				}
			}
		}
	}

	for i := rootfsLastStep + 1; i < len(steps); i++ {
		step := steps[i]
		manifest, err := s.ensureBlobManifest(ctx, step.blobDigest, step.mediaType, step.blobSize)
		if err != nil {
			return Version{}, fmt.Errorf("unpack layer blob %s: %w", step.blobDigest, err)
		}
		if err := fs.applyBlobManifest(manifest, step.kind, step.sourcePrefix, step.mountPath, step.strategy); err != nil {
			return Version{}, fmt.Errorf("merge layer blob %s: %w", step.blobDigest, err)
		}
	}

	inodes := fs.toInputInodes()
	bundle, err := ext4meta.Synthesize(inodes, s.diskSizeBytes)
	if err != nil {
		return Version{}, fmt.Errorf("env: synthesize ext4 bundle: %w", err)
	}
	encoded, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return Version{}, fmt.Errorf("env: encode ext4 bundle: %w", err)
	}
	ext4MetaExtents, err := s.objects.Put(ctx, bytes.NewReader(encoded))
	if err != nil {
		return Version{}, fmt.Errorf("env: put ext4 bundle: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, ext4MetaExtents)
		}
	}()

	ext4MetaJSON, err := json.Marshal(ext4MetaExtents)
	if err != nil {
		return Version{}, err
	}
	runtimeJSON, err := json.Marshal(validated.Runtime)
	if err != nil {
		return Version{}, err
	}
	ext4MetaKeys := collectUniqueExtentKeys(ext4MetaExtents)
	nowNs := time.Now().UTC().UnixNano()

	var verRow sqlcgen.EnvVersion
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		locked, err := q.LockBlobManifestsForShare(ctx, blobDigestStrs)
		if err != nil {
			return err
		}
		if len(locked) != len(blobDigestStrs) {
			return fmt.Errorf("%w: required blob manifest evicted concurrently", ErrConflict)
		}
		verRow, err = q.InsertVersion(ctx, sqlcgen.InsertVersionParams{
			EnvName:         name,
			Version:         version,
			Envfile:         envfile,
			EnvfileHash:     envfileHash,
			ArtifactDigests: artifactDigestStrs,
			BlobDigests:     blobDigestStrs,
			RuntimeJson:     runtimeJSON,
			DetectedAbi:     string(detectedABI),
			DiskSizeBytes:   bundle.DiskSizeBytes,
			InodeCount:      int64(len(inodes)),
			Ext4MetaExtents: ext4MetaJSON,
			CreatedAtNs:     nowNs,
			Os:              targetPlatform.OS,
			Arch:            targetPlatform.Arch,
		})
		if err != nil {
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
				return ErrAlreadyExists
			}
			return err
		}
		return q.IncObjectRefs(ctx, ext4MetaKeys)
	}); err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			if existing, found, checkErr := s.checkExistingVersion(ctx, name, version, targetPlatform, envfileHash, artifactDigestStrs); checkErr != nil || found {
				return existing, checkErr
			}
		}
		return Version{}, err
	}

	committed = true
	return versionFromRow(verRow)
}

func (s *Store) resolveAgentLayer(ctx context.Context, platform layer.Platform) (layer.ArtifactRecord, error) {
	agentRec, err := s.layers.Get(ctx, s.agentLayerRef, platform)
	if err != nil {
		return layer.ArtifactRecord{}, fmt.Errorf("resolve agent layer %q: %w", s.agentLayerRef, mapLayerErr(err))
	}
	if agentRec.Config.Kind != layer.KindTool || agentRec.Config.Prefix != SystemAgentPrefix || agentRec.Config.Compat.ABI != layer.ABIStatic {
		return layer.ArtifactRecord{}, fmt.Errorf("%w: agent layer %q must be kind=%s prefix=%s abi=%s", ErrPolicyViolation, s.agentLayerRef, layer.KindTool, SystemAgentPrefix, layer.ABIStatic)
	}
	return agentRec, nil
}

func (s *Store) checkExistingVersion(ctx context.Context, name, version string, platform layer.Platform, envfileHash string, artifactDigests []string) (Version, bool, error) {
	var row sqlcgen.EnvVersion
	var found bool
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).GetVersion(ctx, sqlcgen.GetVersionParams{
			EnvName: name,
			Version: version,
			Os:      platform.OS,
			Arch:    platform.Arch,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return nil
	}); err != nil {
		return Version{}, false, err
	}
	if !found {
		return Version{}, false, nil
	}
	if row.EnvfileHash == envfileHash && slices.Equal(row.ArtifactDigests, artifactDigests) {
		v, err := versionFromRow(row)
		return v, true, err
	}
	return Version{}, true, fmt.Errorf("%w: %s:%s (%s/%s) already exists with different content", ErrAlreadyExists, name, version, platform.OS, platform.Arch)
}

func (s *Store) Get(ctx context.Context, name, version string, platform layer.Platform) (Version, error) {
	row, err := s.getVersionRow(ctx, name, version, platform)
	if err != nil {
		return Version{}, err
	}
	return versionFromRow(row)
}

func (s *Store) List(ctx context.Context, envName string, platform layer.Platform) ([]Version, error) {
	var rows []sqlcgen.EnvVersion
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		rows, err = sqlcgen.New(tx).ListVersions(ctx, sqlcgen.ListVersionsParams{
			EnvName: envName,
			Os:      platform.OS,
			Arch:    platform.Arch,
		})
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]Version, len(rows))
	for i, row := range rows {
		v, err := versionFromRow(row)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (s *Store) Delete(ctx context.Context, name, version string, platform layer.Platform) error {
	if version == "latest" {
		return fmt.Errorf("%w: version %q is reserved", ErrInvalidInput, version)
	}
	if s.hasActiveSandboxes != nil {
		active, err := s.hasActiveSandboxes(ctx, name, version)
		if err != nil {
			return err
		}
		if active {
			return fmt.Errorf("%w: env %s:%s has active sandboxes", ErrConflict, name, version)
		}
	}
	var freedKeys []string
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		extentsRows, err := q.DeleteVersions(ctx, sqlcgen.DeleteVersionsParams{
			EnvName: name,
			Version: version,
			Os:      platform.OS,
			Arch:    platform.Arch,
		})
		if err != nil {
			return err
		}
		if len(extentsRows) == 0 {
			return ErrNotFound
		}
		var decKeys []string
		for _, raw := range extentsRows {
			extents, err := unmarshalObjectExtents(raw)
			if err != nil {
				return err
			}
			decKeys = append(decKeys, collectUniqueExtentKeys(extents)...)
		}
		freedKeys, err = q.DecObjectRefs(ctx, decKeys)
		return err
	}); err != nil {
		return err
	}
	return s.deleteObjects(ctx, freedKeys)
}

func (s *Store) OpenImage(ctx context.Context, name, version string, platform layer.Platform, diskSizeBytes int64) (*Image, error) {
	if diskSizeBytes < 0 {
		return nil, fmt.Errorf("%w: rootfs size must not be negative", ErrInvalidInput)
	}
	row, err := s.getVersionRow(ctx, name, version, platform)
	if err != nil {
		return nil, err
	}
	key := bundleCacheKey{
		envName:     row.EnvName,
		version:     row.Version,
		os:          row.Os,
		arch:        row.Arch,
		envfileHash: row.EnvfileHash,
	}
	s.bundleMu.RLock()
	bundle, ok := s.bundleCache[key]
	s.bundleMu.RUnlock()
	if !ok {
		extents, err := unmarshalObjectExtents(row.Ext4MetaExtents)
		if err != nil {
			return nil, err
		}
		raw, err := readObjectExtents(ctx, s.objects, extents)
		if err != nil {
			return nil, fmt.Errorf("env: read ext4 bundle %s:%s: %w", row.EnvName, row.Version, err)
		}
		bundle, err = ext4meta.DecodeBundle(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("%w: decode ext4 bundle %s:%s: %w", ErrIntegrityMismatch, row.EnvName, row.Version, err)
		}
		s.bundleMu.Lock()
		s.bundleCache[key] = bundle
		s.bundleMu.Unlock()
	}

	diskSize := bundle.DiskSizeBytes
	var overrides map[uint64][]byte
	if diskSizeBytes > 0 && diskSizeBytes < bundle.DiskSizeBytes {
		return nil, fmt.Errorf("%w: requested rootfs size %d < base disk size %d", ErrInvalidInput, diskSizeBytes, bundle.DiskSizeBytes)
	}
	if diskSizeBytes > bundle.DiskSizeBytes {
		overlay, err := ext4meta.Expand(bundle, diskSizeBytes)
		if err != nil {
			return nil, fmt.Errorf("%w: expand ext4 bundle %s:%s: %w", ErrInvalidInput, row.EnvName, row.Version, err)
		}
		diskSize = overlay.DiskSizeBytes
		overrides = overlay.MetaOverrides
	}
	return &Image{
		version:       row.Version,
		diskSize:      diskSize,
		blockSize:     bundle.BlockSize,
		metaOverrides: overrides,
		metaBlocks:    bundle.MetaBlocks,
		dataRuns:      bundle.DataRuns,
		objects:       s.objects,
	}, nil
}

func (s *Store) Prune(ctx context.Context) (PruneResult, error) {
	var (
		res       PruneResult
		freedKeys []string
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		candidates, err := q.LockUnreferencedBlobManifests(ctx)
		if err != nil || len(candidates) == 0 {
			return err
		}
		deletedKeys, err := q.DeleteUnreferencedBlobManifests(ctx, candidates)
		if err != nil {
			return err
		}
		res.DeletedBlobs = int64(len(deletedKeys))
		var decKeys []string
		for _, keys := range deletedKeys {
			decKeys = append(decKeys, keys...)
		}
		if len(decKeys) > 0 {
			freedKeys, err = q.DecObjectRefs(ctx, decKeys)
			if err != nil {
				return err
			}
			res.FreedObjects = int64(len(freedKeys))
		}
		return nil
	}); err != nil {
		return PruneResult{}, err
	}
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return res, err
	}
	return res, nil
}

func (s *Store) getVersionRow(ctx context.Context, name, version string, platform layer.Platform) (sqlcgen.EnvVersion, error) {
	p, err := resolveTargetPlatform(platform, layer.Platform{})
	if err != nil {
		return sqlcgen.EnvVersion{}, err
	}
	var row sqlcgen.EnvVersion
	err = pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		if version == "" || version == "latest" {
			row, err = q.GetLatestVersion(ctx, sqlcgen.GetLatestVersionParams{
				EnvName: name,
				Os:      p.OS,
				Arch:    p.Arch,
			})
		} else {
			row, err = q.GetVersion(ctx, sqlcgen.GetVersionParams{
				EnvName: name,
				Version: version,
				Os:      p.OS,
				Arch:    p.Arch,
			})
		}
		return mapNotFoundErr(err)
	})
	return row, err
}

func (s *Store) deleteObjects(ctx context.Context, keys []string) error {
	for _, k := range keys {
		if err := s.objects.Delete(ctx, objectstore.ObjectKey(k)); err != nil {
			return err
		}
	}
	return nil
}

func versionFromRow(row sqlcgen.EnvVersion) (Version, error) {
	var rt layer.RuntimeConfig
	if err := json.Unmarshal(row.RuntimeJson, &rt); err != nil {
		return Version{}, fmt.Errorf("%w: decode runtime json: %w", ErrIntegrityMismatch, err)
	}
	artDigests := make([]digest.Digest, len(row.ArtifactDigests))
	for i, d := range row.ArtifactDigests {
		artDigests[i] = digest.Digest(d)
	}
	blobDigests := make([]digest.Digest, len(row.BlobDigests))
	for i, d := range row.BlobDigests {
		blobDigests[i] = digest.Digest(d)
	}
	return Version{
		EnvName:         row.EnvName,
		Version:         row.Version,
		Platform:        layer.Platform{OS: row.Os, Arch: row.Arch},
		Envfile:         row.Envfile,
		EnvfileHash:     row.EnvfileHash,
		ArtifactDigests: artDigests,
		BlobDigests:     blobDigests,
		Runtime:         rt,
		DetectedABI:     layer.ABI(row.DetectedAbi),
		DiskSizeBytes:   row.DiskSizeBytes,
		InodeCount:      row.InodeCount,
		CreatedAt:       time.Unix(0, row.CreatedAtNs).UTC(),
	}, nil
}

func mapNotFoundErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func mapLayerErr(err error) error {
	switch {
	case errors.Is(err, layer.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	case errors.Is(err, layer.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, layer.ErrConflict):
		return fmt.Errorf("%w: %w", ErrConflict, err)
	case errors.Is(err, layer.ErrPolicyViolation):
		return fmt.Errorf("%w: %w", ErrPolicyViolation, err)
	case errors.Is(err, layer.ErrIncompatible):
		return fmt.Errorf("%w: %w", ErrIncompatible, err)
	case errors.Is(err, layer.ErrIntegrityMismatch):
		return fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
	default:
		return err
	}
}
