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
	SystemAgentToolName  = "bowl-agent"
	SystemAgentPrefix    = "/opt/bowl/tools/bowl-agent"
	SystemAgentBinPath   = "/opt/bowl/tools/bowl-agent/bin/bowl-agent"
	DefaultVCPU          = 2
	DefaultMemoryMB      = 512
	DefaultDiskSizeBytes = 8 << 30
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
	ContextDir    string
	Platform      layer.Platform
	NoCache       bool
	VCPU          int
	MemoryMB      int
	DiskSizeBytes int64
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
	DefaultVCPU        int
	DefaultMemoryMB    int
	DiskSizeBytes      int64
	AgentLayerRef      string
	Executor           RunExecutor
	Capturer           SnapshotCapturer
	HasActiveSandboxes func(ctx context.Context, name, version string) (bool, error)
}

type bundleCacheKey struct {
	envName     string
	version     string
	os          string
	arch        string
	envfileHash string
	createdAtNs int64
}

type Store struct {
	db                 *pgxpool.Pool
	objects            *objectstore.Store
	layers             LayerSource
	defaultVCPU        int
	defaultMemoryMB    int
	diskSizeBytes      int64
	agentLayerRef      string
	executor           RunExecutor
	capturer           SnapshotCapturer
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
	VCPU            int
	MemoryMB        int
	DiskSizeBytes   int64
	InodeCount      int64
	GoldenSnapshot  GoldenSnapshotInfo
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
	if opts.DefaultVCPU < 0 || opts.DefaultMemoryMB < 0 || opts.DiskSizeBytes < 0 {
		return nil, fmt.Errorf("%w: hardware defaults must not be negative", ErrInvalidInput)
	}
	if opts.DefaultVCPU == 0 {
		opts.DefaultVCPU = DefaultVCPU
	}
	if opts.DefaultMemoryMB == 0 {
		opts.DefaultMemoryMB = DefaultMemoryMB
	}
	if opts.DiskSizeBytes == 0 {
		opts.DiskSizeBytes = DefaultDiskSizeBytes
	}
	if err := metadata.Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	return &Store{
		db:                 opts.DB,
		objects:            opts.Objects,
		layers:             opts.Layers,
		defaultVCPU:        opts.DefaultVCPU,
		defaultMemoryMB:    opts.DefaultMemoryMB,
		diskSizeBytes:      opts.DiskSizeBytes,
		agentLayerRef:      opts.AgentLayerRef,
		executor:           opts.Executor,
		capturer:           opts.Capturer,
		hasActiveSandboxes: opts.HasActiveSandboxes,
		bundleCache:        make(map[bundleCacheKey]*ext4meta.Bundle),
	}, nil
}

func (s *Store) SetExecutor(exec RunExecutor) {
	s.executor = exec
}

func (s *Store) SetCapturer(cap SnapshotCapturer) {
	s.capturer = cap
}

func (s *Store) Apply(ctx context.Context, name, version, envfile string, opts ApplyOptions) (Version, error) {
	if s.capturer == nil {
		return Version{}, fmt.Errorf("%w: golden snapshot requires a configured SnapshotCapturer", ErrInvalidInput)
	}
	if err := idval.Validate(name, "env name", ErrInvalidInput); err != nil {
		return Version{}, err
	}
	if err := idval.Validate(version, "version", ErrInvalidInput); err != nil {
		return Version{}, err
	}
	if version == "latest" {
		return Version{}, fmt.Errorf("%w: version %q is reserved", ErrInvalidInput, version)
	}
	if opts.VCPU < 0 || opts.MemoryMB < 0 || opts.DiskSizeBytes < 0 {
		return Version{}, fmt.Errorf("%w: hardware spec must be positive", ErrInvalidInput)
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

	vcpu := s.defaultVCPU
	if spec.VCPU > 0 {
		vcpu = spec.VCPU
	}
	if opts.VCPU > 0 {
		vcpu = opts.VCPU
	}
	memoryMB := s.defaultMemoryMB
	if spec.MemoryMB > 0 {
		memoryMB = spec.MemoryMB
	}
	if opts.MemoryMB > 0 {
		memoryMB = opts.MemoryMB
	}
	targetDiskSize := s.diskSizeBytes
	if spec.DiskSizeBytes > 0 {
		targetDiskSize = spec.DiskSizeBytes
	}
	if opts.DiskSizeBytes > 0 {
		targetDiskSize = opts.DiskSizeBytes
	}
	if targetDiskSize < ext4meta.DiskSizeAlignment || targetDiskSize > ext4meta.MaxExpandableBytes {
		return Version{}, fmt.Errorf("%w: disk size %d out of range [%d, %d]", ErrInvalidInput, targetDiskSize, ext4meta.DiskSizeAlignment, ext4meta.MaxExpandableBytes)
	}
	alignedDiskSize := ((targetDiskSize + ext4meta.DiskSizeAlignment - 1) / ext4meta.DiskSizeAlignment) * ext4meta.DiskSizeAlignment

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

	if existing, found, err := s.checkExistingVersion(ctx, name, version, targetPlatform, envfileHash, artifactDigestStrs, vcpu, memoryMB, alignedDiskSize); err != nil || found {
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
	bundle, err := ext4meta.Synthesize(inodes, 0)
	if err != nil {
		return Version{}, fmt.Errorf("env: synthesize ext4 bundle: %w", err)
	}
	if targetDiskSize < bundle.DiskSizeBytes {
		return Version{}, fmt.Errorf("%w: requested disk size %d < base ext4 size %d", ErrInvalidInput, targetDiskSize, bundle.DiskSizeBytes)
	}
	effectiveDiskSize := bundle.DiskSizeBytes
	var metaOverrides map[uint64][]byte
	if targetDiskSize > bundle.DiskSizeBytes {
		overlay, err := ext4meta.Expand(bundle, targetDiskSize)
		if err != nil {
			return Version{}, fmt.Errorf("%w: expand ext4 bundle: %w", ErrInvalidInput, err)
		}
		effectiveDiskSize = overlay.DiskSizeBytes
		metaOverrides = overlay.MetaOverrides
	}

	baseImg := &Image{
		version:       version,
		diskSize:      effectiveDiskSize,
		blockSize:     bundle.BlockSize,
		metaOverrides: metaOverrides,
		metaBlocks:    bundle.MetaBlocks,
		dataRuns:      bundle.DataRuns,
		objects:       s.objects,
	}
	capRes, err := s.capturer.Capture(ctx, SnapshotRequest{
		BaseImage: baseImg,
		Platform:  targetPlatform,
		VCPU:      vcpu,
		MemoryMB:  memoryMB,
		Runtime:   validated.Runtime,
	})
	if err != nil {
		return Version{}, err
	}
	if capRes.Cleanup != nil {
		defer capRes.Cleanup()
	}

	encoded, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return Version{}, fmt.Errorf("env: encode ext4 bundle: %w", err)
	}

	var putExtents []objectstore.Extent
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, putExtents)
		}
	}()

	ext4MetaExtents, err := s.objects.Put(ctx, bytes.NewReader(encoded))
	if err != nil {
		return Version{}, fmt.Errorf("env: put ext4 bundle: %w", err)
	}
	putExtents = append(putExtents, ext4MetaExtents...)

	snap, snapPut, err := persistSnapshotArtifacts(ctx, s.objects, capRes, bundle.BlockSize)
	putExtents = append(putExtents, snapPut...)
	if err != nil {
		return Version{}, err
	}

	ext4MetaJSON, err := json.Marshal(ext4MetaExtents)
	if err != nil {
		return Version{}, err
	}
	vmStateJSON, err := json.Marshal(snap.vmStateExtents)
	if err != nil {
		return Version{}, err
	}
	memExtentsJSON, err := json.Marshal(snap.memExtents)
	if err != nil {
		return Version{}, err
	}
	diskDeltaJSON, err := json.Marshal(snap.diskDeltaRuns)
	if err != nil {
		return Version{}, err
	}
	runtimeJSON, err := json.Marshal(validated.Runtime)
	if err != nil {
		return Version{}, err
	}
	allObjectKeys := collectVersionObjectKeys(ext4MetaExtents, snap.vmStateExtents, snap.memExtents, snap.diskDeltaRuns)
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
			EnvName:          name,
			Version:          version,
			Envfile:          envfile,
			EnvfileHash:      envfileHash,
			ArtifactDigests:  artifactDigestStrs,
			BlobDigests:      blobDigestStrs,
			RuntimeJson:      runtimeJSON,
			DetectedAbi:      string(detectedABI),
			DiskSizeBytes:    effectiveDiskSize,
			InodeCount:       int64(len(inodes)),
			Ext4MetaExtents:  ext4MetaJSON,
			CreatedAtNs:      nowNs,
			Os:               targetPlatform.OS,
			Arch:             targetPlatform.Arch,
			Vcpu:             int32(vcpu),
			MemoryMb:         int32(memoryMB),
			KernelID:         snap.kernelID,
			VmstateExtents:   vmStateJSON,
			VmstateBytes:     snap.vmStateBytes,
			MemExtents:       memExtentsJSON,
			MemSizeBytes:     snap.memSizeBytes,
			MemStoredBytes:   snap.memStoredBytes,
			DiskDeltaExtents: diskDeltaJSON,
			DiskDeltaBytes:   snap.diskDeltaBytes,
		})
		if err != nil {
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
				return ErrAlreadyExists
			}
			return err
		}
		return q.IncObjectRefs(ctx, allObjectKeys)
	}); err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			if existing, found, checkErr := s.checkExistingVersion(ctx, name, version, targetPlatform, envfileHash, artifactDigestStrs, vcpu, memoryMB, effectiveDiskSize); checkErr != nil || found {
				return existing, checkErr
			}
		}
		return Version{}, err
	}

	committed = true
	return versionFromRow(verRow)
}

func (s *Store) PublishSnapshot(ctx context.Context, req PublishSnapshotRequest) (Version, error) {
	if err := idval.Validate(req.TargetEnvName, "env name", ErrInvalidInput); err != nil {
		return Version{}, err
	}
	if err := idval.Validate(req.TargetVersion, "version", ErrInvalidInput); err != nil {
		return Version{}, err
	}
	if req.TargetVersion == "latest" {
		return Version{}, fmt.Errorf("%w: version %q is reserved", ErrInvalidInput, req.TargetVersion)
	}
	if req.Snapshot.KernelID == "" {
		return Version{}, fmt.Errorf("%w: snapshot kernel_id is required", ErrInvalidInput)
	}
	srcPreview, err := s.getVersionRow(ctx, req.SourceEnvName, req.SourceEnvVersion, req.Platform)
	if err != nil {
		return Version{}, err
	}

	var putExtents []objectstore.Extent
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, putExtents)
		}
	}()

	snap, snapPut, err := persistSnapshotArtifacts(ctx, s.objects, req.Snapshot, ext4meta.BlockSize)
	putExtents = append(putExtents, snapPut...)
	if err != nil {
		return Version{}, err
	}
	vmStateJSON, err := json.Marshal(snap.vmStateExtents)
	if err != nil {
		return Version{}, err
	}
	memExtentsJSON, err := json.Marshal(snap.memExtents)
	if err != nil {
		return Version{}, err
	}

	nowNs := time.Now().UTC().UnixNano()
	var verRow sqlcgen.EnvVersion
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		src, err := q.GetVersionForShare(ctx, sqlcgen.GetVersionForShareParams{
			EnvName: srcPreview.EnvName,
			Version: srcPreview.Version,
			Os:      srcPreview.Os,
			Arch:    srcPreview.Arch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		locked, err := q.LockBlobManifestsForShare(ctx, src.BlobDigests)
		if err != nil {
			return err
		}
		if len(locked) != len(src.BlobDigests) {
			return fmt.Errorf("%w: required blob manifest evicted concurrently", ErrConflict)
		}
		srcExt4Meta, err := unmarshalObjectExtents(src.Ext4MetaExtents)
		if err != nil {
			return err
		}
		srcDelta, err := unmarshalIntegrityJSON[[]DiskDeltaRun](src.DiskDeltaExtents, "disk delta runs")
		if err != nil {
			return err
		}
		mergedDelta := mergeDiskDeltaRuns(srcDelta, snap.diskDeltaRuns)
		var diskDeltaBytes int64
		for _, r := range mergedDelta {
			if !r.Zeroed {
				diskDeltaBytes += int64(r.BlockCount) * int64(ext4meta.BlockSize)
			}
		}
		diskDeltaJSON, err := json.Marshal(mergedDelta)
		if err != nil {
			return err
		}
		allObjectKeys := collectVersionObjectKeys(srcExt4Meta, snap.vmStateExtents, snap.memExtents, mergedDelta)

		verRow, err = q.InsertVersion(ctx, sqlcgen.InsertVersionParams{
			EnvName:          req.TargetEnvName,
			Version:          req.TargetVersion,
			Envfile:          src.Envfile,
			EnvfileHash:      "",
			ArtifactDigests:  src.ArtifactDigests,
			BlobDigests:      src.BlobDigests,
			RuntimeJson:      src.RuntimeJson,
			DetectedAbi:      src.DetectedAbi,
			DiskSizeBytes:    src.DiskSizeBytes,
			InodeCount:       src.InodeCount,
			Ext4MetaExtents:  src.Ext4MetaExtents,
			CreatedAtNs:      nowNs,
			Os:               src.Os,
			Arch:             src.Arch,
			Vcpu:             src.Vcpu,
			MemoryMb:         src.MemoryMb,
			KernelID:         snap.kernelID,
			VmstateExtents:   vmStateJSON,
			VmstateBytes:     snap.vmStateBytes,
			MemExtents:       memExtentsJSON,
			MemSizeBytes:     snap.memSizeBytes,
			MemStoredBytes:   snap.memStoredBytes,
			DiskDeltaExtents: diskDeltaJSON,
			DiskDeltaBytes:   diskDeltaBytes,
		})
		if err != nil {
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23505" {
				return ErrAlreadyExists
			}
			return err
		}
		return q.IncObjectRefs(ctx, allObjectKeys)
	}); err != nil {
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

func (s *Store) checkExistingVersion(ctx context.Context, name, version string, platform layer.Platform, envfileHash string, artifactDigests []string, vcpu, memoryMB int, diskSizeBytes int64) (Version, bool, error) {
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
	if row.EnvfileHash == envfileHash &&
		slices.Equal(row.ArtifactDigests, artifactDigests) &&
		row.Vcpu == int32(vcpu) &&
		row.MemoryMb == int32(memoryMB) &&
		row.DiskSizeBytes == diskSizeBytes {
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
		for _, del := range extentsRows {
			ext4Exts, err := unmarshalObjectExtents(del.Ext4MetaExtents)
			if err != nil {
				return err
			}
			vmExts, err := unmarshalObjectExtents(del.VmstateExtents)
			if err != nil {
				return err
			}
			memExts, err := unmarshalIntegrityJSON[[]SnapshotExtent](del.MemExtents, "snapshot extents")
			if err != nil {
				return err
			}
			deltaRuns, err := unmarshalIntegrityJSON[[]DiskDeltaRun](del.DiskDeltaExtents, "disk delta runs")
			if err != nil {
				return err
			}
			decKeys = append(decKeys, collectVersionObjectKeys(ext4Exts, vmExts, memExts, deltaRuns)...)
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
	deltaRuns, err := unmarshalIntegrityJSON[[]DiskDeltaRun](row.DiskDeltaExtents, "disk delta runs")
	if err != nil {
		return nil, err
	}
	return s.openImageFromRow(ctx, row, diskSizeBytes, deltaRuns)
}

func (s *Store) OpenGoldenSnapshot(ctx context.Context, name, version string, platform layer.Platform) (*GoldenSnapshot, error) {
	row, err := s.getVersionRow(ctx, name, version, platform)
	if err != nil {
		return nil, err
	}
	ver, err := versionFromRow(row)
	if err != nil {
		return nil, err
	}
	vmExts, err := unmarshalObjectExtents(row.VmstateExtents)
	if err != nil {
		return nil, err
	}
	memExts, err := unmarshalIntegrityJSON[[]SnapshotExtent](row.MemExtents, "snapshot extents")
	if err != nil {
		return nil, err
	}
	deltaRuns, err := unmarshalIntegrityJSON[[]DiskDeltaRun](row.DiskDeltaExtents, "disk delta runs")
	if err != nil {
		return nil, err
	}
	img, err := s.openImageFromRow(ctx, row, 0, deltaRuns)
	if err != nil {
		return nil, err
	}
	return &GoldenSnapshot{
		Version:        ver,
		Image:          img,
		VMStateExtents: vmExts,
		MemExtents:     memExts,
		objects:        s.objects,
	}, nil
}

func (s *Store) openImageFromRow(ctx context.Context, row sqlcgen.EnvVersion, diskSizeBytes int64, deltaRuns []DiskDeltaRun) (*Image, error) {
	key := bundleCacheKey{
		envName:     row.EnvName,
		version:     row.Version,
		os:          row.Os,
		arch:        row.Arch,
		envfileHash: row.EnvfileHash,
		createdAtNs: row.CreatedAtNs,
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

	targetDiskSize := diskSizeBytes
	if targetDiskSize == 0 {
		targetDiskSize = row.DiskSizeBytes
	} else if len(deltaRuns) > 0 && targetDiskSize != row.DiskSizeBytes {
		return nil, fmt.Errorf("%w: requested rootfs size %d != env bound disk size %d", ErrInvalidInput, targetDiskSize, row.DiskSizeBytes)
	}
	if targetDiskSize < bundle.DiskSizeBytes {
		return nil, fmt.Errorf("%w: requested rootfs size %d < base disk size %d", ErrInvalidInput, targetDiskSize, bundle.DiskSizeBytes)
	}

	diskSize := bundle.DiskSizeBytes
	var overrides map[uint64][]byte
	if targetDiskSize > bundle.DiskSizeBytes {
		overlay, err := ext4meta.Expand(bundle, targetDiskSize)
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
		diskDelta:     deltaRuns,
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
		VCPU:            int(row.Vcpu),
		MemoryMB:        int(row.MemoryMb),
		DiskSizeBytes:   row.DiskSizeBytes,
		InodeCount:      row.InodeCount,
		GoldenSnapshot: GoldenSnapshotInfo{
			KernelID:       row.KernelID,
			VMStateBytes:   row.VmstateBytes,
			MemSizeBytes:   row.MemSizeBytes,
			MemStoredBytes: row.MemStoredBytes,
			DiskDeltaBytes: row.DiskDeltaBytes,
		},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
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
