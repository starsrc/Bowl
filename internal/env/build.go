package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
)

type prevBlockState struct {
	digest    digest.Digest
	mountPath string
	strategy  ConflictStrategy
	config    layer.Config
}

func (s *Store) BuildLayers(ctx context.Context, envfile string, opts BuildLayersOptions) ([]layer.ArtifactRecord, error) {
	spec, err := ParseEnvfile(envfile)
	if err != nil {
		return nil, err
	}
	targetPlatform, err := resolveTargetPlatform(opts.Platform, spec.Platform)
	if err != nil {
		return nil, err
	}

	var selected []int
	if opts.Target != "" {
		idx := -1
		for i, blk := range spec.Blocks {
			if blk.OutputRef == opts.Target {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil, fmt.Errorf("%w: target %q not found in envfile", ErrNotFound, opts.Target)
		}
		selected = []int{idx}
	} else {
		for i, blk := range spec.Blocks {
			if blk.OutputRef != "" {
				selected = append(selected, i)
			}
		}
		if len(selected) == 0 {
			return nil, fmt.Errorf("%w: envfile has no named layer blocks (AS <ref>)", ErrInvalidInput)
		}
	}

	needsRun := false
	for _, idx := range selected {
		if blockHasRun(spec.Blocks[idx]) {
			needsRun = true
			break
		}
	}

	if !needsRun {
		out := make([]layer.ArtifactRecord, 0, len(selected))
		for _, idx := range selected {
			rec, err := s.buildBlock(ctx, spec.Blocks[idx], spec, opts.ContextDir, targetPlatform, opts.NoCache, nil, false, nil)
			if err != nil {
				return nil, err
			}
			out = append(out, rec)
		}
		return out, nil
	}

	built, err := s.resolveBlocks(ctx, spec, opts.ContextDir, targetPlatform, opts.NoCache, selected[len(selected)-1])
	if err != nil {
		return nil, err
	}
	out := make([]layer.ArtifactRecord, 0, len(selected))
	for _, idx := range selected {
		out = append(out, built[idx])
	}
	return out, nil
}

func (s *Store) resolveBlocks(
	ctx context.Context,
	spec Spec,
	contextDir string,
	targetPlatform layer.Platform,
	noCache bool,
	stopIdx int,
) ([]layer.ArtifactRecord, error) {
	results := make([]layer.ArtifactRecord, stopIdx+1)
	anyFutureRun := make([]bool, stopIdx+1)
	seenRun := false
	for i := stopIdx; i >= 0; i-- {
		anyFutureRun[i] = seenRun
		if blockHasRun(spec.Blocks[i]) {
			seenRun = true
		}
	}

	var (
		buildFS   *memFS
		hasRootfs bool
		prev      []prevBlockState
	)

	for i := 0; i <= stopIdx; i++ {
		blk := spec.Blocks[i]
		rec, err := s.buildBlock(ctx, blk, spec, contextDir, targetPlatform, noCache, buildFS, hasRootfs, prev)
		if err != nil {
			return nil, err
		}
		results[i] = rec
		if blk.Kind == BlockRootfs {
			hasRootfs = true
		}
		prev = append(prev, prevBlockState{
			digest:    rec.Digest,
			mountPath: blk.MountPath,
			strategy:  blk.Strategy,
			config:    rec.Config,
		})

		if anyFutureRun[i] {
			if buildFS == nil {
				buildFS = newMemFS(time.Now().UTC())
			}
			if err := s.applyArtifactToMemFS(ctx, buildFS, rec, blk.MountPath, blk.Strategy); err != nil {
				return nil, err
			}
		}
	}
	return results, nil
}

func (s *Store) buildBlock(
	ctx context.Context,
	blk LayerBlock,
	spec Spec,
	contextDir string,
	targetPlatform layer.Platform,
	noCache bool,
	prevFS *memFS,
	hasRootfs bool,
	prev []prevBlockState,
) (layer.ArtifactRecord, error) {
	var wantKind layer.Kind
	switch blk.Kind {
	case BlockRootfs:
		wantKind = layer.KindRootfs
	case BlockTool:
		wantKind = layer.KindTool
	case BlockData:
		wantKind = layer.KindData
	}

	if len(blk.Ops) == 0 {
		rec, err := s.layers.Get(ctx, blk.Ref, targetPlatform)
		if err != nil {
			return layer.ArtifactRecord{}, fmt.Errorf("resolve layer %q: %w", blk.Ref, mapLayerErr(err))
		}
		if rec.Config.Kind != wantKind {
			return layer.ArtifactRecord{}, fmt.Errorf("%w: %s block ref %q has kind %s", ErrPolicyViolation, blk.Kind, blk.Ref, rec.Config.Kind)
		}
		if blk.OutputRef != "" {
			tagPlat := layer.Platform{OS: rec.Config.Compat.OS, Arch: rec.Config.Compat.Arch}
			if err := s.layers.Tag(ctx, blk.OutputRef, tagPlat, rec.Digest); err != nil {
				return layer.ArtifactRecord{}, fmt.Errorf("tag %q: %w", blk.OutputRef, mapLayerErr(err))
			}
		}
		return rec, nil
	}

	hasRun := blockHasRun(blk)
	if hasRun && blk.Kind != BlockRootfs && !hasRootfs {
		return layer.ArtifactRecord{}, fmt.Errorf("%w: %s block with RUN requires a preceding ROOTFS block", ErrPolicyViolation, blk.Kind)
	}

	var baseRec *layer.ArtifactRecord
	if blk.Kind == BlockRootfs {
		rec, err := s.layers.Get(ctx, blk.Ref, targetPlatform)
		if err != nil {
			return layer.ArtifactRecord{}, fmt.Errorf("resolve rootfs %q: %w", blk.Ref, mapLayerErr(err))
		}
		if rec.Config.Kind != layer.KindRootfs {
			return layer.ArtifactRecord{}, fmt.Errorf("%w: ROOTFS base %q has kind %s", ErrPolicyViolation, blk.Ref, rec.Config.Kind)
		}
		baseRec = &rec
	}

	cfg, err := buildBlockConfig(blk, wantKind, baseRec, targetPlatform)
	if err != nil {
		return layer.ArtifactRecord{}, err
	}

	var runEnv map[string]string
	if hasRun {
		runEnv = buildRunEnv(prev, baseRec, blk, spec.Env)
	}
	cacheHash, err := computeBlockCacheHash(blk, cfg, baseRec, contextDir, hasRun, prev, runEnv)
	if err != nil {
		return layer.ArtifactRecord{}, err
	}
	if cfg.Name == "" {
		cfg.Name = "block-" + cacheHash[:12]
		cfg.Version = cacheHash[:12]
	}
	cacheRef := layer.CacheRefPrefix + "block/" + cacheHash[:32]
	blockPlatform := layer.Platform{OS: cfg.Compat.OS, Arch: cfg.Compat.Arch}

	if !noCache {
		cached, err := s.layers.Get(ctx, cacheRef, blockPlatform)
		if err == nil {
			if blk.OutputRef != "" {
				if err := s.layers.Tag(ctx, blk.OutputRef, blockPlatform, cached.Digest); err != nil {
					return layer.ArtifactRecord{}, fmt.Errorf("tag %q: %w", blk.OutputRef, mapLayerErr(err))
				}
			}
			return cached, nil
		}
		if !errors.Is(err, layer.ErrNotFound) {
			return layer.ArtifactRecord{}, mapLayerErr(err)
		}
	}

	var baseLayers []ocispec.Descriptor
	var baseDiffIDs []digest.Digest
	if baseRec != nil {
		metaMap, err := s.layers.GetBlobMeta(ctx, baseRec.LayerDigests)
		if err != nil {
			return layer.ArtifactRecord{}, mapLayerErr(err)
		}
		baseLayers = make([]ocispec.Descriptor, len(baseRec.LayerDigests))
		baseDiffIDs = make([]digest.Digest, len(baseRec.LayerDigests))
		for i, ld := range baseRec.LayerDigests {
			meta, ok := metaMap[ld]
			if !ok {
				return layer.ArtifactRecord{}, fmt.Errorf("%w: missing blob metadata for %s", ErrNotFound, ld)
			}
			baseLayers[i] = ocispec.Descriptor{
				MediaType: meta.MediaType,
				Digest:    meta.Digest,
				Size:      meta.Size,
			}
			baseDiffIDs[i] = meta.DiffID
		}
	}

	if !hasRun {
		stageDir, err := os.MkdirTemp("", "bowl-stage-*")
		if err != nil {
			return layer.ArtifactRecord{}, err
		}
		defer os.RemoveAll(stageDir)

		for _, op := range blk.Ops {
			if err := stageCopyOp(contextDir, stageDir, *op.Copy, cfg.Prefix); err != nil {
				return layer.ArtifactRecord{}, err
			}
		}
		return s.packAndTagBlock(ctx, stageDir, cfg, baseLayers, baseDiffIDs, cacheRef, blk.OutputRef)
	}

	if s.executor == nil {
		return layer.ArtifactRecord{}, fmt.Errorf("%w: RUN requires a configured RunExecutor", ErrInvalidInput)
	}

	var workFS *memFS
	if prevFS != nil {
		workFS = prevFS.clone()
	} else {
		workFS = newMemFS(time.Now().UTC())
	}
	if baseRec != nil {
		if err := s.applyArtifactToMemFS(ctx, workFS, *baseRec, "/", ""); err != nil {
			return layer.ArtifactRecord{}, err
		}
	}

	var tempExtents []objectstore.Extent
	defer func() {
		objectstore.CleanupPutObjects(s.objects, tempExtents)
	}()

	if len(blk.Ops) == 1 && blk.Ops[0].Run != "" {
		baseImg, err := s.synthesizeBuildImage(ctx, workFS, targetPlatform)
		if err != nil {
			return layer.ArtifactRecord{}, err
		}
		res, err := s.executor.Execute(ctx, RunRequest{
			BaseImage:   baseImg,
			Cmd:         blk.Ops[0].Run,
			Env:         runEnv,
			Platform:    targetPlatform,
			AllowedRoot: cfg.Prefix,
		})
		if err != nil {
			return layer.ArtifactRecord{}, err
		}
		if res.Cleanup != nil {
			defer res.Cleanup()
		}
		if err := validateDiffRoot(res.DiffDir, cfg.Prefix); err != nil {
			return layer.ArtifactRecord{}, err
		}
		return s.packAndTagBlock(ctx, res.DiffDir, cfg, baseLayers, baseDiffIDs, cacheRef, blk.OutputRef)
	}

	blockDiffDir, err := os.MkdirTemp("", "bowl-block-diff-*")
	if err != nil {
		return layer.ArtifactRecord{}, err
	}
	defer os.RemoveAll(blockDiffDir)

	lastRunIdx := -1
	for i, op := range blk.Ops {
		if op.Run != "" {
			lastRunIdx = i
		}
	}
	emitWhiteouts := blk.Kind != BlockTool
	applyToWorkFS := func(dir string) error {
		m, putExts, err := ingestHostDir(ctx, s.objects, dir)
		tempExtents = append(tempExtents, putExts...)
		if err != nil {
			return err
		}
		return workFS.applyBlobManifest(m, layer.KindRootfs, "/", "/", StrategyPatch)
	}

	for i, op := range blk.Ops {
		if op.Copy != nil {
			opStage, err := os.MkdirTemp("", "bowl-copy-op-*")
			if err != nil {
				return layer.ArtifactRecord{}, err
			}
			err = stageCopyOp(contextDir, opStage, *op.Copy, cfg.Prefix)
			if err == nil {
				err = mergeDiffDir(blockDiffDir, opStage, emitWhiteouts)
			}
			if err == nil && i < lastRunIdx {
				err = applyToWorkFS(opStage)
			}
			_ = os.RemoveAll(opStage)
			if err != nil {
				return layer.ArtifactRecord{}, err
			}
			continue
		}

		baseImg, err := s.synthesizeBuildImage(ctx, workFS, targetPlatform)
		if err != nil {
			return layer.ArtifactRecord{}, err
		}
		res, err := s.executor.Execute(ctx, RunRequest{
			BaseImage:   baseImg,
			Cmd:         op.Run,
			Env:         runEnv,
			Platform:    targetPlatform,
			AllowedRoot: cfg.Prefix,
		})
		if err != nil {
			return layer.ArtifactRecord{}, err
		}
		runErr := validateDiffRoot(res.DiffDir, cfg.Prefix)
		if runErr == nil {
			runErr = mergeDiffDir(blockDiffDir, res.DiffDir, emitWhiteouts)
		}
		if runErr == nil && i < lastRunIdx {
			runErr = applyToWorkFS(res.DiffDir)
		}
		if res.Cleanup != nil {
			if cleanErr := res.Cleanup(); runErr == nil {
				runErr = cleanErr
			}
		}
		if runErr != nil {
			return layer.ArtifactRecord{}, runErr
		}
	}

	return s.packAndTagBlock(ctx, blockDiffDir, cfg, baseLayers, baseDiffIDs, cacheRef, blk.OutputRef)
}

func (s *Store) packAndTagBlock(
	ctx context.Context,
	dir string,
	cfg layer.Config,
	baseLayers []ocispec.Descriptor,
	baseDiffIDs []digest.Digest,
	cacheRef string,
	outputRef string,
) (layer.ArtifactRecord, error) {
	rec, err := s.layers.PackDir(ctx, layer.PackDirOptions{
		Dir:         dir,
		Config:      cfg,
		BaseLayers:  baseLayers,
		BaseDiffIDs: baseDiffIDs,
		Ref:         cacheRef,
	})
	if err != nil {
		return layer.ArtifactRecord{}, mapLayerErr(err)
	}
	if outputRef != "" {
		plat := layer.Platform{OS: cfg.Compat.OS, Arch: cfg.Compat.Arch}
		if err := s.layers.Tag(ctx, outputRef, plat, rec.Digest); err != nil {
			return layer.ArtifactRecord{}, fmt.Errorf("tag %q: %w", outputRef, mapLayerErr(err))
		}
	}
	return rec, nil
}

func (s *Store) applyArtifactToMemFS(ctx context.Context, fs *memFS, rec layer.ArtifactRecord, mountPath string, strategy ConflictStrategy) error {
	metaMap, err := s.layers.GetBlobMeta(ctx, rec.LayerDigests)
	if err != nil {
		return mapLayerErr(err)
	}
	effMount := mountPath
	if effMount == "" {
		effMount = rec.Config.Prefix
	}
	effStrategy := strategy
	if effStrategy == "" && rec.Config.Kind != layer.KindRootfs {
		effStrategy = StrategyStrict
	}
	for _, ld := range rec.LayerDigests {
		meta, ok := metaMap[ld]
		if !ok {
			return fmt.Errorf("%w: missing blob metadata for %s", ErrNotFound, ld)
		}
		manifest, err := s.ensureBlobManifest(ctx, ld, meta.MediaType, meta.Size)
		if err != nil {
			return err
		}
		if err := fs.applyBlobManifest(manifest, rec.Config.Kind, rec.Config.Prefix, effMount, effStrategy); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) synthesizeBuildImage(ctx context.Context, workFS *memFS, platform layer.Platform) (*Image, error) {
	runFS := workFS
	if s.agentLayerRef != "" {
		agentRec, err := s.resolveAgentLayer(ctx, platform)
		if err != nil {
			return nil, err
		}
		runFS = workFS.clone()
		if err := s.applyArtifactToMemFS(ctx, runFS, agentRec, "", StrategyStrict); err != nil {
			return nil, err
		}
	}
	bundle, err := ext4meta.Synthesize(runFS.toInputInodes(), s.diskSizeBytes)
	if err != nil {
		return nil, fmt.Errorf("env: synthesize build base image: %w", err)
	}
	return &Image{
		version:    "build",
		diskSize:   bundle.DiskSizeBytes,
		blockSize:  bundle.BlockSize,
		metaBlocks: bundle.MetaBlocks,
		dataRuns:   bundle.DataRuns,
		objects:    s.objects,
	}, nil
}

func resolveTargetPlatform(opt, spec layer.Platform) (layer.Platform, error) {
	def := layer.DefaultPlatform()
	p := opt
	if p.OS == "" {
		p.OS = spec.OS
	}
	if p.Arch == "" {
		p.Arch = spec.Arch
	}
	if p.OS == "" {
		p.OS = def.OS
	}
	if p.Arch == "" {
		p.Arch = def.Arch
	}
	if p.OS != "linux" {
		return layer.Platform{}, fmt.Errorf("%w: invalid target platform os %q", ErrInvalidInput, p.OS)
	}
	if p.Arch != "amd64" && p.Arch != "arm64" {
		return layer.Platform{}, fmt.Errorf("%w: invalid target platform arch %q", ErrInvalidInput, p.Arch)
	}
	return p, nil
}

func blockHasRun(blk LayerBlock) bool {
	for _, op := range blk.Ops {
		if op.Run != "" {
			return true
		}
	}
	return false
}

func buildBlockConfig(blk LayerBlock, kind layer.Kind, baseRec *layer.ArtifactRecord, targetPlatform layer.Platform) (layer.Config, error) {
	cfg := layer.Config{
		Schema: layer.SchemaVersion,
		Kind:   kind,
	}
	if blk.OutputRef != "" {
		s := blk.OutputRef
		if i := strings.LastIndex(s, "/"); i >= 0 {
			s = s[i+1:]
		}
		name, ver := s, "latest"
		if i := strings.LastIndex(s, ":"); i > 0 {
			name, ver = s[:i], s[i+1:]
		}
		name = strings.ToLower(name)
		if name == "" || len(name) > 64 || strings.Contains(name, "..") || !((name[0] >= 'a' && name[0] <= 'z') || (name[0] >= '0' && name[0] <= '9')) {
			return layer.Config{}, fmt.Errorf("%w: invalid layer name in output ref %q", ErrInvalidInput, blk.OutputRef)
		}
		for _, r := range name {
			if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-') {
				return layer.Config{}, fmt.Errorf("%w: invalid layer name in output ref %q", ErrInvalidInput, blk.OutputRef)
			}
		}
		if strings.TrimSpace(ver) == "" {
			return layer.Config{}, fmt.Errorf("%w: empty version in output ref %q", ErrInvalidInput, blk.OutputRef)
		}
		cfg.Name, cfg.Version = name, ver
	}

	switch blk.Kind {
	case BlockRootfs:
		cfg.Prefix = "/"
		cfg.Compat = layer.Compat{
			OS:   targetPlatform.OS,
			Arch: targetPlatform.Arch,
			ABI:  baseRec.Config.Compat.ABI,
		}
		if baseRec.Config.Runtime != nil {
			rt := *baseRec.Config.Runtime
			rt.Path = slices.Clone(rt.Path)
			rt.Env = maps.Clone(rt.Env)
			cfg.Runtime = &rt
		}

	case BlockTool:
		prefix := blk.Prefix
		if prefix == "" {
			if cfg.Name == "" {
				return layer.Config{}, fmt.Errorf("%w: anonymous TOOL block requires PREFIX", ErrInvalidInput)
			}
			prefix = "/opt/bowl/tools/" + cfg.Name
		}
		if err := layer.ValidateToolPrefix(prefix); err != nil {
			return layer.Config{}, mapLayerErr(err)
		}
		abi := blk.ABI
		if abi == "" {
			abi = layer.ABIAny
		}
		cfg.Prefix = prefix
		cfg.Compat = layer.Compat{
			OS:   targetPlatform.OS,
			Arch: targetPlatform.Arch,
			ABI:  abi,
		}
		if len(blk.Path) > 0 || len(blk.Env) > 0 {
			cfg.Runtime = &layer.RuntimeConfig{
				Path: slices.Clone(blk.Path),
				Env:  maps.Clone(blk.Env),
			}
		}

	case BlockData:
		prefix := blk.Prefix
		if prefix == "" {
			prefix = blk.MountPath
		}
		if prefix == "" {
			return layer.Config{}, fmt.Errorf("%w: inline DATA block requires PREFIX", ErrInvalidInput)
		}
		if err := layer.ValidateDataPrefix(prefix); err != nil {
			return layer.Config{}, mapLayerErr(err)
		}
		cfg.Prefix = prefix
		cfg.Compat = layer.Compat{
			OS:   "any",
			Arch: "any",
			ABI:  layer.ABIAny,
		}
	}

	return cfg, nil
}

func buildRunEnv(prev []prevBlockState, baseRec *layer.ArtifactRecord, blk LayerBlock, specEnv map[string]string) map[string]string {
	envMap := make(map[string]string)
	var basePaths, toolPaths []string
	applyRT := func(kind layer.Kind, rt *layer.RuntimeConfig) {
		if rt == nil {
			return
		}
		if kind == layer.KindRootfs {
			if len(rt.Path) > 0 {
				basePaths = slices.Clone(rt.Path)
			}
			for k, v := range rt.Env {
				if k == "PATH" {
					basePaths = splitPathEnv(v)
				} else {
					envMap[k] = v
				}
			}
		} else if kind == layer.KindTool {
			toolPaths = append(toolPaths, rt.Path...)
			maps.Copy(envMap, rt.Env)
		}
	}
	for _, p := range prev {
		applyRT(p.config.Kind, p.config.Runtime)
	}
	if baseRec != nil {
		applyRT(baseRec.Config.Kind, baseRec.Config.Runtime)
	}
	if len(basePaths) == 0 {
		basePaths = splitPathEnv(defaultRootfsPath)
	}
	toolPaths = append(toolPaths, blk.Path...)
	maps.Copy(envMap, blk.Env)
	rawPaths := append(toolPaths, basePaths...)
	for k, v := range specEnv {
		if k == "PATH" {
			rawPaths = splitPathEnv(v)
		} else {
			envMap[k] = v
		}
	}
	if len(rawPaths) > 0 {
		envMap["PATH"] = strings.Join(rawPaths, ":")
	}
	return envMap
}

func computeBlockCacheHash(
	blk LayerBlock,
	cfg layer.Config,
	baseRec *layer.ArtifactRecord,
	contextDir string,
	hasRun bool,
	prev []prevBlockState,
	runEnv map[string]string,
) (string, error) {
	h := sha256.New()
	writeField := func(parts ...string) {
		for _, p := range parts {
			_, _ = io.WriteString(h, p)
			_, _ = h.Write([]byte{0})
		}
		_, _ = h.Write([]byte{'\n'})
	}

	writeField("kind", string(cfg.Kind), "name", cfg.Name, "version", cfg.Version, "prefix", cfg.Prefix)
	writeField("compat", cfg.Compat.OS, cfg.Compat.Arch, string(cfg.Compat.ABI))
	for _, p := range blk.Path {
		writeField("path", p)
	}
	for _, k := range slices.Sorted(maps.Keys(blk.Env)) {
		writeField("env", k, blk.Env[k])
	}
	if baseRec != nil {
		writeField("base", baseRec.Digest.String())
	}
	if hasRun {
		for _, p := range prev {
			writeField("prev", p.digest.String(), p.mountPath, string(p.strategy))
		}
		for _, k := range slices.Sorted(maps.Keys(runEnv)) {
			writeField("runenv", k, runEnv[k])
		}
	}
	for _, op := range blk.Ops {
		if op.Copy != nil {
			writeField("copy", op.Copy.Src, op.Copy.Dst)
			srcPath, err := resolveCopySource(contextDir, op.Copy.Src)
			if err != nil {
				return "", err
			}
			if err := hashPathTree(h, srcPath); err != nil {
				return "", err
			}
		} else {
			writeField("run", op.Run)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func resolveCopySource(contextDir, src string) (string, error) {
	if strings.TrimSpace(contextDir) == "" {
		return "", fmt.Errorf("%w: COPY %q requires ContextDir", ErrInvalidInput, src)
	}
	absCtx, err := filepath.Abs(contextDir)
	if err != nil {
		return "", err
	}
	absSrc := filepath.Join(absCtx, filepath.FromSlash(path.Clean(src)))
	rel, err := filepath.Rel(absCtx, absSrc)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: COPY src %q escapes context directory", ErrPolicyViolation, src)
	}
	if _, err := os.Lstat(absSrc); err != nil {
		return "", fmt.Errorf("%w: COPY src %q: %v", ErrInvalidInput, src, err)
	}
	return absSrc, nil
}

func hashPathTree(h hash.Hash, root string) error {
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%s\x00%o\x00", filepath.ToSlash(rel), fi.Mode())
		switch {
		case fi.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			_, _ = io.WriteString(h, target)
		case fi.Mode().IsRegular():
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(h, f)
			_ = f.Close()
			if copyErr != nil {
				return copyErr
			}
		}
		_, _ = h.Write([]byte{'\n'})
		return nil
	})
}

func stageCopyOp(contextDir, stageRoot string, op CopyOp, allowedPrefix string) error {
	srcPath, err := resolveCopySource(contextDir, op.Src)
	if err != nil {
		return err
	}
	srcInfo, err := os.Lstat(srcPath)
	if err != nil {
		return err
	}
	checkAllowed := func(layerPath string) error {
		if allowedPrefix == "/" || layerPath == allowedPrefix || strings.HasPrefix(layerPath, allowedPrefix+"/") {
			return nil
		}
		return fmt.Errorf("%w: COPY dst %q escapes prefix %q", ErrPolicyViolation, layerPath, allowedPrefix)
	}

	if !srcInfo.IsDir() {
		targetLayerPath := path.Clean(op.Dst)
		if strings.HasSuffix(op.Dst, "/") {
			targetLayerPath = path.Join(targetLayerPath, path.Base(path.Clean(op.Src)))
		}
		if err := checkAllowed(targetLayerPath); err != nil {
			return err
		}
		dstFull := filepath.Join(stageRoot, filepath.FromSlash(strings.TrimPrefix(targetLayerPath, "/")))
		return copyFileEntry(srcPath, dstFull, srcInfo)
	}

	baseDst := path.Clean(op.Dst)
	if err := checkAllowed(baseDst); err != nil {
		return err
	}
	return filepath.WalkDir(srcPath, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcPath, p)
		if err != nil {
			return err
		}
		targetLayerPath := baseDst
		if rel != "." {
			targetLayerPath = path.Join(baseDst, filepath.ToSlash(rel))
		}
		dstFull := filepath.Join(stageRoot, filepath.FromSlash(strings.TrimPrefix(targetLayerPath, "/")))
		fi, err := d.Info()
		if err != nil {
			return err
		}
		return copyFileEntry(p, dstFull, fi)
	})
}

func copyFileEntry(src, dst string, info fs.FileInfo) error {
	if info.IsDir() {
		if existing, err := os.Lstat(dst); err == nil && !existing.IsDir() {
			if err := os.RemoveAll(dst); err != nil {
				return err
			}
		}
		return os.MkdirAll(dst, info.Mode().Perm()|0o700)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	_ = os.RemoveAll(dst)
	if info.Mode()&fs.ModeSymlink != 0 {
		target, err := os.Readlink(src)
		if err != nil {
			return err
		}
		return os.Symlink(target, dst)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: unsupported file type at %q", ErrInvalidInput, src)
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func validateDiffRoot(diffDir, allowedRoot string) error {
	if allowedRoot == "/" {
		return nil
	}
	return filepath.WalkDir(diffDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || p == diffDir {
			return walkErr
		}
		rel, err := filepath.Rel(diffDir, p)
		if err != nil {
			return err
		}
		cleaned := path.Join("/", filepath.ToSlash(rel))
		if cleaned == allowedRoot || strings.HasPrefix(cleaned, allowedRoot+"/") {
			return nil
		}
		if d.IsDir() && strings.HasPrefix(allowedRoot, cleaned+"/") {
			return nil
		}
		return fmt.Errorf("%w: RUN modified %q outside allowed root %q", ErrPolicyViolation, cleaned, allowedRoot)
	})
}

func mergeDiffDir(dstRoot, srcRoot string, emitWhiteouts bool) error {
	if err := filepath.WalkDir(srcRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || p == srcRoot {
			return walkErr
		}
		base := d.Name()
		if !strings.HasPrefix(base, ".wh.") {
			return nil
		}
		rel, err := filepath.Rel(srcRoot, p)
		if err != nil {
			return err
		}
		dstPath := filepath.Join(dstRoot, rel)
		dstParent := filepath.Dir(dstPath)
		if err := os.MkdirAll(dstParent, 0o755); err != nil {
			return err
		}
		if base == ".wh..wh..opq" {
			if entries, err := os.ReadDir(dstParent); err == nil {
				for _, e := range entries {
					_ = os.RemoveAll(filepath.Join(dstParent, e.Name()))
				}
			}
		} else {
			_ = os.RemoveAll(filepath.Join(dstParent, strings.TrimPrefix(base, ".wh.")))
		}
		if emitWhiteouts {
			return os.WriteFile(dstPath, nil, 0o644)
		}
		return nil
	}); err != nil {
		return err
	}

	return filepath.WalkDir(srcRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || p == srcRoot {
			return walkErr
		}
		if strings.HasPrefix(d.Name(), ".wh.") {
			return nil
		}
		rel, err := filepath.Rel(srcRoot, p)
		if err != nil {
			return err
		}
		dstPath := filepath.Join(dstRoot, rel)
		whPath := filepath.Join(filepath.Dir(dstPath), ".wh."+d.Name())
		hadWhiteout := os.Remove(whPath) == nil
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if err := copyFileEntry(p, dstPath, fi); err != nil {
			return err
		}
		if hadWhiteout && emitWhiteouts && fi.IsDir() {
			return os.WriteFile(filepath.Join(dstPath, ".wh..wh..opq"), nil, 0o644)
		}
		return nil
	})
}

func ingestHostDir(ctx context.Context, objects *objectstore.Store, dir string) (*blobManifest, []objectstore.Extent, error) {
	var (
		entries    []blobEntry
		putExtents []objectstore.Extent
	)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || p == dir {
			return walkErr
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		cleaned := path.Join("/", filepath.ToSlash(rel))
		base := d.Name()
		if strings.HasPrefix(base, ".wh.") {
			if base == ".wh..wh..opq" {
				entries = append(entries, blobEntry{Path: path.Dir(cleaned), Kind: layer.TarEntryOpaqueDir})
			} else {
				entries = append(entries, blobEntry{Path: path.Join(path.Dir(cleaned), strings.TrimPrefix(base, ".wh.")), Kind: layer.TarEntryWhiteout})
			}
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		be := blobEntry{
			Path:      cleaned,
			Mode:      uint32(fi.Mode().Perm()),
			ModTimeNs: fi.ModTime().UTC().UnixNano(),
		}
		switch {
		case fi.IsDir():
			be.Kind = layer.TarEntryDir
		case fi.Mode()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			be.Kind = layer.TarEntrySymlink
			be.LinkTarget = target
		case fi.Mode().IsRegular():
			be.Kind = layer.TarEntryRegular
			be.Size = fi.Size()
			if fi.Size() > 0 {
				f, err := os.Open(p)
				if err != nil {
					return err
				}
				objExts, putErr := objects.Put(ctx, f)
				_ = f.Close()
				if putErr != nil {
					return putErr
				}
				putExtents = append(putExtents, objExts...)
				var off int64
				be.Extents = make([]ext4meta.FileExtent, len(objExts))
				for i, oe := range objExts {
					be.Extents[i] = ext4meta.FileExtent{
						FileOffset:   off,
						Length:       oe.Length,
						Key:          oe.Key,
						ObjectOffset: oe.Offset,
					}
					off += oe.Length
				}
			}
		default:
			return fmt.Errorf("%w: unsupported file type at %q", ErrInvalidInput, cleaned)
		}
		entries = append(entries, be)
		return nil
	})
	if err != nil {
		return nil, putExtents, err
	}
	return &blobManifest{Entries: entries}, putExtents, nil
}
