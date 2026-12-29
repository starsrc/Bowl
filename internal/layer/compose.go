package layer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"

	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/volume"
)

const composeStrategyRootfsOCI = "rootfs_oci"

type ComposeResult struct {
	TreeID          volume.TreeID
	Usage           volume.Usage
	Runtime         RuntimeConfig
	StackDigest     string
	DetectedABI     ABI
	CacheHit        bool
	HitPrefixLen    int
	LayerRefs       []string
	ArtifactDigests []digest.Digest
}

type composeStep struct {
	BlobDigest     digest.Digest
	BlobSize       int64
	MediaType      string
	Kind           Kind
	SourcePrefix   string
	MountPath      string
	Strategy       string
	ConflictStrat  ConflictStrategy
	ArtifactDigest digest.Digest
}

func (s *Store) Compose(ctx context.Context, spec ComposeSpec) (ComposeResult, error) {
	if ctx == nil {
		return ComposeResult{}, ErrNilContext
	}
	if s.volumes == nil {
		return ComposeResult{}, fmt.Errorf("%w: volume backend is not configured", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return ComposeResult{}, err
	}

	mounts := make([]LayerMount, 0, len(spec.Layers)+1)
	if strings.TrimSpace(spec.Rootfs) != "" {
		mounts = append(mounts, LayerMount{Ref: strings.TrimSpace(spec.Rootfs)})
	}
	mounts = append(mounts, spec.Layers...)
	if len(mounts) == 0 {
		return ComposeResult{}, fmt.Errorf("%w: compose spec requires rootfs or at least one layer", ErrInvalidInput)
	}

	artifacts := make([]ArtifactRecord, len(mounts))
	blobMeta := make(map[digest.Digest]sqlcgen.LayerBlob)
	stackEntries := make([]StackEntry, len(mounts))
	layerRefs := make([]string, len(mounts))
	artifactDigests := make([]digest.Digest, len(mounts))

	for i, m := range mounts {
		rec, err := s.Get(ctx, m.Ref)
		if err != nil {
			return ComposeResult{}, fmt.Errorf("resolve layer %q: %w", m.Ref, err)
		}
		artifacts[i] = rec
		layerRefs[i] = m.Ref
		artifactDigests[i] = rec.Digest

		digestStrs := make([]string, len(rec.LayerDigests))
		for j, d := range rec.LayerDigests {
			digestStrs[j] = d.String()
		}
		var rows []sqlcgen.LayerBlob
		if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
			var err error
			rows, err = q.GetBlobsByDigests(ctx, digestStrs)
			return err
		}); err != nil {
			return ComposeResult{}, err
		}
		detectedABI := rec.DetectedABI
		for _, row := range rows {
			blobMeta[digest.Digest(row.Digest)] = row
			if detectedABI == "" && isKnownDetectedABI(ABI(row.DetectedAbi)) {
				detectedABI = ABI(row.DetectedAbi)
			}
		}

		stackEntries[i] = StackEntry{
			Ref:         m.Ref,
			Config:      rec.Config,
			DetectedABI: detectedABI,
			MountPath:   m.MountPath,
			Strategy:    m.Strategy,
		}
	}

	validated, err := ValidateStack(stackEntries, spec.Platform, spec.EnvOverrides)
	if err != nil {
		return ComposeResult{}, err
	}

	steps := make([]composeStep, 0, len(mounts))
	rootfsLastStep := -1
	var rootfsArtifacts []digest.Digest
	for i, ve := range validated.Entries {
		rec := artifacts[i]
		if ve.Config.Kind == KindRootfs {
			rootfsArtifacts = append(rootfsArtifacts, rec.Digest)
		}
		stepStrat := string(ve.Strategy)
		if ve.Config.Kind == KindRootfs {
			stepStrat = composeStrategyRootfsOCI
		}
		for _, ld := range rec.LayerDigests {
			meta, ok := blobMeta[ld]
			mt := meta.MediaType
			size := meta.Size
			if !ok || mt == "" {
				mt = MediaTypeLayerTarZstd
				sz, sizeErr := s.blobs.Size(ctx, ld)
				if sizeErr != nil {
					return ComposeResult{}, sizeErr
				}
				size = sz
			}
			steps = append(steps, composeStep{
				BlobDigest:     ld,
				BlobSize:       size,
				MediaType:      mt,
				Kind:           ve.Config.Kind,
				SourcePrefix:   ve.Config.Prefix,
				MountPath:      ve.MountPath,
				Strategy:       stepStrat,
				ConflictStrat:  ve.Strategy,
				ArtifactDigest: rec.Digest,
			})
			if ve.Config.Kind == KindRootfs {
				rootfsLastStep = len(steps) - 1
			}
		}
	}
	if len(steps) == 0 {
		return ComposeResult{}, fmt.Errorf("%w: resolved stack has no layer blobs", ErrInvalidInput)
	}

	prefixDigests := computeStackDigests(steps)
	baseRuntime, err := mergeRuntime(validated.Entries, validated.RootfsEndIdx, nil)
	if err != nil {
		baseRuntime = validated.Runtime
	}
	baseRuntimeJSON, err := json.Marshal(baseRuntime)
	if err != nil {
		return ComposeResult{}, fmt.Errorf("layer: marshal base runtime: %w", err)
	}

	hitIdx, hitEntry, err := s.probeLongestComposePrefix(ctx, prefixDigests)
	if err != nil {
		return ComposeResult{}, err
	}

	currentABI := validated.RootfsABI
	if hitIdx >= 0 && currentABI == "" && isKnownDetectedABI(ABI(hitEntry.DetectedAbi)) {
		currentABI = ABI(hitEntry.DetectedAbi)
	}

	if hitIdx == len(steps)-1 {
		if validated.NeedsABICheck {
			if err := verifyToolsAgainstRootfsABI(validated, currentABI); err != nil {
				return ComposeResult{}, err
			}
		}
		_ = s.touchComposeCache(ctx, hitEntry.StackDigest)
		return ComposeResult{
			TreeID:          volume.TreeID(hitEntry.TreeID),
			Usage:           volume.Usage{Bytes: hitEntry.UsageBytes, Files: hitEntry.UsageFiles},
			Runtime:         validated.Runtime,
			StackDigest:     hitEntry.StackDigest,
			DetectedABI:     currentABI,
			CacheHit:        true,
			HitPrefixLen:    len(steps),
			LayerRefs:       layerRefs,
			ArtifactDigests: artifactDigests,
		}, nil
	}

	checkpoints := make([]int, 0, 2)
	if rootfsLastStep >= 0 && hitIdx < rootfsLastStep && rootfsLastStep < len(steps)-1 {
		checkpoints = append(checkpoints, rootfsLastStep)
	}
	checkpoints = append(checkpoints, len(steps)-1)

	initialHitLen := hitIdx + 1
	currentIdx := hitIdx
	var currentTreeID volume.TreeID
	var currentUsage volume.Usage
	if hitIdx >= 0 {
		currentTreeID = volume.TreeID(hitEntry.TreeID)
		currentUsage = volume.Usage{Bytes: hitEntry.UsageBytes, Files: hitEntry.UsageFiles}
	}

	for _, targetIdx := range checkpoints {
		if targetIdx > rootfsLastStep && validated.NeedsABICheck {
			if err := verifyToolsAgainstRootfsABI(validated, currentABI); err != nil {
				return ComposeResult{}, err
			}
		}
		entry, stepABI, err := s.materializeCheckpoint(
			ctx,
			steps,
			prefixDigests,
			currentIdx,
			targetIdx,
			currentTreeID,
			currentABI,
			baseRuntimeJSON,
			rootfsLastStep,
			rootfsArtifacts,
		)
		if err != nil {
			return ComposeResult{}, err
		}
		currentIdx = targetIdx
		currentTreeID = volume.TreeID(entry.TreeID)
		currentUsage = volume.Usage{Bytes: entry.UsageBytes, Files: entry.UsageFiles}
		if stepABI != "" {
			currentABI = stepABI
		}
	}

	return ComposeResult{
		TreeID:          currentTreeID,
		Usage:           currentUsage,
		Runtime:         validated.Runtime,
		StackDigest:     prefixDigests[len(steps)-1],
		DetectedABI:     currentABI,
		CacheHit:        false,
		HitPrefixLen:    initialHitLen,
		LayerRefs:       layerRefs,
		ArtifactDigests: artifactDigests,
	}, nil
}

func (s *Store) materializeCheckpoint(
	ctx context.Context,
	steps []composeStep,
	prefixDigests []string,
	fromIdx int,
	targetIdx int,
	baseTreeID volume.TreeID,
	baseABI ABI,
	baseRuntimeJSON []byte,
	rootfsLastStep int,
	rootfsArtifacts []digest.Digest,
) (sqlcgen.LayerComposeCache, ABI, error) {
	targetDigest := prefixDigests[targetIdx]
	unlock := s.composeLocks.lock(targetDigest)
	defer unlock()

	if existing, found, err := s.getComposeCache(ctx, targetDigest); err != nil {
		return sqlcgen.LayerComposeCache{}, "", err
	} else if found {
		_ = s.touchComposeCache(ctx, targetDigest)
		abi := baseABI
		if isKnownDetectedABI(ABI(existing.DetectedAbi)) {
			abi = ABI(existing.DetectedAbi)
		}
		return existing, abi, nil
	}

	startIdx := fromIdx
	curBaseTree := baseTreeID
	curABI := baseABI
	if targetIdx > fromIdx+1 {
		subHit, subEntry, err := s.probeLongestComposePrefix(ctx, prefixDigests[:targetIdx])
		if err != nil {
			return sqlcgen.LayerComposeCache{}, "", err
		}
		if subHit > startIdx {
			startIdx = subHit
			curBaseTree = volume.TreeID(subEntry.TreeID)
			if isKnownDetectedABI(ABI(subEntry.DetectedAbi)) {
				curABI = ABI(subEntry.DetectedAbi)
			}
		}
	}

	detectedABI := curABI
	type blobInspection struct {
		dgst        digest.Digest
		diffID      digest.Digest
		detectedABI ABI
	}
	inspections := make([]blobInspection, 0, targetIdx-startIdx)

	newTreeID, usage, err := s.volumes.MaterializeTree(ctx, curBaseTree, func(w TreeWriter) error {
		for i := startIdx + 1; i <= targetIdx; i++ {
			step := steps[i]
			summary, err := s.applyStepToTree(ctx, w, step)
			if err != nil {
				return fmt.Errorf("apply layer step %d (%s): %w", i, step.BlobDigest, err)
			}
			var stepABI ABI
			if step.Kind == KindRootfs {
				stepABI = summary.DetectedABI
				if stepABI == ABIGlibc || stepABI == ABIMusl {
					detectedABI = stepABI
				} else if detectedABI == "" {
					detectedABI = ABIUnknown
				}
			}
			inspections = append(inspections, blobInspection{
				dgst:        step.BlobDigest,
				diffID:      summary.DiffID,
				detectedABI: stepABI,
			})
		}
		return w.Flush(ctx)
	})
	if err != nil {
		return sqlcgen.LayerComposeCache{}, "", err
	}

	parentDigest := ""
	if startIdx >= 0 {
		parentDigest = prefixDigests[startIdx]
	}
	nowNs := s.nowUnixNano()
	row := sqlcgen.LayerComposeCache{
		StackDigest:  targetDigest,
		ParentDigest: parentDigest,
		TreeID:       string(newTreeID),
		UsageBytes:   usage.Bytes,
		UsageFiles:   usage.Files,
		RuntimeJson:  baseRuntimeJSON,
		DetectedAbi:  string(detectedABI),
		CreatedAtNs:  nowNs,
		LastUsedAtNs: nowNs,
	}

	saveErr := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		for _, ins := range inspections {
			if err := q.UpdateBlobInspection(ctx, sqlcgen.UpdateBlobInspectionParams{
				Digest:      ins.dgst.String(),
				DiffID:      ins.diffID.String(),
				DetectedAbi: string(ins.detectedABI),
			}); err != nil {
				return err
			}
		}
		if targetIdx == rootfsLastStep && isKnownDetectedABI(detectedABI) {
			for _, artDigest := range rootfsArtifacts {
				if err := q.UpdateArtifactDetectedABI(ctx, sqlcgen.UpdateArtifactDetectedABIParams{
					Digest:      artDigest.String(),
					DetectedAbi: string(detectedABI),
				}); err != nil {
					return err
				}
			}
		}
		return q.UpsertComposeCache(ctx, sqlcgen.UpsertComposeCacheParams{
			StackDigest:  row.StackDigest,
			ParentDigest: row.ParentDigest,
			TreeID:       row.TreeID,
			UsageBytes:   row.UsageBytes,
			UsageFiles:   row.UsageFiles,
			RuntimeJson:  row.RuntimeJson,
			DetectedAbi:  row.DetectedAbi,
			CreatedAtNs:  row.CreatedAtNs,
			LastUsedAtNs: row.LastUsedAtNs,
		})
	})
	if saveErr != nil {
		_ = s.volumes.ReclaimCachedTree(context.WithoutCancel(ctx), newTreeID)
		return sqlcgen.LayerComposeCache{}, "", saveErr
	}
	return row, detectedABI, nil
}

func (s *Store) applyStepToTree(ctx context.Context, w TreeWriter, step composeStep) (UnpackSummary, error) {
	rc, err := s.blobs.Open(ctx, step.BlobDigest)
	if err != nil {
		return UnpackSummary{}, err
	}
	defer rc.Close()

	desc := ocispec.Descriptor{
		MediaType: step.MediaType,
		Digest:    step.BlobDigest,
		Size:      step.BlobSize,
	}
	vr := content.NewVerifyReader(rc, desc)
	allowOverwrite := step.Kind == KindRootfs || step.ConflictStrat == StrategyOverwrite || step.ConflictStrat == StrategyPatch
	sanitizeOpts := SanitizeOptionsForLayer(step.Kind, step.SourcePrefix, step.MountPath, step.ConflictStrat)

	summary, err := StreamTar(ctx, vr, step.MediaType, sanitizeOpts, func(entry SanitizedEntry, body io.Reader) error {
		return applySanitizedEntry(ctx, w, entry, body, allowOverwrite)
	})
	if err != nil {
		return UnpackSummary{}, err
	}
	if _, err := io.Copy(io.Discard, vr); err != nil {
		return UnpackSummary{}, fmt.Errorf("%w: drain verified blob %s: %w", ErrIntegrityMismatch, step.BlobDigest, err)
	}
	if err := vr.Verify(); err != nil {
		return UnpackSummary{}, fmt.Errorf("%w: verify blob %s: %w", ErrIntegrityMismatch, step.BlobDigest, err)
	}
	return summary, nil
}

func entryMetaFromSanitized(entry SanitizedEntry) EntryMeta {
	meta := EntryMeta{
		Mode:   entry.Mode,
		UID:    entry.UID,
		GID:    entry.GID,
		Rdev:   makeLinuxRdev(entry.DevMajor, entry.DevMinor),
		Xattrs: entry.Xattrs,
	}
	if !entry.ModTime.IsZero() {
		mt := entry.ModTime.UTC()
		meta.Mtime = &mt
	}
	return meta
}

func applySanitizedEntry(ctx context.Context, w TreeWriter, entry SanitizedEntry, body io.Reader, allowOverwrite bool) error {
	switch entry.Kind {
	case TarEntryWhiteout:
		return w.Remove(ctx, entry.WhiteoutTarget)
	case TarEntryOpaqueDir:
		if err := ensureDirPath(ctx, w, entry.OpaqueDir, allowOverwrite); err != nil {
			return err
		}
		return w.ClearDir(ctx, entry.OpaqueDir)
	case TarEntryDir:
		if entry.Path == "/" {
			return nil
		}
		if err := ensureParentDirs(ctx, w, entry.Path, allowOverwrite); err != nil {
			return err
		}
		existing, exists, err := w.Stat(ctx, entry.Path)
		if err != nil {
			return err
		}
		meta := entryMetaFromSanitized(entry)
		if exists {
			if existing.Kind == volume.EntryKindDir {
				return w.Mkdir(ctx, entry.Path, meta)
			}
			if !allowOverwrite {
				return fmt.Errorf("%w: directory %q collides with existing %v", ErrConflict, entry.Path, existing.Kind)
			}
			if err := w.Remove(ctx, entry.Path); err != nil {
				return err
			}
		}
		return w.Mkdir(ctx, entry.Path, meta)
	case TarEntryHardlink:
		if err := ensureParentDirs(ctx, w, entry.Path, allowOverwrite); err != nil {
			return err
		}
		targetAttr, targetExists, err := w.Stat(ctx, entry.LinkTarget)
		if err != nil {
			return err
		}
		if !targetExists || targetAttr.Kind == volume.EntryKindDir {
			return fmt.Errorf("%w: hardlink %q target %q must reference an existing non-directory", ErrPolicyViolation, entry.Path, entry.LinkTarget)
		}
		if _, exists, err := w.Stat(ctx, entry.Path); err != nil {
			return err
		} else if exists {
			if !allowOverwrite {
				return fmt.Errorf("%w: hardlink %q collides with existing path", ErrConflict, entry.Path)
			}
			if err := w.Remove(ctx, entry.Path); err != nil {
				return err
			}
		}
		return w.Link(ctx, entry.Path, entry.LinkTarget)
	default:
		if err := ensureParentDirs(ctx, w, entry.Path, allowOverwrite); err != nil {
			return err
		}
		if existing, exists, err := w.Stat(ctx, entry.Path); err != nil {
			return err
		} else if exists {
			if !allowOverwrite {
				return fmt.Errorf("%w: path %q collides with existing entry", ErrConflict, entry.Path)
			}
			if existing.Kind == volume.EntryKindDir || entry.Kind != TarEntryRegular {
				if err := w.Remove(ctx, entry.Path); err != nil {
					return err
				}
			}
		}
		meta := entryMetaFromSanitized(entry)
		switch entry.Kind {
		case TarEntryRegular:
			return w.WriteFile(ctx, entry.Path, body, entry.Size, meta)
		case TarEntrySymlink:
			return w.Symlink(ctx, entry.Path, entry.LinkTarget, meta)
		default:
			return w.Mknod(ctx, entry.Path, sanitizedToVolumeKind(entry.Kind), meta)
		}
	}
}

func ensureParentDirs(ctx context.Context, w TreeWriter, p string, allowOverwrite bool) error {
	parent := path.Dir(p)
	if parent == "/" || parent == "." {
		return nil
	}
	return ensureDirPath(ctx, w, parent, allowOverwrite)
}

func ensureDirPath(ctx context.Context, w TreeWriter, dirPath string, allowOverwrite bool) error {
	if dirPath == "/" {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(dirPath, "/"), "/")
	cur := ""
	for _, seg := range parts {
		if seg == "" {
			continue
		}
		cur += "/" + seg
		attr, exists, err := w.Stat(ctx, cur)
		if err != nil {
			return err
		}
		if exists {
			if attr.Kind == volume.EntryKindDir {
				continue
			}
			if !allowOverwrite {
				return fmt.Errorf("%w: ancestor %q is not a directory", ErrConflict, cur)
			}
			if err := w.Remove(ctx, cur); err != nil {
				return err
			}
		}
		if err := w.MkdirAll(ctx, cur, 0o755, 0, 0); err != nil {
			return err
		}
	}
	return nil
}

func sanitizedToVolumeKind(k SanitizedEntryKind) volume.EntryKind {
	switch k {
	case TarEntryDir:
		return volume.EntryKindDir
	case TarEntrySymlink:
		return volume.EntryKindSymlink
	case TarEntryFIFO:
		return volume.EntryKindFIFO
	case TarEntryChar:
		return volume.EntryKindChar
	case TarEntryBlock:
		return volume.EntryKindBlock
	default:
		return volume.EntryKindRegular
	}
}

func verifyToolsAgainstRootfsABI(validated ValidatedStack, rootfsABI ABI) error {
	if validated.RootfsEndIdx < 0 {
		return nil
	}
	effectiveABI := rootfsABI
	if effectiveABI == "" {
		effectiveABI = ABIUnknown
	}
	for _, e := range validated.Entries[validated.RootfsEndIdx+1:] {
		if e.Config.Kind != KindTool {
			continue
		}
		if err := CheckABICompatibility(effectiveABI, e.Config.Compat.ABI); err != nil {
			return fmt.Errorf("layer %q: %w", e.Ref, err)
		}
	}
	return nil
}

func computeStackDigests(steps []composeStep) []string {
	out := make([]string, len(steps))
	prev := ""
	for i, step := range steps {
		h := sha256.New()
		h.Write([]byte("bowl.compose.v1\x00"))
		h.Write([]byte(prev))
		h.Write([]byte{0})
		h.Write([]byte(step.BlobDigest))
		h.Write([]byte{0})
		h.Write([]byte(step.Kind))
		h.Write([]byte{0})
		h.Write([]byte(step.MountPath))
		h.Write([]byte{0})
		h.Write([]byte(step.Strategy))
		prev = "sha256:" + hex.EncodeToString(h.Sum(nil))
		out[i] = prev
	}
	return out
}

func (s *Store) probeLongestComposePrefix(ctx context.Context, prefixDigests []string) (int, sqlcgen.LayerComposeCache, error) {
	if len(prefixDigests) == 0 {
		return -1, sqlcgen.LayerComposeCache{}, nil
	}
	var rows []sqlcgen.LayerComposeCache
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		rows, err = q.GetComposeCacheByDigests(ctx, prefixDigests)
		return err
	})
	if err != nil {
		return -1, sqlcgen.LayerComposeCache{}, err
	}
	byDigest := make(map[string]sqlcgen.LayerComposeCache, len(rows))
	for _, r := range rows {
		byDigest[r.StackDigest] = r
	}
	for i := len(prefixDigests) - 1; i >= 0; i-- {
		if entry, ok := byDigest[prefixDigests[i]]; ok {
			return i, entry, nil
		}
	}
	return -1, sqlcgen.LayerComposeCache{}, nil
}

func (s *Store) getComposeCache(ctx context.Context, stackDigest string) (sqlcgen.LayerComposeCache, bool, error) {
	var row sqlcgen.LayerComposeCache
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = q.GetComposeCache(ctx, stackDigest)
		return mapNotFoundErr(err)
	})
	if errors.Is(err, ErrNotFound) {
		return sqlcgen.LayerComposeCache{}, false, nil
	}
	if err != nil {
		return sqlcgen.LayerComposeCache{}, false, err
	}
	return row, true, nil
}

func (s *Store) touchComposeCache(ctx context.Context, stackDigest string) error {
	nowNs := s.nowUnixNano()
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		return q.TouchComposeCache(ctx, sqlcgen.TouchComposeCacheParams{
			StackDigest:  stackDigest,
			LastUsedAtNs: nowNs,
		})
	})
}
