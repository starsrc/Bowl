package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/env/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/layer"
)

const rootfsStackStrategy = "rootfs_oci"

type resolvedStep struct {
	BlobDigest     digest.Digest
	BlobSize       int64
	MediaType      string
	Kind           layer.Kind
	SourcePrefix   string
	MountPath      string
	Strategy       string
	ConflictStrat  layer.ConflictStrategy
	ArtifactDigest digest.Digest
}

type resolvedStack struct {
	Validated       layer.ValidatedStack
	ArtifactDigests []digest.Digest
	Steps           []resolvedStep
	RootfsLastStep  int
	RootfsArtifacts []digest.Digest
	StackDigest     string
	BlobDigests     []digest.Digest
}

func (s *Store) CreateRecipe(ctx context.Context, opts CreateRecipeOptions) (Recipe, error) {
	if ctx == nil {
		return Recipe{}, ErrNilContext
	}
	if err := ValidateRecipeName(opts.Name); err != nil {
		return Recipe{}, err
	}
	if err := validateOptionalText("description", opts.Description); err != nil {
		return Recipe{}, err
	}
	id := opts.ID
	if id == "" {
		var err error
		id, err = generateRecipeID()
		if err != nil {
			return Recipe{}, err
		}
	} else if err := ValidateRecipeID(id); err != nil {
		return Recipe{}, err
	}
	if err := ctx.Err(); err != nil {
		return Recipe{}, err
	}

	nowNs := s.nowUnixNano()
	var row sqlcgen.EnvRecipe
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = q.InsertRecipe(ctx, sqlcgen.InsertRecipeParams{
			ID:          string(id),
			Name:        opts.Name,
			Description: opts.Description,
			CreatedAtNs: nowNs,
			UpdatedAtNs: nowNs,
		})
		if isUniqueViolation(err) {
			return ErrAlreadyExists
		}
		return err
	})
	if err != nil {
		return Recipe{}, err
	}
	return recipeFromRow(row), nil
}

func (s *Store) GetRecipe(ctx context.Context, idOrName string) (Recipe, error) {
	if ctx == nil {
		return Recipe{}, ErrNilContext
	}
	key := strings.TrimSpace(idOrName)
	if key == "" {
		return Recipe{}, fmt.Errorf("%w: recipe id or name must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Recipe{}, err
	}
	var row sqlcgen.EnvRecipe
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = q.GetRecipeByIDOrName(ctx, key)
		return mapNotFoundErr(err)
	})
	if err != nil {
		return Recipe{}, err
	}
	return recipeFromRow(row), nil
}

func (s *Store) ListRecipes(ctx context.Context) ([]Recipe, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var rows []sqlcgen.EnvRecipe
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		rows, err = q.ListRecipes(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]Recipe, len(rows))
	for i, row := range rows {
		out[i] = recipeFromRow(row)
	}
	return out, nil
}

func (s *Store) DeleteRecipe(ctx context.Context, idOrName string) error {
	if ctx == nil {
		return ErrNilContext
	}
	key := strings.TrimSpace(idOrName)
	if key == "" {
		return fmt.Errorf("%w: recipe id or name must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		rec, err := q.GetRecipeByIDOrNameForUpdate(ctx, key)
		if err != nil {
			return mapNotFoundErr(err)
		}
		n, err := q.DeleteRecipe(ctx, rec.ID)
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) PublishVersion(ctx context.Context, recipeIDOrName string, opts PublishVersionOptions) (RecipeVersion, error) {
	if ctx == nil {
		return RecipeVersion{}, ErrNilContext
	}
	key := strings.TrimSpace(recipeIDOrName)
	if key == "" {
		return RecipeVersion{}, fmt.Errorf("%w: recipe id or name must not be empty", ErrInvalidInput)
	}
	if err := validateOptionalText("message", opts.Message); err != nil {
		return RecipeVersion{}, err
	}
	if err := validateOptionalText("author", opts.Author); err != nil {
		return RecipeVersion{}, err
	}
	if err := ctx.Err(); err != nil {
		return RecipeVersion{}, err
	}

	resolved, err := s.resolveStack(ctx, opts.Spec, nil)
	if err != nil {
		return RecipeVersion{}, err
	}

	specJSON, err := json.Marshal(opts.Spec)
	if err != nil {
		return RecipeVersion{}, fmt.Errorf("env: marshal spec json: %w", err)
	}
	runtimeJSON, err := json.Marshal(resolved.Validated.Runtime)
	if err != nil {
		return RecipeVersion{}, fmt.Errorf("env: marshal runtime json: %w", err)
	}
	artifactDigestStrs := make([]string, len(resolved.ArtifactDigests))
	for i, d := range resolved.ArtifactDigests {
		artifactDigestStrs[i] = d.String()
	}

	nowNs := s.nowUnixNano()
	var verRow sqlcgen.EnvRecipeVersion
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		rec, err := q.GetRecipeByIDOrNameForUpdate(ctx, key)
		if err != nil {
			return mapNotFoundErr(err)
		}
		nextVer := rec.LatestVersion + 1
		activeVer := rec.ActiveVersion
		if nextVer == 1 || opts.Activate {
			activeVer = nextVer
		}

		verRow, err = q.InsertRecipeVersion(ctx, sqlcgen.InsertRecipeVersionParams{
			RecipeID:        rec.ID,
			Version:         nextVer,
			SpecJson:        specJSON,
			ArtifactDigests: artifactDigestStrs,
			StackDigest:     resolved.StackDigest,
			RuntimeJson:     runtimeJSON,
			DetectedAbi:     string(resolved.Validated.RootfsABI),
			Message:         opts.Message,
			Author:          opts.Author,
			CreatedAtNs:     nowNs,
		})
		if err != nil {
			return err
		}
		_, err = q.UpdateRecipeVersions(ctx, sqlcgen.UpdateRecipeVersionsParams{
			ID:            rec.ID,
			LatestVersion: nextVer,
			ActiveVersion: activeVer,
			UpdatedAtNs:   nowNs,
		})
		return err
	})
	if err != nil {
		return RecipeVersion{}, err
	}
	return recipeVersionFromRow(verRow)
}

func (s *Store) GetVersion(ctx context.Context, recipeIDOrName string, version int32) (RecipeVersion, error) {
	if ctx == nil {
		return RecipeVersion{}, ErrNilContext
	}
	key := strings.TrimSpace(recipeIDOrName)
	if key == "" {
		return RecipeVersion{}, fmt.Errorf("%w: recipe id or name must not be empty", ErrInvalidInput)
	}
	if version < 0 {
		return RecipeVersion{}, fmt.Errorf("%w: version must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return RecipeVersion{}, err
	}

	var verRow sqlcgen.EnvRecipeVersion
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rec, err := q.GetRecipeByIDOrName(ctx, key)
		if err != nil {
			return mapNotFoundErr(err)
		}
		targetVer := version
		if targetVer == 0 {
			if rec.ActiveVersion == 0 {
				return fmt.Errorf("%w: recipe %q has no active version", ErrNotFound, rec.Name)
			}
			targetVer = rec.ActiveVersion
		}
		verRow, err = q.GetRecipeVersion(ctx, sqlcgen.GetRecipeVersionParams{
			RecipeID: rec.ID,
			Version:  targetVer,
		})
		return mapNotFoundErr(err)
	})
	if err != nil {
		return RecipeVersion{}, err
	}
	return recipeVersionFromRow(verRow)
}

func (s *Store) ListVersions(ctx context.Context, recipeIDOrName string) ([]RecipeVersion, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	key := strings.TrimSpace(recipeIDOrName)
	if key == "" {
		return nil, fmt.Errorf("%w: recipe id or name must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var rows []sqlcgen.EnvRecipeVersion
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rec, err := q.GetRecipeByIDOrName(ctx, key)
		if err != nil {
			return mapNotFoundErr(err)
		}
		rows, err = q.ListRecipeVersions(ctx, rec.ID)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]RecipeVersion, len(rows))
	for i, row := range rows {
		rv, err := recipeVersionFromRow(row)
		if err != nil {
			return nil, err
		}
		out[i] = rv
	}
	return out, nil
}

func (s *Store) SetActiveVersion(ctx context.Context, recipeIDOrName string, version int32) (Recipe, error) {
	if ctx == nil {
		return Recipe{}, ErrNilContext
	}
	key := strings.TrimSpace(recipeIDOrName)
	if key == "" {
		return Recipe{}, fmt.Errorf("%w: recipe id or name must not be empty", ErrInvalidInput)
	}
	if version <= 0 {
		return Recipe{}, fmt.Errorf("%w: version must be positive", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Recipe{}, err
	}

	nowNs := s.nowUnixNano()
	var updated sqlcgen.EnvRecipe
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		rec, err := q.GetRecipeByIDOrNameForUpdate(ctx, key)
		if err != nil {
			return mapNotFoundErr(err)
		}
		if _, err := q.GetRecipeVersion(ctx, sqlcgen.GetRecipeVersionParams{
			RecipeID: rec.ID,
			Version:  version,
		}); err != nil {
			return mapNotFoundErr(err)
		}
		updated, err = q.UpdateRecipeActiveVersion(ctx, sqlcgen.UpdateRecipeActiveVersionParams{
			ID:            rec.ID,
			ActiveVersion: version,
			UpdatedAtNs:   nowNs,
		})
		return err
	})
	if err != nil {
		return Recipe{}, err
	}
	return recipeFromRow(updated), nil
}

func (s *Store) resolveStack(ctx context.Context, spec layer.ComposeSpec, pinnedDigests []digest.Digest) (resolvedStack, error) {
	mounts := make([]layer.LayerMount, 0, len(spec.Layers)+1)
	if trimmed := strings.TrimSpace(spec.Rootfs); trimmed != "" {
		mounts = append(mounts, layer.LayerMount{Ref: trimmed})
	}
	mounts = append(mounts, spec.Layers...)
	if len(mounts) == 0 {
		return resolvedStack{}, fmt.Errorf("%w: spec requires rootfs or at least one layer", ErrInvalidInput)
	}
	if len(pinnedDigests) > 0 && len(pinnedDigests) != len(mounts) {
		return resolvedStack{}, fmt.Errorf("%w: pinned artifact count %d != mount count %d", ErrIntegrityMismatch, len(pinnedDigests), len(mounts))
	}

	artifacts := make([]layer.ArtifactRecord, len(mounts))
	artifactDigests := make([]digest.Digest, len(mounts))
	allBlobDigests := make([]digest.Digest, 0, len(mounts))
	seenBlobs := make(map[digest.Digest]struct{})

	for i, m := range mounts {
		lookupRef := m.Ref
		if len(pinnedDigests) > 0 {
			lookupRef = pinnedDigests[i].String()
		}
		rec, err := s.layers.Get(ctx, lookupRef)
		if err != nil {
			return resolvedStack{}, fmt.Errorf("resolve layer %q: %w", lookupRef, mapLayerErr(err))
		}
		artifacts[i] = rec
		artifactDigests[i] = rec.Digest
		for _, ld := range rec.LayerDigests {
			if _, ok := seenBlobs[ld]; !ok {
				seenBlobs[ld] = struct{}{}
				allBlobDigests = append(allBlobDigests, ld)
			}
		}
	}

	blobMeta, err := s.layers.GetBlobMeta(ctx, allBlobDigests)
	if err != nil {
		return resolvedStack{}, mapLayerErr(err)
	}

	stackEntries := make([]layer.StackEntry, len(mounts))
	for i, m := range mounts {
		rec := artifacts[i]
		detectedABI := rec.DetectedABI
		if detectedABI == "" {
			for _, ld := range rec.LayerDigests {
				if meta, ok := blobMeta[ld]; ok && isKnownDetectedABI(meta.DetectedABI) {
					detectedABI = meta.DetectedABI
					break
				}
			}
		}
		stackEntries[i] = layer.StackEntry{
			Ref:         m.Ref,
			Config:      rec.Config,
			DetectedABI: detectedABI,
			MountPath:   m.MountPath,
			Strategy:    m.Strategy,
		}
	}

	validated, err := layer.ValidateStack(stackEntries, spec.Platform, spec.EnvOverrides)
	if err != nil {
		return resolvedStack{}, mapLayerErr(err)
	}

	steps := make([]resolvedStep, 0, len(allBlobDigests))
	rootfsLastStep := -1
	var rootfsArtifacts []digest.Digest
	uniqueStepBlobs := make(map[digest.Digest]struct{})
	var blobDigestList []digest.Digest

	for i, ve := range validated.Entries {
		rec := artifacts[i]
		if ve.Config.Kind == layer.KindRootfs {
			rootfsArtifacts = append(rootfsArtifacts, rec.Digest)
		}
		stepStrat := string(ve.Strategy)
		if ve.Config.Kind == layer.KindRootfs {
			stepStrat = rootfsStackStrategy
		}
		for _, ld := range rec.LayerDigests {
			meta, ok := blobMeta[ld]
			mt := meta.MediaType
			size := meta.Size
			if !ok || mt == "" {
				mt = layer.MediaTypeLayerTarZstd
				sz, sizeErr := s.layers.BlobSize(ctx, ld)
				if sizeErr != nil {
					return resolvedStack{}, mapLayerErr(sizeErr)
				}
				size = sz
			}
			steps = append(steps, resolvedStep{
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
			if ve.Config.Kind == layer.KindRootfs {
				rootfsLastStep = len(steps) - 1
			}
			if _, seen := uniqueStepBlobs[ld]; !seen {
				uniqueStepBlobs[ld] = struct{}{}
				blobDigestList = append(blobDigestList, ld)
			}
		}
	}
	if len(steps) == 0 {
		return resolvedStack{}, fmt.Errorf("%w: resolved stack has no layer blobs", ErrInvalidInput)
	}
	slices.Sort(blobDigestList)

	return resolvedStack{
		Validated:       validated,
		ArtifactDigests: artifactDigests,
		Steps:           steps,
		RootfsLastStep:  rootfsLastStep,
		RootfsArtifacts: rootfsArtifacts,
		StackDigest:     computeStackDigest(steps),
		BlobDigests:     blobDigestList,
	}, nil
}

func computeStackDigest(steps []resolvedStep) string {
	h := sha256.New()
	h.Write([]byte("bowl.env.stack.v1\x00"))
	for _, step := range steps {
		h.Write([]byte(step.BlobDigest))
		h.Write([]byte{0})
		h.Write([]byte(step.Kind))
		h.Write([]byte{0})
		h.Write([]byte(step.SourcePrefix))
		h.Write([]byte{0})
		h.Write([]byte(step.MountPath))
		h.Write([]byte{0})
		h.Write([]byte(step.Strategy))
		h.Write([]byte{0})
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

func isKnownDetectedABI(a layer.ABI) bool {
	return a == layer.ABIGlibc || a == layer.ABIMusl || a == layer.ABIUnknown
}

func recipeFromRow(row sqlcgen.EnvRecipe) Recipe {
	return Recipe{
		ID:            RecipeID(row.ID),
		Name:          row.Name,
		Description:   row.Description,
		LatestVersion: row.LatestVersion,
		ActiveVersion: row.ActiveVersion,
		CreatedAt:     time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt:     time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}

func recipeVersionFromRow(row sqlcgen.EnvRecipeVersion) (RecipeVersion, error) {
	var spec layer.ComposeSpec
	if err := json.Unmarshal(row.SpecJson, &spec); err != nil {
		return RecipeVersion{}, fmt.Errorf("%w: decode recipe version spec: %w", ErrIntegrityMismatch, err)
	}
	var rt layer.RuntimeConfig
	if len(row.RuntimeJson) > 0 {
		if err := json.Unmarshal(row.RuntimeJson, &rt); err != nil {
			return RecipeVersion{}, fmt.Errorf("%w: decode recipe version runtime: %w", ErrIntegrityMismatch, err)
		}
	}
	digests := make([]digest.Digest, len(row.ArtifactDigests))
	for i, d := range row.ArtifactDigests {
		digests[i] = digest.Digest(d)
	}
	return RecipeVersion{
		RecipeID:        RecipeID(row.RecipeID),
		Version:         row.Version,
		Spec:            spec,
		ArtifactDigests: digests,
		StackDigest:     row.StackDigest,
		Runtime:         rt,
		DetectedABI:     layer.ABI(row.DetectedAbi),
		Message:         row.Message,
		Author:          row.Author,
		CreatedAt:       time.Unix(0, row.CreatedAtNs).UTC(),
	}, nil
}

func verifyToolsAgainstRootfsABI(validated layer.ValidatedStack, rootfsABI layer.ABI) error {
	if validated.RootfsEndIdx < 0 {
		return nil
	}
	effectiveABI := rootfsABI
	if effectiveABI == "" {
		effectiveABI = layer.ABIUnknown
	}
	for _, e := range validated.Entries[validated.RootfsEndIdx+1:] {
		if e.Config.Kind != layer.KindTool {
			continue
		}
		if err := layer.CheckABICompatibility(effectiveABI, e.Config.Compat.ABI); err != nil {
			return fmt.Errorf("layer %q: %w", e.Ref, mapLayerErr(err))
		}
	}
	return nil
}
