package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/env/metadata"
	"github.com/starsrc/bowl/internal/env/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg"
)

type Store struct {
	db                 *pgxpool.Pool
	objects            *objectstore.Store
	layers             LayerStore
	imageCache         *ImageCache
	diskSizeBytes      int64
	pendingDeleteGrace time.Duration
	logger             *slog.Logger
	now                func() time.Time

	unpackFlight flightGroup[string, *BlobManifest]
	imageFlight  flightGroup[string, PreparedImage]
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.RunMigrate(ctx, db, metadata.Migrate, ErrNilContext, ErrInvalidInput)
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.Layers == nil {
		return nil, fmt.Errorf("%w: Layers must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(opts.CacheDir) == "" {
		return nil, fmt.Errorf("%w: CacheDir must not be empty", ErrInvalidInput)
	}
	if opts.MaxCachedImages < 0 {
		return nil, fmt.Errorf("%w: MaxCachedImages must not be negative", ErrInvalidInput)
	}
	if opts.DiskSizeBytes < 0 {
		return nil, fmt.Errorf("%w: DiskSizeBytes must not be negative", ErrInvalidInput)
	}
	if opts.PendingDeleteGrace < 0 {
		return nil, fmt.Errorf("%w: PendingDeleteGrace must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}

	maxIdle := opts.MaxCachedImages
	if maxIdle == 0 {
		maxIdle = DefaultMaxIdleImages
	}
	cache, err := NewImageCache(opts.CacheDir, maxIdle)
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &Store{
		db:                 opts.DB,
		objects:            opts.Objects,
		layers:             opts.Layers,
		imageCache:         cache,
		diskSizeBytes:      opts.DiskSizeBytes,
		pendingDeleteGrace: opts.PendingDeleteGrace,
		logger:             logger,
		now:                nowFn,
	}, nil
}

func (s *Store) Close() error {
	if s == nil || s.imageCache == nil {
		return nil
	}
	return s.imageCache.Close()
}

func (s *Store) ImageCacheStats() (total, idle int) {
	if s == nil || s.imageCache == nil {
		return 0, 0
	}
	return s.imageCache.Stats()
}

func (s *Store) PrepareImage(ctx context.Context, recipeIDOrName string, version int32) (PreparedImage, error) {
	if ctx == nil {
		return PreparedImage{}, ErrNilContext
	}
	rv, err := s.GetVersion(ctx, recipeIDOrName, version)
	if err != nil {
		return PreparedImage{}, err
	}

	if row, found, err := s.getImageRow(ctx, rv.StackDigest); err != nil {
		return PreparedImage{}, err
	} else if found {
		_ = s.touchImage(ctx, rv.StackDigest)
		return preparedImageFromRow(row, rv.DetectedABI, rv.Runtime, true), nil
	}

	return s.imageFlight.do(ctx, rv.StackDigest, func(flightCtx context.Context) (PreparedImage, error) {
		if row, found, err := s.getImageRow(flightCtx, rv.StackDigest); err != nil {
			return PreparedImage{}, err
		} else if found {
			_ = s.touchImage(flightCtx, rv.StackDigest)
			return preparedImageFromRow(row, rv.DetectedABI, rv.Runtime, true), nil
		}
		return s.buildAndPersistImage(flightCtx, rv)
	})
}

func (s *Store) buildAndPersistImage(ctx context.Context, rv RecipeVersion) (PreparedImage, error) {
	resolved, err := s.resolveStack(ctx, rv.Spec, rv.ArtifactDigests)
	if err != nil {
		return PreparedImage{}, err
	}

	fs := newMemFS(s.now())
	detectedABI := resolved.Validated.RootfsABI
	var detectedRootfsBlob digest.Digest

	if resolved.RootfsLastStep >= 0 {
		for i := 0; i <= resolved.RootfsLastStep; i++ {
			step := resolved.Steps[i]
			manifest, err := s.ensureBlobManifest(ctx, step.BlobDigest, step.MediaType, step.BlobSize)
			if err != nil {
				return PreparedImage{}, fmt.Errorf("unpack rootfs blob %s: %w", step.BlobDigest, err)
			}
			if manifest.DetectedABI == layer.ABIGlibc || manifest.DetectedABI == layer.ABIMusl {
				detectedABI = manifest.DetectedABI
				detectedRootfsBlob = step.BlobDigest
			} else if detectedABI == "" || detectedABI == layer.ABIAny {
				detectedABI = layer.ABIUnknown
				if detectedRootfsBlob == "" {
					detectedRootfsBlob = step.BlobDigest
				}
			}
			if err := fs.applyBlobManifest(manifest, step.Kind, step.SourcePrefix, step.MountPath, step.ConflictStrat); err != nil {
				return PreparedImage{}, fmt.Errorf("merge rootfs blob %s: %w", step.BlobDigest, err)
			}
		}

		if isKnownDetectedABI(detectedABI) && len(resolved.RootfsArtifacts) > 0 {
			if err := s.layers.RecordDetectedABI(ctx, detectedRootfsBlob, resolved.RootfsArtifacts, detectedABI); err != nil {
				s.logger.WarnContext(ctx, "record detected abi failed", "blob", detectedRootfsBlob, "abi", detectedABI, "err", err)
			}
		}

		if resolved.Validated.NeedsABICheck {
			if err := verifyToolsAgainstRootfsABI(resolved.Validated, detectedABI); err != nil {
				return PreparedImage{}, err
			}
		}
	}

	for i := resolved.RootfsLastStep + 1; i < len(resolved.Steps); i++ {
		step := resolved.Steps[i]
		manifest, err := s.ensureBlobManifest(ctx, step.BlobDigest, step.MediaType, step.BlobSize)
		if err != nil {
			return PreparedImage{}, fmt.Errorf("unpack layer blob %s: %w", step.BlobDigest, err)
		}
		if err := fs.applyBlobManifest(manifest, step.Kind, step.SourcePrefix, step.MountPath, step.ConflictStrat); err != nil {
			return PreparedImage{}, fmt.Errorf("merge layer blob %s: %w", step.BlobDigest, err)
		}
	}

	inodes := fs.toInputInodes()
	bundle, err := ext4meta.Synthesize(inodes, s.diskSizeBytes)
	if err != nil {
		return PreparedImage{}, fmt.Errorf("env: synthesize ext4 bundle: %w", err)
	}
	encoded, _, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return PreparedImage{}, fmt.Errorf("env: encode ext4 bundle: %w", err)
	}

	ext4MetaExtents, err := s.objects.Put(ctx, bytes.NewReader(encoded))
	if err != nil {
		return PreparedImage{}, fmt.Errorf("env: put ext4 bundle: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, ext4MetaExtents)
		}
	}()

	ext4MetaJSON, err := json.Marshal(ext4MetaExtents)
	if err != nil {
		return PreparedImage{}, fmt.Errorf("env: marshal ext4 meta extents: %w", err)
	}
	blobDigestStrs := make([]string, len(resolved.BlobDigests))
	for i, d := range resolved.BlobDigests {
		blobDigestStrs[i] = d.String()
	}
	ext4MetaKeys := collectUniqueExtentKeys(ext4MetaExtents)
	deltas := onesSlice(len(ext4MetaKeys))
	nowNs := s.nowUnixNano()

	var inserted int64
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		locked, err := q.LockBlobManifestsForShare(ctx, blobDigestStrs)
		if err != nil {
			return err
		}
		if len(locked) != len(blobDigestStrs) {
			return fmt.Errorf("%w: required blob manifest evicted concurrently", ErrConflict)
		}
		inserted, err = q.InsertImage(ctx, sqlcgen.InsertImageParams{
			StackDigest:     rv.StackDigest,
			DiskSizeBytes:   bundle.DiskSizeBytes,
			Ext4MetaExtents: ext4MetaJSON,
			BlobDigests:     blobDigestStrs,
			InodeCount:      int64(len(inodes)),
			CreatedAtNs:     nowNs,
			LastUsedAtNs:    nowNs,
		})
		if err != nil {
			return err
		}
		if inserted > 0 && len(ext4MetaKeys) > 0 {
			if err := q.IncObjectRefs(ctx, sqlcgen.IncObjectRefsParams{
				ObjectKeys: ext4MetaKeys,
				Deltas:     deltas,
			}); err != nil {
				return err
			}
		}
		if isKnownDetectedABI(detectedABI) && rv.DetectedABI == "" {
			if err := q.UpdateRecipeVersionDetectedABI(ctx, sqlcgen.UpdateRecipeVersionDetectedABIParams{
				RecipeID:    string(rv.RecipeID),
				Version:     rv.Version,
				DetectedAbi: string(detectedABI),
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return PreparedImage{}, err
	}

	if inserted == 0 {
		objectstore.CleanupPutObjects(s.objects, ext4MetaExtents)
		committed = true
		existing, found, loadErr := s.getImageRow(ctx, rv.StackDigest)
		if loadErr != nil {
			return PreparedImage{}, loadErr
		}
		if !found {
			return PreparedImage{}, fmt.Errorf("%w: image %s disappeared after conflict", ErrNotFound, rv.StackDigest)
		}
		return preparedImageFromRow(existing, detectedABI, rv.Runtime, true), nil
	}

	committed = true
	nowTime := time.Unix(0, nowNs).UTC()
	return PreparedImage{
		StackDigest:   rv.StackDigest,
		DiskSizeBytes: bundle.DiskSizeBytes,
		InodeCount:    int64(len(inodes)),
		BlobDigests:   resolved.BlobDigests,
		DetectedABI:   detectedABI,
		Runtime:       rv.Runtime,
		CacheHit:      false,
		CreatedAt:     nowTime,
		LastUsedAt:    nowTime,
	}, nil
}

func (s *Store) OpenReadOnlyImage(ctx context.Context, recipeIDOrName string, version int32) (*ReadOnlyImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	prepared, err := s.PrepareImage(ctx, recipeIDOrName, version)
	if err != nil {
		return nil, err
	}
	return s.OpenReadOnlyImageByStack(ctx, prepared.StackDigest)
}

func (s *Store) OpenReadOnlyImageByStack(ctx context.Context, stackDigest string) (*ReadOnlyImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	sd := strings.TrimSpace(stackDigest)
	if sd == "" {
		return nil, fmt.Errorf("%w: stackDigest must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	loader := func(loadCtx context.Context) (*ext4meta.Bundle, error) {
		row, found, err := s.getImageRow(loadCtx, sd)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("%w: image %s", ErrNotFound, sd)
		}
		extents, err := unmarshalObjectExtents(row.Ext4MetaExtents)
		if err != nil {
			return nil, err
		}
		raw, err := readObjectExtents(loadCtx, s.objects, extents)
		if err != nil {
			return nil, fmt.Errorf("env: read ext4 bundle %s: %w", sd, err)
		}
		bundle, err := ext4meta.DecodeBundle(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("%w: decode ext4 bundle %s: %w", ErrInvalidFormat, sd, err)
		}
		return bundle, nil
	}

	img, err := s.imageCache.Acquire(ctx, sd, loader, s.objects)
	if err != nil {
		return nil, err
	}
	_ = s.touchImage(ctx, sd)
	return img, nil
}

func (s *Store) PruneImages(ctx context.Context, opts PruneImagesOptions) (PruneImagesResult, error) {
	if ctx == nil {
		return PruneImagesResult{}, ErrNilContext
	}
	if opts.KeepEntries < 0 {
		return PruneImagesResult{}, fmt.Errorf("%w: KeepEntries must not be negative", ErrInvalidInput)
	}
	if opts.MaxAge < 0 {
		return PruneImagesResult{}, fmt.Errorf("%w: MaxAge must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return PruneImagesResult{}, err
	}

	var (
		res            PruneImagesResult
		freedKeys      []string
		evictedDigests []string
	)
	nowNs := s.nowUnixNano()
	cutoffNs := int64(0)
	if opts.MaxAge > 0 {
		cutoffNs = s.now().UTC().Add(-opts.MaxAge).UnixNano()
	}

	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		images, err := q.ListImagesLRUForUpdate(ctx)
		if err != nil {
			return err
		}
		var referenced map[string]struct{}
		if !opts.IncludeReferenced {
			refDigests, err := q.ListReferencedStackDigests(ctx)
			if err != nil {
				return err
			}
			referenced = make(map[string]struct{}, len(refDigests))
			for _, d := range refDigests {
				referenced[d] = struct{}{}
			}
		}

		eligible := make([]sqlcgen.EnvImage, 0, len(images))
		for _, img := range images {
			if _, ok := referenced[img.StackDigest]; ok {
				continue
			}
			eligible = append(eligible, img)
		}

		toEvict := selectImageEvictions(eligible, opts, cutoffNs)
		var decKeys []string
		for _, img := range toEvict {
			n, err := q.DeleteImage(ctx, img.StackDigest)
			if err != nil {
				return err
			}
			if n == 0 {
				continue
			}
			res.DeletedImages++
			evictedDigests = append(evictedDigests, img.StackDigest)
			extents, err := unmarshalObjectExtents(img.Ext4MetaExtents)
			if err != nil {
				return err
			}
			decKeys = append(decKeys, collectUniqueExtentKeys(extents)...)
		}

		if len(decKeys) > 0 {
			deleted, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
				ObjectKeys: decKeys,
				Deltas:     onesSlice(len(decKeys)),
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
					CreatedAtNs: nowNs,
					ObjectKeys:  deleted,
				}); err != nil {
					return err
				}
				freedKeys = deleted
				res.FreedObjects = int64(len(deleted))
			}
		}
		return nil
	})
	if err != nil {
		return PruneImagesResult{}, err
	}

	for _, sd := range evictedDigests {
		_ = s.imageCache.EvictIdle(sd)
	}
	s.sweepPendingDeletes(ctx, freedKeys)
	return res, nil
}

func (s *Store) PruneUnusedBlobs(ctx context.Context) (PruneBlobsResult, error) {
	if ctx == nil {
		return PruneBlobsResult{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneBlobsResult{}, err
	}

	var (
		res       PruneBlobsResult
		freedKeys []string
	)
	nowNs := s.nowUnixNano()

	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		blobs, err := q.ListUnreferencedBlobManifestsForUpdate(ctx)
		if err != nil {
			return err
		}
		var decKeys []string
		for _, bm := range blobs {
			n, err := q.DeleteBlobManifest(ctx, bm.BlobDigest)
			if err != nil {
				return err
			}
			if n == 0 {
				continue
			}
			res.DeletedBlobs++
			decKeys = append(decKeys, bm.ObjectKeys...)
		}

		if len(decKeys) > 0 {
			deleted, err := q.DecObjectRefs(ctx, sqlcgen.DecObjectRefsParams{
				ObjectKeys: decKeys,
				Deltas:     onesSlice(len(decKeys)),
			})
			if err != nil {
				return err
			}
			if len(deleted) > 0 {
				if err := q.InsertPendingObjectDeletes(ctx, sqlcgen.InsertPendingObjectDeletesParams{
					CreatedAtNs: nowNs,
					ObjectKeys:  deleted,
				}); err != nil {
					return err
				}
				freedKeys = deleted
				res.FreedObjects = int64(len(deleted))
			}
		}
		return nil
	})
	if err != nil {
		return PruneBlobsResult{}, err
	}

	s.sweepPendingDeletes(ctx, freedKeys)
	return res, nil
}

func selectImageEvictions(eligible []sqlcgen.EnvImage, opts PruneImagesOptions, cutoffNs int64) []sqlcgen.EnvImage {
	if len(eligible) == 0 {
		return nil
	}
	if opts.KeepEntries == 0 && opts.MaxAge == 0 {
		if opts.EvictAll || !opts.IncludeReferenced {
			return eligible
		}
		return nil
	}

	evictSet := make(map[string]struct{})
	var out []sqlcgen.EnvImage
	if opts.MaxAge > 0 {
		for _, img := range eligible {
			if img.LastUsedAtNs < cutoffNs {
				evictSet[img.StackDigest] = struct{}{}
				out = append(out, img)
			}
		}
	}
	if opts.KeepEntries > 0 {
		remaining := len(eligible) - len(out)
		for _, img := range eligible {
			if remaining <= opts.KeepEntries {
				break
			}
			if _, already := evictSet[img.StackDigest]; already {
				continue
			}
			evictSet[img.StackDigest] = struct{}{}
			out = append(out, img)
			remaining--
		}
	}
	return out
}

func (s *Store) sweepPendingDeletes(ctx context.Context, keys []string) {
	var immediateKeys []string
	opts := objectstore.PendingSweepOptions{
		DeletePending: func(delCtx context.Context, doneKeys []string) error {
			return s.withWriteTx(delCtx, func(q *sqlcgen.Queries) error {
				return q.DeletePendingObjectDeletes(delCtx, doneKeys)
			})
		},
	}
	if s.pendingDeleteGrace > 0 {
		cutoffNs := s.nowUnixNano() - s.pendingDeleteGrace.Nanoseconds()
		opts.ListPending = func(listCtx context.Context, limit int) ([]string, error) {
			var rows []string
			err := s.withReadTx(listCtx, func(q *sqlcgen.Queries) error {
				var err error
				rows, err = q.ListPendingObjectDeletesBefore(listCtx, sqlcgen.ListPendingObjectDeletesBeforeParams{
					CreatedAtNs: cutoffNs,
					Limit:       int32(limit),
				})
				return err
			})
			return rows, err
		}
	} else {
		immediateKeys = keys
		opts.ListPending = func(listCtx context.Context, limit int) ([]string, error) {
			var rows []string
			err := s.withReadTx(listCtx, func(q *sqlcgen.Queries) error {
				var err error
				rows, err = q.ListPendingObjectDeletes(listCtx, int32(limit))
				return err
			})
			return rows, err
		}
	}
	objectstore.SweepPendingDeletes(ctx, s.objects, immediateKeys, opts)
}

func (s *Store) getImageRow(ctx context.Context, stackDigest string) (sqlcgen.EnvImage, bool, error) {
	var row sqlcgen.EnvImage
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = q.GetImage(ctx, stackDigest)
		return mapNotFoundErr(err)
	})
	if errors.Is(err, ErrNotFound) {
		return sqlcgen.EnvImage{}, false, nil
	}
	if err != nil {
		return sqlcgen.EnvImage{}, false, err
	}
	return row, true, nil
}

func (s *Store) touchImage(ctx context.Context, stackDigest string) error {
	nowNs := s.nowUnixNano()
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		return q.TouchImage(ctx, sqlcgen.TouchImageParams{
			StackDigest:  stackDigest,
			LastUsedAtNs: nowNs,
		})
	})
}

func preparedImageFromRow(row sqlcgen.EnvImage, abi layer.ABI, rt layer.RuntimeConfig, cacheHit bool) PreparedImage {
	blobs := make([]digest.Digest, len(row.BlobDigests))
	for i, d := range row.BlobDigests {
		blobs[i] = digest.Digest(d)
	}
	return PreparedImage{
		StackDigest:   row.StackDigest,
		DiskSizeBytes: row.DiskSizeBytes,
		InodeCount:    row.InodeCount,
		BlobDigests:   blobs,
		DetectedABI:   abi,
		Runtime:       rt,
		CacheHit:      cacheHit,
		CreatedAt:     time.Unix(0, row.CreatedAtNs).UTC(),
		LastUsedAt:    time.Unix(0, row.LastUsedAtNs).UTC(),
	}
}

func (s *Store) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func (s *Store) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func (s *Store) nowUnixNano() int64 {
	return s.now().UTC().UnixNano()
}
