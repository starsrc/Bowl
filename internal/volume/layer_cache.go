package volume

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	layerCacheFormatVersion int32 = 1
	transientMetaFileName         = "transient.meta"
)

type layerCacheBuildMode string

const (
	layerCacheBuildModeHit         layerCacheBuildMode = "hit"
	layerCacheBuildModeShared      layerCacheBuildMode = "shared"
	layerCacheBuildModeSharedRaw   layerCacheBuildMode = "shared_raw"
	layerCacheBuildModeIncremental layerCacheBuildMode = "incremental"
	layerCacheBuildModeFull        layerCacheBuildMode = "full"
)

type layerCacheEntry struct {
	LayerID           layer.LayerID
	ParentLayerID     layer.LayerID
	Ext4DiskSizeBytes int64
	RawMetaExtents    []objectstore.Extent
	RawMetaBytes      int64
	Ext4MetaExtents   []objectstore.Extent
	InodeCount        int64
}

type layerCacheBuildRequest struct {
	LayerID       layer.LayerID
	ParentLayerID layer.LayerID
	DiskSizeBytes int64
}

type keyedLocker[K comparable] struct {
	mu    sync.Mutex
	locks map[K]*keyedLock
}

type keyedLock struct {
	mu   sync.Mutex
	refs int
}

func (l *keyedLocker[K]) lock(key K) (unlock func()) {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[K]*keyedLock)
	}
	entry, ok := l.locks[key]
	if !ok {
		entry = &keyedLock{}
		l.locks[key] = entry
	}
	entry.refs++
	l.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		l.mu.Lock()
		defer l.mu.Unlock()
		entry.refs--
		if entry.refs == 0 {
			delete(l.locks, key)
		}
	}
}

type extentStreamReader struct {
	ctx     context.Context
	objects objectstore.Reader
	extents []objectstore.Extent
	idx     int
	off     int64
	err     error
}

func newExtentStreamReader(ctx context.Context, objects objectstore.Reader, extents []objectstore.Extent) (*extentStreamReader, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if objects == nil {
		return nil, fmt.Errorf("%w: object store must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for i, ext := range extents {
		if err := objectstore.ValidateKey(ext.Key); err != nil {
			return nil, fmt.Errorf("%w: extent %d: %w", ErrIntegrityMismatch, i, err)
		}
		if ext.Offset < 0 || ext.Length < 0 || ext.Offset > math.MaxInt64-ext.Length {
			return nil, fmt.Errorf("%w: extent %d has invalid range [%d, +%d)", ErrIntegrityMismatch, i, ext.Offset, ext.Length)
		}
	}
	return &extentStreamReader{
		ctx:     ctx,
		objects: objects,
		extents: extents,
	}, nil
}

func (r *extentStreamReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if err := r.ctx.Err(); err != nil {
		r.err = err
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}

	for r.idx < len(r.extents) && r.off >= r.extents[r.idx].Length {
		r.idx++
		r.off = 0
	}
	if r.idx >= len(r.extents) {
		return 0, io.EOF
	}

	ext := r.extents[r.idx]
	toRead := min(int64(len(p)), ext.Length-r.off)
	n, err := objectstore.ReadExact(r.ctx, r.objects, ext.Key, p[:toRead], ext.Offset+r.off)
	r.off += int64(n)
	if r.off >= ext.Length {
		r.idx++
		r.off = 0
	}
	if err != nil {
		r.err = err
		return n, err
	}
	return n, nil
}

func (s *Store) loadLayerCache(ctx context.Context, layerID layer.LayerID) (layerCacheEntry, error) {
	if ctx == nil {
		return layerCacheEntry{}, ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return layerCacheEntry{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return layerCacheEntry{}, err
	}
	row, err := s.queries.GetLayerCacheEntry(ctx, string(layerID))
	if err != nil {
		return layerCacheEntry{}, mapNotFoundErr(err)
	}
	return layerCacheEntryFromRow(row)
}

func (s *Store) loadExt4Meta(ctx context.Context, layerID layer.LayerID) (*ext4meta.Bundle, error) {
	entry, err := s.loadLayerCache(ctx, layerID)
	if err != nil {
		return nil, err
	}
	return decodeFromExtents(ctx, s.objects, entry.Ext4MetaExtents, ext4meta.DecodeBundle)
}

func (s *Store) synthesizeTransientExt4Image(
	ctx context.Context,
	lowerLayerID layer.LayerID,
	upperLayerID layer.LayerID,
	diskSize int64,
	destDir string,
) (*ext4blk.SharedImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := layer.ValidateLayerID(lowerLayerID); err != nil {
		return nil, fmt.Errorf("%w: lower layer id: %w", ErrInvalidInput, err)
	}
	if err := layer.ValidateLayerID(upperLayerID); err != nil {
		return nil, fmt.Errorf("%w: upper layer id: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	alignedDiskSize := ext4meta.AlignDiskSize(s.diskSizeBytes(diskSize))
	inodes, err := s.exportMergedInodes(ctx, lowerLayerID, upperLayerID)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, alignedDiskSize)
	if err != nil {
		return nil, err
	}
	img, err := ext4blk.OpenTransientImage(filepath.Join(destDir, transientMetaFileName), bundle, s)
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	return img, nil
}

func (s *Store) exportMergedInodes(ctx context.Context, lowerLayerID, upperLayerID layer.LayerID) ([]layer.ExportedInode, error) {
	if lowerEntry, err := s.loadLayerCache(ctx, lowerLayerID); err == nil {
		delta, deltaErr := s.layers.ExportTreeDelta(ctx, lowerLayerID, upperLayerID)
		if deltaErr == nil {
			lowerInodes, rawErr := s.readRawTree(ctx, lowerEntry.RawMetaExtents)
			if rawErr == nil {
				if delta.SameTree {
					return lowerInodes, nil
				}
				return applyTreeDelta(lowerInodes, delta)
			}
			if !errors.Is(rawErr, objectstore.ErrNotFound) {
				return nil, rawErr
			}
		} else if !errors.Is(deltaErr, layer.ErrNotFound) && !errors.Is(deltaErr, layer.ErrNotSealed) {
			return nil, deltaErr
		}
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	return s.layers.ExportTree(ctx, upperLayerID)
}

func (s *Store) readRawTree(ctx context.Context, extents []objectstore.Extent) ([]layer.ExportedInode, error) {
	return decodeFromExtents(ctx, s.objects, extents, ext4meta.DecodeRawTree)
}

func decodeFromExtents[T any](ctx context.Context, objects objectstore.Reader, extents []objectstore.Extent, decode func(io.Reader) (T, error)) (T, error) {
	var zero T
	r, err := newExtentStreamReader(ctx, objects, extents)
	if err != nil {
		return zero, err
	}
	out, err := decode(r)
	switch {
	case err == nil:
		return out, nil
	case errors.Is(r.err, objectstore.ErrNotFound) || errors.Is(err, objectstore.ErrNotFound):
		return zero, objectstore.ErrNotFound
	case errors.Is(r.err, objectstore.ErrIntegrityMismatch):
		return zero, fmt.Errorf("%w: %w", ErrIntegrityMismatch, r.err)
	case r.err != nil:
		return zero, r.err
	case errors.Is(err, ext4meta.ErrInvalidFormat):
		return zero, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
	default:
		return zero, err
	}
}

func (s *Store) buildLayerCache(ctx context.Context, req layerCacheBuildRequest) (layerCacheEntry, layerCacheBuildMode, error) {
	if ctx == nil {
		return layerCacheEntry{}, "", ErrNilContext
	}
	if err := validateLayerCacheBuildRequest(req); err != nil {
		return layerCacheEntry{}, "", err
	}
	if err := ctx.Err(); err != nil {
		return layerCacheEntry{}, "", err
	}
	diskSize := req.DiskSizeBytes
	if diskSize == 0 {
		diskSize = s.defaultMaxBytes
	}
	alignedDiskSize := ext4meta.AlignDiskSize(diskSize)

	unlock := s.buildLocks.lock(req.LayerID)
	defer unlock()
	if err := ctx.Err(); err != nil {
		return layerCacheEntry{}, "", err
	}

	existing, err := s.queries.GetLayerCacheEntry(ctx, string(req.LayerID))
	if err == nil {
		entry, err := layerCacheEntryFromRow(existing)
		if err != nil {
			return layerCacheEntry{}, "", err
		}
		return entry, layerCacheBuildModeHit, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return layerCacheEntry{}, "", err
	}

	if req.ParentLayerID != "" && req.ParentLayerID != req.LayerID {
		entry, mode, ok, err := s.tryBuildFromParent(ctx, req, alignedDiskSize)
		if err != nil || ok {
			return entry, mode, err
		}
	}

	inodes, err := s.layers.ExportTree(ctx, req.LayerID)
	if err != nil {
		return layerCacheEntry{}, "", err
	}
	return s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, inodes, layerCacheBuildModeFull)
}

func validateLayerCacheBuildRequest(req layerCacheBuildRequest) error {
	if err := layer.ValidateLayerID(req.LayerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if req.ParentLayerID != "" {
		if err := layer.ValidateLayerID(req.ParentLayerID); err != nil {
			return fmt.Errorf("%w: parent layer id: %w", ErrInvalidInput, err)
		}
	}
	if req.DiskSizeBytes < 0 {
		return fmt.Errorf("%w: negative disk size %d", ErrInvalidInput, req.DiskSizeBytes)
	}
	return nil
}

func (s *Store) tryBuildFromParent(ctx context.Context, req layerCacheBuildRequest, alignedDiskSize int64) (layerCacheEntry, layerCacheBuildMode, bool, error) {
	parentRow, err := s.queries.GetLayerCacheEntry(ctx, string(req.ParentLayerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return layerCacheEntry{}, "", false, nil
	}
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	parentEntry, err := layerCacheEntryFromRow(parentRow)
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}

	delta, err := s.layers.ExportTreeDelta(ctx, req.ParentLayerID, req.LayerID)
	if errors.Is(err, layer.ErrNotFound) || errors.Is(err, layer.ErrNotSealed) {
		return layerCacheEntry{}, "", false, nil
	}
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}

	switch {
	case delta.SameTree && parentEntry.Ext4DiskSizeBytes == alignedDiskSize:
		return s.tryBuildFullShare(ctx, req, alignedDiskSize)
	case delta.SameTree:
		return s.tryBuildSharedRaw(ctx, req, parentEntry, alignedDiskSize)
	}

	parentInodes, err := s.readRawTree(ctx, parentEntry.RawMetaExtents)
	if errors.Is(err, objectstore.ErrNotFound) {
		return layerCacheEntry{}, "", false, nil
	}
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	merged, err := applyTreeDelta(parentInodes, delta)
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	entry, mode, err := s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, merged, layerCacheBuildModeIncremental)
	return entry, mode, true, err
}

func (s *Store) tryBuildFullShare(ctx context.Context, req layerCacheBuildRequest, alignedDiskSize int64) (layerCacheEntry, layerCacheBuildMode, bool, error) {
	var (
		result         layerCacheEntry
		mode           = layerCacheBuildModeShared
		parentVanished bool
	)
	now := s.nowUnixNano()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		parentRow, err := q.GetLayerCacheEntryForShare(ctx, string(req.ParentLayerID))
		if errors.Is(err, pgx.ErrNoRows) {
			parentVanished = true
			return nil
		}
		if err != nil {
			return err
		}
		if parentRow.Ext4DiskSizeBytes != alignedDiskSize {
			parentVanished = true
			return nil
		}
		parentEntry, err := layerCacheEntryFromRow(parentRow)
		if err != nil {
			return err
		}
		params := sqlcgen.InsertLayerCacheEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           parentRow.FormatVersion,
			Ext4DiskSizeBytes:       parentRow.Ext4DiskSizeBytes,
			RawMetaExtents:          parentRow.RawMetaExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         parentRow.Ext4MetaExtents,
			Ext4MetaBytes:           parentRow.Ext4MetaBytes,
			Ext4MetaCompressedBytes: parentRow.Ext4MetaCompressedBytes,
			InodeCount:              parentRow.InodeCount,
			CreatedAtNs:             now,
		}
		built := layerCacheEntry{
			LayerID:           req.LayerID,
			ParentLayerID:     req.ParentLayerID,
			Ext4DiskSizeBytes: parentRow.Ext4DiskSizeBytes,
			RawMetaExtents:    parentEntry.RawMetaExtents,
			RawMetaBytes:      parentRow.RawMetaBytes,
			Ext4MetaExtents:   parentEntry.Ext4MetaExtents,
			InodeCount:        parentRow.InodeCount,
		}
		var raced bool
		result, raced, err = insertLayerCacheEntryTx(ctx, q, params, built)
		if raced {
			mode = layerCacheBuildModeHit
		}
		return err
	})
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	if parentVanished {
		return layerCacheEntry{}, "", false, nil
	}
	return result, mode, true, nil
}

func (s *Store) tryBuildSharedRaw(ctx context.Context, req layerCacheBuildRequest, parentEntry layerCacheEntry, alignedDiskSize int64) (layerCacheEntry, layerCacheBuildMode, bool, error) {
	parentInodes, err := s.readRawTree(ctx, parentEntry.RawMetaExtents)
	if errors.Is(err, objectstore.ErrNotFound) {
		return layerCacheEntry{}, "", false, nil
	}
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	bundle, err := ext4meta.SynthesizeBundle(parentInodes, alignedDiskSize)
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	ext4Extents, err := s.objects.Put(ctx, bytes.NewReader(ext4Compressed))
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	keepObjects := false
	defer func() {
		if !keepObjects {
			objectstore.CleanupPutObjects(s.objects, ext4Extents)
		}
	}()
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}

	var (
		result         layerCacheEntry
		mode           = layerCacheBuildModeSharedRaw
		parentVanished bool
		raced          bool
	)
	now := s.nowUnixNano()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		parentRow, err := q.GetLayerCacheEntryForShare(ctx, string(req.ParentLayerID))
		if errors.Is(err, pgx.ErrNoRows) {
			parentVanished = true
			return nil
		}
		if err != nil {
			return err
		}
		sharedRawExtents, err := unmarshalObjectExtents(parentRow.RawMetaExtents)
		if err != nil {
			return err
		}
		params := sqlcgen.InsertLayerCacheEntryParams{
			LayerID:                 string(req.LayerID),
			ParentLayerID:           string(req.ParentLayerID),
			FormatVersion:           layerCacheFormatVersion,
			Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
			RawMetaExtents:          parentRow.RawMetaExtents,
			RawMetaBytes:            parentRow.RawMetaBytes,
			RawMetaCompressedBytes:  parentRow.RawMetaCompressedBytes,
			Ext4MetaExtents:         ext4ExtentsJSON,
			Ext4MetaBytes:           ext4Bytes,
			Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
			InodeCount:              parentRow.InodeCount,
			CreatedAtNs:             now,
		}
		built := layerCacheEntry{
			LayerID:           req.LayerID,
			ParentLayerID:     req.ParentLayerID,
			Ext4DiskSizeBytes: bundle.DiskSizeBytes,
			RawMetaExtents:    sharedRawExtents,
			RawMetaBytes:      parentRow.RawMetaBytes,
			Ext4MetaExtents:   ext4Extents,
			InodeCount:        parentRow.InodeCount,
		}
		result, raced, err = insertLayerCacheEntryTx(ctx, q, params, built)
		if raced {
			mode = layerCacheBuildModeHit
		}
		return err
	})
	if err != nil {
		return layerCacheEntry{}, "", false, err
	}
	if parentVanished {
		return layerCacheEntry{}, "", false, nil
	}
	keepObjects = !raced
	return result, mode, true, nil
}

func (s *Store) buildAndPersistFromInodes(
	ctx context.Context,
	req layerCacheBuildRequest,
	alignedDiskSize int64,
	inodes []layer.ExportedInode,
	mode layerCacheBuildMode,
) (layerCacheEntry, layerCacheBuildMode, error) {
	rawCompressed, rawBytes, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		return layerCacheEntry{}, "", err
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, alignedDiskSize)
	if err != nil {
		return layerCacheEntry{}, "", err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return layerCacheEntry{}, "", err
	}

	var rawExtents, ext4Extents []objectstore.Extent
	keepObjects := false
	defer func() {
		if !keepObjects {
			objectstore.CleanupPutObjects(s.objects, rawExtents, ext4Extents)
		}
	}()
	if rawExtents, err = s.objects.Put(ctx, bytes.NewReader(rawCompressed)); err != nil {
		return layerCacheEntry{}, "", err
	}
	if ext4Extents, err = s.objects.Put(ctx, bytes.NewReader(ext4Compressed)); err != nil {
		return layerCacheEntry{}, "", err
	}
	rawExtentsJSON, err := marshalObjectExtents(rawExtents)
	if err != nil {
		return layerCacheEntry{}, "", err
	}
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		return layerCacheEntry{}, "", err
	}

	params := sqlcgen.InsertLayerCacheEntryParams{
		LayerID:                 string(req.LayerID),
		ParentLayerID:           string(req.ParentLayerID),
		FormatVersion:           layerCacheFormatVersion,
		Ext4DiskSizeBytes:       bundle.DiskSizeBytes,
		RawMetaExtents:          rawExtentsJSON,
		RawMetaBytes:            rawBytes,
		RawMetaCompressedBytes:  int64(len(rawCompressed)),
		Ext4MetaExtents:         ext4ExtentsJSON,
		Ext4MetaBytes:           ext4Bytes,
		Ext4MetaCompressedBytes: int64(len(ext4Compressed)),
		InodeCount:              int64(len(inodes)),
		CreatedAtNs:             s.nowUnixNano(),
	}
	built := layerCacheEntry{
		LayerID:           req.LayerID,
		ParentLayerID:     req.ParentLayerID,
		Ext4DiskSizeBytes: bundle.DiskSizeBytes,
		RawMetaExtents:    rawExtents,
		RawMetaBytes:      rawBytes,
		Ext4MetaExtents:   ext4Extents,
		InodeCount:        int64(len(inodes)),
	}
	var (
		result layerCacheEntry
		raced  bool
	)
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		result, raced, err = insertLayerCacheEntryTx(ctx, q, params, built)
		return err
	})
	if err != nil {
		return layerCacheEntry{}, "", err
	}
	if raced {
		return result, layerCacheBuildModeHit, nil
	}
	keepObjects = true
	return result, mode, nil
}

func insertLayerCacheEntryTx(ctx context.Context, q *sqlcgen.Queries, params sqlcgen.InsertLayerCacheEntryParams, built layerCacheEntry) (entry layerCacheEntry, raced bool, err error) {
	inserted, err := q.InsertLayerCacheEntry(ctx, params)
	if err != nil {
		return layerCacheEntry{}, false, err
	}
	if inserted == 0 {
		existing, err := q.GetLayerCacheEntry(ctx, params.LayerID)
		if err != nil {
			return layerCacheEntry{}, false, err
		}
		entry, err := layerCacheEntryFromRow(existing)
		return entry, true, err
	}
	keys := entryObjectKeys(built.RawMetaExtents, built.Ext4MetaExtents)
	if err := incObjectRefsTx(ctx, q, keys); err != nil {
		return layerCacheEntry{}, false, err
	}
	return built, false, nil
}

func (s *Store) deleteLayerCache(ctx context.Context, layerID layer.LayerID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := layer.ValidateLayerID(layerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var (
		zeroedKeys []string
		deleted    bool
	)
	now := s.nowUnixNano()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetLayerCacheEntryForUpdate(ctx, string(layerID))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		entry, err := layerCacheEntryFromRow(row)
		if err != nil {
			return err
		}
		if _, err := q.DeleteLayerCacheEntry(ctx, string(layerID)); err != nil {
			return err
		}
		deleted = true
		zeroedKeys, err = releaseObjectRefsTx(ctx, q, entryObjectKeys(entry.RawMetaExtents, entry.Ext4MetaExtents), now)
		return err
	})
	if err != nil {
		return err
	}
	if deleted {
		sweepPendingObjects(ctx, s.queries, s.objects, zeroedKeys)
	}
	return nil
}

func releaseObjectRefsTx(ctx context.Context, q *sqlcgen.Queries, keys []string, now int64) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	zeroed, err := q.DecLayerCacheObjectRefs(ctx, sqlcgen.DecLayerCacheObjectRefsParams{
		ObjectKeys: keys,
		Deltas:     unitDeltas(len(keys)),
	})
	if err != nil || len(zeroed) == 0 {
		return nil, err
	}
	if err := q.InsertLayerCachePendingObjectDeletes(ctx, sqlcgen.InsertLayerCachePendingObjectDeletesParams{
		CreatedAtNs: now,
		ObjectKeys:  zeroed,
	}); err != nil {
		return nil, err
	}
	return zeroed, nil
}

func incObjectRefsTx(ctx context.Context, q *sqlcgen.Queries, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	return q.IncLayerCacheObjectRefs(ctx, sqlcgen.IncLayerCacheObjectRefsParams{
		ObjectKeys: keys,
		Deltas:     unitDeltas(len(keys)),
	})
}

func unitDeltas(n int) []int64 {
	deltas := make([]int64, n)
	for i := range deltas {
		deltas[i] = 1
	}
	return deltas
}

func sweepPendingObjects(ctx context.Context, q *sqlcgen.Queries, objects objectstore.Deleter, keys []string) {
	objectstore.SweepPendingDeletes(ctx, objects, keys, objectstore.PendingSweepOptions{
		ListPending: func(ctx context.Context, limit int) ([]string, error) {
			return q.ListLayerCachePendingObjectDeletes(ctx, int32(limit))
		},
		DeletePending: q.DeleteLayerCachePendingObjectDeletes,
	})
}

func applyTreeDelta(parentInodes []layer.ExportedInode, delta layer.TreeDelta) ([]layer.ExportedInode, error) {
	byIno := make(map[layer.Ino]layer.ExportedInode, len(parentInodes)+len(delta.Upserted))
	for _, ino := range parentInodes {
		byIno[ino.Attr.Ino] = ino
	}
	for _, delIno := range delta.DeletedInos {
		delete(byIno, delIno)
	}
	for _, up := range delta.Upserted {
		byIno[up.Attr.Ino] = up
	}
	for _, up := range delta.Upserted {
		if up.Attr.Kind != layer.KindDir || len(up.Entries) == 0 {
			continue
		}
		resolved := slices.Clone(up.Entries)
		for i := range resolved {
			child, ok := byIno[resolved[i].Ino]
			if !ok {
				return nil, fmt.Errorf("%w: dir ino %d references missing child ino %d", ErrIntegrityMismatch, up.Attr.Ino, resolved[i].Ino)
			}
			resolved[i].Kind = child.Attr.Kind
		}
		up.Entries = resolved
		byIno[up.Attr.Ino] = up
	}

	out := make([]layer.ExportedInode, 0, len(byIno))
	for _, ino := range byIno {
		out = append(out, ino)
	}
	slices.SortFunc(out, func(a, b layer.ExportedInode) int {
		return cmp.Compare(a.Attr.Ino, b.Attr.Ino)
	})
	return out, nil
}

func marshalObjectExtents(extents []objectstore.Extent) ([]byte, error) {
	if len(extents) == 0 {
		return []byte("[]"), nil
	}
	raw, err := json.Marshal(extents)
	if err != nil {
		return nil, fmt.Errorf("volume: marshal object extents: %w", err)
	}
	return raw, nil
}

func unmarshalObjectExtents(raw []byte) ([]objectstore.Extent, error) {
	if len(raw) == 0 {
		return []objectstore.Extent{}, nil
	}
	var out []objectstore.Extent
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("%w: unmarshal object extents: %w", ErrIntegrityMismatch, err)
	}
	if out == nil {
		return []objectstore.Extent{}, nil
	}
	return out, nil
}

func layerCacheEntryFromRow(row sqlcgen.VolumeLayerCacheEntry) (layerCacheEntry, error) {
	rawExtents, err := unmarshalObjectExtents(row.RawMetaExtents)
	if err != nil {
		return layerCacheEntry{}, err
	}
	ext4Extents, err := unmarshalObjectExtents(row.Ext4MetaExtents)
	if err != nil {
		return layerCacheEntry{}, err
	}
	return layerCacheEntry{
		LayerID:           layer.LayerID(row.LayerID),
		ParentLayerID:     layer.LayerID(row.ParentLayerID),
		Ext4DiskSizeBytes: row.Ext4DiskSizeBytes,
		RawMetaExtents:    rawExtents,
		RawMetaBytes:      row.RawMetaBytes,
		Ext4MetaExtents:   ext4Extents,
		InodeCount:        row.InodeCount,
	}, nil
}

func entryObjectKeys(extentGroups ...[]objectstore.Extent) []string {
	var keys []string
	for _, group := range extentGroups {
		for _, ext := range group {
			if ext.Key != "" {
				keys = append(keys, string(ext.Key))
			}
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}
