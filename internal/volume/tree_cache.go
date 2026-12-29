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

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	treeCacheFormatVersion int32 = 1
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

type treeCacheEntry struct {
	TreeID           fstree.TreeID
	ParentTreeID     fstree.TreeID
	Ext4DiskSizeBytes int64
	RawMetaExtents    []objectstore.Extent
	RawMetaBytes      int64
	Ext4MetaExtents   []objectstore.Extent
	InodeCount        int64
}

type layerCacheBuildRequest struct {
	TreeID       fstree.TreeID
	ParentTreeID fstree.TreeID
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

func (s *Store) loadTreeCache(ctx context.Context, treeID fstree.TreeID) (treeCacheEntry, error) {
	if ctx == nil {
		return treeCacheEntry{}, ErrNilContext
	}
	if err := fstree.ValidateTreeID(treeID); err != nil {
		return treeCacheEntry{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return treeCacheEntry{}, err
	}
	row, err := s.queries.GetTreeCacheEntry(ctx, string(treeID))
	if err != nil {
		return treeCacheEntry{}, mapNotFoundErr(err)
	}
	return treeCacheEntryFromRow(row)
}

func (s *Store) loadExt4Meta(ctx context.Context, treeID fstree.TreeID) (*ext4meta.Bundle, error) {
	entry, err := s.loadTreeCache(ctx, treeID)
	if err != nil {
		return nil, err
	}
	return decodeFromExtents(ctx, s.objects, entry.Ext4MetaExtents, ext4meta.DecodeBundle)
}

func (s *Store) synthesizeTransientExt4Image(
	ctx context.Context,
	lowerTreeID fstree.TreeID,
	upperTreeID fstree.TreeID,
	diskSize int64,
	destDir string,
) (*ext4blk.SharedImage, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := fstree.ValidateTreeID(lowerTreeID); err != nil {
		return nil, fmt.Errorf("%w: lower layer id: %w", ErrInvalidInput, err)
	}
	if err := fstree.ValidateTreeID(upperTreeID); err != nil {
		return nil, fmt.Errorf("%w: upper layer id: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	alignedDiskSize := ext4meta.AlignDiskSize(s.diskSizeBytes(diskSize))
	inodes, err := s.exportMergedInodes(ctx, lowerTreeID, upperTreeID)
	if err != nil {
		return nil, mapTreeErr(err)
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

func (s *Store) exportMergedInodes(ctx context.Context, lowerTreeID, upperTreeID fstree.TreeID) ([]fstree.ExportedInode, error) {
	if lowerEntry, err := s.loadTreeCache(ctx, lowerTreeID); err == nil {
		delta, deltaErr := s.trees.ExportTreeDelta(ctx, lowerTreeID, upperTreeID)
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
		} else if !errors.Is(deltaErr, fstree.ErrNotFound) && !errors.Is(deltaErr, fstree.ErrNotSealed) {
			return nil, deltaErr
		}
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	return s.trees.ExportTree(ctx, upperTreeID)
}

func (s *Store) readRawTree(ctx context.Context, extents []objectstore.Extent) ([]fstree.ExportedInode, error) {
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

func (s *Store) buildTreeCache(ctx context.Context, req layerCacheBuildRequest) (treeCacheEntry, layerCacheBuildMode, error) {
	if ctx == nil {
		return treeCacheEntry{}, "", ErrNilContext
	}
	if err := validateLayerCacheBuildRequest(req); err != nil {
		return treeCacheEntry{}, "", err
	}
	if err := ctx.Err(); err != nil {
		return treeCacheEntry{}, "", err
	}
	diskSize := req.DiskSizeBytes
	if diskSize == 0 {
		diskSize = s.defaultMaxBytes
	}
	alignedDiskSize := ext4meta.AlignDiskSize(diskSize)

	unlock := s.buildLocks.lock(req.TreeID)
	defer unlock()
	if err := ctx.Err(); err != nil {
		return treeCacheEntry{}, "", err
	}

	existing, err := s.queries.GetTreeCacheEntry(ctx, string(req.TreeID))
	if err == nil {
		entry, err := treeCacheEntryFromRow(existing)
		if err != nil {
			return treeCacheEntry{}, "", err
		}
		return entry, layerCacheBuildModeHit, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return treeCacheEntry{}, "", err
	}

	if req.ParentTreeID != "" && req.ParentTreeID != req.TreeID {
		entry, mode, ok, err := s.tryBuildFromParent(ctx, req, alignedDiskSize)
		if err != nil || ok {
			return entry, mode, err
		}
	}

	inodes, err := s.trees.ExportTree(ctx, req.TreeID)
	if err != nil {
		return treeCacheEntry{}, "", err
	}
	return s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, inodes, layerCacheBuildModeFull)
}

func validateLayerCacheBuildRequest(req layerCacheBuildRequest) error {
	if err := fstree.ValidateTreeID(req.TreeID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if req.ParentTreeID != "" {
		if err := fstree.ValidateTreeID(req.ParentTreeID); err != nil {
			return fmt.Errorf("%w: parent layer id: %w", ErrInvalidInput, err)
		}
	}
	if req.DiskSizeBytes < 0 {
		return fmt.Errorf("%w: negative disk size %d", ErrInvalidInput, req.DiskSizeBytes)
	}
	return nil
}

func (s *Store) tryBuildFromParent(ctx context.Context, req layerCacheBuildRequest, alignedDiskSize int64) (treeCacheEntry, layerCacheBuildMode, bool, error) {
	parentRow, err := s.queries.GetTreeCacheEntry(ctx, string(req.ParentTreeID))
	if errors.Is(err, pgx.ErrNoRows) {
		return treeCacheEntry{}, "", false, nil
	}
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	parentEntry, err := treeCacheEntryFromRow(parentRow)
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}

	delta, err := s.trees.ExportTreeDelta(ctx, req.ParentTreeID, req.TreeID)
	if errors.Is(err, fstree.ErrNotFound) || errors.Is(err, fstree.ErrNotSealed) {
		return treeCacheEntry{}, "", false, nil
	}
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}

	switch {
	case delta.SameTree && parentEntry.Ext4DiskSizeBytes == alignedDiskSize:
		return s.tryBuildFullShare(ctx, req, alignedDiskSize)
	case delta.SameTree:
		return s.tryBuildSharedRaw(ctx, req, parentEntry, alignedDiskSize)
	}

	parentInodes, err := s.readRawTree(ctx, parentEntry.RawMetaExtents)
	if errors.Is(err, objectstore.ErrNotFound) {
		return treeCacheEntry{}, "", false, nil
	}
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	merged, err := applyTreeDelta(parentInodes, delta)
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	entry, mode, err := s.buildAndPersistFromInodes(ctx, req, alignedDiskSize, merged, layerCacheBuildModeIncremental)
	return entry, mode, true, err
}

func (s *Store) tryBuildFullShare(ctx context.Context, req layerCacheBuildRequest, alignedDiskSize int64) (treeCacheEntry, layerCacheBuildMode, bool, error) {
	var (
		result         treeCacheEntry
		mode           = layerCacheBuildModeShared
		parentVanished bool
	)
	now := s.nowUnixNano()
	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		parentRow, err := q.GetTreeCacheEntryForShare(ctx, string(req.ParentTreeID))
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
		parentEntry, err := treeCacheEntryFromRow(parentRow)
		if err != nil {
			return err
		}
		params := sqlcgen.InsertTreeCacheEntryParams{
			TreeID:                 string(req.TreeID),
			ParentTreeID:           string(req.ParentTreeID),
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
		built := treeCacheEntry{
			TreeID:           req.TreeID,
			ParentTreeID:     req.ParentTreeID,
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
		return treeCacheEntry{}, "", false, err
	}
	if parentVanished {
		return treeCacheEntry{}, "", false, nil
	}
	return result, mode, true, nil
}

func (s *Store) tryBuildSharedRaw(ctx context.Context, req layerCacheBuildRequest, parentEntry treeCacheEntry, alignedDiskSize int64) (treeCacheEntry, layerCacheBuildMode, bool, error) {
	parentInodes, err := s.readRawTree(ctx, parentEntry.RawMetaExtents)
	if errors.Is(err, objectstore.ErrNotFound) {
		return treeCacheEntry{}, "", false, nil
	}
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	bundle, err := ext4meta.SynthesizeBundle(parentInodes, alignedDiskSize)
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	ext4Extents, err := s.objects.Put(ctx, bytes.NewReader(ext4Compressed))
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}
	keepObjects := false
	defer func() {
		if !keepObjects {
			objectstore.CleanupPutObjects(s.objects, ext4Extents)
		}
	}()
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		return treeCacheEntry{}, "", false, err
	}

	var (
		result         treeCacheEntry
		mode           = layerCacheBuildModeSharedRaw
		parentVanished bool
		raced          bool
	)
	now := s.nowUnixNano()
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		parentRow, err := q.GetTreeCacheEntryForShare(ctx, string(req.ParentTreeID))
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
		params := sqlcgen.InsertTreeCacheEntryParams{
			TreeID:                 string(req.TreeID),
			ParentTreeID:           string(req.ParentTreeID),
			FormatVersion:           treeCacheFormatVersion,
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
		built := treeCacheEntry{
			TreeID:           req.TreeID,
			ParentTreeID:     req.ParentTreeID,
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
		return treeCacheEntry{}, "", false, err
	}
	if parentVanished {
		return treeCacheEntry{}, "", false, nil
	}
	keepObjects = !raced
	return result, mode, true, nil
}

func (s *Store) buildAndPersistFromInodes(
	ctx context.Context,
	req layerCacheBuildRequest,
	alignedDiskSize int64,
	inodes []fstree.ExportedInode,
	mode layerCacheBuildMode,
) (treeCacheEntry, layerCacheBuildMode, error) {
	rawCompressed, rawBytes, err := ext4meta.EncodeRawTree(inodes)
	if err != nil {
		return treeCacheEntry{}, "", err
	}
	bundle, err := ext4meta.SynthesizeBundle(inodes, alignedDiskSize)
	if err != nil {
		return treeCacheEntry{}, "", err
	}
	ext4Compressed, ext4Bytes, err := ext4meta.EncodeBundle(bundle)
	if err != nil {
		return treeCacheEntry{}, "", err
	}

	var rawExtents, ext4Extents []objectstore.Extent
	keepObjects := false
	defer func() {
		if !keepObjects {
			objectstore.CleanupPutObjects(s.objects, rawExtents, ext4Extents)
		}
	}()
	if rawExtents, err = s.objects.Put(ctx, bytes.NewReader(rawCompressed)); err != nil {
		return treeCacheEntry{}, "", err
	}
	if ext4Extents, err = s.objects.Put(ctx, bytes.NewReader(ext4Compressed)); err != nil {
		return treeCacheEntry{}, "", err
	}
	rawExtentsJSON, err := marshalObjectExtents(rawExtents)
	if err != nil {
		return treeCacheEntry{}, "", err
	}
	ext4ExtentsJSON, err := marshalObjectExtents(ext4Extents)
	if err != nil {
		return treeCacheEntry{}, "", err
	}

	params := sqlcgen.InsertTreeCacheEntryParams{
		TreeID:                 string(req.TreeID),
		ParentTreeID:           string(req.ParentTreeID),
		FormatVersion:           treeCacheFormatVersion,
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
	built := treeCacheEntry{
		TreeID:           req.TreeID,
		ParentTreeID:     req.ParentTreeID,
		Ext4DiskSizeBytes: bundle.DiskSizeBytes,
		RawMetaExtents:    rawExtents,
		RawMetaBytes:      rawBytes,
		Ext4MetaExtents:   ext4Extents,
		InodeCount:        int64(len(inodes)),
	}
	var (
		result treeCacheEntry
		raced  bool
	)
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		result, raced, err = insertLayerCacheEntryTx(ctx, q, params, built)
		return err
	})
	if err != nil {
		return treeCacheEntry{}, "", err
	}
	if raced {
		return result, layerCacheBuildModeHit, nil
	}
	keepObjects = true
	return result, mode, nil
}

func insertLayerCacheEntryTx(ctx context.Context, q *sqlcgen.Queries, params sqlcgen.InsertTreeCacheEntryParams, built treeCacheEntry) (entry treeCacheEntry, raced bool, err error) {
	inserted, err := q.InsertTreeCacheEntry(ctx, params)
	if err != nil {
		return treeCacheEntry{}, false, err
	}
	if inserted == 0 {
		existing, err := q.GetTreeCacheEntry(ctx, params.TreeID)
		if err != nil {
			return treeCacheEntry{}, false, err
		}
		entry, err := treeCacheEntryFromRow(existing)
		return entry, true, err
	}
	keys := entryObjectKeys(built.RawMetaExtents, built.Ext4MetaExtents)
	if err := incObjectRefsTx(ctx, q, keys); err != nil {
		return treeCacheEntry{}, false, err
	}
	return built, false, nil
}

func (s *Store) deleteTreeCache(ctx context.Context, treeID fstree.TreeID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := fstree.ValidateTreeID(treeID); err != nil {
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
		row, err := q.GetTreeCacheEntryForUpdate(ctx, string(treeID))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		entry, err := treeCacheEntryFromRow(row)
		if err != nil {
			return err
		}
		if _, err := q.DeleteTreeCacheEntry(ctx, string(treeID)); err != nil {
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
	zeroed, err := q.DecTreeCacheObjectRefs(ctx, sqlcgen.DecTreeCacheObjectRefsParams{
		ObjectKeys: keys,
		Deltas:     unitDeltas(len(keys)),
	})
	if err != nil || len(zeroed) == 0 {
		return nil, err
	}
	if err := q.InsertTreeCachePendingObjectDeletes(ctx, sqlcgen.InsertTreeCachePendingObjectDeletesParams{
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
	return q.IncTreeCacheObjectRefs(ctx, sqlcgen.IncTreeCacheObjectRefsParams{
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
			return q.ListTreeCachePendingObjectDeletes(ctx, int32(limit))
		},
		DeletePending: q.DeleteTreeCachePendingObjectDeletes,
	})
}

func applyTreeDelta(parentInodes []fstree.ExportedInode, delta fstree.TreeDelta) ([]fstree.ExportedInode, error) {
	byIno := make(map[fstree.Ino]fstree.ExportedInode, len(parentInodes)+len(delta.Upserted))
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
		if up.Attr.Kind != fstree.KindDir || len(up.Entries) == 0 {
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

	out := make([]fstree.ExportedInode, 0, len(byIno))
	for _, ino := range byIno {
		out = append(out, ino)
	}
	slices.SortFunc(out, func(a, b fstree.ExportedInode) int {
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

func treeCacheEntryFromRow(row sqlcgen.VolumeTreeCacheEntry) (treeCacheEntry, error) {
	rawExtents, err := unmarshalObjectExtents(row.RawMetaExtents)
	if err != nil {
		return treeCacheEntry{}, err
	}
	ext4Extents, err := unmarshalObjectExtents(row.Ext4MetaExtents)
	if err != nil {
		return treeCacheEntry{}, err
	}
	return treeCacheEntry{
		TreeID:           fstree.TreeID(row.TreeID),
		ParentTreeID:     fstree.TreeID(row.ParentTreeID),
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
