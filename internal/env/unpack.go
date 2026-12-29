package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/env/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
)

var rawBlobSanitizeOpts = layer.SanitizeOptions{
	Kind:              layer.KindRootfs,
	SourcePrefix:      "/",
	TargetPrefix:      "/",
	AllowWhiteouts:    true,
	RejectSetID:       false,
	RejectDeviceNodes: false,
}

func (s *Store) ensureBlobManifest(
	ctx context.Context,
	blobDigest digest.Digest,
	mediaType string,
	blobSize int64,
) (*BlobManifest, error) {
	if manifest, found, err := s.loadCachedBlobManifest(ctx, blobDigest); err != nil {
		return nil, err
	} else if found {
		return manifest, nil
	}

	return s.unpackFlight.do(ctx, blobDigest.String(), func(flightCtx context.Context) (*BlobManifest, error) {
		if manifest, found, err := s.loadCachedBlobManifest(flightCtx, blobDigest); err != nil {
			return nil, err
		} else if found {
			return manifest, nil
		}
		return s.unpackAndPersistBlobManifest(flightCtx, blobDigest, mediaType, blobSize)
	})
}

func (s *Store) loadCachedBlobManifest(ctx context.Context, blobDigest digest.Digest) (*BlobManifest, bool, error) {
	var row sqlcgen.EnvBlobManifest
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		row, err = q.GetBlobManifest(ctx, blobDigest.String())
		return mapNotFoundErr(err)
	})
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	extents, err := unmarshalObjectExtents(row.ManifestExtents)
	if err != nil {
		return nil, false, err
	}
	raw, err := readObjectExtents(ctx, s.objects, extents)
	if err != nil {
		return nil, false, fmt.Errorf("env: read blob manifest %s: %w", blobDigest, err)
	}
	manifest, err := decodeBlobManifest(raw)
	if err != nil {
		return nil, false, fmt.Errorf("env: decode blob manifest %s: %w", blobDigest, err)
	}
	return manifest, true, nil
}

func (s *Store) unpackAndPersistBlobManifest(
	ctx context.Context,
	blobDigest digest.Digest,
	mediaType string,
	blobSize int64,
) (*BlobManifest, error) {
	rc, err := s.layers.OpenBlob(ctx, blobDigest)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	defer rc.Close()

	desc := ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    blobDigest,
		Size:      blobSize,
	}
	vr := content.NewVerifyReader(rc, desc)

	var entries []BlobEntry
	var putExtents []objectstore.Extent
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, putExtents)
		}
	}()

	summary, err := layer.StreamTar(ctx, vr, mediaType, rawBlobSanitizeOpts, func(entry layer.SanitizedEntry, body io.Reader) error {
		be := BlobEntry{
			Path:           entry.Path,
			Kind:           entry.Kind,
			Mode:           entry.Mode,
			UID:            entry.UID,
			GID:            entry.GID,
			Size:           entry.Size,
			DevMajor:       entry.DevMajor,
			DevMinor:       entry.DevMinor,
			LinkTarget:     entry.LinkTarget,
			Xattrs:         cloneXattrs(entry.Xattrs),
			WhiteoutTarget: entry.WhiteoutTarget,
			OpaqueDir:      entry.OpaqueDir,
		}
		if !entry.ModTime.IsZero() {
			be.ModTimeNs = entry.ModTime.UTC().UnixNano()
		}

		if entry.Kind == layer.TarEntryRegular && entry.Size > 0 {
			objExts, putErr := s.objects.Put(ctx, io.LimitReader(body, entry.Size))
			if putErr != nil {
				return fmt.Errorf("env: put file %q from blob %s: %w", entry.Path, blobDigest, putErr)
			}
			putExtents = append(putExtents, objExts...)

			var totalWritten int64
			fileExts := make([]ext4meta.FileExtent, len(objExts))
			for i, oe := range objExts {
				fileExts[i] = ext4meta.FileExtent{
					FileOffset:   totalWritten,
					Length:       oe.Length,
					Key:          oe.Key,
					ObjectOffset: oe.Offset,
				}
				totalWritten += oe.Length
			}
			if totalWritten != entry.Size {
				return fmt.Errorf("%w: short read on %q from blob %s (%d != %d)", ErrIntegrityMismatch, entry.Path, blobDigest, totalWritten, entry.Size)
			}
			be.Extents = fileExts
		}
		entries = append(entries, be)
		return nil
	})
	if err != nil {
		return nil, mapLayerErr(err)
	}
	if _, err := io.Copy(io.Discard, vr); err != nil {
		return nil, fmt.Errorf("%w: drain verified blob %s: %w", ErrIntegrityMismatch, blobDigest, err)
	}
	if err := vr.Verify(); err != nil {
		return nil, fmt.Errorf("%w: verify blob %s: %w", ErrIntegrityMismatch, blobDigest, err)
	}

	manifest := &BlobManifest{
		BlobDigest:  blobDigest,
		DiffID:      summary.DiffID,
		DetectedABI: summary.DetectedABI,
		Entries:     entries,
	}
	encoded, err := encodeBlobManifest(manifest)
	if err != nil {
		return nil, err
	}
	manifestExtents, err := s.objects.Put(ctx, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("env: put blob manifest %s: %w", blobDigest, err)
	}
	putExtents = append(putExtents, manifestExtents...)

	manifestExtentsJSON, err := json.Marshal(manifestExtents)
	if err != nil {
		return nil, fmt.Errorf("env: marshal manifest extents: %w", err)
	}
	allKeys := collectUniqueExtentKeys(putExtents)
	deltas := onesSlice(len(allKeys))
	nowNs := s.nowUnixNano()

	var inserted int64
	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		inserted, err = q.InsertBlobManifest(ctx, sqlcgen.InsertBlobManifestParams{
			BlobDigest:      blobDigest.String(),
			ManifestExtents: manifestExtentsJSON,
			ObjectKeys:      allKeys,
			DetectedAbi:     string(summary.DetectedABI),
			CreatedAtNs:     nowNs,
		})
		if err != nil {
			return err
		}
		if inserted == 0 || len(allKeys) == 0 {
			return nil
		}
		return q.IncObjectRefs(ctx, sqlcgen.IncObjectRefsParams{
			ObjectKeys: allKeys,
			Deltas:     deltas,
		})
	})
	if err != nil {
		return nil, err
	}
	if inserted == 0 {
		objectstore.CleanupPutObjects(s.objects, putExtents)
		committed = true
		existing, found, loadErr := s.loadCachedBlobManifest(ctx, blobDigest)
		if loadErr != nil {
			return nil, loadErr
		}
		if !found {
			return nil, fmt.Errorf("%w: blob manifest %s disappeared after conflict", ErrNotFound, blobDigest)
		}
		return existing, nil
	}

	committed = true
	return manifest, nil
}

func readObjectExtents(ctx context.Context, objects objectstore.Reader, extents []objectstore.Extent) ([]byte, error) {
	if len(extents) == 0 {
		return nil, nil
	}
	var total int64
	for _, ext := range extents {
		if ext.Length < 0 {
			return nil, fmt.Errorf("%w: negative extent length %d", ErrInvalidFormat, ext.Length)
		}
		total += ext.Length
	}
	buf := make([]byte, total)
	var pos int64
	for _, ext := range extents {
		if ext.Length == 0 {
			continue
		}
		if _, err := objectstore.ReadExact(ctx, objects, ext.Key, buf[pos:pos+ext.Length], ext.Offset); err != nil {
			return nil, err
		}
		pos += ext.Length
	}
	return buf, nil
}

func unmarshalObjectExtents(raw []byte) ([]objectstore.Extent, error) {
	var extents []objectstore.Extent
	if err := json.Unmarshal(raw, &extents); err != nil {
		return nil, fmt.Errorf("%w: unmarshal object extents: %w", ErrInvalidFormat, err)
	}
	return extents, nil
}

func collectUniqueExtentKeys(extents []objectstore.Extent) []string {
	if len(extents) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(extents))
	keys := make([]string, 0, len(extents))
	for _, ext := range extents {
		k := string(ext.Key)
		if k == "" {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func onesSlice(n int) []int64 {
	if n == 0 {
		return nil
	}
	out := make([]int64, n)
	for i := range out {
		out[i] = 1
	}
	return out
}

func cloneXattrs(src map[string][]byte) map[string][]byte {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]byte, len(src))
	for k, v := range src {
		if v == nil {
			dst[k] = []byte{}
		} else {
			dst[k] = slices.Clone(v)
		}
	}
	return dst
}
