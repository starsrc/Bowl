package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/env/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg"
)

const (
	blobManifestMagic   = "BBLM"
	blobManifestVersion = byte(1)
)

type blobEntry struct {
	Path       string                `json:"p"`
	Kind       layer.TarEntryKind    `json:"k"`
	Mode       uint32                `json:"m,omitempty"`
	UID        uint32                `json:"u,omitempty"`
	GID        uint32                `json:"g,omitempty"`
	Size       int64                 `json:"s,omitempty"`
	ModTimeNs  int64                 `json:"t,omitempty"`
	DevMajor   int64                 `json:"maj,omitempty"`
	DevMinor   int64                 `json:"min,omitempty"`
	LinkTarget string                `json:"lt,omitempty"`
	Xattrs     map[string][]byte     `json:"x,omitempty"`
	Extents    []ext4meta.FileExtent `json:"e,omitempty"`
}

type blobManifest struct {
	DetectedABI layer.ABI   `json:"detected_abi,omitempty"`
	Entries     []blobEntry `json:"entries"`
}

var (
	blobManifestEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
		return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	})
	blobManifestDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
		return zstd.NewReader(nil)
	})
)

func (s *Store) ensureBlobManifest(ctx context.Context, blobDigest digest.Digest, mediaType string, blobSize int64) (*blobManifest, error) {
	if m, found, err := s.loadBlobManifest(ctx, blobDigest); err != nil {
		return nil, err
	} else if found {
		return m, nil
	}

	rc, err := s.layers.OpenBlob(ctx, blobDigest)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	defer rc.Close()

	vr := content.NewVerifyReader(rc, ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    blobDigest,
		Size:      blobSize,
	})

	var entries []blobEntry
	var putExtents []objectstore.Extent
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, putExtents)
		}
	}()

	_, detectedABI, err := layer.StreamTar(ctx, vr, mediaType, func(entry layer.TarEntry, body io.Reader) error {
		be := blobEntry{
			Path:       entry.Path,
			Kind:       entry.Kind,
			Mode:       entry.Mode,
			UID:        entry.UID,
			GID:        entry.GID,
			Size:       entry.Size,
			DevMajor:   entry.DevMajor,
			DevMinor:   entry.DevMinor,
			LinkTarget: entry.LinkTarget,
			Xattrs:     entry.Xattrs,
		}
		if !entry.ModTime.IsZero() {
			be.ModTimeNs = entry.ModTime.UTC().UnixNano()
		}
		if entry.Kind == layer.TarEntryRegular && entry.Size > 0 {
			objExts, err := s.objects.Put(ctx, body)
			if err != nil {
				return fmt.Errorf("env: put file %q from blob %s: %w", entry.Path, blobDigest, err)
			}
			putExtents = append(putExtents, objExts...)

			var fileOff int64
			fileExts := make([]ext4meta.FileExtent, len(objExts))
			for i, oe := range objExts {
				fileExts[i] = ext4meta.FileExtent{
					FileOffset:   fileOff,
					Length:       oe.Length,
					Key:          oe.Key,
					ObjectOffset: oe.Offset,
				}
				fileOff += oe.Length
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
		return nil, fmt.Errorf("%w: drain blob %s: %w", ErrIntegrityMismatch, blobDigest, err)
	}
	if err := vr.Verify(); err != nil {
		return nil, fmt.Errorf("%w: verify blob %s: %w", ErrIntegrityMismatch, blobDigest, err)
	}

	manifest := &blobManifest{
		DetectedABI: detectedABI,
		Entries:     entries,
	}
	rawJSON, err := json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	enc, err := blobManifestEncoder()
	if err != nil {
		return nil, err
	}
	encoded := enc.EncodeAll(rawJSON, append([]byte(blobManifestMagic), blobManifestVersion))

	manifestExtents, err := s.objects.Put(ctx, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("env: put blob manifest %s: %w", blobDigest, err)
	}
	putExtents = append(putExtents, manifestExtents...)

	manifestExtentsJSON, err := json.Marshal(manifestExtents)
	if err != nil {
		return nil, err
	}
	allKeys := collectUniqueExtentKeys(putExtents)

	var inserted int64
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		inserted, err = q.InsertBlobManifest(ctx, sqlcgen.InsertBlobManifestParams{
			BlobDigest:      blobDigest.String(),
			ManifestExtents: manifestExtentsJSON,
			ObjectKeys:      allKeys,
			DetectedAbi:     string(detectedABI),
			CreatedAtNs:     time.Now().UTC().UnixNano(),
		})
		if err != nil || inserted == 0 {
			return err
		}
		return q.IncObjectRefs(ctx, allKeys)
	}); err != nil {
		return nil, err
	}
	if inserted == 0 {
		objectstore.CleanupPutObjects(s.objects, putExtents)
		committed = true
		existing, found, err := s.loadBlobManifest(ctx, blobDigest)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("%w: blob manifest %s disappeared after conflict", ErrNotFound, blobDigest)
		}
		return existing, nil
	}

	committed = true
	return manifest, nil
}

func (s *Store) loadBlobManifest(ctx context.Context, blobDigest digest.Digest) (*blobManifest, bool, error) {
	var row sqlcgen.EnvBlobManifest
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).GetBlobManifest(ctx, blobDigest.String())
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
	data, err := readObjectExtents(ctx, s.objects, extents)
	if err != nil {
		return nil, false, fmt.Errorf("env: read blob manifest %s: %w", blobDigest, err)
	}
	if len(data) < len(blobManifestMagic)+1 || string(data[:len(blobManifestMagic)]) != blobManifestMagic || data[len(blobManifestMagic)] != blobManifestVersion {
		return nil, false, fmt.Errorf("%w: invalid blob manifest header", ErrIntegrityMismatch)
	}
	dec, err := blobManifestDecoder()
	if err != nil {
		return nil, false, err
	}
	raw, err := dec.DecodeAll(data[len(blobManifestMagic)+1:], nil)
	if err != nil {
		return nil, false, fmt.Errorf("%w: decompress blob manifest %s: %w", ErrIntegrityMismatch, blobDigest, err)
	}
	var m blobManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false, fmt.Errorf("%w: unmarshal blob manifest %s: %w", ErrIntegrityMismatch, blobDigest, err)
	}
	return &m, true, nil
}

func readObjectExtents(ctx context.Context, objects objectstore.Reader, extents []objectstore.Extent) ([]byte, error) {
	var total int64
	for _, ext := range extents {
		total += ext.Length
	}
	buf := make([]byte, total)
	var pos int64
	for _, ext := range extents {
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
		return nil, fmt.Errorf("%w: unmarshal object extents: %w", ErrIntegrityMismatch, err)
	}
	return extents, nil
}

func collectUniqueExtentKeys(extents []objectstore.Extent) []string {
	seen := make(map[string]struct{}, len(extents))
	keys := make([]string, 0, len(extents))
	for _, ext := range extents {
		k := string(ext.Key)
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}
