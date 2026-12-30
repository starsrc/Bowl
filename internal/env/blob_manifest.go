package env

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
)

const (
	blobManifestMagic    = "BBLM"
	blobManifestVersion  = byte(1)
	maxBlobManifestBytes = 256 << 20
)

type BlobEntry struct {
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

type BlobManifest struct {
	BlobDigest  digest.Digest `json:"blob_digest"`
	DiffID      digest.Digest `json:"diff_id,omitempty"`
	DetectedABI layer.ABI     `json:"detected_abi,omitempty"`
	Entries     []BlobEntry   `json:"entries"`
}

var blobManifestEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
})

func encodeBlobManifest(m *BlobManifest) ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil blob manifest", ErrInvalidFormat)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("env: marshal blob manifest: %w", err)
	}
	enc, err := blobManifestEncoder()
	if err != nil {
		return nil, fmt.Errorf("env: init zstd encoder: %w", err)
	}
	out := make([]byte, 0, len(blobManifestMagic)+1+len(raw)/4)
	out = append(out, blobManifestMagic...)
	out = append(out, blobManifestVersion)
	out = enc.EncodeAll(raw, out)
	return out, nil
}

func decodeBlobManifest(data []byte) (*BlobManifest, error) {
	if len(data) < len(blobManifestMagic)+1 {
		return nil, fmt.Errorf("%w: truncated blob manifest header", ErrInvalidFormat)
	}
	if string(data[:len(blobManifestMagic)]) != blobManifestMagic {
		return nil, fmt.Errorf("%w: blob manifest magic mismatch", ErrInvalidFormat)
	}
	if data[len(blobManifestMagic)] != blobManifestVersion {
		return nil, fmt.Errorf("%w: unsupported blob manifest version %d", ErrInvalidFormat, data[len(blobManifestMagic)])
	}
	dec, err := zstd.NewReader(
		bytes.NewReader(data[len(blobManifestMagic)+1:]),
		zstd.WithDecoderMaxWindow(32<<20),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: open blob manifest zstd reader: %w", ErrInvalidFormat, err)
	}
	defer dec.Close()

	raw, err := io.ReadAll(io.LimitReader(dec, maxBlobManifestBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: decompress blob manifest: %w", ErrInvalidFormat, err)
	}
	if int64(len(raw)) > maxBlobManifestBytes {
		return nil, fmt.Errorf("%w: decompressed blob manifest exceeds limit of %d bytes", ErrInvalidFormat, maxBlobManifestBytes)
	}
	var m BlobManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%w: unmarshal blob manifest: %w", ErrInvalidFormat, err)
	}
	return &m, nil
}
