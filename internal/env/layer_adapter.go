package env

import (
	"context"
	"io"

	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/layer"
)

type layerStoreAdapter struct {
	store *layer.Store
}

func NewLayerStore(store *layer.Store) LayerStore {
	if store == nil {
		return nil
	}
	return &layerStoreAdapter{store: store}
}

func (a *layerStoreAdapter) Get(ctx context.Context, refOrDigest string) (layer.ArtifactRecord, error) {
	return a.store.Get(ctx, refOrDigest)
}

func (a *layerStoreAdapter) GetBlobMeta(ctx context.Context, digests []digest.Digest) (map[digest.Digest]BlobMeta, error) {
	records, err := a.store.GetBlobMeta(ctx, digests)
	if err != nil {
		return nil, err
	}
	out := make(map[digest.Digest]BlobMeta, len(records))
	for d, rec := range records {
		out[d] = BlobMeta{
			Digest:      rec.Digest,
			MediaType:   rec.MediaType,
			Size:        rec.Size,
			DiffID:      rec.DiffID,
			DetectedABI: rec.DetectedABI,
		}
	}
	return out, nil
}

func (a *layerStoreAdapter) RecordDetectedABI(ctx context.Context, blobDigest digest.Digest, artifactDigests []digest.Digest, abi layer.ABI) error {
	return a.store.RecordDetectedABI(ctx, blobDigest, artifactDigests, abi)
}

func (a *layerStoreAdapter) OpenBlob(ctx context.Context, dgst digest.Digest) (io.ReadCloser, error) {
	return a.store.Blobs().Open(ctx, dgst)
}

func (a *layerStoreAdapter) BlobSize(ctx context.Context, dgst digest.Digest) (int64, error) {
	return a.store.Blobs().Size(ctx, dgst)
}
