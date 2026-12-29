package layer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"
	"oras.land/oras-go/v2/errdef"
)

type BlobStore struct {
	dataDir    string
	ingestDir  string
	sha256Dir  string
	storage    *oci.Storage
}

type PruneBlobsResult struct {
	DeletedBlobs   int64
	ReclaimedBytes int64
}

func NewBlobStore(dataDir string) (*BlobStore, error) {
	cleaned := strings.TrimSpace(dataDir)
	if cleaned == "" {
		return nil, fmt.Errorf("%w: blob store data dir must not be empty", ErrInvalidInput)
	}
	absDir, err := filepath.Abs(cleaned)
	if err != nil {
		return nil, fmt.Errorf("layer: resolve blob store dir: %w", err)
	}
	sha256Dir := filepath.Join(absDir, ocispec.ImageBlobsDir, string(digest.SHA256))
	ingestDir := filepath.Join(absDir, "ingest")
	if err := os.MkdirAll(sha256Dir, 0o755); err != nil {
		return nil, fmt.Errorf("layer: create blob dir: %w", err)
	}
	if err := os.MkdirAll(ingestDir, 0o755); err != nil {
		return nil, fmt.Errorf("layer: create ingest dir: %w", err)
	}
	storage, err := oci.NewStorage(absDir)
	if err != nil {
		return nil, fmt.Errorf("layer: open oci storage: %w", err)
	}
	return &BlobStore{
		dataDir:   absDir,
		ingestDir: ingestDir,
		sha256Dir: sha256Dir,
		storage:   storage,
	}, nil
}

func (b *BlobStore) DataDir() string {
	return b.dataDir
}

func (b *BlobStore) Storage() *oci.Storage {
	return b.storage
}

func (b *BlobStore) BlobPath(dgst digest.Digest) (string, error) {
	if err := validateSHA256Digest(dgst); err != nil {
		return "", err
	}
	return filepath.Join(b.sha256Dir, dgst.Encoded()), nil
}

func (b *BlobStore) Put(ctx context.Context, mediaType string, r io.Reader) (ocispec.Descriptor, error) {
	if ctx == nil {
		return ocispec.Descriptor{}, ErrNilContext
	}
	if r == nil {
		return ocispec.Descriptor{}, fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return ocispec.Descriptor{}, err
	}
	tmp, err := os.CreateTemp(b.ingestDir, "blob_*")
	if err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("layer: create ingest file: %w", err)
	}
	tmpPath := tmp.Name()
	keepTmp := false
	defer func() {
		if !keepTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	digester := digest.SHA256.Digester()
	n, copyErr := io.Copy(io.MultiWriter(tmp, digester.Hash()), r)
	if copyErr != nil {
		_ = tmp.Close()
		return ocispec.Descriptor{}, fmt.Errorf("layer: write ingest blob: %w", copyErr)
	}
	if err := tmp.Chmod(0o444); err != nil {
		_ = tmp.Close()
		return ocispec.Descriptor{}, fmt.Errorf("layer: chmod ingest blob: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return ocispec.Descriptor{}, fmt.Errorf("layer: close ingest blob: %w", err)
	}

	dgst := digester.Digest()
	target, err := b.BlobPath(dgst)
	if err != nil {
		return ocispec.Descriptor{}, err
	}
	if info, statErr := os.Stat(target); statErr == nil {
		if info.Size() != n {
			return ocispec.Descriptor{}, fmt.Errorf("%w: existing blob %s size %d != %d", ErrIntegrityMismatch, dgst, info.Size(), n)
		}
		return ocispec.Descriptor{
			MediaType: mediaType,
			Digest:    dgst,
			Size:      n,
		}, nil
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return ocispec.Descriptor{}, statErr
	}

	if err := os.Rename(tmpPath, target); err != nil {
		if info, statErr := os.Stat(target); statErr == nil && info.Size() == n {
			return ocispec.Descriptor{
				MediaType: mediaType,
				Digest:    dgst,
				Size:      n,
			}, nil
		}
		return ocispec.Descriptor{}, fmt.Errorf("layer: commit blob %s: %w", dgst, err)
	}
	keepTmp = true
	return ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    dgst,
		Size:      n,
	}, nil
}

func (b *BlobStore) PutBytes(ctx context.Context, mediaType string, data []byte) (ocispec.Descriptor, error) {
	desc := ocispec.Descriptor{
		MediaType: mediaType,
		Digest:    digest.FromBytes(data),
		Size:      int64(len(data)),
	}
	if err := b.PutVerified(ctx, desc, bytes.NewReader(data)); err != nil {
		return ocispec.Descriptor{}, err
	}
	return desc, nil
}

func (b *BlobStore) PutVerified(ctx context.Context, expected ocispec.Descriptor, r io.Reader) error {
	if ctx == nil {
		return ErrNilContext
	}
	if r == nil {
		return fmt.Errorf("%w: reader must not be nil", ErrInvalidInput)
	}
	if err := validateSHA256Digest(expected.Digest); err != nil {
		return err
	}
	if expected.Size < 0 {
		return fmt.Errorf("%w: negative blob size %d", ErrInvalidInput, expected.Size)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	err := b.storage.Push(ctx, expected, r)
	if err == nil {
		return nil
	}
	if errors.Is(err, errdef.ErrAlreadyExists) {
		size, sizeErr := b.Size(ctx, expected.Digest)
		if sizeErr != nil {
			return sizeErr
		}
		if size != expected.Size {
			return fmt.Errorf("%w: cached blob %s size %d != expected %d", ErrIntegrityMismatch, expected.Digest, size, expected.Size)
		}
		return nil
	}
	if isIntegrityError(err) {
		return fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
	}
	return err
}

func (b *BlobStore) Open(ctx context.Context, dgst digest.Digest) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := validateSHA256Digest(dgst); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rc, err := b.storage.Fetch(ctx, ocispec.Descriptor{Digest: dgst})
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return nil, fmt.Errorf("%w: blob %s", ErrNotFound, dgst)
		}
		return nil, err
	}
	return rc, nil
}

func (b *BlobStore) ReadAll(ctx context.Context, dgst digest.Digest, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, fmt.Errorf("%w: maxBytes must be positive", ErrInvalidInput)
	}
	rc, err := b.Open(ctx, dgst)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	raw, err := io.ReadAll(io.LimitReader(rc, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("%w: blob %s exceeds limit %d", ErrInvalidInput, dgst, maxBytes)
	}
	if digest.FromBytes(raw) != dgst {
		return nil, fmt.Errorf("%w: blob %s content digest mismatch", ErrIntegrityMismatch, dgst)
	}
	return raw, nil
}

func (b *BlobStore) Exists(ctx context.Context, dgst digest.Digest) (bool, error) {
	if ctx == nil {
		return false, ErrNilContext
	}
	if err := validateSHA256Digest(dgst); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return b.storage.Exists(ctx, ocispec.Descriptor{Digest: dgst})
}

func (b *BlobStore) Size(ctx context.Context, dgst digest.Digest) (int64, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	p, err := b.BlobPath(dgst)
	if err != nil {
		return 0, err
	}
	info, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, fmt.Errorf("%w: blob %s", ErrNotFound, dgst)
		}
		return 0, err
	}
	return info.Size(), nil
}

func (b *BlobStore) Delete(ctx context.Context, dgst digest.Digest) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := validateSHA256Digest(dgst); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := b.storage.Delete(ctx, ocispec.Descriptor{Digest: dgst})
	if err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return fmt.Errorf("%w: blob %s", ErrNotFound, dgst)
		}
		return err
	}
	return nil
}

func (b *BlobStore) ListDigests() ([]digest.Digest, error) {
	entries, err := os.ReadDir(b.sha256Dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]digest.Digest, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		dgst := digest.NewDigestFromEncoded(digest.SHA256, entry.Name())
		if err := dgst.Validate(); err != nil {
			continue
		}
		out = append(out, dgst)
	}
	return out, nil
}

func (b *BlobStore) PruneUnreferenced(ctx context.Context, keep map[digest.Digest]struct{}) (PruneBlobsResult, error) {
	if ctx == nil {
		return PruneBlobsResult{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneBlobsResult{}, err
	}
	digests, err := b.ListDigests()
	if err != nil {
		return PruneBlobsResult{}, err
	}
	var res PruneBlobsResult
	for _, dgst := range digests {
		if _, ok := keep[dgst]; ok {
			continue
		}
		size, sizeErr := b.Size(ctx, dgst)
		if err := b.Delete(ctx, dgst); err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			return res, err
		}
		res.DeletedBlobs++
		if sizeErr == nil && size > 0 {
			res.ReclaimedBytes += size
		}
	}
	return res, nil
}

func validateSHA256Digest(dgst digest.Digest) error {
	if err := dgst.Validate(); err != nil {
		return fmt.Errorf("%w: invalid digest %q: %w", ErrInvalidInput, dgst, err)
	}
	if dgst.Algorithm() != digest.SHA256 {
		return fmt.Errorf("%w: unsupported digest algorithm %q", ErrInvalidInput, dgst.Algorithm())
	}
	return nil
}

func isIntegrityError(err error) bool {
	return errors.Is(err, content.ErrMismatchedDigest) ||
		errors.Is(err, content.ErrTrailingData) ||
		errors.Is(err, content.ErrInvalidDescriptorSize) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, errdef.ErrSizeExceedsLimit)
}

type idempotentBlobPusher struct {
	blobs *BlobStore
}

func (p idempotentBlobPusher) Push(ctx context.Context, expected ocispec.Descriptor, r io.Reader) error {
	return p.blobs.PutVerified(ctx, expected, r)
}
