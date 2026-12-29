package layer

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestBlobStoreCRUDVerificationAndPrune(t *testing.T) {
	ctx := t.Context()
	blobs, err := NewBlobStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBlobStore() error = %v", err)
	}

	payload := []byte("hello bowl layer blob")
	desc, err := blobs.Put(ctx, MediaTypeLayerTarZstd, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if desc.Digest != digest.FromBytes(payload) || desc.Size != int64(len(payload)) {
		t.Fatalf("unexpected desc: %+v", desc)
	}

	exists, err := blobs.Exists(ctx, desc.Digest)
	if err != nil || !exists {
		t.Fatalf("Exists() = (%v, %v), want (true, nil)", exists, err)
	}

	if err := blobs.PutVerified(ctx, desc, bytes.NewReader(payload)); err != nil {
		t.Fatalf("idempotent PutVerified() error = %v", err)
	}

	badDesc := ocispec.Descriptor{
		MediaType: MediaTypeLayerTarZstd,
		Digest:    digest.FromBytes([]byte("other")),
		Size:      int64(len(payload)),
	}
	if err := blobs.PutVerified(ctx, badDesc, bytes.NewReader(payload)); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("PutVerified(mismatched digest) = %v, want ErrIntegrityMismatch", err)
	}

	wrongSizeDesc := ocispec.Descriptor{
		MediaType: MediaTypeLayerTarZstd,
		Digest:    digest.FromBytes([]byte("short")),
		Size:      100,
	}
	if err := blobs.PutVerified(ctx, wrongSizeDesc, bytes.NewReader([]byte("short"))); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("PutVerified(short read) = %v, want ErrIntegrityMismatch", err)
	}

	rc, err := blobs.Open(ctx, desc.Digest)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Open() read %q err=%v, want %q", got, err, payload)
	}

	extraDesc, err := blobs.PutBytes(ctx, MediaTypeBowlLayerConfig, []byte(`{"k":"v"}`))
	if err != nil {
		t.Fatalf("PutBytes() error = %v", err)
	}

	pruneRes, err := blobs.PruneUnreferenced(ctx, map[digest.Digest]struct{}{
		desc.Digest: {},
	})
	if err != nil {
		t.Fatalf("PruneUnreferenced() error = %v", err)
	}
	if pruneRes.DeletedBlobs != 1 || pruneRes.ReclaimedBytes != extraDesc.Size {
		t.Fatalf("unexpected prune result: %+v", pruneRes)
	}
	if ok, _ := blobs.Exists(ctx, extraDesc.Digest); ok {
		t.Fatalf("pruned blob still exists")
	}
	if ok, _ := blobs.Exists(ctx, desc.Digest); !ok {
		t.Fatalf("kept blob was deleted")
	}

	p, err := blobs.BlobPath(desc.Digest)
	if err != nil {
		t.Fatalf("BlobPath() error = %v", err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatalf("Chmod() error = %v", err)
	}
	if err := os.WriteFile(p, []byte("corrupted bytes!!!!!!"), 0o644); err != nil {
		t.Fatalf("corrupt write error = %v", err)
	}
	if _, err := blobs.ReadAll(ctx, desc.Digest, 1024); !errors.Is(err, ErrIntegrityMismatch) {
		t.Fatalf("ReadAll(corrupted) = %v, want ErrIntegrityMismatch", err)
	}
}
