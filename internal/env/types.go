package env

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/idval"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
)

type RecipeID string

func generateRecipeID() (RecipeID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("env: generate recipe uuid v7: %w", err)
	}
	return RecipeID(id.String()), nil
}

func ValidateRecipeID(id RecipeID) error {
	return idval.Validate(string(id), "recipe id", idval.DefaultMaxLength, ErrInvalidInput)
}

func ValidateRecipeName(name string) error {
	return idval.Validate(name, "recipe name", idval.DefaultMaxLength, ErrInvalidInput)
}

func validateOptionalText(label, raw string) error {
	if raw == "" {
		return nil
	}
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return fmt.Errorf("%w: invalid %s", ErrInvalidInput, label)
	}
	return nil
}

type BlobMeta struct {
	Digest      digest.Digest
	MediaType   string
	Size        int64
	DiffID      digest.Digest
	DetectedABI layer.ABI
}

type LayerStore interface {
	Get(ctx context.Context, refOrDigest string) (layer.ArtifactRecord, error)
	GetBlobMeta(ctx context.Context, digests []digest.Digest) (map[digest.Digest]BlobMeta, error)
	RecordDetectedABI(ctx context.Context, blobDigest digest.Digest, artifactDigests []digest.Digest, abi layer.ABI) error
	OpenBlob(ctx context.Context, dgst digest.Digest) (io.ReadCloser, error)
	BlobSize(ctx context.Context, dgst digest.Digest) (int64, error)
}

type Options struct {
	DB                 *pgxpool.Pool
	Objects            *objectstore.Store
	Layers             LayerStore
	CacheDir           string
	MaxCachedImages    int
	DiskSizeBytes      int64
	PendingDeleteGrace time.Duration
	Logger             *slog.Logger
	Now                func() time.Time
}

type Recipe struct {
	ID            RecipeID
	Name          string
	Description   string
	LatestVersion int32
	ActiveVersion int32
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type RecipeVersion struct {
	RecipeID        RecipeID
	Version         int32
	Spec            layer.ComposeSpec
	ArtifactDigests []digest.Digest
	StackDigest     string
	Runtime         layer.RuntimeConfig
	DetectedABI     layer.ABI
	Message         string
	Author          string
	CreatedAt       time.Time
}

type CreateRecipeOptions struct {
	ID          RecipeID
	Name        string
	Description string
}

type PublishVersionOptions struct {
	Spec     layer.ComposeSpec
	Activate bool
	Message  string
	Author   string
}

type PreparedImage struct {
	StackDigest   string
	DiskSizeBytes int64
	InodeCount    int64
	BlobDigests   []digest.Digest
	DetectedABI   layer.ABI
	Runtime       layer.RuntimeConfig
	CacheHit      bool
	CreatedAt     time.Time
	LastUsedAt    time.Time
}

type PruneImagesOptions struct {
	KeepEntries       int
	MaxAge            time.Duration
	EvictAll          bool
	IncludeReferenced bool
}

type PruneImagesResult struct {
	DeletedImages int64
	FreedObjects  int64
}

type PruneBlobsResult struct {
	DeletedBlobs int64
	FreedObjects int64
}
