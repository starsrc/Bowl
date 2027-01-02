package layer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"
	"oras.land/oras-go/v2/errdef"

	"github.com/starsrc/bowl/internal/layer/metadata"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

type Options struct {
	DB      *pgxpool.Pool
	DataDir string
}

type Store struct {
	db        *pgxpool.Pool
	ingestDir string
	sha256Dir string
	blobs     *oci.Storage
}

type BlobRecord struct {
	Digest      digest.Digest
	MediaType   string
	Size        int64
	DiffID      digest.Digest
	DetectedABI ABI
	CreatedAt   time.Time
}

type ArtifactRecord struct {
	Digest       digest.Digest
	MediaType    string
	ArtifactType string
	ConfigDigest digest.Digest
	Config       Config
	LayerDigests []digest.Digest
	TotalSize    int64
	DetectedABI  ABI
	Refs         []string
	CreatedAt    time.Time
}

type ListOptions struct {
	Kind         Kind
	IncludeCache bool
}

type PruneOptions struct {
	IncludeCache bool
}

type PruneResult struct {
	DeletedArtifacts int64
	DeletedBlobs     int64
	ReclaimedBytes   int64
}

type parsedArtifact struct {
	manifestDigest  digest.Digest
	manifestSize    int64
	mediaType       string
	artifactType    string
	configDigest    digest.Digest
	configMediaType string
	configSize      int64
	config          Config
	layers          []ocispec.Descriptor
	diffIDs         []digest.Digest
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(opts.DataDir) == "" {
		return nil, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	if err := metadata.Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	absDir, err := filepath.Abs(opts.DataDir)
	if err != nil {
		return nil, err
	}
	sha256Dir := filepath.Join(absDir, ocispec.ImageBlobsDir, string(digest.SHA256))
	ingestDir := filepath.Join(absDir, "ingest")
	if err := os.MkdirAll(sha256Dir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(ingestDir, 0o755); err != nil {
		return nil, err
	}
	blobs, err := oci.NewStorage(absDir)
	if err != nil {
		return nil, err
	}
	return &Store{
		db:        opts.DB,
		ingestDir: ingestDir,
		sha256Dir: sha256Dir,
		blobs:     blobs,
	}, nil
}

func (s *Store) OpenBlob(ctx context.Context, dgst digest.Digest) (io.ReadCloser, error) {
	rc, err := s.blobs.Fetch(ctx, ocispec.Descriptor{Digest: dgst})
	if errors.Is(err, errdef.ErrNotFound) {
		return nil, fmt.Errorf("%w: blob %s", ErrNotFound, dgst)
	}
	return rc, err
}

func (s *Store) Get(ctx context.Context, refOrDigest string, platform Platform) (ArtifactRecord, error) {
	var rec ArtifactRecord
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		dgst := refOrDigest
		if !strings.HasPrefix(refOrDigest, "sha256:") {
			rows, err := q.ListRefsByRef(ctx, refOrDigest)
			if err != nil {
				return err
			}
			if len(rows) == 0 {
				return ErrNotFound
			}
			def := DefaultPlatform()
			wantOS, wantArch := strings.TrimSpace(platform.OS), strings.TrimSpace(platform.Arch)
			if wantOS == "" {
				wantOS = def.OS
			}
			if wantArch == "" {
				wantArch = def.Arch
			}
			matched := false
			for _, candidate := range [3][2]string{{wantOS, wantArch}, {wantOS, "any"}, {"any", "any"}} {
				for _, r := range rows {
					if r.Os == candidate[0] && r.Arch == candidate[1] {
						dgst = r.Digest
						matched = true
						break
					}
				}
				if matched {
					break
				}
			}
			if !matched {
				return fmt.Errorf("%w: ref %q has no artifact matching %s/%s", ErrIncompatible, refOrDigest, wantOS, wantArch)
			}
		}
		row, err := q.GetArtifact(ctx, dgst)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		refs, err := q.ListRefsByDigest(ctx, dgst)
		if err != nil {
			return err
		}
		var cfg Config
		if err := json.Unmarshal(row.ConfigJson, &cfg); err != nil {
			return fmt.Errorf("%w: decode artifact config %s: %w", ErrIntegrityMismatch, row.Digest, err)
		}
		layerDigests := make([]digest.Digest, len(row.LayerDigests))
		for i, d := range row.LayerDigests {
			layerDigests[i] = digest.Digest(d)
		}
		rec = ArtifactRecord{
			Digest:       digest.Digest(row.Digest),
			MediaType:    row.MediaType,
			ArtifactType: row.ArtifactType,
			ConfigDigest: digest.Digest(row.ConfigDigest),
			Config:       cfg,
			LayerDigests: layerDigests,
			TotalSize:    row.TotalSize,
			DetectedABI:  ABI(row.DetectedAbi),
			Refs:         refs,
			CreatedAt:    time.Unix(0, row.CreatedAtNs).UTC(),
		}
		return nil
	})
	return rec, err
}

func (s *Store) List(ctx context.Context, opts ListOptions) ([]ArtifactRecord, error) {
	var out []ArtifactRecord
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		rows, err := q.ListArtifacts(ctx, string(opts.Kind))
		if err != nil {
			return err
		}
		allRefs, err := q.ListRefs(ctx)
		if err != nil {
			return err
		}
		refsByDigest := make(map[string][]string)
		for _, r := range allRefs {
			refsByDigest[r.Digest] = append(refsByDigest[r.Digest], r.Ref)
		}
		out = make([]ArtifactRecord, 0, len(rows))
		for _, row := range rows {
			refs := refsByDigest[row.Digest]
			if !opts.IncludeCache && len(refs) > 0 {
				userRefs := make([]string, 0, len(refs))
				for _, ref := range refs {
					if !strings.HasPrefix(ref, CacheRefPrefix) {
						userRefs = append(userRefs, ref)
					}
				}
				if len(userRefs) == 0 {
					continue
				}
				refs = userRefs
			}
			var cfg Config
			if err := json.Unmarshal(row.ConfigJson, &cfg); err != nil {
				return fmt.Errorf("%w: decode artifact config %s: %w", ErrIntegrityMismatch, row.Digest, err)
			}
			layerDigests := make([]digest.Digest, len(row.LayerDigests))
			for i, d := range row.LayerDigests {
				layerDigests[i] = digest.Digest(d)
			}
			out = append(out, ArtifactRecord{
				Digest:       digest.Digest(row.Digest),
				MediaType:    row.MediaType,
				ArtifactType: row.ArtifactType,
				ConfigDigest: digest.Digest(row.ConfigDigest),
				Config:       cfg,
				LayerDigests: layerDigests,
				TotalSize:    row.TotalSize,
				DetectedABI:  ABI(row.DetectedAbi),
				Refs:         refs,
				CreatedAt:    time.Unix(0, row.CreatedAtNs).UTC(),
			})
		}
		return nil
	})
	return out, err
}

func (s *Store) Tag(ctx context.Context, ref string, platform Platform, manifestDigest digest.Digest) error {
	if strings.HasPrefix(ref, CacheRefPrefix) {
		if len(ref) == len(CacheRefPrefix) || strings.TrimSpace(ref) != ref || strings.ContainsAny(ref, " \t\r\n\x00") {
			return fmt.Errorf("%w: invalid cache ref %q", ErrInvalidInput, ref)
		}
	} else if err := ValidateUserRef(ref); err != nil {
		return err
	}
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		row, err := q.GetArtifact(ctx, manifestDigest.String())
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		osName, arch := strings.TrimSpace(platform.OS), strings.TrimSpace(platform.Arch)
		if osName == "" || arch == "" {
			var cfg Config
			if err := json.Unmarshal(row.ConfigJson, &cfg); err != nil {
				return fmt.Errorf("%w: decode artifact config %s: %w", ErrIntegrityMismatch, row.Digest, err)
			}
			if osName == "" {
				osName = cfg.Compat.OS
			}
			if arch == "" {
				arch = cfg.Compat.Arch
			}
		}
		return q.UpsertRef(ctx, sqlcgen.UpsertRefParams{
			Ref:         ref,
			Os:          osName,
			Arch:        arch,
			Digest:      manifestDigest.String(),
			UpdatedAtNs: time.Now().UTC().UnixNano(),
		})
	})
}

func (s *Store) Delete(ctx context.Context, refOrDigest string, platform Platform) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if strings.HasPrefix(refOrDigest, "sha256:") {
			cnt, err := q.CountRefsByDigest(ctx, refOrDigest)
			if err != nil {
				return err
			}
			if cnt > 0 {
				return fmt.Errorf("%w: artifact %s still referenced by %d ref(s)", ErrConflict, refOrDigest, cnt)
			}
			n, err := q.DeleteArtifact(ctx, refOrDigest)
			if err != nil {
				return err
			}
			if n == 0 {
				return ErrNotFound
			}
			return nil
		}
		osName, arch := strings.TrimSpace(platform.OS), strings.TrimSpace(platform.Arch)
		var (
			n   int64
			err error
		)
		if osName == "" && arch == "" {
			n, err = q.DeleteRefAllPlatforms(ctx, refOrDigest)
		} else {
			if osName == "" || arch == "" {
				return fmt.Errorf("%w: platform must specify both os and arch", ErrInvalidInput)
			}
			n, err = q.DeleteRefByPlatform(ctx, sqlcgen.DeleteRefByPlatformParams{
				Ref:  refOrDigest,
				Os:   osName,
				Arch: arch,
			})
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) Prune(ctx context.Context, opts PruneOptions) (PruneResult, error) {
	var res PruneResult
	keep := make(map[digest.Digest]struct{})

	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if opts.IncludeCache {
			if _, err := q.DeleteRefsByPrefix(ctx, CacheRefPrefix); err != nil {
				return err
			}
		}
		deleted, err := q.DeleteUnreferencedArtifacts(ctx)
		if err != nil {
			return err
		}
		res.DeletedArtifacts = deleted

		remaining, err := q.ListArtifacts(ctx, "")
		if err != nil {
			return err
		}
		for _, a := range remaining {
			keep[digest.Digest(a.Digest)] = struct{}{}
			keep[digest.Digest(a.ConfigDigest)] = struct{}{}
			for _, ld := range a.LayerDigests {
				keep[digest.Digest(ld)] = struct{}{}
			}
		}

		allBlobs, err := q.ListBlobDigests(ctx)
		if err != nil {
			return err
		}
		for _, bd := range allBlobs {
			if _, ok := keep[digest.Digest(bd)]; ok {
				continue
			}
			if err := q.DeleteBlob(ctx, bd); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return PruneResult{}, err
	}

	entries, err := os.ReadDir(s.sha256Dir)
	if err != nil {
		return res, err
	}
	for _, entry := range entries {
		dgst := digest.NewDigestFromEncoded(digest.SHA256, entry.Name())
		if _, ok := keep[dgst]; ok {
			continue
		}
		info, _ := entry.Info()
		if err := s.blobs.Delete(ctx, ocispec.Descriptor{Digest: dgst}); err != nil {
			return res, err
		}
		res.DeletedBlobs++
		res.ReclaimedBytes += info.Size()
	}
	return res, nil
}

func (s *Store) GetBlobMeta(ctx context.Context, digests []digest.Digest) (map[digest.Digest]BlobRecord, error) {
	digestStrs := make([]string, len(digests))
	for i, d := range digests {
		digestStrs[i] = d.String()
	}
	var rows []sqlcgen.LayerBlob
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		rows, err = sqlcgen.New(tx).GetBlobsByDigests(ctx, digestStrs)
		return err
	}); err != nil {
		return nil, err
	}
	out := make(map[digest.Digest]BlobRecord, len(rows))
	for _, row := range rows {
		dgst := digest.Digest(row.Digest)
		out[dgst] = BlobRecord{
			Digest:      dgst,
			MediaType:   row.MediaType,
			Size:        row.Size,
			DiffID:      digest.Digest(row.DiffID),
			DetectedABI: ABI(row.DetectedAbi),
			CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
		}
	}
	return out, nil
}

func (s *Store) RecordDetectedABI(ctx context.Context, blobDigest digest.Digest, artifactDigests []digest.Digest, abi ABI) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if blobDigest != "" {
			if err := q.UpdateBlobDetectedABI(ctx, sqlcgen.UpdateBlobDetectedABIParams{
				Digest:      blobDigest.String(),
				DetectedAbi: string(abi),
			}); err != nil {
				return err
			}
		}
		for _, ad := range artifactDigests {
			if err := q.UpdateArtifactDetectedABI(ctx, sqlcgen.UpdateArtifactDetectedABIParams{
				Digest:      ad.String(),
				DetectedAbi: string(abi),
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) putBlobVerified(ctx context.Context, expected ocispec.Descriptor, r io.Reader) error {
	err := s.blobs.Push(ctx, expected, r)
	if err == nil || errors.Is(err, errdef.ErrAlreadyExists) {
		return nil
	}
	if errors.Is(err, content.ErrMismatchedDigest) || errors.Is(err, content.ErrTrailingData) ||
		errors.Is(err, content.ErrInvalidDescriptorSize) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, errdef.ErrSizeExceedsLimit) {
		return fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
	}
	return err
}

func (s *Store) readBlob(ctx context.Context, dgst digest.Digest) ([]byte, error) {
	rc, err := s.OpenBlob(ctx, dgst)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func (s *Store) recordArtifact(
	ctx context.Context,
	parsed parsedArtifact,
	ref string,
	detectedABI ABI,
	blobDiffIDs map[digest.Digest]digest.Digest,
) (ArtifactRecord, error) {
	cfgJSON, err := json.Marshal(parsed.config)
	if err != nil {
		return ArtifactRecord{}, err
	}
	layerDigests := make([]string, len(parsed.layers))
	totalSize := parsed.manifestSize + parsed.configSize
	for i, l := range parsed.layers {
		layerDigests[i] = l.Digest.String()
		totalSize += l.Size
	}

	nowNs := time.Now().UTC().UnixNano()
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		if err := q.UpsertBlob(ctx, sqlcgen.UpsertBlobParams{
			Digest:      parsed.manifestDigest.String(),
			MediaType:   parsed.mediaType,
			Size:        parsed.manifestSize,
			CreatedAtNs: nowNs,
		}); err != nil {
			return err
		}
		if err := q.UpsertBlob(ctx, sqlcgen.UpsertBlobParams{
			Digest:      parsed.configDigest.String(),
			MediaType:   parsed.configMediaType,
			Size:        parsed.configSize,
			CreatedAtNs: nowNs,
		}); err != nil {
			return err
		}
		for i, l := range parsed.layers {
			var diffID string
			if d, ok := blobDiffIDs[l.Digest]; ok {
				diffID = d.String()
			} else if i < len(parsed.diffIDs) {
				diffID = parsed.diffIDs[i].String()
			}
			var blobABI string
			if parsed.config.Kind == KindRootfs && detectedABI != "" {
				if _, isNew := blobDiffIDs[l.Digest]; isNew || len(blobDiffIDs) == 0 {
					blobABI = string(detectedABI)
				}
			}
			if err := q.UpsertBlob(ctx, sqlcgen.UpsertBlobParams{
				Digest:      l.Digest.String(),
				MediaType:   l.MediaType,
				Size:        l.Size,
				DiffID:      diffID,
				DetectedAbi: blobABI,
				CreatedAtNs: nowNs,
			}); err != nil {
				return err
			}
		}
		if err := q.UpsertArtifact(ctx, sqlcgen.UpsertArtifactParams{
			Digest:       parsed.manifestDigest.String(),
			MediaType:    parsed.mediaType,
			ArtifactType: parsed.artifactType,
			ConfigDigest: parsed.configDigest.String(),
			Kind:         string(parsed.config.Kind),
			DetectedAbi:  string(detectedABI),
			ConfigJson:   cfgJSON,
			LayerDigests: layerDigests,
			TotalSize:    totalSize,
			CreatedAtNs:  nowNs,
		}); err != nil {
			return err
		}
		if ref != "" {
			if err := q.UpsertRef(ctx, sqlcgen.UpsertRefParams{
				Ref:         ref,
				Os:          parsed.config.Compat.OS,
				Arch:        parsed.config.Compat.Arch,
				Digest:      parsed.manifestDigest.String(),
				UpdatedAtNs: nowNs,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return ArtifactRecord{}, err
	}
	return s.Get(ctx, parsed.manifestDigest.String(), Platform{})
}
