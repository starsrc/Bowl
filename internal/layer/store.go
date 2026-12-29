package layer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/layer/metadata"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume"
)

type ExportTreeRequest struct {
	VolumeID volume.VolumeID
	Ref      string
	BaseRef  string
	Mode     ExtractMode
	Subpath  string
}

type ExportedEntry struct {
	Path          string
	Attr          volume.Attr
	SymlinkTarget string
	HardlinkPath  string
	Xattrs        map[string][]byte
	Whiteout      bool
	OpaqueDir     bool
	Open          func() (io.ReadCloser, error)
}

type ExportTreeResult struct {
	CommitID     string
	BaseCommitID string
}

type VolumeBackend interface {
	ExportTree(ctx context.Context, req ExportTreeRequest, visit func(ExportedEntry) error) (ExportTreeResult, error)
}

type Options struct {
	DB      *pgxpool.Pool
	DataDir string
	Volumes VolumeBackend
	Logger  *slog.Logger
	Now     func() time.Time
}

type Store struct {
	db      *pgxpool.Pool
	queries *sqlcgen.Queries
	blobs   *BlobStore
	volumes VolumeBackend
	logger  *slog.Logger
	now     func() time.Time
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
	Runtime      RuntimeConfig
	LayerDigests []digest.Digest
	TotalSize    int64
	DetectedABI  ABI
	Refs         []string
	CreatedAt    time.Time
}

type ListFilter struct {
	Kind Kind
}

type PruneOptions struct{}

type PruneResult struct {
	DeletedArtifacts int64
	DeletedBlobs     int64
	ReclaimedBytes   int64
}

type ImportOptions struct {
	Platform     Platform
	PinnedDigest digest.Digest
	Ref          string
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pg.RunMigrate(ctx, db, metadata.Migrate, ErrNilContext, ErrInvalidInput)
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if strings.TrimSpace(opts.DataDir) == "" {
		return nil, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	blobs, err := NewBlobStore(opts.DataDir)
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Store{
		db:      opts.DB,
		queries: sqlcgen.New(opts.DB),
		blobs:   blobs,
		volumes: opts.Volumes,
		logger:  logger,
		now:     nowFn,
	}, nil
}

func (s *Store) Blobs() *BlobStore {
	return s.blobs
}

func (s *Store) GetBlobMeta(ctx context.Context, digests []digest.Digest) (map[digest.Digest]BlobRecord, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[digest.Digest]BlobRecord, len(digests))
	if len(digests) == 0 {
		return out, nil
	}
	seen := make(map[digest.Digest]struct{}, len(digests))
	digestStrs := make([]string, 0, len(digests))
	for _, d := range digests {
		if err := validateSHA256Digest(d); err != nil {
			return nil, err
		}
		if _, ok := seen[d]; ok {
			continue
		}
		seen[d] = struct{}{}
		digestStrs = append(digestStrs, d.String())
	}
	var rows []sqlcgen.LayerBlob
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		rows, err = q.GetBlobsByDigests(ctx, digestStrs)
		return err
	}); err != nil {
		return nil, err
	}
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
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isKnownDetectedABI(abi) {
		return fmt.Errorf("%w: invalid detected ABI %q", ErrInvalidInput, abi)
	}
	if blobDigest != "" {
		if err := validateSHA256Digest(blobDigest); err != nil {
			return err
		}
	}
	seenArts := make(map[digest.Digest]struct{}, len(artifactDigests))
	uniqueArts := make([]digest.Digest, 0, len(artifactDigests))
	for _, ad := range artifactDigests {
		if err := validateSHA256Digest(ad); err != nil {
			return err
		}
		if _, ok := seenArts[ad]; ok {
			continue
		}
		seenArts[ad] = struct{}{}
		uniqueArts = append(uniqueArts, ad)
	}
	if blobDigest == "" && len(uniqueArts) == 0 {
		return nil
	}
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if blobDigest != "" {
			if err := q.UpdateBlobInspection(ctx, sqlcgen.UpdateBlobInspectionParams{
				Digest:      blobDigest.String(),
				DiffID:      "",
				DetectedAbi: string(abi),
			}); err != nil {
				return err
			}
		}
		for _, ad := range uniqueArts {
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

func (s *Store) ResolveRef(ctx context.Context, ref string) (digest.Digest, error) {
	if ctx == nil {
		return "", ErrNilContext
	}
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return "", fmt.Errorf("%w: reference must not be empty", ErrInvalidInput)
	}
	if strings.HasPrefix(trimmed, "sha256:") {
		dgst := digest.Digest(trimmed)
		if err := validateSHA256Digest(dgst); err != nil {
			return "", err
		}
		var exists bool
		err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
			_, err := q.GetArtifact(ctx, dgst.String())
			if err != nil {
				return mapNotFoundErr(err)
			}
			exists = true
			return nil
		})
		if err != nil {
			return "", err
		}
		if !exists {
			return "", ErrNotFound
		}
		return dgst, nil
	}
	var dgst digest.Digest
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetRef(ctx, trimmed)
		if err != nil {
			return mapNotFoundErr(err)
		}
		dgst = digest.Digest(row.Digest)
		return nil
	})
	if err != nil {
		return "", err
	}
	return dgst, nil
}

func (s *Store) Get(ctx context.Context, refOrDigest string) (ArtifactRecord, error) {
	if ctx == nil {
		return ArtifactRecord{}, ErrNilContext
	}
	dgst, err := s.ResolveRef(ctx, refOrDigest)
	if err != nil {
		return ArtifactRecord{}, err
	}
	var rec ArtifactRecord
	err = s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		row, err := q.GetArtifact(ctx, dgst.String())
		if err != nil {
			return mapNotFoundErr(err)
		}
		refs, err := q.ListRefsByDigest(ctx, dgst.String())
		if err != nil {
			return err
		}
		rec, err = artifactRowToRecord(row, refs)
		return err
	})
	if err != nil {
		return ArtifactRecord{}, err
	}
	return rec, nil
}

func (s *Store) List(ctx context.Context, filter ListFilter) ([]ArtifactRecord, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if filter.Kind != "" && !isValidKind(filter.Kind) {
		return nil, fmt.Errorf("%w: invalid kind filter %q", ErrInvalidInput, filter.Kind)
	}
	var out []ArtifactRecord
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		rows, err := q.ListArtifacts(ctx, string(filter.Kind))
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
			rec, err := artifactRowToRecord(row, refsByDigest[row.Digest])
			if err != nil {
				return err
			}
			out = append(out, rec)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) Tag(ctx context.Context, ref string, manifestDigest digest.Digest) error {
	if ctx == nil {
		return ErrNilContext
	}
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" || strings.IndexByte(trimmed, 0) >= 0 {
		return fmt.Errorf("%w: invalid ref %q", ErrInvalidInput, ref)
	}
	if strings.HasPrefix(trimmed, "sha256:") {
		return fmt.Errorf("%w: cannot tag immutable digest ref %q", ErrInvalidInput, trimmed)
	}
	if err := validateSHA256Digest(manifestDigest); err != nil {
		return err
	}
	nowNs := s.nowUnixNano()
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetArtifact(ctx, manifestDigest.String()); err != nil {
			return mapNotFoundErr(err)
		}
		return q.UpsertRef(ctx, sqlcgen.UpsertRefParams{
			Ref:         trimmed,
			Digest:      manifestDigest.String(),
			UpdatedAtNs: nowNs,
		})
	})
}

func (s *Store) Delete(ctx context.Context, ref string) error {
	if ctx == nil {
		return ErrNilContext
	}
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	return s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if strings.HasPrefix(trimmed, "sha256:") {
			dgst := digest.Digest(trimmed)
			if err := validateSHA256Digest(dgst); err != nil {
				return err
			}
			cnt, err := q.CountRefsByDigest(ctx, dgst.String())
			if err != nil {
				return err
			}
			if cnt > 0 {
				return fmt.Errorf("%w: artifact %s still referenced by %d ref(s)", ErrConflict, dgst, cnt)
			}
			n, err := q.DeleteArtifact(ctx, dgst.String())
			if err != nil {
				return err
			}
			if n == 0 {
				return ErrNotFound
			}
			return nil
		}
		n, err := q.DeleteRef(ctx, trimmed)
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) Prune(ctx context.Context, _ PruneOptions) (PruneResult, error) {
	if ctx == nil {
		return PruneResult{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}

	var res PruneResult
	keepDigests := make(map[digest.Digest]struct{})

	err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		deletedArtifacts, err := q.DeleteUnreferencedArtifacts(ctx)
		if err != nil {
			return err
		}
		res.DeletedArtifacts = deletedArtifacts

		remainingArtifacts, err := q.ListArtifacts(ctx, "")
		if err != nil {
			return err
		}
		for _, a := range remainingArtifacts {
			keepDigests[digest.Digest(a.Digest)] = struct{}{}
			keepDigests[digest.Digest(a.ConfigDigest)] = struct{}{}
			for _, ld := range a.LayerDigests {
				keepDigests[digest.Digest(ld)] = struct{}{}
			}
		}

		allBlobs, err := q.ListBlobDigests(ctx)
		if err != nil {
			return err
		}
		for _, bd := range allBlobs {
			if _, ok := keepDigests[digest.Digest(bd)]; ok {
				continue
			}
			if _, err := q.DeleteBlob(ctx, bd); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return PruneResult{}, err
	}

	blobRes, err := s.blobs.PruneUnreferenced(ctx, keepDigests)
	if err != nil {
		return res, err
	}
	res.DeletedBlobs = blobRes.DeletedBlobs
	res.ReclaimedBytes = blobRes.ReclaimedBytes
	return res, nil
}

func (s *Store) RecordArtifact(
	ctx context.Context,
	parsed ParsedArtifact,
	ref string,
	detectedABI ABI,
	blobDiffIDs map[digest.Digest]digest.Digest,
) (ArtifactRecord, error) {
	if ctx == nil {
		return ArtifactRecord{}, ErrNilContext
	}
	cfgJSON, err := json.Marshal(parsed.Config)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: marshal config json: %w", err)
	}
	var rt RuntimeConfig
	if parsed.Config.Runtime != nil {
		rt = *parsed.Config.Runtime
	}
	rtJSON, err := json.Marshal(rt)
	if err != nil {
		return ArtifactRecord{}, fmt.Errorf("layer: marshal runtime json: %w", err)
	}

	layerDigests := make([]string, len(parsed.Layers))
	var totalSize int64 = parsed.ManifestSize
	cfgSize, err := s.blobs.Size(ctx, parsed.ConfigDigest)
	if err != nil {
		return ArtifactRecord{}, err
	}
	totalSize += cfgSize
	for i, l := range parsed.Layers {
		layerDigests[i] = l.Digest.String()
		totalSize += l.Size
	}

	nowNs := s.nowUnixNano()
	trimmedRef := strings.TrimSpace(ref)

	err = s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if err := q.UpsertBlob(ctx, sqlcgen.UpsertBlobParams{
			Digest:      parsed.ManifestDigest.String(),
			MediaType:   parsed.MediaType,
			Size:        parsed.ManifestSize,
			CreatedAtNs: nowNs,
		}); err != nil {
			return err
		}
		if err := q.UpsertBlob(ctx, sqlcgen.UpsertBlobParams{
			Digest:      parsed.ConfigDigest.String(),
			MediaType:   parsed.ConfigMediaType,
			Size:        cfgSize,
			CreatedAtNs: nowNs,
		}); err != nil {
			return err
		}
		for i, l := range parsed.Layers {
			var diffID string
			if blobDiffIDs != nil {
				if d, ok := blobDiffIDs[l.Digest]; ok {
					diffID = d.String()
				}
			}
			if diffID == "" && i < len(parsed.DiffIDs) {
				diffID = parsed.DiffIDs[i].String()
			}
			var blobABI string
			if parsed.Config.Kind == KindRootfs && detectedABI != "" {
				blobABI = string(detectedABI)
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
			Digest:       parsed.ManifestDigest.String(),
			MediaType:    parsed.MediaType,
			ArtifactType: parsed.ArtifactType,
			ConfigDigest: parsed.ConfigDigest.String(),
			Kind:         string(parsed.Config.Kind),
			Name:         parsed.Config.Name,
			Version:      parsed.Config.Version,
			Prefix:       parsed.Config.Prefix,
			CompatOs:     parsed.Config.Compat.OS,
			CompatArch:   parsed.Config.Compat.Arch,
			CompatAbi:    string(parsed.Config.Compat.ABI),
			DetectedAbi:  string(detectedABI),
			ConfigJson:   cfgJSON,
			RuntimeJson:  rtJSON,
			LayerDigests: layerDigests,
			TotalSize:    totalSize,
			CreatedAtNs:  nowNs,
		}); err != nil {
			return err
		}

		if trimmedRef != "" {
			if err := q.UpsertRef(ctx, sqlcgen.UpsertRefParams{
				Ref:         trimmedRef,
				Digest:      parsed.ManifestDigest.String(),
				UpdatedAtNs: nowNs,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return ArtifactRecord{}, err
	}
	return s.Get(ctx, parsed.ManifestDigest.String())
}

func (s *Store) ExportOCILayout(ctx context.Context, refOrDigest string, destPath string) error {
	if ctx == nil {
		return ErrNilContext
	}
	dgst, err := s.ResolveRef(ctx, refOrDigest)
	if err != nil {
		return err
	}
	refName := strings.TrimSpace(refOrDigest)
	if strings.HasPrefix(refName, "sha256:") {
		refName = ""
	}
	return ExportOCILayoutTar(ctx, s.blobs, dgst, refName, destPath)
}

func (s *Store) ImportOCILayout(ctx context.Context, tarPath string, opts ImportOptions) (ArtifactRecord, error) {
	if ctx == nil {
		return ArtifactRecord{}, ErrNilContext
	}
	imported, err := ImportOCILayoutTar(ctx, s.blobs, tarPath, opts.Platform, opts.PinnedDigest)
	if err != nil {
		return ArtifactRecord{}, err
	}
	ref := strings.TrimSpace(opts.Ref)
	if ref == "" {
		if imported.RefName != "" {
			ref = imported.RefName
		} else {
			ref = fmt.Sprintf("local://%s:%s", imported.Artifact.Config.Name, imported.Artifact.Config.Version)
		}
	}
	return s.RecordArtifact(ctx, imported.Artifact, ref, "", nil)
}

func artifactRowToRecord(row sqlcgen.LayerArtifact, refs []string) (ArtifactRecord, error) {
	var cfg Config
	if err := json.Unmarshal(row.ConfigJson, &cfg); err != nil {
		return ArtifactRecord{}, fmt.Errorf("%w: decode artifact config %s: %w", ErrIntegrityMismatch, row.Digest, err)
	}
	var rt RuntimeConfig
	if len(row.RuntimeJson) > 0 {
		if err := json.Unmarshal(row.RuntimeJson, &rt); err != nil {
			return ArtifactRecord{}, fmt.Errorf("%w: decode artifact runtime %s: %w", ErrIntegrityMismatch, row.Digest, err)
		}
	}
	layerDigests := make([]digest.Digest, len(row.LayerDigests))
	for i, d := range row.LayerDigests {
		layerDigests[i] = digest.Digest(d)
	}
	return ArtifactRecord{
		Digest:       digest.Digest(row.Digest),
		MediaType:    row.MediaType,
		ArtifactType: row.ArtifactType,
		ConfigDigest: digest.Digest(row.ConfigDigest),
		Config:       cfg,
		Runtime:      rt,
		LayerDigests: layerDigests,
		TotalSize:    row.TotalSize,
		DetectedABI:  ABI(row.DetectedAbi),
		Refs:         slices.Clone(refs),
		CreatedAt:    time.Unix(0, row.CreatedAtNs).UTC(),
	}, nil
}

func (s *Store) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func (s *Store) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func (s *Store) nowUnixNano() int64 {
	return s.now().UTC().UnixNano()
}

func (s *Store) writeBlobTar(
	ctx context.Context,
	compression string,
	entries []PackEntry,
) (blobDesc digest.Digest, blobSize int64, mediaType string, diffID digest.Digest, err error) {
	mediaType, err = compressionToMediaType(compression)
	if err != nil {
		return "", 0, "", "", err
	}
	tmp, err := os.CreateTemp(s.blobs.ingestDir, "tar_*")
	if err != nil {
		return "", 0, "", "", fmt.Errorf("layer: create temp tar file: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	diffID, writeErr := WriteDeterministicTar(ctx, tmp, compression, entries)
	if writeErr != nil {
		_ = tmp.Close()
		return "", 0, "", "", writeErr
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		_ = tmp.Close()
		return "", 0, "", "", err
	}
	desc, putErr := s.blobs.Put(ctx, mediaType, tmp)
	closeErr := tmp.Close()
	if putErr != nil {
		return "", 0, "", "", putErr
	}
	if closeErr != nil {
		return "", 0, "", "", closeErr
	}
	return desc.Digest, desc.Size, desc.MediaType, diffID, nil
}
