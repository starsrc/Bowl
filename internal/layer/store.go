package layer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/opencontainers/go-digest"

	"github.com/starsrc/bowl/internal/layer/metadata"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume"
)

type EntryMeta struct {
	Mode   uint32
	UID    uint32
	GID    uint32
	Rdev   uint64
	Atime  *time.Time
	Mtime  *time.Time
	Ctime  *time.Time
	Xattrs map[string][]byte
}

type TreeWriter interface {
	Stat(ctx context.Context, p string) (volume.Attr, bool, error)
	MkdirAll(ctx context.Context, p string, mode, uid, gid uint32) error
	Mkdir(ctx context.Context, p string, meta EntryMeta) error
	WriteFile(ctx context.Context, p string, r io.Reader, size int64, meta EntryMeta) error
	Symlink(ctx context.Context, p, target string, meta EntryMeta) error
	Mknod(ctx context.Context, p string, kind volume.EntryKind, meta EntryMeta) error
	Link(ctx context.Context, p, targetPath string) error
	Remove(ctx context.Context, p string) error
	ClearDir(ctx context.Context, p string) error
	Flush(ctx context.Context) error
}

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
	MaterializeTree(ctx context.Context, baseTreeID volume.TreeID, apply func(w TreeWriter) error) (volume.TreeID, volume.Usage, error)
	ReclaimCachedTree(ctx context.Context, treeID volume.TreeID) error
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
	db           *pgxpool.Pool
	queries      *sqlcgen.Queries
	blobs        *BlobStore
	volumes      VolumeBackend
	composeLocks keyedLocker[string]
	logger       *slog.Logger
	now          func() time.Time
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

type PruneOptions struct {
	EvictComposeCache  bool
	KeepComposeEntries int
	MaxComposeAge      time.Duration
}

type PruneResult struct {
	DeletedArtifacts      int64
	DeletedBlobs          int64
	ReclaimedBytes        int64
	EvictedComposeEntries int64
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

func (s *Store) Prune(ctx context.Context, opts PruneOptions) (PruneResult, error) {
	if ctx == nil {
		return PruneResult{}, ErrNilContext
	}
	if opts.KeepComposeEntries < 0 {
		return PruneResult{}, fmt.Errorf("%w: KeepComposeEntries must not be negative", ErrInvalidInput)
	}
	if opts.MaxComposeAge < 0 {
		return PruneResult{}, fmt.Errorf("%w: MaxComposeAge must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}

	var res PruneResult
	keepDigests := make(map[digest.Digest]struct{})
	var evictedTrees []volume.TreeID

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

		shouldEvict := opts.EvictComposeCache || opts.KeepComposeEntries > 0 || opts.MaxComposeAge > 0
		if shouldEvict {
			entries, err := q.ListComposeCacheLRU(ctx)
			if err != nil {
				return err
			}
			cutoffNs := int64(0)
			if opts.MaxComposeAge > 0 {
				cutoffNs = s.now().UTC().Add(-opts.MaxComposeAge).UnixNano()
			}
			toEvict := selectComposeCacheEvictions(entries, opts, cutoffNs)
			for _, entry := range toEvict {
				n, err := q.DeleteComposeCache(ctx, entry.StackDigest)
				if err != nil {
					return err
				}
				if n > 0 {
					res.EvictedComposeEntries++
					evictedTrees = append(evictedTrees, volume.TreeID(entry.TreeID))
				}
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

	if s.volumes != nil {
		for _, treeID := range evictedTrees {
			if err := s.volumes.ReclaimCachedTree(ctx, treeID); err != nil && !errors.Is(err, volume.ErrNotFound) {
				return res, fmt.Errorf("layer: reclaim cached tree %s: %w", treeID, err)
			}
		}
	}
	return res, nil
}

func selectComposeCacheEvictions(entries []sqlcgen.LayerComposeCache, opts PruneOptions, cutoffNs int64) []sqlcgen.LayerComposeCache {
	if len(entries) == 0 {
		return nil
	}
	if opts.EvictComposeCache && opts.KeepComposeEntries == 0 && opts.MaxComposeAge == 0 {
		return entries
	}
	evictSet := make(map[string]struct{})
	var out []sqlcgen.LayerComposeCache
	if opts.MaxComposeAge > 0 {
		for _, e := range entries {
			if e.LastUsedAtNs < cutoffNs {
				evictSet[e.StackDigest] = struct{}{}
				out = append(out, e)
			}
		}
	}
	if opts.KeepComposeEntries > 0 {
		remaining := len(entries) - len(out)
		for _, e := range entries {
			if remaining <= opts.KeepComposeEntries {
				break
			}
			if _, already := evictSet[e.StackDigest]; already {
				continue
			}
			evictSet[e.StackDigest] = struct{}{}
			out = append(out, e)
			remaining--
		}
	}
	return out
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

type keyedLocker[K comparable] struct {
	mu    sync.Mutex
	locks map[K]*keyedLock
}

type keyedLock struct {
	mu   sync.Mutex
	refs int
}

func (l *keyedLocker[K]) lock(key K) func() {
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
