package volume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/metadata"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	DefaultVolumeMaxBytes int64 = 16 << 30
	DefaultMountTTL             = 60 * time.Second
)

type VolumeKind string

const (
	VolumeKindData   VolumeKind = "data"
	VolumeKindRootfs VolumeKind = "rootfs"
)

type MountMode string

const (
	MountModeRO MountMode = "ro"
	MountModeRW MountMode = "rw"
)

type ObjectStore interface {
	Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error)
	ReadAt(ctx context.Context, key objectstore.ObjectKey, dst []byte, off int64) (int, error)
	ReadBatch(ctx context.Context, reqs []objectstore.ReadRequest) ([]objectstore.ReadResult, error)
	Delete(ctx context.Context, key objectstore.ObjectKey) error
}

type Options struct {
	DB                    *pgxpool.Pool
	Layers                *layer.Store
	Objects               ObjectStore
	BlockDataDir          string
	BlockDirectIO         bool
	MaxCachedImages       int
	DefaultVolumeMaxBytes int64
	Logger                *slog.Logger
	SlowBlockThreshold    time.Duration
}

type Usage struct {
	Bytes int64
	Files int64
}

type Quota struct {
	MaxBytes int64
	MaxFiles int64
}

type RootfsSource struct {
	ImageRef    string
	BaseLayerID layer.LayerID
	BaseUsage   Usage
}

type Volume struct {
	ID            VolumeID
	Name          string
	Kind          VolumeKind
	ImageRef      string
	DefaultBranch string
	Quota         Quota
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type Commit struct {
	ID            CommitID
	VolumeID      VolumeID
	LayerID       layer.LayerID
	ParentIDs     []CommitID
	MergedSubpath string
	Message       string
	Author        string
	Usage         Usage
	CreatedAt     time.Time
}

type Branch struct {
	VolumeID  VolumeID
	Name      string
	CommitID  CommitID
	CreatedAt time.Time
	UpdatedAt time.Time
}

type Mount struct {
	ID          MountID
	VolumeID    VolumeID
	Branch      string
	CommitID    CommitID
	LayerID     layer.LayerID
	Mode        MountMode
	HolderID    string
	CreatedAt   time.Time
	HeartbeatAt time.Time
	ExpiresAt   time.Time
}

type AcquireMountOptions struct {
	VolumeID VolumeID
	Branch   string
	Mode     MountMode
	HolderID string
	TTL      time.Duration
}

type CreateVolumeOptions struct {
	ID            VolumeID
	Name          string
	Kind          VolumeKind
	Rootfs        *RootfsSource
	DefaultBranch string
	Quota         Quota
	Message       string
	Author        string
}

type LogOptions struct {
	Limit  int
	Offset int
}

type ResetBranchOptions struct {
	Prune bool
}

type CommitOptions struct {
	ExpectedParent CommitID
	Message        string
	Author         string
}

type MergeOptions struct {
	Strategy      ConflictStrategy
	NoFastForward bool
	Message       string
	Author        string
}

type MergeResult struct {
	Commit          Commit
	FastForward     bool
	AlreadyUpToDate bool
}

type WritePathOptions struct {
	Mode    uint32
	Message string
	Author  string
}

type DeletePathOptions struct {
	Message string
	Author  string
}

type layerStore interface {
	Create(ctx context.Context) (layer.LayerMeta, error)
	Seal(ctx context.Context, id layer.LayerID) (layer.LayerMeta, error)
	Clone(ctx context.Context, baseID layer.LayerID) (layer.LayerMeta, error)
	Delete(ctx context.Context, id layer.LayerID) error

	ResolvePath(ctx context.Context, id layer.LayerID, path string, followLastSymlink bool) (layer.Attr, error)
	Lookup(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string) (layer.Attr, error)
	GetAttr(ctx context.Context, id layer.LayerID, ino layer.Ino) (layer.Attr, error)
	ReadDir(ctx context.Context, id layer.LayerID, dirIno layer.Ino) ([]layer.DirEntry, error)
	ReadLink(ctx context.Context, id layer.LayerID, ino layer.Ino) (string, error)

	SetAttr(ctx context.Context, id layer.LayerID, ino layer.Ino, in layer.SetAttrInput) (layer.Attr, error)
	CreateFile(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Mkdir(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string, meta layer.CreateMeta) (layer.Attr, error)
	Symlink(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name, target string, meta layer.CreateMeta) (layer.Attr, error)
	Mknod(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string, kind layer.Kind, meta layer.CreateMeta) (layer.Attr, error)
	Link(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string, targetIno layer.Ino) (layer.Attr, error)
	Unlink(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string) error
	Rmdir(ctx context.Context, id layer.LayerID, dirIno layer.Ino, name string) error
	Rename(ctx context.Context, id layer.LayerID, oldDirIno layer.Ino, oldName string, newDirIno layer.Ino, newName string) error

	GetXattr(ctx context.Context, id layer.LayerID, ino layer.Ino, name string) ([]byte, error)
	SetXattr(ctx context.Context, id layer.LayerID, ino layer.Ino, name string, value []byte) error
	RemoveXattr(ctx context.Context, id layer.LayerID, ino layer.Ino, name string) error
	ListXattr(ctx context.Context, id layer.LayerID, ino layer.Ino) ([]string, error)

	ReadAt(ctx context.Context, id layer.LayerID, ino layer.Ino, dst []byte, off int64) (int, error)
	WriteFile(ctx context.Context, id layer.LayerID, ino layer.Ino, r io.Reader) (int64, error)
	WriteFilesBatch(ctx context.Context, id layer.LayerID, writes []layer.FileDataWrite) error

	Diff(ctx context.Context, baseID, targetID layer.LayerID, subpath string) ([]layer.DiffEntry, error)
	ExportTree(ctx context.Context, id layer.LayerID) ([]layer.ExportedInode, error)
	ExportTreeDelta(ctx context.Context, baseID, targetID layer.LayerID) (layer.TreeDelta, error)
	ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error)
	ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error)
}

type Store struct {
	db                    *pgxpool.Pool
	layers                layerStore
	objects               ObjectStore
	blockDataDir          string
	blockDirectIO         bool
	imgCache              *ext4blk.ImageCache
	queries               *sqlcgen.Queries
	defaultVolumeMaxBytes int64
	logger                *slog.Logger
	slowBlockThreshold    time.Duration
	now                   func() time.Time

	buildMu    sync.Mutex
	buildLocks map[layer.LayerID]*buildLockEntry
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := metadata.Migrate(ctx, db); err != nil {
		if errors.Is(err, metadata.ErrNilContext) {
			return fmt.Errorf("%w: %w", ErrNilContext, err)
		}
		if errors.Is(err, metadata.ErrInvalidInput) {
			return fmt.Errorf("%w: %w", ErrInvalidInput, err)
		}
		return err
	}
	return nil
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Layers == nil {
		return nil, fmt.Errorf("%w: Layers must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.DefaultVolumeMaxBytes < 0 {
		return nil, fmt.Errorf("%w: DefaultVolumeMaxBytes must not be negative", ErrInvalidInput)
	}
	if opts.MaxCachedImages < 0 {
		return nil, fmt.Errorf("%w: MaxCachedImages must not be negative", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	defaultMaxBytes := opts.DefaultVolumeMaxBytes
	if defaultMaxBytes == 0 {
		defaultMaxBytes = DefaultVolumeMaxBytes
	}
	blockDataDir := strings.TrimSpace(opts.BlockDataDir)
	var imgCache *ext4blk.ImageCache
	if blockDataDir != "" {
		if err := os.MkdirAll(filepath.Join(blockDataDir, "branch-deltas"), 0o755); err != nil {
			return nil, err
		}
		maxCached := opts.MaxCachedImages
		if maxCached == 0 {
			maxCached = ext4blk.DefaultMaxIdleImages
		}
		var err error
		imgCache, err = ext4blk.NewImageCache(filepath.Join(blockDataDir, "image-cache"), maxCached)
		if err != nil {
			return nil, err
		}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Store{
		db:                    opts.DB,
		layers:                opts.Layers,
		objects:               opts.Objects,
		blockDataDir:          blockDataDir,
		blockDirectIO:         opts.BlockDirectIO,
		imgCache:              imgCache,
		queries:               sqlcgen.New(opts.DB),
		defaultVolumeMaxBytes: defaultMaxBytes,
		logger:                logger,
		slowBlockThreshold:    opts.SlowBlockThreshold,
		now:                   time.Now,
		buildLocks:            make(map[layer.LayerID]*buildLockEntry),
	}, nil
}

func (s *Store) Close() error {
	if s.imgCache != nil {
		return s.imgCache.Close()
	}
	return nil
}

func (s *Store) nowNS() int64 {
	return s.now().UTC().UnixNano()
}

func (s *Store) normalizeQuota(q Quota) Quota {
	if q.MaxBytes == 0 {
		q.MaxBytes = s.defaultVolumeMaxBytes
	}
	return q
}

func (s *Store) diskSizeBytes(maxBytes int64) int64 {
	if maxBytes > 0 {
		return maxBytes
	}
	return s.defaultVolumeMaxBytes
}

func (s *Store) mountDeltaDir(volID VolumeID, mountID MountID) string {
	if s.blockDataDir == "" {
		return ""
	}
	return filepath.Join(s.blockDataDir, "branch-deltas", string(volID), string(mountID))
}

func (s *Store) volumeDeltaDir(volID VolumeID) string {
	if s.blockDataDir == "" {
		return ""
	}
	return filepath.Join(s.blockDataDir, "branch-deltas", string(volID))
}

func (s *Store) removeVolumeDeltaDir(volID VolumeID) {
	if dir := s.volumeDeltaDir(volID); dir != "" {
		_ = os.RemoveAll(dir)
	}
}

func (s *Store) withReadTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	return fn(sqlcgen.New(tx))
}

func (s *Store) withWriteTx(ctx context.Context, fn func(tx pgx.Tx, q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(tx, sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func validateQuota(q Quota) error {
	if q.MaxBytes < 0 {
		return fmt.Errorf("%w: MaxBytes must not be negative", ErrInvalidInput)
	}
	if q.MaxFiles < 0 {
		return fmt.Errorf("%w: MaxFiles must not be negative", ErrInvalidInput)
	}
	return nil
}

func validateRefInput(ref string) error {
	if len(ref) == 0 {
		return fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(ref) {
		return fmt.Errorf("%w: ref is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(ref, 0) >= 0 {
		return fmt.Errorf("%w: ref must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}

func validateNonEmptyText(label, raw string) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidInput, label)
	}
	if !utf8.ValidString(raw) {
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidInput, label)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return fmt.Errorf("%w: %s must not contain NUL byte", ErrInvalidInput, label)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func mapLayerErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, layer.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, layer.ErrAlreadyExists):
		return fmt.Errorf("%w: %w", ErrAlreadyExists, err)
	case errors.Is(err, layer.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}

func volumeRowToVolume(row sqlcgen.VolumeVolume) Volume {
	return Volume{
		ID:            VolumeID(row.ID),
		Name:          row.Name,
		Kind:          VolumeKind(row.Kind),
		ImageRef:      row.ImageRef,
		DefaultBranch: row.DefaultBranch,
		Quota: Quota{
			MaxBytes: row.MaxBytes,
			MaxFiles: row.MaxFiles,
		},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}

func commitRowToCommit(row sqlcgen.VolumeCommit) Commit {
	parents := make([]CommitID, len(row.ParentIds))
	for i, p := range row.ParentIds {
		parents[i] = CommitID(p)
	}
	return Commit{
		ID:            CommitID(row.ID),
		VolumeID:      VolumeID(row.VolumeID),
		LayerID:       layer.LayerID(row.LayerID),
		ParentIDs:     parents,
		MergedSubpath: row.MergedSubpath,
		Message:       row.Message,
		Author:        row.Author,
		Usage: Usage{
			Bytes: row.SnapshotBytes,
			Files: row.SnapshotFiles,
		},
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
	}
}

func branchRowToBranch(row sqlcgen.VolumeBranch) Branch {
	return Branch{
		VolumeID:  VolumeID(row.VolumeID),
		Name:      row.Name,
		CommitID:  CommitID(row.CommitID),
		CreatedAt: time.Unix(0, row.CreatedAtNs).UTC(),
		UpdatedAt: time.Unix(0, row.UpdatedAtNs).UTC(),
	}
}

func mountRowToMount(row sqlcgen.VolumeMount, commitID CommitID, layerID layer.LayerID) Mount {
	return Mount{
		ID:          MountID(row.ID),
		VolumeID:    VolumeID(row.VolumeID),
		Branch:      row.Branch,
		CommitID:    commitID,
		LayerID:     layerID,
		Mode:        MountMode(row.Mode),
		HolderID:    row.HolderID,
		CreatedAt:   time.Unix(0, row.CreatedAtNs).UTC(),
		HeartbeatAt: time.Unix(0, row.HeartbeatAtNs).UTC(),
		ExpiresAt:   time.Unix(0, row.ExpiresAtNs).UTC(),
	}
}

func resolveRefTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (sqlcgen.VolumeCommit, error) {
	if err := validateRefInput(ref); err != nil {
		return sqlcgen.VolumeCommit{}, err
	}

	if b, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
		VolumeID: string(volID),
		Name:     ref,
	}); err == nil {
		c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       b.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return sqlcgen.VolumeCommit{}, ErrNotFound
			}
			return sqlcgen.VolumeCommit{}, err
		}
		return c, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return sqlcgen.VolumeCommit{}, err
	}

	c, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
		VolumeID: string(volID),
		ID:       ref,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sqlcgen.VolumeCommit{}, ErrNotFound
		}
		return sqlcgen.VolumeCommit{}, err
	}
	return c, nil
}

func resolveReadableLayerTx(ctx context.Context, q *sqlcgen.Queries, volID VolumeID, ref string) (layer.LayerID, error) {
	c, err := resolveRefTx(ctx, q, volID, ref)
	if err != nil {
		return "", err
	}
	return layer.LayerID(c.LayerID), nil
}

func (s *Store) resolveReadableLayer(ctx context.Context, volID VolumeID, ref string) (layer.LayerID, error) {
	var layerID layer.LayerID
	err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		var err error
		layerID, err = resolveReadableLayerTx(ctx, q, volID, ref)
		return err
	})
	return layerID, err
}
