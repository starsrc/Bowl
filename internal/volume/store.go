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
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/metadata"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	DefaultMaxBytes       int64 = 16 << 30
	reclaimCleanupTimeout       = 30 * time.Second
)

type ObjectStore interface {
	objectstore.Reader
	objectstore.Deleter
	Put(ctx context.Context, payload io.Reader) ([]objectstore.Extent, error)
}

type Options struct {
	DB                 *pgxpool.Pool
	Layers             *layer.Store
	Objects            ObjectStore
	BlockDataDir       string
	BlockDirectIO      bool
	MaxCachedImages    int
	DefaultMaxBytes    int64
	Logger             *slog.Logger
	SlowBlockThreshold time.Duration
}

type ImageCacheStats struct {
	Total int
	Idle  int
}

type BlockIOStats = ext4blk.IOStats

type BlockSnapshot = ext4blk.FrozenSnapshot

type ReplayStats struct {
	Incremental  int64
	FullFallback int64
	NoChanges    int64
}

type Stats struct {
	ImageCache ImageCacheStats
	BlockIO    BlockIOStats
	Replay     ReplayStats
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
	ApplyTreeOpsBatch(ctx context.Context, id layer.LayerID, ops []layer.TreeOp, opts layer.TreeBatchOptions) (layer.TreeBatchResult, error)

	Diff(ctx context.Context, baseID, targetID layer.LayerID, subpath string) ([]layer.DiffEntry, error)
	ExportTree(ctx context.Context, id layer.LayerID) ([]layer.ExportedInode, error)
	ExportTreeDelta(ctx context.Context, baseID, targetID layer.LayerID) (layer.TreeDelta, error)
	ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error)
	ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error)
}

type Store struct {
	db              *pgxpool.Pool
	queries         *sqlcgen.Queries
	defaultMaxBytes int64

	layers     layerStore
	objects    ObjectStore
	buildLocks keyedLocker[layer.LayerID]

	blockDataDir       string
	blockDirectIO      bool
	imgCache           *ext4blk.ImageCache
	slowBlockThreshold time.Duration

	logger *slog.Logger
	now    func() time.Time

	replayIncremental  atomic.Int64
	replayFullFallback atomic.Int64
	replayNoChanges    atomic.Int64
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	if ctx == nil {
		return ErrNilContext
	}
	err := metadata.Migrate(ctx, db)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, metadata.ErrNilContext):
		return fmt.Errorf("%w: %w", ErrNilContext, err)
	case errors.Is(err, metadata.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	blockDataDir := strings.TrimSpace(opts.BlockDataDir)
	imgCache, err := openImageCache(blockDataDir, opts.MaxCachedImages)
	if err != nil {
		return nil, err
	}
	defaultMaxBytes := opts.DefaultMaxBytes
	if defaultMaxBytes == 0 {
		defaultMaxBytes = DefaultMaxBytes
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Store{
		db:                 opts.DB,
		queries:            sqlcgen.New(opts.DB),
		defaultMaxBytes:    defaultMaxBytes,
		layers:             opts.Layers,
		objects:            opts.Objects,
		blockDataDir:       blockDataDir,
		blockDirectIO:      opts.BlockDirectIO,
		imgCache:           imgCache,
		slowBlockThreshold: opts.SlowBlockThreshold,
		logger:             logger,
		now:                time.Now,
	}, nil
}

func validateOptions(opts Options) error {
	switch {
	case opts.DB == nil:
		return fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	case opts.Layers == nil:
		return fmt.Errorf("%w: Layers must not be nil", ErrInvalidInput)
	case opts.Objects == nil:
		return fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	case opts.DefaultMaxBytes < 0:
		return fmt.Errorf("%w: DefaultMaxBytes must not be negative", ErrInvalidInput)
	case opts.MaxCachedImages < 0:
		return fmt.Errorf("%w: MaxCachedImages must not be negative", ErrInvalidInput)
	default:
		return nil
	}
}

func openImageCache(blockDataDir string, maxCached int) (*ext4blk.ImageCache, error) {
	if blockDataDir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(filepath.Join(blockDataDir, branchDeltasDirName), 0o755); err != nil {
		return nil, err
	}
	if maxCached == 0 {
		maxCached = ext4blk.DefaultMaxIdleImages
	}
	return ext4blk.NewImageCache(filepath.Join(blockDataDir, "image-cache"), maxCached)
}

func (s *Store) Close() error {
	if s == nil || s.imgCache == nil {
		return nil
	}
	return s.imgCache.Close()
}

func (s *Store) recordReplay(mode string) {
	if s == nil {
		return
	}
	switch mode {
	case ext4blk.ReplayModeIncremental:
		s.replayIncremental.Add(1)
	case ext4blk.ReplayModeFullFallback:
		s.replayFullFallback.Add(1)
	case ext4blk.ReplayModeNoChanges:
		s.replayNoChanges.Add(1)
	}
}

func (s *Store) Stats() Stats {
	if s == nil {
		return Stats{}
	}
	out := Stats{
		Replay: ReplayStats{
			Incremental:  s.replayIncremental.Load(),
			FullFallback: s.replayFullFallback.Load(),
			NoChanges:    s.replayNoChanges.Load(),
		},
	}
	if s.imgCache != nil {
		total, idle := s.imgCache.Stats()
		out.ImageCache = ImageCacheStats{Total: total, Idle: idle}
		out.BlockIO = s.imgCache.IOStats()
	}
	return out
}

func (s *Store) nowUnixNano() int64 {
	return s.now().UTC().UnixNano()
}

func unixNanoTime(ns int64) time.Time {
	return time.Unix(0, ns).UTC()
}

func (s *Store) normalizeQuota(q Quota) Quota {
	if q.MaxBytes == 0 {
		q.MaxBytes = s.defaultMaxBytes
	}
	return q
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

func (s *Store) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback(context.Background())
	}()
	if err := fn(sqlcgen.New(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func detachedCleanupContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

func (s *Store) reclaimLayerBestEffort(ctx context.Context, layerID layer.LayerID) {
	s.reclaimLayersBestEffort(ctx, []string{string(layerID)})
}

func (s *Store) reclaimLayersBestEffort(ctx context.Context, layerIDs []string) {
	if len(layerIDs) == 0 {
		return
	}
	cleanupCtx, cancel := detachedCleanupContext(ctx, reclaimCleanupTimeout)
	defer cancel()
	for _, id := range layerIDs {
		if id == "" {
			continue
		}
		if err := s.reclaimLayer(cleanupCtx, layer.LayerID(id)); err != nil {
			s.logger.Warn("volume.reclaim_layer_failed", "layer_id", id, "error", err)
		}
	}
}

func (s *Store) reclaimLayer(ctx context.Context, layerID layer.LayerID) error {
	if err := layer.ValidateLayerID(layerID); err != nil {
		return fmt.Errorf("%w: invalid layer id: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.deleteLayerCache(ctx, layerID); err != nil {
		return fmt.Errorf("delete layer cache %s: %w", layerID, err)
	}
	if err := s.layers.Delete(ctx, layerID); err != nil && !errors.Is(err, layer.ErrNotFound) {
		return fmt.Errorf("delete layer %s: %w", layerID, err)
	}
	return nil
}
