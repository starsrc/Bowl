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

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/fstree"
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
	Objects            ObjectStore
	PendingDeleteGrace time.Duration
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

type treeStore interface {
	Create(ctx context.Context) (fstree.TreeMeta, error)
	Seal(ctx context.Context, id fstree.TreeID) (fstree.TreeMeta, error)
	Clone(ctx context.Context, baseID fstree.TreeID) (fstree.TreeMeta, error)
	Delete(ctx context.Context, id fstree.TreeID) error

	ResolvePath(ctx context.Context, id fstree.TreeID, path string, followLastSymlink bool) (fstree.Attr, error)
	Lookup(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string) (fstree.Attr, error)
	GetAttr(ctx context.Context, id fstree.TreeID, ino fstree.Ino) (fstree.Attr, error)
	ReadDir(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino) ([]fstree.DirEntry, error)
	ReadLink(ctx context.Context, id fstree.TreeID, ino fstree.Ino) (string, error)

	SetAttr(ctx context.Context, id fstree.TreeID, ino fstree.Ino, in fstree.SetAttrInput) (fstree.Attr, error)
	CreateFile(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error)
	Mkdir(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string, meta fstree.CreateMeta) (fstree.Attr, error)
	Symlink(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name, target string, meta fstree.CreateMeta) (fstree.Attr, error)
	Mknod(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string, kind fstree.Kind, meta fstree.CreateMeta) (fstree.Attr, error)
	Link(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string, targetIno fstree.Ino) (fstree.Attr, error)
	Unlink(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string) error
	Rmdir(ctx context.Context, id fstree.TreeID, dirIno fstree.Ino, name string) error
	Rename(ctx context.Context, id fstree.TreeID, oldDirIno fstree.Ino, oldName string, newDirIno fstree.Ino, newName string) error

	GetXattr(ctx context.Context, id fstree.TreeID, ino fstree.Ino, name string) ([]byte, error)
	SetXattr(ctx context.Context, id fstree.TreeID, ino fstree.Ino, name string, value []byte) error
	RemoveXattr(ctx context.Context, id fstree.TreeID, ino fstree.Ino, name string) error
	ListXattr(ctx context.Context, id fstree.TreeID, ino fstree.Ino) ([]string, error)

	ReadAt(ctx context.Context, id fstree.TreeID, ino fstree.Ino, dst []byte, off int64) (int, error)
	WriteFile(ctx context.Context, id fstree.TreeID, ino fstree.Ino, r io.Reader) (int64, error)
	WriteFilesBatch(ctx context.Context, id fstree.TreeID, writes []fstree.FileDataWrite) error
	ApplyTreeOpsBatch(ctx context.Context, id fstree.TreeID, ops []fstree.TreeOp, opts fstree.TreeBatchOptions) (fstree.TreeBatchResult, error)

	Diff(ctx context.Context, baseID, targetID fstree.TreeID, subpath string) ([]fstree.DiffEntry, error)
	ExportTree(ctx context.Context, id fstree.TreeID) ([]fstree.ExportedInode, error)
	ExportTreeDelta(ctx context.Context, baseID, targetID fstree.TreeID) (fstree.TreeDelta, error)
	ReadExtent(ctx context.Context, ext fstree.FileExtent, dst []byte, relOff int64) (int, error)
}

type Store struct {
	db              *pgxpool.Pool
	queries         *sqlcgen.Queries
	defaultMaxBytes int64

	trees      treeStore
	objects    ObjectStore
	buildLocks keyedLocker[fstree.TreeID]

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
	return pg.RunMigrate(ctx, db, metadata.Migrate, ErrNilContext, ErrInvalidInput)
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
	trees, err := fstree.New(ctx, fstree.Options{
		DB:                 opts.DB,
		Objects:            opts.Objects,
		PendingDeleteGrace: opts.PendingDeleteGrace,
	})
	if err != nil {
		return nil, mapTreeErr(err)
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
		trees:              trees,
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
	case opts.Objects == nil:
		return fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	case opts.PendingDeleteGrace < 0:
		return fmt.Errorf("%w: PendingDeleteGrace must not be negative", ErrInvalidInput)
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
	return pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func (s *Store) withWriteTx(ctx context.Context, fn func(q *sqlcgen.Queries) error) error {
	return pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		return fn(sqlcgen.New(tx))
	})
}

func detachedCleanupContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

func (s *Store) reclaimTreeBestEffort(ctx context.Context, treeID fstree.TreeID) {
	s.reclaimTreesBestEffort(ctx, []string{string(treeID)})
}

func (s *Store) reclaimTreesBestEffort(ctx context.Context, treeIDs []string) {
	if len(treeIDs) == 0 {
		return
	}
	cleanupCtx, cancel := detachedCleanupContext(ctx, reclaimCleanupTimeout)
	defer cancel()
	for _, id := range treeIDs {
		if id == "" {
			continue
		}
		if err := s.reclaimTree(cleanupCtx, fstree.TreeID(id)); err != nil {
			s.logger.Warn("volume.reclaim_tree_failed", "tree_id", id, "error", err)
		}
	}
}

func (s *Store) reclaimTree(ctx context.Context, treeID fstree.TreeID) error {
	if err := fstree.ValidateTreeID(treeID); err != nil {
		return fmt.Errorf("%w: invalid tree id: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.db != nil {
		if err := s.deleteTreeCache(ctx, treeID); err != nil {
			return fmt.Errorf("delete tree cache %s: %w", treeID, err)
		}
	}
	if err := s.trees.Delete(ctx, treeID); err != nil && !errors.Is(err, fstree.ErrNotFound) {
		return fmt.Errorf("delete tree %s: %w", treeID, err)
	}
	return nil
}
