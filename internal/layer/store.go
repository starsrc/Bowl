package layer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/diff"
	"github.com/starsrc/bowl/internal/layer/export"
	"github.com/starsrc/bowl/internal/layer/fileio"
	"github.com/starsrc/bowl/internal/layer/lifecycle"
	"github.com/starsrc/bowl/internal/layer/metadata"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/layer/namespace"
	"github.com/starsrc/bowl/internal/layer/xattr"
	"github.com/starsrc/bowl/internal/objectstore"
)

type Options struct {
	DB      *pgxpool.Pool
	Objects objectstore.Store
}

type Lifecycle interface {
	Create(ctx context.Context) (LayerMeta, error)
	Seal(ctx context.Context, id LayerID) (LayerMeta, error)
	Clone(ctx context.Context, baseID LayerID) (LayerMeta, error)
	Delete(ctx context.Context, id LayerID) error
}

type NamespaceReader interface {
	ResolvePath(ctx context.Context, id LayerID, path string, followLastSymlink bool) (Attr, error)
	Lookup(ctx context.Context, id LayerID, dirIno Ino, name string) (Attr, error)
	GetAttr(ctx context.Context, id LayerID, ino Ino) (Attr, error)
	ReadDir(ctx context.Context, id LayerID, dirIno Ino) ([]DirEntry, error)
	ReadLink(ctx context.Context, id LayerID, ino Ino) (string, error)
}

type NamespaceWriter interface {
	SetAttr(ctx context.Context, id LayerID, ino Ino, in SetAttrInput) (Attr, error)
	CreateFile(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error)
	Mkdir(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error)
	Symlink(ctx context.Context, id LayerID, dirIno Ino, name, target string, meta CreateMeta) (Attr, error)
	Mknod(ctx context.Context, id LayerID, dirIno Ino, name string, kind Kind, meta CreateMeta) (Attr, error)
	Link(ctx context.Context, id LayerID, dirIno Ino, name string, targetIno Ino) (Attr, error)
	Unlink(ctx context.Context, id LayerID, dirIno Ino, name string) error
	Rmdir(ctx context.Context, id LayerID, dirIno Ino, name string) error
	Rename(ctx context.Context, id LayerID, oldDirIno Ino, oldName string, newDirIno Ino, newName string) error
}

type Namespace interface {
	NamespaceReader
	NamespaceWriter
}

type Xattr interface {
	GetXattr(ctx context.Context, id LayerID, ino Ino, name string) ([]byte, error)
	SetXattr(ctx context.Context, id LayerID, ino Ino, name string, value []byte) error
	RemoveXattr(ctx context.Context, id LayerID, ino Ino, name string) error
	ListXattr(ctx context.Context, id LayerID, ino Ino) ([]string, error)
}

type FileIO interface {
	ReadAt(ctx context.Context, id LayerID, ino Ino, dst []byte, off int64) (int, error)
	WriteFile(ctx context.Context, id LayerID, ino Ino, r io.Reader) (int64, error)
	WriteFilesBatch(ctx context.Context, id LayerID, writes []FileDataWrite) error
}

type Differ interface {
	Diff(ctx context.Context, baseID, targetID LayerID, subpath string) ([]DiffEntry, error)
}

type Exporter interface {
	ExportTree(ctx context.Context, id LayerID) ([]ExportedInode, error)
	ExportTreeDelta(ctx context.Context, baseID, targetID LayerID) (TreeDelta, error)
}

type ExtentReader interface {
	ReadExtent(ctx context.Context, ext FileExtent, dst []byte, relOff int64) (int, error)
	ReadExtentBatch(ctx context.Context, reqs []ExtentReadRequest) ([]ExtentReadResult, error)
}

type Store interface {
	Lifecycle
	Namespace
	Xattr
	FileIO
	Differ
	Exporter
	ExtentReader
}

type (
	lifecycleStore = lifecycle.Store
	namespaceStore = namespace.Store
	xattrStore     = xattr.Store
	fileioStore    = fileio.Store
	diffStore      = diff.Store
	exportStore    = export.Store
)

type composedStore struct {
	*lifecycleStore
	*namespaceStore
	*xattrStore
	*fileioStore
	*diffStore
	*exportStore
}

var (
	_ Lifecycle       = (*lifecycle.Store)(nil)
	_ NamespaceReader = (*namespace.Store)(nil)
	_ NamespaceWriter = (*namespace.Store)(nil)
	_ Namespace       = (*namespace.Store)(nil)
	_ Xattr           = (*xattr.Store)(nil)
	_ FileIO          = (*fileio.Store)(nil)
	_ ExtentReader    = (*fileio.Store)(nil)
	_ Differ          = (*diff.Store)(nil)
	_ Exporter        = (*export.Store)(nil)
	_ Store           = (*composedStore)(nil)
)

func migrate(ctx context.Context, db *pgxpool.Pool) error {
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

func New(ctx context.Context, opts Options) (Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	base := &core.Base{
		DB:      opts.DB,
		Objects: opts.Objects,
		Queries: sqlcgen.New(opts.DB),
		Now:     time.Now,
	}
	return &composedStore{
		lifecycleStore: lifecycle.New(base),
		namespaceStore: namespace.New(base),
		xattrStore:     xattr.New(base),
		fileioStore:    fileio.New(base),
		diffStore:      diff.New(base),
		exportStore:    export.New(base),
	}, nil
}
