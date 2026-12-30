package volume

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/idval"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/metadata"
)

const (
	DefaultBranchName               = "main"
	DefaultMaxBytes   int64         = 16 << 30
	DefaultMountTTL   time.Duration = 30 * time.Second
)

var (
	ErrInvalidInput      = errors.New("volume: invalid input")
	ErrNotFound          = errors.New("volume: not found")
	ErrAlreadyExists     = errors.New("volume: already exists")
	ErrConflict          = errors.New("volume: conflict")
	ErrQuotaExceeded     = errors.New("volume: quota exceeded")
	ErrProtectedBranch   = errors.New("volume: protected branch")
	ErrMountActive       = errors.New("volume: mount active")
	ErrDirtyWorkingTree  = errors.New("volume: dirty working tree")
	ErrIntegrityMismatch = errors.New("volume: integrity mismatch")
)

type VolumeID string
type CommitID string
type MountID string

type Kind uint8

const (
	KindDir Kind = iota + 1
	KindRegular
	KindSymlink
)

func (k Kind) String() string {
	switch k {
	case KindDir:
		return "dir"
	case KindRegular:
		return "regular"
	case KindSymlink:
		return "symlink"
	default:
		return fmt.Sprintf("unknown(%d)", k)
	}
}

type MountMode string

const (
	MountModeRO MountMode = "ro"
	MountModeRW MountMode = "rw"
)

type Usage struct {
	Bytes int64
	Files int64
}

type Quota struct {
	MaxBytes int64
	MaxFiles int64
}

type Options struct {
	DB              *pgxpool.Pool
	Objects         *objectstore.Store
	DefaultMaxBytes int64
}

type Store struct {
	db              *pgxpool.Pool
	objects         *objectstore.Store
	defaultMaxBytes int64
	pinMu           sync.Mutex
	pinnedObjects   map[objectstore.ObjectKey]int
	deferredDeletes map[objectstore.ObjectKey]struct{}
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.DefaultMaxBytes < 0 {
		return nil, fmt.Errorf("%w: DefaultMaxBytes must not be negative", ErrInvalidInput)
	}
	if err := metadata.Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	defaultMaxBytes := opts.DefaultMaxBytes
	if defaultMaxBytes == 0 {
		defaultMaxBytes = DefaultMaxBytes
	}
	return &Store{
		db:              opts.DB,
		objects:         opts.Objects,
		defaultMaxBytes: defaultMaxBytes,
		pinnedObjects:   make(map[objectstore.ObjectKey]int),
		deferredDeletes: make(map[objectstore.ObjectKey]struct{}),
	}, nil
}

func (s *Store) Close() error {
	return nil
}

func ValidateVolumeID(id VolumeID) error {
	return idval.Validate(string(id), "volume id", idval.DefaultMaxLength, ErrInvalidInput)
}

func ValidateRefName(name string) error {
	if len(name) == 0 || len(name) > idval.DefaultMaxLength || !utf8.ValidString(name) || name == "HEAD" ||
		strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") || strings.Contains(name, "//") || strings.Contains(name, "..") ||
		strings.ContainsFunc(name, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) {
		return fmt.Errorf("%w: invalid ref name %q", ErrInvalidInput, name)
	}
	for seg := range strings.SplitSeq(name, "/") {
		if seg == "." {
			return fmt.Errorf("%w: invalid ref name %q", ErrInvalidInput, name)
		}
	}
	return nil
}

func newUUIDv7() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

func mapNotFoundErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func checkQuota(maxBytes, maxFiles, bytes, files int64) error {
	if (maxBytes > 0 && bytes > maxBytes) || (maxFiles > 0 && files > maxFiles) {
		return ErrQuotaExceeded
	}
	return nil
}

func (s *Store) deleteObjects(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	var immediate []objectstore.ObjectKey
	s.pinMu.Lock()
	for _, raw := range keys {
		k := objectstore.ObjectKey(raw)
		if s.pinnedObjects[k] > 0 {
			s.deferredDeletes[k] = struct{}{}
			continue
		}
		immediate = append(immediate, k)
	}
	s.pinMu.Unlock()
	for _, k := range immediate {
		if err := s.objects.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}
