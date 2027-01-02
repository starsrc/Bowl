package volume

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume/metadata"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/idval"
	"github.com/starsrc/bowl/pkg/pg"
)

const (
	DefaultBranchName               = "main"
	DefaultMaxBytes   int64         = 16 << 30
	DefaultMountTTL   time.Duration = 30 * time.Second
	ExtentFragThreshold             = 64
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
	VFS             *vfs.Store
	DefaultMaxBytes int64
}

type MountVFSBinding struct {
	WorkspaceID vfs.WorkspaceID
	SessionID   vfs.SessionID
	ReadOnly    bool
}

type Stats struct {
	WriteBytes  int64
	ReadOps     int64
	ReadExtents int64
}

type storeStats struct {
	readOps     atomic.Int64
	readExtents atomic.Int64
}

type StorageStats struct {
	FragmentedFiles int64
	MaxFileExtents  int64
	PhysicalBytes   int64
	DeadBytes       int64
}

type Store struct {
	db              *pgxpool.Pool
	objects         *objectstore.Store
	vfs             *vfs.Store
	defaultMaxBytes int64
	stats           storeStats
}

type snapshotLoader struct{}

func NewSnapshotLoader() vfs.SnapshotLoader {
	return snapshotLoader{}
}

func (snapshotLoader) LoadDir(ctx context.Context, tx pgx.Tx, nodeHash string) ([]vfs.SnapshotEntry, error) {
	node, err := loadTreeNode(ctx, sqlcgen.New(tx), nodeHash, nil)
	if err != nil {
		return nil, err
	}
	out := make([]vfs.SnapshotEntry, len(node.Entries))
	for i, e := range node.Entries {
		out[i] = vfs.SnapshotEntry{
			Name:          e.Name,
			Kind:          vfs.Kind(e.Kind),
			Mode:          e.Mode,
			UID:           e.UID,
			GID:           e.GID,
			Size:          e.Size,
			MtimeNs:       e.MtimeNs,
			CtimeNs:       e.CtimeNs,
			SymlinkTarget: e.SymlinkTarget,
			ContentHash:   e.ContentHash,
			Extents:       e.Extents,
			Xattrs:        e.Xattrs,
			NodeHash:      e.NodeHash,
		}
	}
	return out, nil
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.VFS == nil {
		return nil, fmt.Errorf("%w: VFS must not be nil", ErrInvalidInput)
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
		vfs:             opts.VFS,
		defaultMaxBytes: defaultMaxBytes,
	}, nil
}

func (s *Store) Close() error {
	return nil
}

func (s *Store) Stats() Stats {
	vs := s.vfs.Stats()
	return Stats{
		WriteBytes:  vs.WriteBytes,
		ReadOps:     vs.ReadOps + s.stats.readOps.Load(),
		ReadExtents: vs.ReadExtents + s.stats.readExtents.Load(),
	}
}

func (s *Store) StorageStats(ctx context.Context) (StorageStats, error) {
	var out StorageStats
	err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		frag, err := q.GetExtentFragmentationStats(ctx, ExtentFragThreshold)
		if err != nil {
			return err
		}
		space, err := q.GetSpaceUsageStats(ctx)
		if err != nil {
			return err
		}
		out = StorageStats{
			FragmentedFiles: frag.FragmentedFiles,
			MaxFileExtents:  frag.MaxFileExtents,
			PhysicalBytes:   space.PhysicalBytes,
			DeadBytes:       space.PhysicalBytes - space.ValidBytes,
		}
		return nil
	})
	return out, err
}

func (s *Store) ResolveMountVFS(ctx context.Context, volID VolumeID, mountID MountID) (MountVFSBinding, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return MountVFSBinding{}, err
	}
	if mountID == "" {
		return MountVFSBinding{}, fmt.Errorf("%w: mount id must not be empty", ErrInvalidInput)
	}
	var row sqlcgen.GetActiveMountVFSRow
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		var err error
		row, err = sqlcgen.New(tx).GetActiveMountVFS(ctx, sqlcgen.GetActiveMountVFSParams{
			ID:          string(mountID),
			VolumeID:    string(volID),
			ExpiresAtNs: time.Now().UTC().UnixNano(),
		})
		return mapNotFoundErr(err)
	}); err != nil {
		return MountVFSBinding{}, err
	}
	ro := MountMode(row.Mode) == MountModeRO
	var sid vfs.SessionID
	if !ro {
		sid = vfs.SessionID(row.ID)
	}
	return MountVFSBinding{
		WorkspaceID: vfs.WorkspaceID(row.WorkspaceID),
		SessionID:   sid,
		ReadOnly:    ro,
	}, nil
}

func branchWorkspaceID(volID VolumeID, branch string) vfs.WorkspaceID {
	return vfs.WorkspaceID("branch:" + string(volID) + ":" + branch)
}

func mountWorkspaceID(mountID MountID) vfs.WorkspaceID {
	return vfs.WorkspaceID("mount:" + string(mountID))
}

func ValidateVolumeID(id VolumeID) error {
	return idval.Validate(string(id), "volume id", ErrInvalidInput)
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
