package vfs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs/metadata"
	"github.com/starsrc/bowl/internal/vfs/metadata/sqlcgen"
)

const (
	RootIno        Ino = 1
	DefaultGCGrace     = 60 * time.Second

	emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

var (
	ErrInvalidInput  = errors.New("vfs: invalid input")
	ErrNotFound      = errors.New("vfs: not found")
	ErrAlreadyExists = errors.New("vfs: already exists")
	ErrNotDir        = errors.New("vfs: not a directory")
	ErrIsDir         = errors.New("vfs: is a directory")
	ErrNotEmpty      = errors.New("vfs: directory not empty")
	ErrQuotaExceeded = errors.New("vfs: quota exceeded")
	ErrSessionClosed = errors.New("vfs: session closed")
	ErrWouldBlock    = errors.New("vfs: resource temporarily unavailable")
)

type WorkspaceID string
type SessionID string
type Ino uint64

type Kind uint8

const (
	KindDir Kind = iota + 1
	KindRegular
	KindSymlink
)

type SnapshotEntry struct {
	Name          string
	Kind          Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Size          int64
	MtimeNs       int64
	CtimeNs       int64
	SymlinkTarget string
	ContentHash   string
	Extents       []objectstore.Extent
	Xattrs        map[string][]byte
	NodeHash      string
}

type SnapshotLoader interface {
	LoadDir(ctx context.Context, tx pgx.Tx, nodeHash string) ([]SnapshotEntry, error)
}

type FreezeDirFunc func(ctx context.Context, tx pgx.Tx, entries []SnapshotEntry) (nodeHash string, err error)

type Options struct {
	DB      *pgxpool.Pool
	Objects *objectstore.Store
	Loader  SnapshotLoader
	GCGrace time.Duration
}

type Store struct {
	db      *pgxpool.Pool
	objects *objectstore.Store
	loader  SnapshotLoader
	gcGrace time.Duration
	stats   storeStats
}

type CreateWorkspaceOptions struct {
	BaseRootHash string
	UsedBytes    int64
	UsedFiles    int64
	MaxBytes     int64
	MaxFiles     int64
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if opts.DB == nil {
		return nil, fmt.Errorf("%w: DB must not be nil", ErrInvalidInput)
	}
	if opts.Objects == nil {
		return nil, fmt.Errorf("%w: Objects must not be nil", ErrInvalidInput)
	}
	if opts.GCGrace < 0 {
		return nil, fmt.Errorf("%w: GCGrace must not be negative", ErrInvalidInput)
	}
	if err := metadata.Migrate(ctx, opts.DB); err != nil {
		return nil, err
	}
	gcGrace := opts.GCGrace
	if gcGrace == 0 {
		gcGrace = DefaultGCGrace
	}
	return &Store{
		db:      opts.DB,
		objects: opts.Objects,
		loader:  opts.Loader,
		gcGrace: gcGrace,
	}, nil
}

func (s *Store) CreateWorkspaceTx(ctx context.Context, tx pgx.Tx, ws WorkspaceID, opts CreateWorkspaceOptions) error {
	if ws == "" {
		return fmt.Errorf("%w: workspace id must not be empty", ErrInvalidInput)
	}
	now := time.Now().UnixNano()
	q := sqlcgen.New(tx)

	if err := q.InsertWorkspace(ctx, sqlcgen.InsertWorkspaceParams{
		ID:           string(ws),
		BaseRootHash: opts.BaseRootHash,
		UsedBytes:    opts.UsedBytes,
		UsedFiles:    opts.UsedFiles,
		MaxBytes:     opts.MaxBytes,
		MaxFiles:     opts.MaxFiles,
		CreatedAtNs:  now,
	}); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrAlreadyExists
		}
		return err
	}
	return q.InsertInode(ctx, sqlcgen.InsertInodeParams{
		WorkspaceID:  string(ws),
		Ino:          int64(RootIno),
		Kind:         int16(KindDir),
		Mode:         0o755,
		Nlink:        2,
		MtimeNs:      now,
		CtimeNs:      now,
		Extents:      []byte("[]"),
		BaseNodeHash: opts.BaseRootHash,
		Expanded:     opts.BaseRootHash == "",
		Dirty:        false,
	})
}

func (s *Store) UpdateQuotaTx(ctx context.Context, tx pgx.Tx, ws WorkspaceID, maxBytes, maxFiles int64) error {
	if maxBytes < 0 || maxFiles < 0 {
		return fmt.Errorf("%w: quota must not be negative", ErrInvalidInput)
	}
	n, err := sqlcgen.New(tx).UpdateWorkspaceQuota(ctx, sqlcgen.UpdateWorkspaceQuotaParams{
		ID:          string(ws),
		MaxBytes:    maxBytes,
		MaxFiles:    maxFiles,
		UpdatedAtNs: time.Now().UnixNano(),
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) FreezeTx(ctx context.Context, tx pgx.Tx, ws WorkspaceID, buildDir FreezeDirFunc) (string, int64, int64, error) {
	q := sqlcgen.New(tx)
	wsRow, err := q.GetWorkspaceForUpdate(ctx, string(ws))
	if err != nil {
		return "", 0, 0, mapNotFoundErr(err)
	}
	if !wsRow.Dirty && wsRow.BaseRootHash != "" {
		return wsRow.BaseRootHash, wsRow.UsedBytes, wsRow.UsedFiles, nil
	}
	rootRow, err := q.GetInode(ctx, sqlcgen.GetInodeParams{
		WorkspaceID: string(ws),
		Ino:         int64(RootIno),
	})
	if err != nil {
		return "", 0, 0, mapNotFoundErr(err)
	}
	if !rootRow.Dirty && rootRow.BaseNodeHash != "" {
		if err := q.FinishWorkspaceFreeze(ctx, sqlcgen.FinishWorkspaceFreezeParams{
			ID:           string(ws),
			BaseRootHash: rootRow.BaseNodeHash,
			UpdatedAtNs:  time.Now().UnixNano(),
		}); err != nil {
			return "", 0, 0, err
		}
		return rootRow.BaseNodeHash, wsRow.UsedBytes, wsRow.UsedFiles, nil
	}

	var freezeDir func(dirIno Ino) (string, error)
	freezeDir = func(dirIno Ino) (string, error) {
		children, err := q.ListDirEntriesWithInode(ctx, sqlcgen.ListDirEntriesWithInodeParams{
			WorkspaceID: string(ws),
			ParentIno:   int64(dirIno),
		})
		if err != nil {
			return "", err
		}

		xattrsByIno := make(map[int64]map[string][]byte)
		if len(children) > 0 {
			childInos := make([]int64, len(children))
			for i, ch := range children {
				childInos[i] = ch.Ino
			}
			xrows, err := q.ListXattrsForInos(ctx, sqlcgen.ListXattrsForInosParams{
				WorkspaceID: string(ws),
				Inos:        childInos,
			})
			if err != nil {
				return "", err
			}
			for _, xr := range xrows {
				m := xattrsByIno[xr.Ino]
				if m == nil {
					m = make(map[string][]byte)
					xattrsByIno[xr.Ino] = m
				}
				m[xr.Name] = xr.Value
			}
		}

		entries := make([]SnapshotEntry, 0, len(children))
		for _, ch := range children {
			se := SnapshotEntry{
				Name:    ch.Name,
				Kind:    Kind(ch.Kind),
				Mode:    uint32(ch.Mode),
				UID:     uint32(ch.Uid),
				GID:     uint32(ch.Gid),
				Size:    ch.Size,
				MtimeNs: ch.MtimeNs,
				CtimeNs: ch.CtimeNs,
				Xattrs:  xattrsByIno[ch.Ino],
			}
			switch Kind(ch.Kind) {
			case KindDir:
				if ch.Dirty || ch.BaseNodeHash == "" {
					nh, err := freezeDir(Ino(ch.Ino))
					if err != nil {
						return "", err
					}
					se.NodeHash = nh
				} else {
					se.NodeHash = ch.BaseNodeHash
				}
			case KindRegular:
				exts, err := unmarshalExtents(ch.Extents)
				if err != nil {
					return "", err
				}
				se.Extents = exts
				hash := ch.ContentHash
				if hash == "" {
					if len(exts) == 0 {
						hash = emptySHA256
					} else {
						h := sha256.New()
						buf := make([]byte, ioBufSize)
						for _, ext := range exts {
							rem := ext.Length
							off := ext.Offset
							if ext.Key == "" {
								for rem > 0 {
									chunk := min(rem, int64(len(zeroBuf)))
									_, _ = h.Write(zeroBuf[:chunk])
									rem -= chunk
								}
								continue
							}
							for rem > 0 {
								chunk := min(rem, int64(len(buf)))
								if _, err := objectstore.ReadExact(ctx, s.objects, ext.Key, buf[:chunk], off); err != nil {
									return "", err
								}
								_, _ = h.Write(buf[:chunk])
								off += chunk
								rem -= chunk
							}
						}
						hash = hex.EncodeToString(h.Sum(nil))
					}
					if err := q.UpdateInodeFrozenFile(ctx, sqlcgen.UpdateInodeFrozenFileParams{
						WorkspaceID: string(ws),
						Ino:         ch.Ino,
						ContentHash: hash,
					}); err != nil {
						return "", err
					}
				}
				se.ContentHash = hash
			case KindSymlink:
				se.SymlinkTarget = ch.SymlinkTarget
			}
			entries = append(entries, se)
		}

		nodeHash, err := buildDir(ctx, tx, entries)
		if err != nil {
			return "", err
		}
		if err := q.UpdateInodeFrozenDir(ctx, sqlcgen.UpdateInodeFrozenDirParams{
			WorkspaceID:  string(ws),
			Ino:          int64(dirIno),
			BaseNodeHash: nodeHash,
		}); err != nil {
			return "", err
		}
		return nodeHash, nil
	}

	rootHash, err := freezeDir(RootIno)
	if err != nil {
		return "", 0, 0, err
	}
	if err := q.FinishWorkspaceFreeze(ctx, sqlcgen.FinishWorkspaceFreezeParams{
		ID:           string(ws),
		BaseRootHash: rootHash,
		UpdatedAtNs:  time.Now().UnixNano(),
	}); err != nil {
		return "", 0, 0, err
	}
	return rootHash, wsRow.UsedBytes, wsRow.UsedFiles, nil
}

func (s *Store) DeleteWorkspaceTx(ctx context.Context, tx pgx.Tx, ws WorkspaceID) error {
	q := sqlcgen.New(tx)
	if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
		return mapNotFoundErr(err)
	}
	rawList, err := q.ListWorkspaceRegularExtents(ctx, string(ws))
	if err != nil {
		return err
	}
	var allKeys []string
	for _, raw := range rawList {
		exts, err := unmarshalExtents(raw)
		if err != nil {
			return err
		}
		allKeys = append(allKeys, uniqueExtentKeys(exts)...)
	}
	if err := q.DeleteWorkspaceDentries(ctx, string(ws)); err != nil {
		return err
	}
	if err := q.DeleteWorkspace(ctx, string(ws)); err != nil {
		return err
	}
	return s.DecObjectRefsTx(ctx, tx, allKeys)
}

func (s *Store) ensureExpanded(ctx context.Context, tx pgx.Tx, ws WorkspaceID, dirIno Ino) (sqlcgen.VfsInode, error) {
	q := sqlcgen.New(tx)
	row, err := q.GetInode(ctx, sqlcgen.GetInodeParams{
		WorkspaceID: string(ws),
		Ino:         int64(dirIno),
	})
	if err != nil {
		return sqlcgen.VfsInode{}, mapNotFoundErr(err)
	}
	if Kind(row.Kind) != KindDir {
		return sqlcgen.VfsInode{}, ErrNotDir
	}
	if row.Expanded {
		return row, nil
	}
	if s.loader == nil {
		return sqlcgen.VfsInode{}, fmt.Errorf("%w: snapshot loader is nil", ErrInvalidInput)
	}

	if _, err := q.GetWorkspaceForUpdate(ctx, string(ws)); err != nil {
		return sqlcgen.VfsInode{}, mapNotFoundErr(err)
	}
	row, err = q.GetInodeForUpdate(ctx, sqlcgen.GetInodeForUpdateParams{
		WorkspaceID: string(ws),
		Ino:         int64(dirIno),
	})
	if err != nil {
		return sqlcgen.VfsInode{}, mapNotFoundErr(err)
	}
	if row.Expanded {
		return row, nil
	}

	entries, err := s.loader.LoadDir(ctx, tx, row.BaseNodeHash)
	if err != nil {
		return sqlcgen.VfsInode{}, err
	}
	var subdirs int32
	if len(entries) > 0 {
		firstIno, err := q.AllocInos(ctx, sqlcgen.AllocInosParams{
			ID:    string(ws),
			Count: int64(len(entries)),
		})
		if err != nil {
			return sqlcgen.VfsInode{}, err
		}
		var keysToInc []string
		for i, e := range entries {
			childIno := firstIno + int64(i)
			nlink := int32(1)
			expanded := true
			if e.Kind == KindDir {
				nlink = 2
				subdirs++
				expanded = e.NodeHash == ""
			}
			rawExts, err := marshalExtents(e.Extents)
			if err != nil {
				return sqlcgen.VfsInode{}, err
			}
			if err := q.InsertInode(ctx, sqlcgen.InsertInodeParams{
				WorkspaceID:   string(ws),
				Ino:           childIno,
				Kind:          int16(e.Kind),
				Mode:          int32(e.Mode),
				Uid:           int32(e.UID),
				Gid:           int32(e.GID),
				Nlink:         nlink,
				Size:          e.Size,
				MtimeNs:       e.MtimeNs,
				CtimeNs:       e.CtimeNs,
				SymlinkTarget: e.SymlinkTarget,
				ContentHash:   e.ContentHash,
				Extents:       rawExts,
				BaseNodeHash:  e.NodeHash,
				Expanded:      expanded,
				Dirty:         false,
			}); err != nil {
				return sqlcgen.VfsInode{}, err
			}
			if err := q.InsertDentry(ctx, sqlcgen.InsertDentryParams{
				WorkspaceID: string(ws),
				ParentIno:   int64(dirIno),
				Name:        e.Name,
				ChildIno:    childIno,
				Kind:        int16(e.Kind),
			}); err != nil {
				return sqlcgen.VfsInode{}, err
			}
			for k, v := range e.Xattrs {
				if err := q.UpsertXattr(ctx, sqlcgen.UpsertXattrParams{
					WorkspaceID: string(ws),
					Ino:         childIno,
					Name:        k,
					Value:       v,
				}); err != nil {
					return sqlcgen.VfsInode{}, err
				}
			}
			if e.Kind == KindRegular {
				keysToInc = append(keysToInc, uniqueExtentKeys(e.Extents)...)
			}
		}
		if err := s.IncObjectRefsTx(ctx, tx, keysToInc); err != nil {
			return sqlcgen.VfsInode{}, err
		}
	}

	newNlink := int32(2) + subdirs
	if err := q.UpdateInodeExpanded(ctx, sqlcgen.UpdateInodeExpandedParams{
		WorkspaceID: string(ws),
		Ino:         int64(dirIno),
		Nlink:       newNlink,
	}); err != nil {
		return sqlcgen.VfsInode{}, err
	}
	row.Expanded = true
	row.Nlink = newNlink
	return row, nil
}

func mapNotFoundErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func validateName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') || strings.ContainsRune(name, 0) {
		return fmt.Errorf("%w: invalid entry name %q", ErrInvalidInput, name)
	}
	return nil
}

func checkQuota(maxBytes, maxFiles, usedBytes, usedFiles int64) error {
	if (maxBytes > 0 && usedBytes > maxBytes) || (maxFiles > 0 && usedFiles > maxFiles) {
		return ErrQuotaExceeded
	}
	return nil
}

func inodeToAttr(row sqlcgen.VfsInode) Attr {
	return Attr{
		Ino:     Ino(row.Ino),
		Kind:    Kind(row.Kind),
		Mode:    uint32(row.Mode),
		UID:     uint32(row.Uid),
		GID:     uint32(row.Gid),
		Nlink:   uint32(row.Nlink),
		Size:    row.Size,
		MtimeNs: row.MtimeNs,
		CtimeNs: row.CtimeNs,
	}
}

func lockInodes(ctx context.Context, q *sqlcgen.Queries, ws WorkspaceID, inos ...Ino) (map[Ino]sqlcgen.VfsInode, error) {
	ids := make([]int64, len(inos))
	for i, id := range inos {
		ids[i] = int64(id)
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	rows, err := q.LockInodesForUpdate(ctx, sqlcgen.LockInodesForUpdateParams{
		WorkspaceID: string(ws),
		Inos:        ids,
	})
	if err != nil {
		return nil, err
	}
	out := make(map[Ino]sqlcgen.VfsInode, len(rows))
	for _, r := range rows {
		out[Ino(r.Ino)] = r
	}
	return out, nil
}

func marshalExtents(exts []objectstore.Extent) ([]byte, error) {
	if len(exts) == 0 {
		return []byte("[]"), nil
	}
	return json.Marshal(exts)
}

func unmarshalExtents(raw []byte) ([]objectstore.Extent, error) {
	var exts []objectstore.Extent
	if err := json.Unmarshal(raw, &exts); err != nil {
		return nil, err
	}
	return exts, nil
}

func uniqueExtentKeys(exts []objectstore.Extent) []string {
	var keys []string
	for _, ext := range exts {
		if ext.Key != "" {
			keys = append(keys, string(ext.Key))
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}
