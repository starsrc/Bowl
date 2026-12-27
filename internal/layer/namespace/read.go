package namespace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const maxSymlinkHops = 40

type Store struct {
	base *core.Base
}

func New(base *core.Base) *Store {
	return &Store{base: base}
}

func splitPathComponents(p string) []string {
	var comps []string
	for part := range strings.SplitSeq(p, "/") {
		if part != "" {
			comps = append(comps, part)
		}
	}
	return comps
}

func (s *Store) ResolvePath(ctx context.Context, id core.LayerID, p string, followLastSymlink bool) (core.Attr, error) {
	if ctx == nil {
		return core.Attr{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.Attr{}, err
	}
	if len(p) == 0 {
		return core.Attr{}, fmt.Errorf("%w: path must not be empty", core.ErrInvalidInput)
	}
	if !utf8.ValidString(p) {
		return core.Attr{}, fmt.Errorf("%w: path is not valid UTF-8", core.ErrInvalidInput)
	}
	if strings.IndexByte(p, 0) >= 0 {
		return core.Attr{}, fmt.Errorf("%w: path must not contain NUL byte", core.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return core.Attr{}, err
	}

	var attr core.Attr
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}

		rootInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, core.RootIno)
		if err != nil {
			return err
		}

		curInode := rootInode
		comps := splitPathComponents(p)
		hasTrailingSlash := strings.HasSuffix(p, "/")
		hops := 0

		for len(comps) > 0 {
			comp := comps[0]
			comps = comps[1:]

			if core.Kind(curInode.Kind) != core.KindDir {
				return core.ErrNotDir
			}
			if comp == "." {
				continue
			}
			if comp == ".." {
				parentIno := core.Ino(curInode.ParentIno)
				if parentIno == 0 {
					parentIno = core.RootIno
				}
				curInode, err = core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, parentIno)
				if err != nil {
					return err
				}
				continue
			}
			if len(comp) > core.MaxEntryNameLength {
				return fmt.Errorf("%w: %w: path component length %d exceeds max %d", core.ErrNameTooLong, core.ErrInvalidInput, len(comp), core.MaxEntryNameLength)
			}

			childIno, ok, err := core.DirLookup(ctx, q, curInode.DirRootID.Int64, comp)
			if err != nil {
				return err
			}
			if !ok {
				return core.ErrNotFound
			}
			childInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, childIno)
			if err != nil {
				return err
			}

			if core.Kind(childInode.Kind) == core.KindSymlink {
				isLast := len(comps) == 0
				if !isLast || followLastSymlink || hasTrailingSlash {
					hops++
					if hops > maxSymlinkHops {
						return core.ErrLoop
					}
					target := childInode.SymlinkTarget
					if target == "" {
						return core.ErrNotFound
					}
					if strings.HasPrefix(target, "/") {
						curInode = rootInode
					}
					if isLast && strings.HasSuffix(target, "/") {
						hasTrailingSlash = true
					}
					targetComps := splitPathComponents(target)
					if len(targetComps) > 0 {
						comps = append(targetComps, comps...)
					}
					continue
				}
				curInode = childInode
				break
			}

			curInode = childInode
		}

		if hasTrailingSlash && core.Kind(curInode.Kind) != core.KindDir {
			return core.ErrNotDir
		}

		attr = core.InodeToAttr(curInode)
		return nil
	}); err != nil {
		return core.Attr{}, err
	}
	return attr, nil
}

func (s *Store) Lookup(ctx context.Context, id core.LayerID, dirIno core.Ino, name string) (core.Attr, error) {
	if ctx == nil {
		return core.Attr{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateIno(dirIno); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateEntryName(name); err != nil {
		return core.Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.Attr{}, err
	}

	var attr core.Attr
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		dirInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if core.Kind(dirInode.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		childIno, ok, err := core.DirLookup(ctx, q, dirInode.DirRootID.Int64, name)
		if err != nil {
			return err
		}
		if !ok {
			return core.ErrNotFound
		}
		childInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, childIno)
		if err != nil {
			return err
		}
		attr = core.InodeToAttr(childInode)
		return nil
	}); err != nil {
		return core.Attr{}, err
	}
	return attr, nil
}

func (s *Store) GetAttr(ctx context.Context, id core.LayerID, ino core.Ino) (core.Attr, error) {
	if ctx == nil {
		return core.Attr{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return core.Attr{}, err
	}
	if err := core.ValidateIno(ino); err != nil {
		return core.Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.Attr{}, err
	}

	var attr core.Attr
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		attr = core.InodeToAttr(inodeRow)
		return nil
	}); err != nil {
		return core.Attr{}, err
	}
	return attr, nil
}

func (s *Store) ReadDir(ctx context.Context, id core.LayerID, dirIno core.Ino) ([]core.DirEntry, error) {
	if ctx == nil {
		return nil, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := core.ValidateIno(dirIno); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var result []core.DirEntry
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		dirInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if core.Kind(dirInode.Kind) != core.KindDir {
			return core.ErrNotDir
		}
		if dirInode.EntryCount == 0 || !dirInode.DirRootID.Valid {
			result = []core.DirEntry{}
			return nil
		}

		rawLeaves, err := q.CollectDirLeafEntries(ctx, dirInode.DirRootID.Int64)
		if err != nil {
			return err
		}
		entries := make([]core.DirEntry, 0, dirInode.EntryCount)
		for _, raw := range rawLeaves {
			m, err := core.UnmarshalDirEntries(raw)
			if err != nil {
				return err
			}
			for name, ino := range m {
				entries = append(entries, core.DirEntry{
					Name: name,
					Ino:  core.Ino(ino),
				})
			}
		}
		slices.SortFunc(entries, func(a, b core.DirEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})

		kindCache := make(map[core.Ino]core.Kind, len(entries))
		for i := range entries {
			ino := entries[i].Ino
			if k, ok := kindCache[ino]; ok {
				entries[i].Kind = k
				continue
			}
			childInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			k := core.Kind(childInode.Kind)
			kindCache[ino] = k
			entries[i].Kind = k
		}
		result = entries
		return nil
	}); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Store) ReadLink(ctx context.Context, id core.LayerID, ino core.Ino) (string, error) {
	if ctx == nil {
		return "", core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return "", err
	}
	if err := core.ValidateIno(ino); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	var target string
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if core.Kind(inodeRow.Kind) != core.KindSymlink {
			return core.ErrNotSymlink
		}
		target = inodeRow.SymlinkTarget
		return nil
	}); err != nil {
		return "", err
	}
	return target, nil
}
