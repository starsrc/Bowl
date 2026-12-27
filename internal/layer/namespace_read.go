package layer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const maxSymlinkHops = 40

func splitPathComponents(p string) []string {
	var comps []string
	for part := range strings.SplitSeq(p, "/") {
		if part != "" {
			comps = append(comps, part)
		}
	}
	return comps
}

func (s *Store) ResolvePath(ctx context.Context, id LayerID, p string, followLastSymlink bool) (Attr, error) {
	if ctx == nil {
		return Attr{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return Attr{}, err
	}
	if len(p) == 0 {
		return Attr{}, fmt.Errorf("%w: path must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(p) {
		return Attr{}, fmt.Errorf("%w: path is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(p, 0) >= 0 {
		return Attr{}, fmt.Errorf("%w: path must not contain NUL byte", ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return Attr{}, err
	}

	var attr Attr
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}

		rootInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, RootIno)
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

			if Kind(curInode.Kind) != KindDir {
				return ErrNotDir
			}
			if comp == "." {
				continue
			}
			if comp == ".." {
				parentIno := Ino(curInode.ParentIno)
				if parentIno == 0 {
					parentIno = RootIno
				}
				curInode, err = lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, parentIno)
				if err != nil {
					return err
				}
				continue
			}
			if len(comp) > MaxEntryNameLength {
				return fmt.Errorf("%w: %w: path component length %d exceeds max %d", ErrNameTooLong, ErrInvalidInput, len(comp), MaxEntryNameLength)
			}

			childIno, ok, err := dirLookup(ctx, q, curInode.DirRootID.Int64, comp)
			if err != nil {
				return err
			}
			if !ok {
				return ErrNotFound
			}
			childInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, childIno)
			if err != nil {
				return err
			}

			if Kind(childInode.Kind) == KindSymlink {
				isLast := len(comps) == 0
				if !isLast || followLastSymlink || hasTrailingSlash {
					hops++
					if hops > maxSymlinkHops {
						return ErrLoop
					}
					target := childInode.SymlinkTarget
					if target == "" {
						return ErrNotFound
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

		if hasTrailingSlash && Kind(curInode.Kind) != KindDir {
			return ErrNotDir
		}

		attr = inodeToAttr(curInode)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) Lookup(ctx context.Context, id LayerID, dirIno Ino, name string) (Attr, error) {
	if ctx == nil {
		return Attr{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return Attr{}, err
	}
	if err := validateIno(dirIno); err != nil {
		return Attr{}, err
	}
	if err := ValidateEntryName(name); err != nil {
		return Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return Attr{}, err
	}

	var attr Attr
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		dirInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if Kind(dirInode.Kind) != KindDir {
			return ErrNotDir
		}
		childIno, ok, err := dirLookup(ctx, q, dirInode.DirRootID.Int64, name)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNotFound
		}
		childInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, childIno)
		if err != nil {
			return err
		}
		attr = inodeToAttr(childInode)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) GetAttr(ctx context.Context, id LayerID, ino Ino) (Attr, error) {
	if ctx == nil {
		return Attr{}, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return Attr{}, err
	}
	if err := validateIno(ino); err != nil {
		return Attr{}, err
	}
	if err := ctx.Err(); err != nil {
		return Attr{}, err
	}

	var attr Attr
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		attr = inodeToAttr(inodeRow)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) ReadDir(ctx context.Context, id LayerID, dirIno Ino) ([]DirEntry, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := validateIno(dirIno); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var result []DirEntry
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		dirInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, dirIno)
		if err != nil {
			return err
		}
		if Kind(dirInode.Kind) != KindDir {
			return ErrNotDir
		}
		if dirInode.EntryCount == 0 || !dirInode.DirRootID.Valid {
			result = []DirEntry{}
			return nil
		}

		rawLeaves, err := q.CollectDirLeafEntries(ctx, dirInode.DirRootID.Int64)
		if err != nil {
			return err
		}
		entries := make([]DirEntry, 0, dirInode.EntryCount)
		for _, raw := range rawLeaves {
			m, err := unmarshalDirEntries(raw)
			if err != nil {
				return err
			}
			for name, ino := range m {
				entries = append(entries, DirEntry{
					Name: name,
					Ino:  Ino(ino),
				})
			}
		}
		slices.SortFunc(entries, func(a, b DirEntry) int {
			return cmp.Compare(a.Name, b.Name)
		})

		kindCache := make(map[Ino]Kind, len(entries))
		for i := range entries {
			ino := entries[i].Ino
			if k, ok := kindCache[ino]; ok {
				entries[i].Kind = k
				continue
			}
			childInode, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
			if err != nil {
				return err
			}
			k := Kind(childInode.Kind)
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

func (s *Store) ReadLink(ctx context.Context, id LayerID, ino Ino) (string, error) {
	if ctx == nil {
		return "", ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return "", err
	}
	if err := validateIno(ino); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	var target string
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		if Kind(inodeRow.Kind) != KindSymlink {
			return ErrNotSymlink
		}
		target = inodeRow.SymlinkTarget
		return nil
	}); err != nil {
		return "", err
	}
	return target, nil
}
