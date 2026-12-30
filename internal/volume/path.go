package volume

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/pg"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	defaultFileMode uint32 = 0o644
	defaultDirMode  uint32 = 0o755
	maxFileMode     uint32 = 0o7777
)

type Attr struct {
	Kind          Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Size          int64
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
	ContentHash   string
}

type DirEntry struct {
	Name          string
	Kind          Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Size          int64
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
}

type WritePathOptions struct {
	Mode         uint32
	MountID      MountID
	MkdirParents bool
}

type DeletePathOptions struct {
	MountID   MountID
	Recursive bool
	OnlyDir   bool
	OnlyFile  bool
}

type SetAttrOptions struct {
	MountID MountID
	Mode    *uint32
	UID     *uint32
	GID     *uint32
	Mtime   *time.Time
	Size    *int64
}

func (s *Store) StatPath(ctx context.Context, volID VolumeID, ref, p string) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if ref == "" {
		return Attr{}, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	var attr Attr
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		rootHash, err := resolveReadableRootTx(ctx, q, volID, ref)
		if err != nil {
			return err
		}
		if clean == "/" {
			attr = Attr{Kind: KindDir, Mode: defaultDirMode}
			return nil
		}
		entry, err := lookupPath(ctx, q, rootHash, segs, nil)
		if err != nil {
			return err
		}
		attr = attrFromEntry(entry)
		return nil
	}); err != nil {
		return Attr{}, err
	}
	return attr, nil
}

func (s *Store) ReadDir(ctx context.Context, volID VolumeID, ref, p string) ([]DirEntry, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if ref == "" {
		return nil, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return nil, err
	}
	var out []DirEntry
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		rootHash, err := resolveReadableRootTx(ctx, q, volID, ref)
		if err != nil {
			return err
		}
		dirHash := rootHash
		if clean != "/" {
			entry, err := lookupPath(ctx, q, rootHash, segs, nil)
			if err != nil {
				return err
			}
			if entry.Kind != KindDir {
				return fmt.Errorf("%w: not a directory", ErrInvalidInput)
			}
			dirHash = entry.NodeHash
		}
		node, err := loadTreeNode(ctx, q, dirHash, nil)
		if err != nil {
			return err
		}
		out = make([]DirEntry, len(node.Entries))
		for i, e := range node.Entries {
			out[i] = DirEntry{
				Name:          e.Name,
				Kind:          e.Kind,
				Mode:          e.Mode,
				UID:           e.UID,
				GID:           e.GID,
				Size:          e.Size,
				Mtime:         time.Unix(0, e.MtimeNs).UTC(),
				Ctime:         time.Unix(0, e.CtimeNs).UTC(),
				SymlinkTarget: e.SymlinkTarget,
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ReadFile(ctx context.Context, volID VolumeID, ref, p string) ([]byte, error) {
	data, _, err := s.ReadFileRange(ctx, volID, ref, p, 0, math.MaxInt64)
	return data, err
}

func (s *Store) ReadFileRange(ctx context.Context, volID VolumeID, ref, p string, off, length int64) ([]byte, int64, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, 0, err
	}
	if ref == "" {
		return nil, 0, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	if off < 0 || length < 0 {
		return nil, 0, fmt.Errorf("%w: negative offset or length", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return nil, 0, err
	}
	if clean == "/" {
		return nil, 0, fmt.Errorf("%w: path is a directory", ErrInvalidInput)
	}

	var (
		entry   Entry
		pinKeys []objectstore.ObjectKey
	)
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		rootHash, err := resolveReadableRootTx(ctx, q, volID, ref)
		if err != nil {
			return err
		}
		entry, err = lookupPath(ctx, q, rootHash, segs, nil)
		if err != nil {
			return err
		}
		if entry.Kind != KindRegular {
			return fmt.Errorf("%w: not a regular file", ErrInvalidInput)
		}
		if len(entry.Extents) > 0 {
			pinKeys = make([]objectstore.ObjectKey, len(entry.Extents))
			s.pinMu.Lock()
			for i, ext := range entry.Extents {
				pinKeys[i] = ext.Key
				s.pinnedObjects[ext.Key]++
			}
			s.pinMu.Unlock()
		}
		return nil
	}); err != nil {
		return nil, 0, err
	}
	defer func() {
		if len(pinKeys) == 0 {
			return
		}
		var toDelete []objectstore.ObjectKey
		s.pinMu.Lock()
		for _, k := range pinKeys {
			if n := s.pinnedObjects[k] - 1; n > 0 {
				s.pinnedObjects[k] = n
				continue
			}
			delete(s.pinnedObjects, k)
			if _, deferred := s.deferredDeletes[k]; deferred {
				delete(s.deferredDeletes, k)
				toDelete = append(toDelete, k)
			}
		}
		s.pinMu.Unlock()
		for _, k := range toDelete {
			_ = s.objects.Delete(ctx, k)
		}
	}()

	if off >= entry.Size || length == 0 {
		return []byte{}, entry.Size, nil
	}
	buf, err := readExtentsRange(ctx, s.objects, entry.Extents, off, min(length, entry.Size-off))
	if err != nil {
		return nil, 0, err
	}
	return buf, entry.Size, nil
}

func (s *Store) WriteFile(ctx context.Context, volID VolumeID, branch, p string, data []byte, opts WritePathOptions) (Branch, error) {
	return s.WriteFileStream(ctx, volID, branch, p, bytes.NewReader(data), opts)
}

func (s *Store) WriteFileStream(ctx context.Context, volID VolumeID, branch, p string, r io.Reader, opts WritePathOptions) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Branch{}, err
	}
	if opts.Mode > maxFileMode {
		return Branch{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, opts.Mode)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Branch{}, err
	}
	if clean == "/" {
		return Branch{}, fmt.Errorf("%w: cannot write file at root", ErrInvalidInput)
	}

	hasher := sha256.New()
	extents, err := s.objects.Put(ctx, io.TeeReader(r, hasher))
	if err != nil {
		return Branch{}, err
	}
	committed := false
	defer func() {
		if !committed {
			objectstore.CleanupPutObjects(s.objects, extents)
		}
	}()

	var size int64
	for _, ext := range extents {
		size += ext.Length
	}
	contentHash := hex.EncodeToString(hasher.Sum(nil))
	now := time.Now().UTC().UnixNano()
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]

	outBranch, freedKeys, err := s.mutateBranch(ctx, volID, branch, opts.MountID, now, true, func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error) {
		cache := make(map[string]treeNode)
		chain, createdDepth, err := loadOrCreateDirChain(ctx, q, workRoot, dirs, opts.MkdirParents, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		leafEntries := chain[len(dirs)].Entries
		mode := opts.Mode
		var uid, gid uint32
		if idx, found := findEntry(leafEntries, name); found {
			existing := leafEntries[idx]
			if existing.Kind == KindDir {
				return treeNode{}, nil, false, fmt.Errorf("%w: path is a directory", ErrInvalidInput)
			}
			if mode == 0 {
				mode = existing.Mode
			}
			uid, gid = existing.UID, existing.GID
		} else if mode == 0 {
			mode = defaultFileMode
		}

		newEntries := setEntry(leafEntries, Entry{
			Name:        name,
			Kind:        KindRegular,
			Mode:        mode,
			UID:         uid,
			GID:         gid,
			Size:        size,
			MtimeNs:     now,
			CtimeNs:     now,
			ContentHash: contentHash,
			Extents:     extents,
		})
		newRoot, newNodes, err := rebuildPath(ctx, q, chain, dirs, createdDepth, newEntries, now, cache)
		return newRoot, newNodes, true, err
	})
	if err != nil {
		return Branch{}, err
	}
	committed = true
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return Branch{}, err
	}
	return outBranch, nil
}

func (s *Store) DeletePath(ctx context.Context, volID VolumeID, branch, p string, opts DeletePathOptions) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Branch{}, err
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Branch{}, err
	}
	if clean == "/" {
		return Branch{}, fmt.Errorf("%w: cannot delete root", ErrInvalidInput)
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	now := time.Now().UTC().UnixNano()

	outBranch, freedKeys, err := s.mutateBranch(ctx, volID, branch, opts.MountID, now, false, func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error) {
		cache := make(map[string]treeNode)
		chain, _, err := loadOrCreateDirChain(ctx, q, workRoot, dirs, false, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		parent := chain[len(dirs)]
		idx, found := findEntry(parent.Entries, name)
		if !found {
			return treeNode{}, nil, false, ErrNotFound
		}
		target := parent.Entries[idx]
		if opts.OnlyDir && target.Kind != KindDir {
			return treeNode{}, nil, false, fmt.Errorf("%w: not a directory", ErrInvalidInput)
		}
		if opts.OnlyFile && target.Kind == KindDir {
			return treeNode{}, nil, false, fmt.Errorf("%w: is a directory", ErrInvalidInput)
		}
		if target.Kind == KindDir && !opts.Recursive {
			child, err := loadTreeNode(ctx, q, target.NodeHash, cache)
			if err != nil {
				return treeNode{}, nil, false, err
			}
			if len(child.Entries) > 0 {
				return treeNode{}, nil, false, fmt.Errorf("%w: directory not empty", ErrConflict)
			}
		}

		newEntries := slices.Delete(slices.Clone(parent.Entries), idx, idx+1)
		newRoot, newNodes, err := rebuildPath(ctx, q, chain, dirs, len(dirs)+1, newEntries, now, cache)
		return newRoot, newNodes, true, err
	})
	if err != nil {
		return Branch{}, err
	}
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return Branch{}, err
	}
	return outBranch, nil
}

func (s *Store) Mkdir(ctx context.Context, volID VolumeID, branch, p string, mode uint32, mountID MountID) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Attr{}, err
	}
	if mode > maxFileMode {
		return Attr{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, mode)
	}
	if mode == 0 {
		mode = defaultDirMode
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	if clean == "/" {
		return Attr{}, ErrAlreadyExists
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	now := time.Now().UTC().UnixNano()
	entry := Entry{
		Name:     name,
		Kind:     KindDir,
		Mode:     mode,
		MtimeNs:  now,
		CtimeNs:  now,
		NodeHash: emptyTreeNode.Hash,
	}
	_, freedKeys, err := s.mutateBranch(ctx, volID, branch, mountID, now, true, func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error) {
		cache := map[string]treeNode{emptyTreeNode.Hash: emptyTreeNode}
		chain, _, err := loadOrCreateDirChain(ctx, q, workRoot, dirs, false, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		parent := chain[len(dirs)]
		if _, found := findEntry(parent.Entries, name); found {
			return treeNode{}, nil, false, ErrAlreadyExists
		}
		newRoot, newNodes, err := rebuildPath(ctx, q, chain, dirs, len(dirs)+1, setEntry(parent.Entries, entry), now, cache)
		if err == nil {
			newNodes[emptyTreeNode.Hash] = emptyTreeNode
		}
		return newRoot, newNodes, true, err
	})
	if err != nil {
		return Attr{}, err
	}
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return Attr{}, err
	}
	return attrFromEntry(entry), nil
}

func (s *Store) Symlink(ctx context.Context, volID VolumeID, branch, p, target string, mountID MountID) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Attr{}, err
	}
	if target == "" || !utf8.ValidString(target) || strings.IndexByte(target, 0) >= 0 {
		return Attr{}, fmt.Errorf("%w: invalid symlink target", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	if clean == "/" {
		return Attr{}, ErrAlreadyExists
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	now := time.Now().UTC().UnixNano()
	entry := Entry{
		Name:          name,
		Kind:          KindSymlink,
		Mode:          0o777,
		Size:          int64(len(target)),
		MtimeNs:       now,
		CtimeNs:       now,
		SymlinkTarget: target,
	}
	_, freedKeys, err := s.mutateBranch(ctx, volID, branch, mountID, now, true, func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error) {
		cache := make(map[string]treeNode)
		chain, _, err := loadOrCreateDirChain(ctx, q, workRoot, dirs, false, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		parent := chain[len(dirs)]
		if _, found := findEntry(parent.Entries, name); found {
			return treeNode{}, nil, false, ErrAlreadyExists
		}
		newRoot, newNodes, err := rebuildPath(ctx, q, chain, dirs, len(dirs)+1, setEntry(parent.Entries, entry), now, cache)
		return newRoot, newNodes, true, err
	})
	if err != nil {
		return Attr{}, err
	}
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return Attr{}, err
	}
	return attrFromEntry(entry), nil
}

func (s *Store) Rename(ctx context.Context, volID VolumeID, branch, oldPath, newPath string, mountID MountID) error {
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateRefName(branch); err != nil {
		return err
	}
	cleanOld, oldSegs, err := normalizePath(oldPath)
	if err != nil {
		return err
	}
	cleanNew, newSegs, err := normalizePath(newPath)
	if err != nil {
		return err
	}
	if cleanOld == "/" || cleanNew == "/" {
		return fmt.Errorf("%w: cannot rename root", ErrInvalidInput)
	}
	if strings.HasPrefix(cleanNew, cleanOld+"/") {
		return fmt.Errorf("%w: cannot move directory into its own descendant", ErrInvalidInput)
	}
	now := time.Now().UTC().UnixNano()
	_, freedKeys, err := s.mutateBranch(ctx, volID, branch, mountID, now, false, func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error) {
		cache := make(map[string]treeNode)
		oldDirs, oldName := oldSegs[:len(oldSegs)-1], oldSegs[len(oldSegs)-1]
		newDirs, newName := newSegs[:len(newSegs)-1], newSegs[len(newSegs)-1]

		oldChain, _, err := loadOrCreateDirChain(ctx, q, workRoot, oldDirs, false, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		newChain, _, err := loadOrCreateDirChain(ctx, q, workRoot, newDirs, false, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		srcIdx, found := findEntry(oldChain[len(oldDirs)].Entries, oldName)
		if !found {
			return treeNode{}, nil, false, ErrNotFound
		}
		if cleanOld == cleanNew {
			return treeNode{}, nil, false, nil
		}
		src := oldChain[len(oldDirs)].Entries[srcIdx]
		if dstIdx, dstFound := findEntry(newChain[len(newDirs)].Entries, newName); dstFound {
			dst := newChain[len(newDirs)].Entries[dstIdx]
			if src.Kind == KindDir {
				if dst.Kind != KindDir {
					return treeNode{}, nil, false, fmt.Errorf("%w: cannot overwrite non-directory with directory", ErrInvalidInput)
				}
				dstNode, err := loadTreeNode(ctx, q, dst.NodeHash, cache)
				if err != nil {
					return treeNode{}, nil, false, err
				}
				if len(dstNode.Entries) > 0 {
					return treeNode{}, nil, false, fmt.Errorf("%w: target directory not empty", ErrConflict)
				}
			} else if dst.Kind == KindDir {
				return treeNode{}, nil, false, fmt.Errorf("%w: cannot overwrite directory with non-directory", ErrInvalidInput)
			}
		}

		dirEntries := make(map[string][]Entry)
		for _, pair := range []struct {
			segs  []string
			chain []treeNode
		}{{oldDirs, oldChain}, {newDirs, newChain}} {
			cur := "/"
			dirEntries[cur] = slices.Clone(pair.chain[0].Entries)
			for i, seg := range pair.segs {
				cur = joinPath(cur, seg)
				dirEntries[cur] = slices.Clone(pair.chain[i+1].Entries)
			}
		}

		oldParentPath := "/" + strings.Join(oldDirs, "/")
		newParentPath := "/" + strings.Join(newDirs, "/")
		rmIdx, _ := findEntry(dirEntries[oldParentPath], oldName)
		dirEntries[oldParentPath] = slices.Delete(dirEntries[oldParentPath], rmIdx, rmIdx+1)
		moved := src
		moved.Name = newName
		moved.CtimeNs = now
		dirEntries[newParentPath] = setEntry(dirEntries[newParentPath], moved)

		paths := slices.Collect(maps.Keys(dirEntries))
		slices.SortFunc(paths, func(a, b string) int {
			da, db := strings.Count(a, "/"), strings.Count(b, "/")
			if a == "/" {
				da = 0
			}
			if b == "/" {
				db = 0
			}
			if da != db {
				return cmp.Compare(db, da)
			}
			return cmp.Compare(a, b)
		})

		newNodes := make(map[string]treeNode, len(paths))
		var newRoot treeNode
		for _, dp := range paths {
			entries := dirEntries[dp]
			if err := loadChildNodes(ctx, q, entries, cache); err != nil {
				return treeNode{}, nil, false, err
			}
			node, err := buildTreeNode(entries, cache)
			if err != nil {
				return treeNode{}, nil, false, err
			}
			cache[node.Hash] = node
			newNodes[node.Hash] = node
			if dp == "/" {
				newRoot = node
				continue
			}
			pDir, base := path.Dir(dp), path.Base(dp)
			pEntries := dirEntries[pDir]
			if idx, ok := findEntry(pEntries, base); ok {
				e := pEntries[idx]
				e.NodeHash = node.Hash
				e.MtimeNs = now
				e.CtimeNs = now
				dirEntries[pDir] = setEntry(pEntries, e)
			}
		}
		return newRoot, newNodes, true, nil
	})
	if err != nil {
		return err
	}
	return s.deleteObjects(ctx, freedKeys)
}

func (s *Store) SetAttr(ctx context.Context, volID VolumeID, branch, p string, opts SetAttrOptions) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Attr{}, err
	}
	if opts.Mode != nil && *opts.Mode > maxFileMode {
		return Attr{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, *opts.Mode)
	}
	if opts.Size != nil && *opts.Size < 0 {
		return Attr{}, fmt.Errorf("%w: negative size", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	if clean == "/" {
		return Attr{Kind: KindDir, Mode: defaultDirMode}, nil
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	now := time.Now().UTC().UnixNano()

	var updatedEntry Entry
	_, freedKeys, err := s.mutateBranch(ctx, volID, branch, opts.MountID, now, false, func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error) {
		cache := make(map[string]treeNode)
		chain, _, err := loadOrCreateDirChain(ctx, q, workRoot, dirs, false, cache)
		if err != nil {
			return treeNode{}, nil, false, err
		}
		parent := chain[len(dirs)]
		idx, found := findEntry(parent.Entries, name)
		if !found {
			return treeNode{}, nil, false, ErrNotFound
		}
		entry := parent.Entries[idx]
		if opts.Mode != nil {
			entry.Mode = *opts.Mode
		}
		if opts.UID != nil {
			entry.UID = *opts.UID
		}
		if opts.GID != nil {
			entry.GID = *opts.GID
		}
		if opts.Size != nil {
			if entry.Kind != KindRegular {
				return treeNode{}, nil, false, fmt.Errorf("%w: cannot truncate non-regular file", ErrInvalidInput)
			}
			newSize := *opts.Size
			if newSize > entry.Size {
				return treeNode{}, nil, false, fmt.Errorf("%w: SetAttr truncate cannot extend file", ErrInvalidInput)
			}
			if newSize == 0 {
				entry.Size = 0
				entry.Extents = nil
				entry.ContentHash = emptySHA256
				entry.MtimeNs = now
			} else if newSize < entry.Size {
				var trimmed []objectstore.Extent
				var acc int64
				for _, ext := range entry.Extents {
					if acc >= newSize {
						break
					}
					take := min(ext.Length, newSize-acc)
					trimmed = append(trimmed, objectstore.Extent{Key: ext.Key, Offset: ext.Offset, Length: take})
					acc += take
				}
				data, err := readExtentsRange(ctx, s.objects, trimmed, 0, newSize)
				if err != nil {
					return treeNode{}, nil, false, err
				}
				sum := sha256.Sum256(data)
				entry.Size = newSize
				entry.Extents = trimmed
				entry.ContentHash = hex.EncodeToString(sum[:])
				entry.MtimeNs = now
			}
		}
		if opts.Mtime != nil {
			entry.MtimeNs = opts.Mtime.UTC().UnixNano()
		}
		entry.CtimeNs = now
		updatedEntry = entry

		newRoot, newNodes, err := rebuildPath(ctx, q, chain, dirs, len(dirs)+1, setEntry(parent.Entries, entry), now, cache)
		return newRoot, newNodes, true, err
	})
	if err != nil {
		return Attr{}, err
	}
	if err := s.deleteObjects(ctx, freedKeys); err != nil {
		return Attr{}, err
	}
	return attrFromEntry(updatedEntry), nil
}

func (s *Store) mutateBranch(
	ctx context.Context,
	volID VolumeID,
	branch string,
	mountID MountID,
	now int64,
	enforceQuota bool,
	fn func(q *sqlcgen.Queries, workRoot string) (treeNode, map[string]treeNode, bool, error),
) (Branch, []string, error) {
	var (
		outBranch Branch
		freedKeys []string
	)
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		vol, err := q.GetVolumeForShare(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if err := assertWriter(ctx, q, volID, branch, mountID, now); err != nil {
			return err
		}
		b, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		newRoot, newNodes, changed, err := fn(q, b.WorkRootHash)
		if err != nil || !changed {
			return err
		}
		if enforceQuota {
			if err := checkQuota(vol.MaxBytes, vol.MaxFiles, newRoot.SubtreeBytes, newRoot.SubtreeFiles); err != nil {
				return err
			}
		}
		if err := upsertTree(ctx, q, newRoot.Hash, newNodes); err != nil {
			return err
		}
		updated, err := q.UpdateBranchWorkRoot(ctx, sqlcgen.UpdateBranchWorkRootParams{
			VolumeID:     string(volID),
			Name:         branch,
			WorkRootHash: newRoot.Hash,
			UpdatedAtNs:  now,
		})
		if err != nil {
			return err
		}
		freedKeys, err = decTreeNodes(ctx, q, []string{b.WorkRootHash})
		if err != nil {
			return err
		}
		commitRow, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(volID),
			ID:       updated.CommitID,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		outBranch = Branch{
			VolumeID:  VolumeID(updated.VolumeID),
			Name:      updated.Name,
			CommitID:  CommitID(updated.CommitID),
			Dirty:     updated.WorkRootHash != commitRow.RootHash,
			Usage:     Usage{Bytes: newRoot.SubtreeBytes, Files: newRoot.SubtreeFiles},
			CreatedAt: time.Unix(0, updated.CreatedAtNs).UTC(),
			UpdatedAt: time.Unix(0, updated.UpdatedAtNs).UTC(),
		}
		return nil
	}); err != nil {
		return Branch{}, nil, err
	}
	return outBranch, freedKeys, nil
}

func normalizePath(raw string) (string, []string, error) {
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return "", nil, fmt.Errorf("%w: invalid path", ErrInvalidInput)
	}
	clean := path.Clean("/" + raw)
	if clean == "/" {
		return "/", nil, nil
	}
	segs := strings.Split(clean[1:], "/")
	for _, seg := range segs {
		if len(seg) > 255 {
			return "", nil, fmt.Errorf("%w: invalid path segment %q", ErrInvalidInput, seg)
		}
	}
	return clean, segs, nil
}

func lookupPath(ctx context.Context, q *sqlcgen.Queries, rootHash string, segs []string, cache map[string]treeNode) (Entry, error) {
	curHash := rootHash
	for i, seg := range segs {
		node, err := loadTreeNode(ctx, q, curHash, cache)
		if err != nil {
			return Entry{}, err
		}
		idx, found := findEntry(node.Entries, seg)
		if !found {
			return Entry{}, ErrNotFound
		}
		e := node.Entries[idx]
		if i == len(segs)-1 {
			return e, nil
		}
		if e.Kind != KindDir {
			return Entry{}, fmt.Errorf("%w: not a directory", ErrInvalidInput)
		}
		curHash = e.NodeHash
	}
	return Entry{}, ErrNotFound
}

func loadOrCreateDirChain(ctx context.Context, q *sqlcgen.Queries, rootHash string, dirs []string, createMissing bool, cache map[string]treeNode) ([]treeNode, int, error) {
	chain := make([]treeNode, len(dirs)+1)
	root, err := loadTreeNode(ctx, q, rootHash, cache)
	if err != nil {
		return nil, 0, err
	}
	chain[0] = root
	createdDepth := len(dirs) + 1
	for i, dir := range dirs {
		if createdDepth <= i {
			chain[i+1] = emptyTreeNode
			continue
		}
		idx, found := findEntry(chain[i].Entries, dir)
		if !found {
			if !createMissing {
				return nil, 0, ErrNotFound
			}
			createdDepth = i + 1
			chain[i+1] = emptyTreeNode
			continue
		}
		e := chain[i].Entries[idx]
		if e.Kind != KindDir {
			return nil, 0, fmt.Errorf("%w: not a directory", ErrInvalidInput)
		}
		child, err := loadTreeNode(ctx, q, e.NodeHash, cache)
		if err != nil {
			return nil, 0, err
		}
		chain[i+1] = child
	}
	return chain, createdDepth, nil
}

func rebuildPath(ctx context.Context, q *sqlcgen.Queries, chain []treeNode, dirs []string, createdDepth int, leafEntries []Entry, now int64, cache map[string]treeNode) (treeNode, map[string]treeNode, error) {
	newNodes := make(map[string]treeNode, len(dirs)+1)
	if err := loadChildNodes(ctx, q, leafEntries, cache); err != nil {
		return treeNode{}, nil, err
	}
	cur, err := buildTreeNode(leafEntries, cache)
	if err != nil {
		return treeNode{}, nil, err
	}
	cache[cur.Hash] = cur
	newNodes[cur.Hash] = cur

	for i := len(dirs) - 1; i >= 0; i-- {
		parentEntries := chain[i].Entries
		dirName := dirs[i]
		var dirEntry Entry
		if i+1 >= createdDepth {
			dirEntry = Entry{
				Name:     dirName,
				Kind:     KindDir,
				Mode:     defaultDirMode,
				MtimeNs:  now,
				CtimeNs:  now,
				NodeHash: cur.Hash,
			}
		} else {
			idx, _ := findEntry(parentEntries, dirName)
			dirEntry = parentEntries[idx]
			dirEntry.NodeHash = cur.Hash
			dirEntry.MtimeNs = now
			dirEntry.CtimeNs = now
		}
		updated := setEntry(parentEntries, dirEntry)
		if err := loadChildNodes(ctx, q, updated, cache); err != nil {
			return treeNode{}, nil, err
		}
		cur, err = buildTreeNode(updated, cache)
		if err != nil {
			return treeNode{}, nil, err
		}
		cache[cur.Hash] = cur
		newNodes[cur.Hash] = cur
	}
	return cur, newNodes, nil
}

func attrFromEntry(e Entry) Attr {
	return Attr{
		Kind:          e.Kind,
		Mode:          e.Mode,
		UID:           e.UID,
		GID:           e.GID,
		Size:          e.Size,
		Mtime:         time.Unix(0, e.MtimeNs).UTC(),
		Ctime:         time.Unix(0, e.CtimeNs).UTC(),
		SymlinkTarget: e.SymlinkTarget,
		ContentHash:   e.ContentHash,
	}
}

func readExtentsRange(ctx context.Context, objects objectstore.Reader, extents []objectstore.Extent, off, length int64) ([]byte, error) {
	buf := make([]byte, length)
	var fileOff, written int64
	for _, ext := range extents {
		extEnd := fileOff + ext.Length
		if extEnd <= off {
			fileOff = extEnd
			continue
		}
		if written >= length {
			break
		}
		startInExt := max(off+written-fileOff, 0)
		take := min(ext.Length-startInExt, length-written)
		if _, err := objectstore.ReadExact(ctx, objects, ext.Key, buf[written:written+take], ext.Offset+startInExt); err != nil {
			if errors.Is(err, objectstore.ErrIntegrityMismatch) {
				return nil, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
			}
			return nil, err
		}
		written += take
		fileOff = extEnd
	}
	return buf[:written], nil
}
