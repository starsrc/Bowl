package env

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
)

const maxSymlinkDepth = 40

type memNode struct {
	ino           ext4meta.Ino
	parentIno     ext4meta.Ino
	kind          ext4meta.Kind
	mode          uint32
	uid           uint32
	gid           uint32
	nlink         uint32
	size          int64
	rdev          uint64
	mtime         time.Time
	symlinkTarget string
	xattrs        map[string][]byte
	extents       []ext4meta.FileExtent
	children      map[string]ext4meta.Ino
}

type memFS struct {
	inodes  map[ext4meta.Ino]*memNode
	nextIno ext4meta.Ino
	epoch   time.Time
}

func newMemFS(now time.Time) *memFS {
	root := &memNode{
		ino:       ext4meta.InputRootIno,
		parentIno: ext4meta.InputRootIno,
		kind:      ext4meta.KindDir,
		mode:      0o755,
		nlink:     2,
		mtime:     now,
		children:  make(map[string]ext4meta.Ino),
	}
	return &memFS{
		inodes:  map[ext4meta.Ino]*memNode{ext4meta.InputRootIno: root},
		nextIno: ext4meta.InputRootIno + 1,
		epoch:   now,
	}
}

func (fs *memFS) clone() *memFS {
	inodes := make(map[ext4meta.Ino]*memNode, len(fs.inodes))
	for ino, n := range fs.inodes {
		cp := *n
		cp.xattrs = maps.Clone(n.xattrs)
		cp.children = maps.Clone(n.children)
		inodes[ino] = &cp
	}
	return &memFS{
		inodes:  inodes,
		nextIno: fs.nextIno,
		epoch:   fs.epoch,
	}
}

func (fs *memFS) applyBlobManifest(manifest *blobManifest, kind layer.Kind, sourcePrefix, targetPrefix string, strategy ConflictStrategy) error {
	allowWhiteouts := strategy == StrategyPatch
	allowOverwrite := kind == layer.KindRootfs || strategy == StrategyOverwrite || strategy == StrategyPatch

	for _, entry := range manifest.Entries {
		if entry.Kind != layer.TarEntryWhiteout && entry.Kind != layer.TarEntryOpaqueDir {
			continue
		}
		remapped, _, skip, err := layer.EnforceEntryPolicy(kind, sourcePrefix, targetPrefix, allowWhiteouts, entry.toTarEntry())
		if err != nil {
			return mapLayerErr(err)
		}
		if skip {
			continue
		}
		if entry.Kind == layer.TarEntryWhiteout {
			if remapped != "/" && remapped != "" {
				parent, err := fs.resolve(path.Dir(remapped), true)
				if err != nil {
					return err
				}
				if parent != nil && parent.kind == ext4meta.KindDir {
					fs.unlinkChild(parent, path.Base(remapped))
				}
			}
		} else {
			dirNode, err := fs.ensureDirPath(remapped, allowOverwrite)
			if err != nil {
				return err
			}
			fs.clearDir(dirNode)
		}
	}

	for _, entry := range manifest.Entries {
		if entry.Kind == layer.TarEntryWhiteout || entry.Kind == layer.TarEntryOpaqueDir {
			continue
		}
		if err := fs.applyEntry(entry, kind, sourcePrefix, targetPrefix, allowWhiteouts, allowOverwrite); err != nil {
			return err
		}
	}
	return nil
}

func (fs *memFS) applyEntry(entry blobEntry, kind layer.Kind, sourcePrefix, targetPrefix string, allowWhiteouts, allowOverwrite bool) error {
	remapped, remappedTarget, skip, err := layer.EnforceEntryPolicy(kind, sourcePrefix, targetPrefix, allowWhiteouts, entry.toTarEntry())
	if err != nil {
		return mapLayerErr(err)
	}
	if skip {
		return nil
	}

	mode := entry.Mode & 0o7777
	mtime := fs.epoch
	if entry.ModTimeNs != 0 {
		mtime = time.Unix(0, entry.ModTimeNs).UTC()
	}

	switch entry.Kind {
	case layer.TarEntryDir:
		dir, err := fs.ensureDirPath(remapped, allowOverwrite)
		if err != nil {
			return err
		}
		if dir.ino != ext4meta.InputRootIno {
			dir.mode = mode
			dir.uid = entry.UID
			dir.gid = entry.GID
			dir.mtime = mtime
			dir.xattrs = entry.Xattrs
		}
		return nil

	case layer.TarEntryHardlink:
		if remapped == "/" {
			return fmt.Errorf("%w: hardlink entry cannot replace root", ErrPolicyViolation)
		}
		parent, base, err := fs.ensureParent(remapped, allowOverwrite)
		if err != nil {
			return err
		}
		target, err := fs.resolve(remappedTarget, false)
		if err != nil {
			return err
		}
		if target == nil || target.kind == ext4meta.KindDir {
			return fmt.Errorf("%w: hardlink %q target %q must reference an existing non-directory", ErrPolicyViolation, remapped, remappedTarget)
		}
		if existingIno, exists := parent.children[base]; exists {
			if !allowOverwrite {
				return fmt.Errorf("%w: hardlink %q collides with existing path", ErrConflict, remapped)
			}
			if existingIno == target.ino {
				return nil
			}
			fs.unlinkChild(parent, base)
		}
		parent.children[base] = target.ino
		target.nlink++
		return nil

	default:
		if remapped == "/" {
			return fmt.Errorf("%w: non-directory entry cannot replace root", ErrPolicyViolation)
		}
		parent, base, err := fs.ensureParent(remapped, allowOverwrite)
		if err != nil {
			return err
		}
		if _, exists := parent.children[base]; exists {
			if !allowOverwrite {
				return fmt.Errorf("%w: path %q collides with existing entry", ErrConflict, remapped)
			}
			fs.unlinkChild(parent, base)
		}
		ext4Kind := ext4meta.KindRegular
		switch entry.Kind {
		case layer.TarEntrySymlink:
			ext4Kind = ext4meta.KindSymlink
		case layer.TarEntryFIFO:
			ext4Kind = ext4meta.KindFIFO
		case layer.TarEntryChar:
			ext4Kind = ext4meta.KindChar
		case layer.TarEntryBlock:
			ext4Kind = ext4meta.KindBlock
		}
		node := fs.allocNode(parent.ino, ext4Kind, mode, entry.UID, entry.GID, mtime)
		node.nlink = 1
		node.xattrs = entry.Xattrs
		switch entry.Kind {
		case layer.TarEntryRegular:
			node.size = entry.Size
			node.extents = entry.Extents
		case layer.TarEntrySymlink:
			node.symlinkTarget = entry.LinkTarget
			node.size = int64(len(entry.LinkTarget))
		case layer.TarEntryChar, layer.TarEntryBlock:
			maj := uint64(max(entry.DevMajor, 0))
			min := uint64(max(entry.DevMinor, 0))
			node.rdev = (min & 0xff) | ((maj & 0xfff) << 8) | ((min & ^uint64(0xff)) << 12) | ((maj & ^uint64(0xfff)) << 32)
		}
		parent.children[base] = node.ino
		return nil
	}
}

func (e blobEntry) toTarEntry() layer.TarEntry {
	return layer.TarEntry{
		Path:       e.Path,
		Kind:       e.Kind,
		Mode:       e.Mode,
		LinkTarget: e.LinkTarget,
		Xattrs:     e.Xattrs,
	}
}

func (fs *memFS) allocNode(parentIno ext4meta.Ino, kind ext4meta.Kind, mode, uid, gid uint32, mtime time.Time) *memNode {
	ino := fs.nextIno
	fs.nextIno++
	n := &memNode{
		ino:       ino,
		parentIno: parentIno,
		kind:      kind,
		mode:      mode,
		uid:       uid,
		gid:       gid,
		mtime:     mtime,
	}
	fs.inodes[ino] = n
	return n
}

func splitPathSegs(p string) []string {
	var segs []string
	for seg := range strings.SplitSeq(p, "/") {
		if seg != "" && seg != "." {
			segs = append(segs, seg)
		}
	}
	return segs
}

func (fs *memFS) resolve(p string, followLeaf bool) (*memNode, error) {
	cur := fs.inodes[ext4meta.InputRootIno]
	segs := splitPathSegs(p)
	depth := 0
	for len(segs) > 0 {
		if cur.kind != ext4meta.KindDir {
			return nil, nil
		}
		seg := segs[0]
		segs = segs[1:]
		if seg == ".." {
			cur = fs.inodes[cur.parentIno]
			continue
		}
		childIno, ok := cur.children[seg]
		if !ok {
			return nil, nil
		}
		child := fs.inodes[childIno]
		if child.kind == ext4meta.KindSymlink && (len(segs) > 0 || followLeaf) {
			depth++
			if depth > maxSymlinkDepth {
				return nil, fmt.Errorf("%w: symlink resolution depth exceeded for %q", ErrPolicyViolation, p)
			}
			if child.symlinkTarget == "" {
				return nil, fmt.Errorf("%w: empty symlink target while resolving %q", ErrPolicyViolation, p)
			}
			if strings.HasPrefix(child.symlinkTarget, "/") {
				cur = fs.inodes[ext4meta.InputRootIno]
			}
			segs = append(splitPathSegs(child.symlinkTarget), segs...)
			continue
		}
		cur = child
	}
	return cur, nil
}

func (fs *memFS) ensureParent(p string, allowOverwrite bool) (*memNode, string, error) {
	parent, err := fs.ensureDirPath(path.Dir(p), allowOverwrite)
	if err != nil {
		return nil, "", err
	}
	return parent, path.Base(p), nil
}

func (fs *memFS) ensureDirPath(dirPath string, allowOverwrite bool) (*memNode, error) {
	cur := fs.inodes[ext4meta.InputRootIno]
	segs := splitPathSegs(dirPath)
	depth := 0
	for len(segs) > 0 {
		seg := segs[0]
		segs = segs[1:]
		if seg == ".." {
			cur = fs.inodes[cur.parentIno]
			continue
		}
		if childIno, exists := cur.children[seg]; exists {
			child := fs.inodes[childIno]
			switch child.kind {
			case ext4meta.KindDir:
				cur = child
				continue
			case ext4meta.KindSymlink:
				depth++
				if depth > maxSymlinkDepth {
					return nil, fmt.Errorf("%w: symlink resolution depth exceeded for %q", ErrPolicyViolation, dirPath)
				}
				if child.symlinkTarget == "" {
					return nil, fmt.Errorf("%w: empty symlink target while traversing %q", ErrPolicyViolation, dirPath)
				}
				if strings.HasPrefix(child.symlinkTarget, "/") {
					cur = fs.inodes[ext4meta.InputRootIno]
				}
				segs = append(splitPathSegs(child.symlinkTarget), segs...)
				continue
			default:
				if !allowOverwrite {
					return nil, fmt.Errorf("%w: ancestor %q is not a directory", ErrConflict, dirPath)
				}
				fs.unlinkChild(cur, seg)
			}
		}
		dir := fs.allocNode(cur.ino, ext4meta.KindDir, 0o755, 0, 0, fs.epoch)
		dir.nlink = 2
		dir.children = make(map[string]ext4meta.Ino)
		cur.children[seg] = dir.ino
		cur.nlink++
		cur = dir
	}
	return cur, nil
}

func (fs *memFS) clearDir(dir *memNode) {
	for name := range dir.children {
		fs.unlinkChild(dir, name)
	}
}

func (fs *memFS) unlinkChild(parent *memNode, name string) {
	childIno, ok := parent.children[name]
	if !ok {
		return
	}
	delete(parent.children, name)
	child := fs.inodes[childIno]
	if child.kind == ext4meta.KindDir {
		parent.nlink--
		fs.clearDir(child)
		delete(fs.inodes, childIno)
		return
	}
	if child.nlink > 1 {
		child.nlink--
		return
	}
	delete(fs.inodes, childIno)
}

func (fs *memFS) toInputInodes() []ext4meta.InputInode {
	inos := make([]ext4meta.Ino, 0, len(fs.inodes))
	for ino := range fs.inodes {
		inos = append(inos, ino)
	}
	slices.Sort(inos)

	out := make([]ext4meta.InputInode, 0, len(inos))
	for _, ino := range inos {
		n := fs.inodes[ino]
		inp := ext4meta.InputInode{
			Ino:           n.ino,
			ParentIno:     n.parentIno,
			Kind:          n.kind,
			Mode:          n.mode,
			UID:           n.uid,
			GID:           n.gid,
			Nlink:         n.nlink,
			Size:          n.size,
			Rdev:          n.rdev,
			Atime:         n.mtime,
			Mtime:         n.mtime,
			Ctime:         n.mtime,
			SymlinkTarget: n.symlinkTarget,
			Xattrs:        n.xattrs,
			Extents:       n.extents,
		}
		if n.kind == ext4meta.KindDir && len(n.children) > 0 {
			entries := make([]ext4meta.DirEntry, 0, len(n.children))
			for name, childIno := range n.children {
				entries = append(entries, ext4meta.DirEntry{
					Name: name,
					Ino:  childIno,
					Kind: fs.inodes[childIno].kind,
				})
			}
			slices.SortFunc(entries, func(a, b ext4meta.DirEntry) int {
				return cmp.Compare(a.Name, b.Name)
			})
			inp.Entries = entries
		}
		out = append(out, inp)
	}
	return out
}
