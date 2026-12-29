package env

import (
	"cmp"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/env/ext4meta"
	"github.com/starsrc/bowl/internal/layer"
)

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
	if now.IsZero() {
		now = time.Unix(1, 0).UTC()
	} else {
		now = now.UTC()
	}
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
		inodes: map[ext4meta.Ino]*memNode{
			ext4meta.InputRootIno: root,
		},
		nextIno: ext4meta.InputRootIno + 1,
		epoch:   now,
	}
}

func (fs *memFS) applyBlobManifest(
	manifest *BlobManifest,
	kind layer.Kind,
	sourcePrefix string,
	targetPrefix string,
	strategy layer.ConflictStrategy,
) error {
	if manifest == nil {
		return fmt.Errorf("%w: nil blob manifest", ErrInvalidInput)
	}
	opts := layer.SanitizeOptionsForLayer(kind, sourcePrefix, targetPrefix, strategy)
	allowOverwrite := kind == layer.KindRootfs || strategy == layer.StrategyOverwrite || strategy == layer.StrategyPatch

	for _, entry := range manifest.Entries {
		if err := fs.applyEntry(entry, opts, allowOverwrite); err != nil {
			return err
		}
	}
	return nil
}

func (fs *memFS) applyEntry(entry BlobEntry, opts layer.SanitizeOptions, allowOverwrite bool) error {
	switch entry.Kind {
	case layer.TarEntryWhiteout:
		if !opts.AllowWhiteouts {
			return fmt.Errorf("%w: whiteout entry %q is forbidden for %s layer", ErrPolicyViolation, entry.WhiteoutTarget, opts.Kind)
		}
		remapped, ok := remapPrefix(entry.WhiteoutTarget, opts.SourcePrefix, opts.TargetPrefix)
		if !ok {
			return fmt.Errorf("%w: whiteout target %q escapes prefix %q", ErrPolicyViolation, entry.WhiteoutTarget, opts.SourcePrefix)
		}
		fs.removePath(remapped)
		return nil

	case layer.TarEntryOpaqueDir:
		if !opts.AllowWhiteouts {
			return fmt.Errorf("%w: opaque whiteout %q is forbidden for %s layer", ErrPolicyViolation, entry.OpaqueDir, opts.Kind)
		}
		remapped, ok := remapPrefix(entry.OpaqueDir, opts.SourcePrefix, opts.TargetPrefix)
		if !ok {
			return fmt.Errorf("%w: opaque whiteout %q escapes prefix %q", ErrPolicyViolation, entry.OpaqueDir, opts.SourcePrefix)
		}
		dirNode, err := fs.ensureDirPath(remapped, allowOverwrite)
		if err != nil {
			return err
		}
		fs.clearDir(dirNode)
		return nil
	}

	if opts.SourcePrefix != "/" && isStrictAncestor(entry.Path, opts.SourcePrefix) {
		if entry.Kind != layer.TarEntryDir {
			return fmt.Errorf("%w: non-directory entry %q outside prefix %q", ErrPolicyViolation, entry.Path, opts.SourcePrefix)
		}
		return nil
	}

	remapped, ok := remapPrefix(entry.Path, opts.SourcePrefix, opts.TargetPrefix)
	if !ok {
		return fmt.Errorf("%w: entry %q escapes prefix %q", ErrPolicyViolation, entry.Path, opts.SourcePrefix)
	}

	mode := entry.Mode & 0o7777
	if opts.RejectSetID && (mode&(0o4000|0o2000)) != 0 {
		return fmt.Errorf("%w: entry %q has forbidden setuid/setgid mode %04o", ErrPolicyViolation, entry.Path, mode)
	}
	if opts.RejectDeviceNodes && (entry.Kind == layer.TarEntryChar || entry.Kind == layer.TarEntryBlock) {
		return fmt.Errorf("%w: device node %q is forbidden for %s layer", ErrPolicyViolation, entry.Path, opts.Kind)
	}

	mtime := fs.epoch
	if entry.ModTimeNs != 0 {
		mtime = time.Unix(0, entry.ModTimeNs).UTC()
	}

	switch entry.Kind {
	case layer.TarEntryDir:
		if remapped == "/" {
			return nil
		}
		parent, base, err := fs.ensureParent(remapped, allowOverwrite)
		if err != nil {
			return err
		}
		if existingIno, exists := parent.children[base]; exists {
			existing := fs.inodes[existingIno]
			if existing.kind == ext4meta.KindDir {
				existing.mode = mode
				existing.uid = entry.UID
				existing.gid = entry.GID
				existing.mtime = mtime
				existing.xattrs = cloneXattrs(entry.Xattrs)
				return nil
			}
			if !allowOverwrite {
				return fmt.Errorf("%w: directory %q collides with existing entry", ErrConflict, remapped)
			}
			fs.unlinkChild(parent, base)
		}
		node := fs.allocNode(parent.ino, ext4meta.KindDir, mode, entry.UID, entry.GID, mtime)
		node.nlink = 2
		node.xattrs = cloneXattrs(entry.Xattrs)
		node.children = make(map[string]ext4meta.Ino)
		parent.children[base] = node.ino
		parent.nlink++
		return nil

	case layer.TarEntryHardlink:
		if remapped == "/" {
			return fmt.Errorf("%w: hardlink entry cannot replace root", ErrPolicyViolation)
		}
		remappedTarget, ok := remapPrefix(entry.LinkTarget, opts.SourcePrefix, opts.TargetPrefix)
		if !ok {
			return fmt.Errorf("%w: hardlink target %q on %q escapes prefix %q", ErrPolicyViolation, entry.LinkTarget, entry.Path, opts.SourcePrefix)
		}
		parent, base, err := fs.ensureParent(remapped, allowOverwrite)
		if err != nil {
			return err
		}
		target := fs.lookup(remappedTarget)
		if target == nil || target.kind == ext4meta.KindDir {
			return fmt.Errorf("%w: hardlink %q target %q must reference an existing non-directory", ErrPolicyViolation, remapped, remappedTarget)
		}
		if existingIno, exists := parent.children[base]; exists {
			if existingIno == target.ino {
				if !allowOverwrite {
					return fmt.Errorf("%w: hardlink %q collides with existing path", ErrConflict, remapped)
				}
				return nil
			}
			if !allowOverwrite {
				return fmt.Errorf("%w: hardlink %q collides with existing path", ErrConflict, remapped)
			}
			fs.unlinkChild(parent, base)
		}
		parent.children[base] = target.ino
		target.nlink++
		return nil

	case layer.TarEntryRegular, layer.TarEntrySymlink, layer.TarEntryFIFO, layer.TarEntryChar, layer.TarEntryBlock:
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
		node := fs.allocNode(parent.ino, sanitizedKindToExt4Kind(entry.Kind), mode, entry.UID, entry.GID, mtime)
		node.nlink = 1
		node.xattrs = cloneXattrs(entry.Xattrs)
		switch entry.Kind {
		case layer.TarEntryRegular:
			node.size = entry.Size
			if len(entry.Extents) > 0 {
				node.extents = slices.Clone(entry.Extents)
			}
		case layer.TarEntrySymlink:
			node.symlinkTarget = entry.LinkTarget
			node.size = int64(len(entry.LinkTarget))
		case layer.TarEntryChar, layer.TarEntryBlock:
			node.rdev = makeLinuxRdev(entry.DevMajor, entry.DevMinor)
		}
		parent.children[base] = node.ino
		return nil

	default:
		return fmt.Errorf("%w: unsupported blob entry kind %d on %q", ErrInvalidInput, entry.Kind, entry.Path)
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

func (fs *memFS) lookup(p string) *memNode {
	if p == "/" {
		return fs.inodes[ext4meta.InputRootIno]
	}
	cur := fs.inodes[ext4meta.InputRootIno]
	for seg := range strings.SplitSeq(strings.TrimPrefix(p, "/"), "/") {
		if seg == "" {
			continue
		}
		if cur.kind != ext4meta.KindDir {
			return nil
		}
		childIno, ok := cur.children[seg]
		if !ok {
			return nil
		}
		cur = fs.inodes[childIno]
	}
	return cur
}

func (fs *memFS) ensureParent(p string, allowOverwrite bool) (*memNode, string, error) {
	parentPath := path.Dir(p)
	base := path.Base(p)
	parent, err := fs.ensureDirPath(parentPath, allowOverwrite)
	if err != nil {
		return nil, "", err
	}
	return parent, base, nil
}

func (fs *memFS) ensureDirPath(dirPath string, allowOverwrite bool) (*memNode, error) {
	cur := fs.inodes[ext4meta.InputRootIno]
	if dirPath == "/" || dirPath == "." || dirPath == "" {
		return cur, nil
	}
	curPath := ""
	for seg := range strings.SplitSeq(strings.TrimPrefix(dirPath, "/"), "/") {
		if seg == "" {
			continue
		}
		curPath += "/" + seg
		if childIno, exists := cur.children[seg]; exists {
			child := fs.inodes[childIno]
			if child.kind == ext4meta.KindDir {
				cur = child
				continue
			}
			if !allowOverwrite {
				return nil, fmt.Errorf("%w: ancestor %q is not a directory", ErrConflict, curPath)
			}
			fs.unlinkChild(cur, seg)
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

func (fs *memFS) removePath(p string) {
	if p == "/" || p == "" {
		return
	}
	parent := fs.lookup(path.Dir(p))
	if parent == nil || parent.kind != ext4meta.KindDir {
		return
	}
	fs.unlinkChild(parent, path.Base(p))
}

func (fs *memFS) clearDir(dir *memNode) {
	if dir == nil || dir.kind != ext4meta.KindDir {
		return
	}
	names := make([]string, 0, len(dir.children))
	for name := range dir.children {
		names = append(names, name)
	}
	for _, name := range names {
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
	if child == nil {
		return
	}
	if child.kind == ext4meta.KindDir {
		if parent.nlink > 2 {
			parent.nlink--
		}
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
			Xattrs:        cloneXattrs(n.xattrs),
			Extents:       slices.Clone(n.extents),
		}
		if n.kind == ext4meta.KindDir && len(n.children) > 0 {
			entries := make([]ext4meta.DirEntry, 0, len(n.children))
			for name, childIno := range n.children {
				child := fs.inodes[childIno]
				if child == nil {
					continue
				}
				entries = append(entries, ext4meta.DirEntry{
					Name: name,
					Ino:  childIno,
					Kind: child.kind,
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

func sanitizedKindToExt4Kind(k layer.SanitizedEntryKind) ext4meta.Kind {
	switch k {
	case layer.TarEntryDir:
		return ext4meta.KindDir
	case layer.TarEntrySymlink:
		return ext4meta.KindSymlink
	case layer.TarEntryFIFO:
		return ext4meta.KindFIFO
	case layer.TarEntryChar:
		return ext4meta.KindChar
	case layer.TarEntryBlock:
		return ext4meta.KindBlock
	default:
		return ext4meta.KindRegular
	}
}

func makeLinuxRdev(major, minor int64) uint64 {
	maj := uint64(max(major, 0))
	min := uint64(max(minor, 0))
	return (min & 0xff) |
		((maj & 0xfff) << 8) |
		((min & ^uint64(0xff)) << 12) |
		((maj & ^uint64(0xfff)) << 32)
}

func hasPathPrefix(p, prefix string) bool {
	if prefix == "/" {
		return strings.HasPrefix(p, "/")
	}
	return p == prefix || strings.HasPrefix(p, prefix+"/")
}

func isStrictAncestor(p, target string) bool {
	if p == target {
		return false
	}
	if p == "/" {
		return target != "/"
	}
	return strings.HasPrefix(target, p+"/")
}

func remapPrefix(p, sourcePrefix, targetPrefix string) (string, bool) {
	if !hasPathPrefix(p, sourcePrefix) {
		return "", false
	}
	if sourcePrefix == targetPrefix {
		return p, true
	}
	if sourcePrefix == "/" {
		if p == "/" {
			return targetPrefix, true
		}
		return path.Join(targetPrefix, strings.TrimPrefix(p, "/")), true
	}
	if p == sourcePrefix {
		return targetPrefix, true
	}
	rel := strings.TrimPrefix(p, sourcePrefix+"/")
	if targetPrefix == "/" {
		return "/" + rel, true
	}
	return targetPrefix + "/" + rel, true
}
