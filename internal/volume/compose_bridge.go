package volume

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

const (
	materializeOpBatchSize    = 512
	materializeSmallFileLimit = 2 << 20
	materializeDataBatchBytes = 16 << 20
)

type EntryMeta struct {
	Mode   uint32
	UID    uint32
	GID    uint32
	Rdev   uint64
	Atime  *time.Time
	Mtime  *time.Time
	Ctime  *time.Time
	Xattrs map[string][]byte
}

func (m EntryMeta) toCreateMeta() fstree.CreateMeta {
	return fstree.CreateMeta{
		Mode:  m.Mode,
		UID:   m.UID,
		GID:   m.GID,
		Rdev:  m.Rdev,
		Atime: m.Atime,
		Mtime: m.Mtime,
		Ctime: m.Ctime,
	}
}

func (m EntryMeta) hasExplicitTimestamps() bool {
	return m.Atime != nil || m.Mtime != nil || m.Ctime != nil
}

type matNode struct {
	ino      fstree.Ino
	tempID   uint32
	kind     EntryKind
	attr     Attr
	deleted  bool
	isNewDir bool
}

func (n *matNode) batchRef() fstree.BatchIno {
	if n.tempID != 0 {
		return fstree.BatchIno{TempID: n.tempID}
	}
	return fstree.BatchIno{Ino: n.ino}
}

type pendingFileWrite struct {
	node *matNode
	data []byte
	meta EntryMeta
}

type TreeMaterializer struct {
	trees         treeStore
	treeID        TreeID
	hasBase       bool
	known         map[string]*matNode
	ops           []fstree.TreeOp
	tempNodes     map[uint32]*matNode
	nextTempID    uint32
	pendingWrites []pendingFileWrite
	bufferedBytes int64
}

func newTreeMaterializer(trees treeStore, treeID TreeID, hasBase bool) *TreeMaterializer {
	root := &matNode{
		ino:      fstree.RootIno,
		kind:     EntryKindDir,
		attr:     Attr{Ino: fstree.RootIno, Kind: EntryKindDir, Mode: defaultDirMode, Nlink: 2},
		isNewDir: !hasBase,
	}
	return &TreeMaterializer{
		trees:     trees,
		treeID:    treeID,
		hasBase:   hasBase,
		known:     map[string]*matNode{"/": root},
		tempNodes: make(map[uint32]*matNode),
	}
}

func (w *TreeMaterializer) allocTempID(node *matNode) uint32 {
	w.nextTempID++
	node.tempID = w.nextTempID
	w.tempNodes[node.tempID] = node
	return node.tempID
}

func (w *TreeMaterializer) Stat(ctx context.Context, p string) (Attr, bool, error) {
	if ctx == nil {
		return Attr{}, false, ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return Attr{}, false, err
	}
	node, exists, err := w.resolveNode(ctx, cleanPath)
	if err != nil || !exists {
		return Attr{}, false, err
	}
	return node.attr, true, nil
}

func (w *TreeMaterializer) resolveNode(ctx context.Context, cleanPath string) (*matNode, bool, error) {
	if n, ok := w.known[cleanPath]; ok {
		if n.deleted {
			return nil, false, nil
		}
		return n, true, nil
	}
	if !w.hasBase {
		return nil, false, nil
	}
	if cleanPath != "/" {
		parts := strings.Split(cleanPath[1:], "/")
		cur := ""
		for i := 0; i < len(parts)-1; i++ {
			cur += "/" + parts[i]
			if anc, ok := w.known[cur]; ok {
				if anc.deleted || anc.isNewDir || anc.kind != EntryKindDir {
					return nil, false, nil
				}
			}
		}
	}
	attr, err := w.trees.ResolvePath(ctx, w.treeID, cleanPath, false)
	if err != nil {
		if errors.Is(err, fstree.ErrNotFound) || errors.Is(err, fstree.ErrNotDir) {
			w.known[cleanPath] = &matNode{deleted: true}
			return nil, false, nil
		}
		return nil, false, mapTreeErr(err)
	}
	n := &matNode{
		ino:  attr.Ino,
		kind: attr.Kind,
		attr: attr,
	}
	w.known[cleanPath] = n
	return n, true, nil
}

func (w *TreeMaterializer) MkdirAll(ctx context.Context, p string, mode, uid, gid uint32) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if mode == 0 {
		mode = defaultDirMode
	}
	_, err = w.ensureDir(ctx, cleanPath, mode, uid, gid)
	return err
}

func (w *TreeMaterializer) ensureDir(ctx context.Context, cleanPath string, mode, uid, gid uint32) (*matNode, error) {
	if cleanPath == "/" {
		return w.known["/"], nil
	}
	parts := strings.Split(cleanPath[1:], "/")
	parent := w.known["/"]
	cur := ""
	for _, seg := range parts {
		cur += "/" + seg
		node, exists, err := w.resolveNode(ctx, cur)
		if err != nil {
			return nil, err
		}
		if exists {
			if node.kind != EntryKindDir {
				return nil, fmt.Errorf("%w: %s: %w", ErrInvalidInput, cur, fstree.ErrNotDir)
			}
			parent = node
			continue
		}
		node = &matNode{
			kind: EntryKindDir,
			attr: Attr{
				Kind:  EntryKindDir,
				Mode:  mode,
				UID:   uid,
				GID:   gid,
				Nlink: 2,
			},
			isNewDir: true,
		}
		tempID := w.allocTempID(node)
		w.ops = append(w.ops, fstree.TreeOp{
			Kind:         fstree.TreeOpMkdir,
			AssignTempID: tempID,
			Dir:          parent.batchRef(),
			Name:         seg,
			CreateMeta: fstree.CreateMeta{
				Mode: mode,
				UID:  uid,
				GID:  gid,
			},
		})
		w.known[cur] = node
		parent = node
		if err := w.maybeFlush(ctx); err != nil {
			return nil, err
		}
	}
	return parent, nil
}

func (w *TreeMaterializer) ensureParentDir(ctx context.Context, cleanPath string) (*matNode, string, error) {
	if cleanPath == "/" {
		return nil, "", fmt.Errorf("%w: cannot target root path \"/\"", ErrInvalidInput)
	}
	dirPath := path.Dir(cleanPath)
	name := path.Base(cleanPath)
	parent, err := w.ensureDir(ctx, dirPath, defaultDirMode, 0, 0)
	if err != nil {
		return nil, "", err
	}
	return parent, name, nil
}

func (w *TreeMaterializer) queueXattrs(target fstree.BatchIno, xattrs map[string][]byte) {
	if len(xattrs) == 0 {
		return
	}
	names := make([]string, 0, len(xattrs))
	for k := range xattrs {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		w.ops = append(w.ops, fstree.TreeOp{
			Kind:       fstree.TreeOpSetXattr,
			Target:     target,
			XattrName:  k,
			XattrValue: bytes.Clone(xattrs[k]),
		})
	}
}

func (w *TreeMaterializer) Mkdir(ctx context.Context, p string, meta EntryMeta) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if meta.Mode == 0 {
		meta.Mode = defaultDirMode
	}
	if cleanPath == "/" {
		root := w.known["/"]
		mode := meta.Mode
		uid := meta.UID
		gid := meta.GID
		w.ops = append(w.ops, fstree.TreeOp{
			Kind:   fstree.TreeOpSetAttr,
			Target: root.batchRef(),
			SetAttr: fstree.SetAttrInput{
				Mode:  &mode,
				UID:   &uid,
				GID:   &gid,
				Atime: meta.Atime,
				Mtime: meta.Mtime,
				Ctime: meta.Ctime,
			},
		})
		w.queueXattrs(root.batchRef(), meta.Xattrs)
		root.attr.Mode = meta.Mode
		root.attr.UID = meta.UID
		root.attr.GID = meta.GID
		return w.maybeFlush(ctx)
	}

	existing, exists, err := w.resolveNode(ctx, cleanPath)
	if err != nil {
		return err
	}
	if exists {
		if existing.kind != EntryKindDir {
			return fmt.Errorf("%w: %s is not a directory", ErrAlreadyExists, cleanPath)
		}
		mode := meta.Mode
		uid := meta.UID
		gid := meta.GID
		w.ops = append(w.ops, fstree.TreeOp{
			Kind:   fstree.TreeOpSetAttr,
			Target: existing.batchRef(),
			SetAttr: fstree.SetAttrInput{
				Mode:  &mode,
				UID:   &uid,
				GID:   &gid,
				Atime: meta.Atime,
				Mtime: meta.Mtime,
				Ctime: meta.Ctime,
			},
		})
		w.queueXattrs(existing.batchRef(), meta.Xattrs)
		existing.attr.Mode = meta.Mode
		existing.attr.UID = meta.UID
		existing.attr.GID = meta.GID
		return w.maybeFlush(ctx)
	}

	parent, name, err := w.ensureParentDir(ctx, cleanPath)
	if err != nil {
		return err
	}
	node := &matNode{
		kind: EntryKindDir,
		attr: Attr{
			Kind:  EntryKindDir,
			Mode:  meta.Mode,
			UID:   meta.UID,
			GID:   meta.GID,
			Nlink: 2,
		},
		isNewDir: true,
	}
	tempID := w.allocTempID(node)
	w.ops = append(w.ops, fstree.TreeOp{
		Kind:         fstree.TreeOpMkdir,
		AssignTempID: tempID,
		Dir:          parent.batchRef(),
		Name:         name,
		CreateMeta:   meta.toCreateMeta(),
	})
	w.queueXattrs(node.batchRef(), meta.Xattrs)
	w.known[cleanPath] = node
	return w.maybeFlush(ctx)
}

func (w *TreeMaterializer) WriteFile(ctx context.Context, p string, r io.Reader, size int64, meta EntryMeta) error {
	if ctx == nil {
		return ErrNilContext
	}
	if size < 0 {
		return fmt.Errorf("%w: negative file size %d", ErrInvalidInput, size)
	}
	if size > 0 && r == nil {
		return fmt.Errorf("%w: reader must not be nil for non-empty file", ErrInvalidInput)
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if cleanPath == "/" {
		return fmt.Errorf("%w: cannot write file at root path \"/\"", ErrInvalidInput)
	}
	parent, name, err := w.ensureParentDir(ctx, cleanPath)
	if err != nil {
		return err
	}
	existing, exists, err := w.resolveNode(ctx, cleanPath)
	if err != nil {
		return err
	}
	if exists {
		if existing.kind == EntryKindDir {
			return fmt.Errorf("%w: %s is a directory", ErrAlreadyExists, cleanPath)
		}
		if existing.tempID != 0 {
			if err := w.Flush(ctx); err != nil {
				return err
			}
		}
		w.ops = append(w.ops, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink,
			Dir:  parent.batchRef(),
			Name: name,
		})
		delete(w.known, cleanPath)
	}

	node := &matNode{
		kind: EntryKindRegular,
		attr: Attr{
			Kind:  EntryKindRegular,
			Mode:  meta.Mode,
			UID:   meta.UID,
			GID:   meta.GID,
			Nlink: 1,
			Size:  size,
		},
	}
	tempID := w.allocTempID(node)
	w.ops = append(w.ops, fstree.TreeOp{
		Kind:         fstree.TreeOpCreateFile,
		AssignTempID: tempID,
		Dir:          parent.batchRef(),
		Name:         name,
		CreateMeta:   meta.toCreateMeta(),
	})
	w.queueXattrs(node.batchRef(), meta.Xattrs)
	w.known[cleanPath] = node

	if size == 0 {
		return w.maybeFlush(ctx)
	}

	if size <= materializeSmallFileLimit {
		data, err := readExactSize(r, size)
		if err != nil {
			return err
		}
		w.pendingWrites = append(w.pendingWrites, pendingFileWrite{
			node: node,
			data: data,
			meta: meta,
		})
		w.bufferedBytes += size
		return w.maybeFlush(ctx)
	}

	if err := w.Flush(ctx); err != nil {
		return err
	}
	lr := &exactLimitReader{r: r, remain: size}
	if err := w.trees.WriteFilesBatch(ctx, w.treeID, []fstree.FileDataWrite{{
		Ino:     node.ino,
		Offset:  0,
		Size:    size,
		Reader:  lr,
		Replace: true,
	}}); err != nil {
		return mapTreeErr(err)
	}
	if lr.remain != 0 {
		return fmt.Errorf("%w: short read for %s (%d bytes remaining)", ErrInvalidInput, cleanPath, lr.remain)
	}
	node.attr.Size = size
	if meta.hasExplicitTimestamps() {
		if _, err := w.trees.ApplyTreeOpsBatch(ctx, w.treeID, []fstree.TreeOp{{
			Kind:   fstree.TreeOpSetAttr,
			Target: fstree.BatchIno{Ino: node.ino},
			SetAttr: fstree.SetAttrInput{
				Atime: meta.Atime,
				Mtime: meta.Mtime,
				Ctime: meta.Ctime,
			},
		}}, fstree.TreeBatchOptions{}); err != nil {
			return mapTreeErr(err)
		}
	}
	return nil
}

func (w *TreeMaterializer) Symlink(ctx context.Context, p, target string, meta EntryMeta) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if _, exists, err := w.resolveNode(ctx, cleanPath); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: %s already exists", ErrAlreadyExists, cleanPath)
	}
	parent, name, err := w.ensureParentDir(ctx, cleanPath)
	if err != nil {
		return err
	}
	if meta.Mode == 0 {
		meta.Mode = 0o777
	}
	node := &matNode{
		kind: EntryKindSymlink,
		attr: Attr{
			Kind:  EntryKindSymlink,
			Mode:  meta.Mode,
			UID:   meta.UID,
			GID:   meta.GID,
			Nlink: 1,
			Size:  int64(len(target)),
		},
	}
	tempID := w.allocTempID(node)
	w.ops = append(w.ops, fstree.TreeOp{
		Kind:          fstree.TreeOpSymlink,
		AssignTempID:  tempID,
		Dir:           parent.batchRef(),
		Name:          name,
		SymlinkTarget: target,
		CreateMeta:    meta.toCreateMeta(),
	})
	w.queueXattrs(node.batchRef(), meta.Xattrs)
	w.known[cleanPath] = node
	return w.maybeFlush(ctx)
}

func (w *TreeMaterializer) Mknod(ctx context.Context, p string, kind EntryKind, meta EntryMeta) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if _, exists, err := w.resolveNode(ctx, cleanPath); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: %s already exists", ErrAlreadyExists, cleanPath)
	}
	parent, name, err := w.ensureParentDir(ctx, cleanPath)
	if err != nil {
		return err
	}
	node := &matNode{
		kind: kind,
		attr: Attr{
			Kind:  kind,
			Mode:  meta.Mode,
			UID:   meta.UID,
			GID:   meta.GID,
			Rdev:  meta.Rdev,
			Nlink: 1,
		},
	}
	tempID := w.allocTempID(node)
	w.ops = append(w.ops, fstree.TreeOp{
		Kind:         fstree.TreeOpMknod,
		AssignTempID: tempID,
		Dir:          parent.batchRef(),
		Name:         name,
		EntryKind:    kind,
		CreateMeta:   meta.toCreateMeta(),
	})
	w.queueXattrs(node.batchRef(), meta.Xattrs)
	w.known[cleanPath] = node
	return w.maybeFlush(ctx)
}

func (w *TreeMaterializer) Link(ctx context.Context, p, targetPath string) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	cleanTarget, err := normalizePath(targetPath)
	if err != nil {
		return err
	}
	if _, exists, err := w.resolveNode(ctx, cleanPath); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("%w: %s already exists", ErrAlreadyExists, cleanPath)
	}
	targetNode, exists, err := w.resolveNode(ctx, cleanTarget)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("%w: hardlink target %s not found", ErrNotFound, cleanTarget)
	}
	if targetNode.kind == EntryKindDir {
		return fmt.Errorf("%w: hardlink target %s is a directory", ErrInvalidInput, cleanTarget)
	}
	parent, name, err := w.ensureParentDir(ctx, cleanPath)
	if err != nil {
		return err
	}
	w.ops = append(w.ops, fstree.TreeOp{
		Kind:   fstree.TreeOpLink,
		Dir:    parent.batchRef(),
		Name:   name,
		Target: targetNode.batchRef(),
	})
	targetNode.attr.Nlink++
	w.known[cleanPath] = targetNode
	return w.maybeFlush(ctx)
}

func (w *TreeMaterializer) Remove(ctx context.Context, p string) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if cleanPath == "/" {
		return fmt.Errorf("%w: cannot remove root path \"/\"", ErrInvalidInput)
	}
	if err := w.Flush(ctx); err != nil {
		return err
	}
	node, exists, err := w.resolveNode(ctx, cleanPath)
	if err != nil || !exists {
		return err
	}
	parentNode, parentExists, err := w.resolveNode(ctx, path.Dir(cleanPath))
	if err != nil || !parentExists {
		return err
	}
	var ops []fstree.TreeOp
	if node.kind == EntryKindDir {
		if err := w.collectRemoveChildrenOps(ctx, node.ino, &ops); err != nil {
			return err
		}
		ops = append(ops, fstree.TreeOp{
			Kind: fstree.TreeOpRmdir,
			Dir:  fstree.BatchIno{Ino: parentNode.ino},
			Name: path.Base(cleanPath),
		})
	} else {
		ops = append(ops, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink,
			Dir:  fstree.BatchIno{Ino: parentNode.ino},
			Name: path.Base(cleanPath),
		})
	}
	if _, err := w.trees.ApplyTreeOpsBatch(ctx, w.treeID, ops, fstree.TreeBatchOptions{}); err != nil {
		return mapTreeErr(err)
	}
	prefix := cleanPath + "/"
	for k := range w.known {
		if strings.HasPrefix(k, prefix) {
			delete(w.known, k)
		}
	}
	w.known[cleanPath] = &matNode{deleted: true}
	return nil
}

func (w *TreeMaterializer) ClearDir(ctx context.Context, p string) error {
	if ctx == nil {
		return ErrNilContext
	}
	cleanPath, err := normalizePath(p)
	if err != nil {
		return err
	}
	if err := w.Flush(ctx); err != nil {
		return err
	}
	node, exists, err := w.resolveNode(ctx, cleanPath)
	if err != nil || !exists {
		return err
	}
	if node.kind != EntryKindDir {
		return fmt.Errorf("%w: %s: %w", ErrInvalidInput, cleanPath, fstree.ErrNotDir)
	}
	var ops []fstree.TreeOp
	if err := w.collectRemoveChildrenOps(ctx, node.ino, &ops); err != nil {
		return err
	}
	if len(ops) > 0 {
		if _, err := w.trees.ApplyTreeOpsBatch(ctx, w.treeID, ops, fstree.TreeBatchOptions{}); err != nil {
			return mapTreeErr(err)
		}
	}
	prefix := cleanPath + "/"
	if cleanPath == "/" {
		prefix = "/"
	}
	for k := range w.known {
		if k != cleanPath && strings.HasPrefix(k, prefix) {
			delete(w.known, k)
		}
	}
	node.isNewDir = true
	return nil
}

func (w *TreeMaterializer) collectRemoveChildrenOps(ctx context.Context, dirIno fstree.Ino, ops *[]fstree.TreeOp) error {
	entries, err := w.trees.ReadDir(ctx, w.treeID, dirIno)
	if err != nil {
		return mapTreeErr(err)
	}
	for _, entry := range entries {
		if entry.Kind == EntryKindDir {
			if err := w.collectRemoveChildrenOps(ctx, entry.Ino, ops); err != nil {
				return err
			}
			*ops = append(*ops, fstree.TreeOp{
				Kind: fstree.TreeOpRmdir,
				Dir:  fstree.BatchIno{Ino: dirIno},
				Name: entry.Name,
			})
		} else {
			*ops = append(*ops, fstree.TreeOp{
				Kind: fstree.TreeOpUnlink,
				Dir:  fstree.BatchIno{Ino: dirIno},
				Name: entry.Name,
			})
		}
	}
	return nil
}

func (w *TreeMaterializer) maybeFlush(ctx context.Context) error {
	if len(w.ops) >= materializeOpBatchSize || w.bufferedBytes >= materializeDataBatchBytes {
		return w.Flush(ctx)
	}
	return nil
}

func (w *TreeMaterializer) Flush(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	if len(w.ops) > 0 {
		res, err := w.trees.ApplyTreeOpsBatch(ctx, w.treeID, w.ops, fstree.TreeBatchOptions{})
		if err != nil {
			return mapTreeErr(err)
		}
		for tempID, node := range w.tempNodes {
			if ino, ok := res.TempToIno[tempID]; ok {
				node.ino = ino
				node.attr.Ino = ino
			}
			node.tempID = 0
		}
		w.ops = w.ops[:0]
		clear(w.tempNodes)
		w.nextTempID = 0
	}
	if len(w.pendingWrites) > 0 {
		batch := make([]fstree.FileDataWrite, len(w.pendingWrites))
		var postOps []fstree.TreeOp
		for i, pw := range w.pendingWrites {
			batch[i] = fstree.FileDataWrite{
				Ino:     pw.node.ino,
				Offset:  0,
				Size:    int64(len(pw.data)),
				Reader:  bytes.NewReader(pw.data),
				Replace: true,
			}
			if pw.meta.hasExplicitTimestamps() {
				postOps = append(postOps, fstree.TreeOp{
					Kind:   fstree.TreeOpSetAttr,
					Target: fstree.BatchIno{Ino: pw.node.ino},
					SetAttr: fstree.SetAttrInput{
						Atime: pw.meta.Atime,
						Mtime: pw.meta.Mtime,
						Ctime: pw.meta.Ctime,
					},
				})
			}
		}
		if err := w.trees.WriteFilesBatch(ctx, w.treeID, batch); err != nil {
			return mapTreeErr(err)
		}
		for _, pw := range w.pendingWrites {
			pw.node.attr.Size = int64(len(pw.data))
		}
		w.pendingWrites = w.pendingWrites[:0]
		w.bufferedBytes = 0
		if len(postOps) > 0 {
			if _, err := w.trees.ApplyTreeOpsBatch(ctx, w.treeID, postOps, fstree.TreeBatchOptions{}); err != nil {
				return mapTreeErr(err)
			}
		}
	}
	return nil
}

func (s *Store) MaterializeTree(ctx context.Context, baseTreeID TreeID, apply func(w *TreeMaterializer) error) (TreeID, Usage, error) {
	if ctx == nil {
		return "", Usage{}, ErrNilContext
	}
	if apply == nil {
		return "", Usage{}, fmt.Errorf("%w: apply function must not be nil", ErrInvalidInput)
	}
	if baseTreeID != "" {
		if err := fstree.ValidateTreeID(baseTreeID); err != nil {
			return "", Usage{}, fmt.Errorf("%w: base tree id: %w", ErrInvalidInput, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return "", Usage{}, err
	}

	treeMeta, err := s.createInitialTree(ctx, baseTreeID)
	if err != nil {
		return "", Usage{}, mapTreeErr(err)
	}
	committed := false
	defer func() {
		if !committed {
			s.reclaimTreeBestEffort(ctx, treeMeta.ID)
		}
	}()

	w := newTreeMaterializer(s.trees, treeMeta.ID, baseTreeID != "")
	if err := apply(w); err != nil {
		return "", Usage{}, err
	}
	if err := w.Flush(ctx); err != nil {
		return "", Usage{}, err
	}
	if _, err := s.trees.Seal(ctx, treeMeta.ID); err != nil {
		return "", Usage{}, mapTreeErr(err)
	}

	var inodes []fstree.ExportedInode
	if s.queries != nil {
		cacheEntry, _, err := s.buildTreeCache(ctx, layerCacheBuildRequest{
			TreeID:        treeMeta.ID,
			ParentTreeID:  baseTreeID,
			DiskSizeBytes: s.defaultMaxBytes,
		})
		if err != nil {
			return "", Usage{}, mapTreeErr(err)
		}
		inodes, err = s.readRawTree(ctx, cacheEntry.RawMetaExtents)
		if err != nil {
			return "", Usage{}, mapTreeErr(err)
		}
	} else {
		inodes, err = s.trees.ExportTree(ctx, treeMeta.ID)
		if err != nil {
			return "", Usage{}, mapTreeErr(err)
		}
	}

	committed = true
	return treeMeta.ID, usageFromExportedInodes(inodes), nil
}

func (s *Store) ReclaimCachedTree(ctx context.Context, treeID TreeID) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := fstree.ValidateTreeID(treeID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return mapTreeErr(s.reclaimTree(ctx, treeID))
}

func usageFromExportedInodes(inodes []fstree.ExportedInode) Usage {
	var u Usage
	for _, ino := range inodes {
		if ino.Attr.Ino == fstree.RootIno {
			continue
		}
		u.Files++
		if ino.Attr.Kind == EntryKindRegular {
			u.Bytes += ino.Attr.Size
		}
	}
	return u
}

type ExportMode string

const (
	ExportModeWhole   ExportMode = "whole"
	ExportModeSubpath ExportMode = "subpath"
	ExportModeDiff    ExportMode = "diff"
)

type ExportTreeOptions struct {
	Mode    ExportMode
	Subpath string
	BaseRef string
}

type ExportEntry struct {
	Path          string
	Attr          Attr
	SymlinkTarget string
	HardlinkPath  string
	Xattrs        map[string][]byte
	Whiteout      bool
	OpaqueDir     bool
	extents       []fstree.FileExtent
}

type TreeExport struct {
	TreeID  TreeID
	Entries []ExportEntry
	trees   treeStore
}

func (s *Store) ExportTree(ctx context.Context, volID VolumeID, ref string, opts ExportTreeOptions) (*TreeExport, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if err := validateRefInput(ref); err != nil {
		return nil, err
	}
	if err := validateExportTreeOptions(opts); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	targetTreeID, err := s.resolveReadableTree(ctx, volID, ref)
	if err != nil {
		return nil, err
	}
	var baseTreeID TreeID
	if opts.Mode == ExportModeDiff {
		baseTreeID, err = s.resolveReadableTree(ctx, volID, opts.BaseRef)
		if err != nil {
			return nil, err
		}
	}
	return s.exportFromTreeIDs(ctx, targetTreeID, baseTreeID, opts)
}

func validateExportTreeOptions(opts ExportTreeOptions) error {
	switch opts.Mode {
	case ExportModeWhole:
		if opts.Subpath != "" {
			clean, err := normalizePath(opts.Subpath)
			if err != nil {
				return err
			}
			if clean != "/" {
				return fmt.Errorf("%w: whole export does not accept subpath %q", ErrInvalidInput, opts.Subpath)
			}
		}
		return nil
	case ExportModeSubpath:
		if strings.TrimSpace(opts.Subpath) == "" {
			return fmt.Errorf("%w: subpath is required for subpath export", ErrInvalidInput)
		}
		clean, err := normalizePath(opts.Subpath)
		if err != nil {
			return err
		}
		if clean == "/" {
			return fmt.Errorf("%w: subpath export requires a non-root path", ErrInvalidInput)
		}
		return nil
	case ExportModeDiff:
		if err := validateRefInput(opts.BaseRef); err != nil {
			return fmt.Errorf("%w: base ref: %w", ErrInvalidInput, err)
		}
		if opts.Subpath != "" {
			if _, err := normalizePath(opts.Subpath); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("%w: invalid export mode %q", ErrInvalidInput, opts.Mode)
	}
}

func (s *Store) exportFromTreeIDs(ctx context.Context, targetTreeID, baseTreeID TreeID, opts ExportTreeOptions) (*TreeExport, error) {
	inodes, err := s.trees.ExportTree(ctx, targetTreeID)
	if err != nil {
		return nil, mapTreeErr(err)
	}
	byIno := make(map[fstree.Ino]fstree.ExportedInode, len(inodes))
	for _, ino := range inodes {
		byIno[ino.Attr.Ino] = ino
	}

	var entries []ExportEntry
	switch opts.Mode {
	case ExportModeWhole:
		entries = buildWholeExportEntries(byIno)
	case ExportModeSubpath:
		cleanSubpath, err := normalizePath(opts.Subpath)
		if err != nil {
			return nil, err
		}
		entries, err = buildSubpathExportEntries(byIno, cleanSubpath)
		if err != nil {
			return nil, err
		}
	case ExportModeDiff:
		cleanSubpath := "/"
		if opts.Subpath != "" {
			cleanSubpath, err = normalizePath(opts.Subpath)
			if err != nil {
				return nil, err
			}
		}
		diffs, err := s.trees.Diff(ctx, baseTreeID, targetTreeID, cleanSubpath)
		if err != nil {
			return nil, mapTreeErr(err)
		}
		entries = buildDiffExportEntries(byIno, diffs)
	}

	return &TreeExport{
		TreeID:  targetTreeID,
		Entries: entries,
		trees:   s.trees,
	}, nil
}

func buildWholeExportEntries(byIno map[fstree.Ino]fstree.ExportedInode) []ExportEntry {
	root, ok := byIno[fstree.RootIno]
	if !ok {
		return nil
	}
	var out []ExportEntry
	seenIno := make(map[fstree.Ino]string)
	walkExportChildren(byIno, "/", root, seenIno, &out)
	return out
}

func buildSubpathExportEntries(byIno map[fstree.Ino]fstree.ExportedInode, cleanSubpath string) ([]ExportEntry, error) {
	cur, ok := byIno[fstree.RootIno]
	if !ok {
		return nil, ErrNotFound
	}
	parts := strings.Split(cleanSubpath[1:], "/")
	for _, seg := range parts {
		if cur.Attr.Kind != EntryKindDir {
			return nil, ErrNotFound
		}
		var nextIno fstree.Ino
		found := false
		for _, de := range cur.Entries {
			if de.Name == seg {
				nextIno = de.Ino
				found = true
				break
			}
		}
		if !found {
			return nil, ErrNotFound
		}
		next, ok := byIno[nextIno]
		if !ok {
			return nil, ErrNotFound
		}
		cur = next
	}

	var out []ExportEntry
	seenIno := make(map[fstree.Ino]string)
	out = append(out, makeExportEntry(cleanSubpath, cur, seenIno))
	if cur.Attr.Kind == EntryKindDir {
		walkExportChildren(byIno, cleanSubpath, cur, seenIno, &out)
	}
	return out, nil
}

func walkExportChildren(byIno map[fstree.Ino]fstree.ExportedInode, dirPath string, dir fstree.ExportedInode, seenIno map[fstree.Ino]string, out *[]ExportEntry) {
	children := slices.Clone(dir.Entries)
	slices.SortFunc(children, func(a, b fstree.DirEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	for _, de := range children {
		child, ok := byIno[de.Ino]
		if !ok {
			continue
		}
		childPath := path.Join(dirPath, de.Name)
		*out = append(*out, makeExportEntry(childPath, child, seenIno))
		if child.Attr.Kind == EntryKindDir {
			walkExportChildren(byIno, childPath, child, seenIno, out)
		}
	}
}

func buildDiffExportEntries(byIno map[fstree.Ino]fstree.ExportedInode, diffs []DiffEntry) []ExportEntry {
	if len(diffs) == 0 {
		return nil
	}
	sorted := slices.Clone(diffs)
	slices.SortFunc(sorted, func(a, b DiffEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})

	removedDirs := make(map[string]struct{})
	for _, d := range sorted {
		if d.OldKind == EntryKindDir && (d.Kind == DiffDeleted || (d.Kind == DiffModified && d.NewKind != 0 && d.NewKind != EntryKindDir)) {
			removedDirs[d.Path] = struct{}{}
		}
	}

	targetByPath := indexInodesByPath(byIno)
	seenIno := make(map[fstree.Ino]string)
	var out []ExportEntry
	for _, d := range sorted {
		if d.Kind == DiffDeleted {
			if hasDeletedAncestor(d.Path, removedDirs) {
				continue
			}
			out = append(out, ExportEntry{
				Path:     d.Path,
				Whiteout: true,
			})
			continue
		}
		ino, ok := targetByPath[d.Path]
		if !ok {
			continue
		}
		if d.Kind == DiffModified && d.OldKind != 0 && d.NewKind != 0 && d.OldKind != d.NewKind {
			out = append(out, ExportEntry{
				Path:     d.Path,
				Whiteout: true,
			})
		}
		out = append(out, makeExportEntry(d.Path, ino, seenIno))
	}
	return out
}

func hasDeletedAncestor(p string, deletedDirs map[string]struct{}) bool {
	cur := path.Dir(p)
	for cur != "/" && cur != "." {
		if _, ok := deletedDirs[cur]; ok {
			return true
		}
		cur = path.Dir(cur)
	}
	return false
}

func indexInodesByPath(byIno map[fstree.Ino]fstree.ExportedInode) map[string]fstree.ExportedInode {
	root, ok := byIno[fstree.RootIno]
	if !ok {
		return nil
	}
	result := map[string]fstree.ExportedInode{"/": root}
	var walk func(dirPath string, dir fstree.ExportedInode)
	walk = func(dirPath string, dir fstree.ExportedInode) {
		for _, de := range dir.Entries {
			child, ok := byIno[de.Ino]
			if !ok {
				continue
			}
			childPath := path.Join(dirPath, de.Name)
			result[childPath] = child
			if child.Attr.Kind == EntryKindDir {
				walk(childPath, child)
			}
		}
	}
	walk("/", root)
	return result
}

func makeExportEntry(p string, ino fstree.ExportedInode, seenIno map[fstree.Ino]string) ExportEntry {
	entry := ExportEntry{
		Path:          p,
		Attr:          ino.Attr,
		SymlinkTarget: ino.SymlinkTarget,
	}
	if len(ino.Xattrs) > 0 {
		entry.Xattrs = make(map[string][]byte, len(ino.Xattrs))
		for k, v := range ino.Xattrs {
			entry.Xattrs[k] = bytes.Clone(v)
		}
	}
	if ino.Attr.Kind != EntryKindDir {
		if firstPath, dup := seenIno[ino.Attr.Ino]; dup {
			entry.HardlinkPath = firstPath
			return entry
		}
		seenIno[ino.Attr.Ino] = p
		if ino.Attr.Kind == EntryKindRegular && len(ino.Extents) > 0 {
			entry.extents = slices.Clone(ino.Extents)
			slices.SortFunc(entry.extents, func(a, b fstree.FileExtent) int {
				return cmp.Compare(a.FileOffset, b.FileOffset)
			})
		}
	}
	return entry
}

func (e *TreeExport) OpenFile(ctx context.Context, entry ExportEntry) (io.ReadCloser, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if e == nil || e.trees == nil {
		return nil, fmt.Errorf("%w: tree export is not initialized", ErrInvalidInput)
	}
	if entry.Whiteout || entry.OpaqueDir || entry.HardlinkPath != "" || entry.Attr.Kind != EntryKindRegular {
		return nil, fmt.Errorf("%w: entry %q is not a readable regular file", ErrInvalidInput, entry.Path)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if entry.Attr.Size == 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	return &exportFileReader{
		ctx:     ctx,
		trees:   e.trees,
		extents: entry.extents,
		size:    entry.Attr.Size,
	}, nil
}

type exportFileReader struct {
	ctx     context.Context
	trees   treeStore
	extents []fstree.FileExtent
	size    int64
	off     int64
	idx     int
	closed  bool
}

func (r *exportFileReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.off >= r.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}

	for r.idx < len(r.extents) && r.extents[r.idx].FileOffset+r.extents[r.idx].Length <= r.off {
		r.idx++
	}
	if r.idx >= len(r.extents) || r.off < r.extents[r.idx].FileOffset {
		holeEnd := r.size
		if r.idx < len(r.extents) && r.extents[r.idx].FileOffset < holeEnd {
			holeEnd = r.extents[r.idx].FileOffset
		}
		n := int(min(int64(len(p)), holeEnd-r.off))
		clear(p[:n])
		r.off += int64(n)
		return n, nil
	}

	ext := r.extents[r.idx]
	relOff := r.off - ext.FileOffset
	avail := ext.Length - relOff
	toRead := int(min(int64(len(p)), avail, r.size-r.off))
	n, err := r.trees.ReadExtent(r.ctx, ext, p[:toRead], relOff)
	r.off += int64(n)
	if err != nil {
		return n, mapTreeErr(err)
	}
	return n, nil
}

func (r *exportFileReader) Close() error {
	r.closed = true
	return nil
}

func readExactSize(r io.Reader, size int64) ([]byte, error) {
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: unexpected EOF reading %d bytes: %w", ErrInvalidInput, size, err)
		}
		return nil, err
	}
	return buf, nil
}

type exactLimitReader struct {
	r      io.Reader
	remain int64
}

func (e *exactLimitReader) Read(p []byte) (int, error) {
	if e.remain <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > e.remain {
		p = p[:e.remain]
	}
	n, err := e.r.Read(p)
	e.remain -= int64(n)
	return n, err
}
