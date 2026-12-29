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

	"github.com/starsrc/bowl/internal/volume/fstree"
)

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
		ctx:    ctx,
		trees:  e.trees,
		treeID: e.TreeID,
		ino:    entry.Attr.Ino,
		size:   entry.Attr.Size,
	}, nil
}

type exportFileReader struct {
	ctx    context.Context
	trees  treeStore
	treeID TreeID
	ino    fstree.Ino
	size   int64
	off    int64
	closed bool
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
	if rem := r.size - r.off; int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := r.trees.ReadAt(r.ctx, r.treeID, r.ino, p, r.off)
	r.off += int64(n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return n, io.EOF
		}
		return n, mapTreeErr(err)
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (r *exportFileReader) Close() error {
	r.closed = true
	return nil
}
