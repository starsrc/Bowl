package volume

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

type memInode struct {
	attr          fstree.Attr
	parentIno     fstree.Ino
	symlinkTarget string
	xattrs        map[string][]byte
	data          []byte
	entries       map[string]fstree.Ino
}

type memTree struct {
	id      fstree.TreeID
	sealed  bool
	nextIno fstree.Ino
	inodes  map[fstree.Ino]*memInode
}

type memTreeStore struct {
	mu    sync.Mutex
	seq   int
	trees map[fstree.TreeID]*memTree
}

func newMemTreeStore() *memTreeStore {
	return &memTreeStore{
		trees: make(map[fstree.TreeID]*memTree),
	}
}

func (m *memTreeStore) nextID() fstree.TreeID {
	m.seq++
	return fstree.TreeID(fmt.Sprintf("mem-tree-%d", m.seq))
}

func cloneMemInode(src *memInode) *memInode {
	cp := &memInode{
		attr:          src.attr,
		parentIno:     src.parentIno,
		symlinkTarget: src.symlinkTarget,
		data:          bytes.Clone(src.data),
	}
	if len(src.xattrs) > 0 {
		cp.xattrs = make(map[string][]byte, len(src.xattrs))
		for k, v := range src.xattrs {
			cp.xattrs[k] = bytes.Clone(v)
		}
	}
	if src.entries != nil {
		cp.entries = maps.Clone(src.entries)
	}
	return cp
}

func (m *memTreeStore) Create(ctx context.Context) (fstree.TreeMeta, error) {
	if ctx == nil {
		return fstree.TreeMeta{}, fstree.ErrNilContext
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextID()
	now := time.Now().UTC()
	m.trees[id] = &memTree{
		id:      id,
		nextIno: fstree.RootIno + 1,
		inodes: map[fstree.Ino]*memInode{
			fstree.RootIno: {
				attr: fstree.Attr{
					Ino:   fstree.RootIno,
					Kind:  fstree.KindDir,
					Mode:  0o755,
					Nlink: 2,
					Atime: now,
					Mtime: now,
					Ctime: now,
				},
				parentIno: fstree.RootIno,
				entries:   make(map[string]fstree.Ino),
			},
		},
	}
	return fstree.TreeMeta{ID: id, State: fstree.StateWritable}, nil
}

func (m *memTreeStore) Seal(_ context.Context, id fstree.TreeID) (fstree.TreeMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return fstree.TreeMeta{}, fstree.ErrNotFound
	}
	tr.sealed = true
	now := time.Now().UTC()
	return fstree.TreeMeta{ID: id, State: fstree.StateSealed, SealedAt: &now}, nil
}

func (m *memTreeStore) Clone(_ context.Context, baseID fstree.TreeID) (fstree.TreeMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	base, ok := m.trees[baseID]
	if !ok {
		return fstree.TreeMeta{}, fstree.ErrNotFound
	}
	if !base.sealed {
		return fstree.TreeMeta{}, fstree.ErrNotSealed
	}
	id := m.nextID()
	cloned := &memTree{
		id:      id,
		nextIno: base.nextIno,
		inodes:  make(map[fstree.Ino]*memInode, len(base.inodes)),
	}
	for k, v := range base.inodes {
		cloned.inodes[k] = cloneMemInode(v)
	}
	m.trees[id] = cloned
	return fstree.TreeMeta{ID: id, State: fstree.StateWritable}, nil
}

func (m *memTreeStore) Delete(_ context.Context, id fstree.TreeID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.trees[id]; !ok {
		return fstree.ErrNotFound
	}
	delete(m.trees, id)
	return nil
}

func (m *memTreeStore) ExportTree(_ context.Context, id fstree.TreeID) ([]fstree.ExportedInode, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return nil, fstree.ErrNotFound
	}
	out := make([]fstree.ExportedInode, 0, len(tr.inodes))
	for _, node := range tr.inodes {
		exp := fstree.ExportedInode{
			Attr:          node.attr,
			ParentIno:     node.parentIno,
			SymlinkTarget: node.symlinkTarget,
		}
		if len(node.xattrs) > 0 {
			exp.Xattrs = make(map[string][]byte, len(node.xattrs))
			for k, v := range node.xattrs {
				exp.Xattrs[k] = bytes.Clone(v)
			}
		}
		if node.attr.Kind == fstree.KindDir {
			for name, childIno := range node.entries {
				exp.Entries = append(exp.Entries, fstree.DirEntry{
					Name: name,
					Ino:  childIno,
					Kind: tr.inodes[childIno].attr.Kind,
				})
			}
		}
		out = append(out, exp)
	}
	slices.SortFunc(out, func(a, b fstree.ExportedInode) int {
		return cmp.Compare(a.Attr.Ino, b.Attr.Ino)
	})
	return out, nil
}

func (m *memTreeStore) ReadAt(_ context.Context, id fstree.TreeID, ino fstree.Ino, dst []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return 0, fstree.ErrNotFound
	}
	node, ok := tr.inodes[ino]
	if !ok {
		return 0, fstree.ErrNotFound
	}
	if node.attr.Kind != fstree.KindRegular {
		return 0, fstree.ErrNotRegular
	}
	if off >= node.attr.Size {
		return 0, io.EOF
	}
	avail := node.attr.Size - off
	want := min(int64(len(dst)), avail)
	n := 0
	for i := range int(want) {
		pos := int(off) + i
		if pos < len(node.data) {
			dst[i] = node.data[pos]
		} else {
			dst[i] = 0
		}
		n++
	}
	if int64(len(dst)) > avail {
		return n, io.EOF
	}
	return n, nil
}

func (m *memTreeStore) Diff(_ context.Context, baseID, targetID fstree.TreeID, subpath string) ([]fstree.DiffEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	baseTr, ok := m.trees[baseID]
	if !ok {
		return nil, fstree.ErrNotFound
	}
	targetTr, ok := m.trees[targetID]
	if !ok {
		return nil, fstree.ErrNotFound
	}
	collect := func(tr *memTree) map[string]*memInode {
		res := make(map[string]*memInode)
		var walk func(p string, dir *memInode)
		walk = func(p string, dir *memInode) {
			for name, ino := range dir.entries {
				cp := path.Join(p, name)
				child := tr.inodes[ino]
				res[cp] = child
				if child.attr.Kind == fstree.KindDir {
					walk(cp, child)
				}
			}
		}
		walk("/", tr.inodes[fstree.RootIno])
		return res
	}
	bm := collect(baseTr)
	tm := collect(targetTr)
	cleanScope := path.Clean("/" + subpath)
	inScope := func(p string) bool {
		return cleanScope == "/" || p == cleanScope || strings.HasPrefix(p, cleanScope+"/")
	}
	var out []fstree.DiffEntry
	for p, bNode := range bm {
		if !inScope(p) {
			continue
		}
		tNode, exists := tm[p]
		if !exists {
			out = append(out, fstree.DiffEntry{Path: p, Kind: fstree.DiffDeleted, OldKind: bNode.attr.Kind})
			continue
		}
		if bNode.attr.Kind != tNode.attr.Kind || !bytes.Equal(bNode.data, tNode.data) || bNode.symlinkTarget != tNode.symlinkTarget || bNode.attr.Mode != tNode.attr.Mode {
			out = append(out, fstree.DiffEntry{Path: p, Kind: fstree.DiffModified, OldKind: bNode.attr.Kind, NewKind: tNode.attr.Kind})
		}
	}
	for p, tNode := range tm {
		if !inScope(p) {
			continue
		}
		if _, exists := bm[p]; !exists {
			out = append(out, fstree.DiffEntry{Path: p, Kind: fstree.DiffAdded, NewKind: tNode.attr.Kind})
		}
	}
	slices.SortFunc(out, func(a, b fstree.DiffEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return out, nil
}

func (m *memTreeStore) putEntry(treeID fstree.TreeID, p string, kind fstree.Kind, data []byte, xattrs map[string][]byte) fstree.Ino {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.trees[treeID]
	clean := path.Clean("/" + p)
	parts := strings.Split(clean[1:], "/")
	cur := tr.inodes[fstree.RootIno]
	for _, seg := range parts[:len(parts)-1] {
		nextIno, ok := cur.entries[seg]
		if !ok {
			nextIno = tr.nextIno
			tr.nextIno++
			tr.inodes[nextIno] = &memInode{
				attr:      fstree.Attr{Ino: nextIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2},
				parentIno: cur.attr.Ino,
				entries:   make(map[string]fstree.Ino),
			}
			cur.entries[seg] = nextIno
		}
		cur = tr.inodes[nextIno]
	}
	name := parts[len(parts)-1]
	ino := tr.nextIno
	tr.nextIno++
	node := &memInode{
		attr: fstree.Attr{
			Ino:   ino,
			Kind:  kind,
			Mode:  0o644,
			Nlink: 1,
			Size:  int64(len(data)),
		},
		parentIno: cur.attr.Ino,
		data:      bytes.Clone(data),
		xattrs:    maps.Clone(xattrs),
	}
	if kind == fstree.KindDir {
		node.attr.Mode = 0o755
		node.attr.Nlink = 2
		node.entries = make(map[string]fstree.Ino)
	}
	tr.inodes[ino] = node
	cur.entries[name] = ino
	return ino
}

func (m *memTreeStore) linkEntry(treeID fstree.TreeID, p string, targetIno fstree.Ino) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.trees[treeID]
	clean := path.Clean("/" + p)
	parts := strings.Split(clean[1:], "/")
	cur := tr.inodes[fstree.RootIno]
	for _, seg := range parts[:len(parts)-1] {
		nextIno, ok := cur.entries[seg]
		if !ok {
			nextIno = tr.nextIno
			tr.nextIno++
			tr.inodes[nextIno] = &memInode{
				attr:      fstree.Attr{Ino: nextIno, Kind: fstree.KindDir, Mode: 0o755, Nlink: 2},
				parentIno: cur.attr.Ino,
				entries:   make(map[string]fstree.Ino),
			}
			cur.entries[seg] = nextIno
		}
		cur = tr.inodes[nextIno]
	}
	cur.entries[parts[len(parts)-1]] = targetIno
	tr.inodes[targetIno].attr.Nlink++
}

func (m *memTreeStore) removeEntry(treeID fstree.TreeID, p string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.trees[treeID]
	clean := path.Clean("/" + p)
	parts := strings.Split(clean[1:], "/")
	cur := tr.inodes[fstree.RootIno]
	for _, seg := range parts[:len(parts)-1] {
		cur = tr.inodes[cur.entries[seg]]
	}
	name := parts[len(parts)-1]
	ino := cur.entries[name]
	delete(cur.entries, name)
	var drop func(fstree.Ino)
	drop = func(id fstree.Ino) {
		n := tr.inodes[id]
		if n == nil {
			return
		}
		for _, c := range n.entries {
			drop(c)
		}
		delete(tr.inodes, id)
	}
	drop(ino)
}

func (m *memTreeStore) ResolvePath(context.Context, fstree.TreeID, string, bool) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) Lookup(context.Context, fstree.TreeID, fstree.Ino, string) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) GetAttr(context.Context, fstree.TreeID, fstree.Ino) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) ReadDir(context.Context, fstree.TreeID, fstree.Ino) ([]fstree.DirEntry, error) {
	return nil, errors.New("unused")
}
func (m *memTreeStore) ReadLink(context.Context, fstree.TreeID, fstree.Ino) (string, error) {
	return "", errors.New("unused")
}
func (m *memTreeStore) SetAttr(context.Context, fstree.TreeID, fstree.Ino, fstree.SetAttrInput) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) CreateFile(context.Context, fstree.TreeID, fstree.Ino, string, fstree.CreateMeta) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) Mkdir(context.Context, fstree.TreeID, fstree.Ino, string, fstree.CreateMeta) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) Symlink(context.Context, fstree.TreeID, fstree.Ino, string, string, fstree.CreateMeta) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) Mknod(context.Context, fstree.TreeID, fstree.Ino, string, fstree.Kind, fstree.CreateMeta) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) Link(context.Context, fstree.TreeID, fstree.Ino, string, fstree.Ino) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) Unlink(context.Context, fstree.TreeID, fstree.Ino, string) error {
	return errors.New("unused")
}
func (m *memTreeStore) Rmdir(context.Context, fstree.TreeID, fstree.Ino, string) error {
	return errors.New("unused")
}
func (m *memTreeStore) Rename(context.Context, fstree.TreeID, fstree.Ino, string, fstree.Ino, string) error {
	return errors.New("unused")
}
func (m *memTreeStore) GetXattr(context.Context, fstree.TreeID, fstree.Ino, string) ([]byte, error) {
	return nil, errors.New("unused")
}
func (m *memTreeStore) SetXattr(context.Context, fstree.TreeID, fstree.Ino, string, []byte) error {
	return errors.New("unused")
}
func (m *memTreeStore) RemoveXattr(context.Context, fstree.TreeID, fstree.Ino, string) error {
	return errors.New("unused")
}
func (m *memTreeStore) ListXattr(context.Context, fstree.TreeID, fstree.Ino) ([]string, error) {
	return nil, errors.New("unused")
}
func (m *memTreeStore) WriteFile(context.Context, fstree.TreeID, fstree.Ino, io.Reader) (int64, error) {
	return 0, errors.New("unused")
}
func (m *memTreeStore) WriteFilesBatch(context.Context, fstree.TreeID, []fstree.FileDataWrite) error {
	return errors.New("unused")
}
func (m *memTreeStore) ApplyTreeOpsBatch(context.Context, fstree.TreeID, []fstree.TreeOp, fstree.TreeBatchOptions) (fstree.TreeBatchResult, error) {
	return fstree.TreeBatchResult{}, errors.New("unused")
}

func newStubExportStore() (*Store, *memTreeStore) {
	mem := newMemTreeStore()
	st := &Store{
		trees:           mem,
		defaultMaxBytes: DefaultMaxBytes,
		logger:          slog.New(slog.DiscardHandler),
		now:             time.Now,
	}
	return st, mem
}

func TestExportTreeWholeSubpathDiffAndOpenFile(t *testing.T) {
	st, mem := newStubExportStore()
	ctx := t.Context()

	baseMeta, err := mem.Create(ctx)
	if err != nil {
		t.Fatalf("Create(base) error = %v", err)
	}
	mem.putEntry(baseMeta.ID, "/keep.txt", fstree.KindRegular, []byte("keep"), nil)
	mem.putEntry(baseMeta.ID, "/rm-dir/nested.txt", fstree.KindRegular, []byte("nested"), nil)
	mem.putEntry(baseMeta.ID, "/type-flip/sub.txt", fstree.KindRegular, []byte("sub"), nil)
	sharedIno := mem.putEntry(baseMeta.ID, "/shared-outside.txt", fstree.KindRegular, []byte("shared"), nil)
	mem.linkEntry(baseMeta.ID, "/opt/bowl/tools/demo/a.txt", sharedIno)
	mem.linkEntry(baseMeta.ID, "/opt/bowl/tools/demo/b.txt", sharedIno)
	if _, err := mem.Seal(ctx, baseMeta.ID); err != nil {
		t.Fatalf("Seal(base) error = %v", err)
	}

	targetMeta, err := mem.Clone(ctx, baseMeta.ID)
	if err != nil {
		t.Fatalf("Clone(target) error = %v", err)
	}
	mem.removeEntry(targetMeta.ID, "/rm-dir")
	mem.removeEntry(targetMeta.ID, "/type-flip")
	mem.putEntry(targetMeta.ID, "/type-flip", fstree.KindRegular, []byte("now-file"), nil)
	mem.putEntry(targetMeta.ID, "/added.txt", fstree.KindRegular, []byte("hello"), map[string][]byte{"user.k": []byte("v")})
	if _, err := mem.Seal(ctx, targetMeta.ID); err != nil {
		t.Fatalf("Seal(target) error = %v", err)
	}

	whole, err := st.exportFromTreeIDs(ctx, targetMeta.ID, "", ExportTreeOptions{Mode: ExportModeWhole})
	if err != nil {
		t.Fatalf("exportFromTreeIDs(whole) error = %v", err)
	}
	var wholePaths []string
	var addedEntry ExportEntry
	for _, e := range whole.Entries {
		wholePaths = append(wholePaths, e.Path)
		if e.Path == "/added.txt" {
			addedEntry = e
		}
	}
	if !slices.IsSorted(wholePaths) {
		t.Fatalf("whole export paths not sorted: %v", wholePaths)
	}
	rc, err := whole.OpenFile(ctx, addedEntry)
	if err != nil {
		t.Fatalf("OpenFile(/added.txt) error = %v", err)
	}
	gotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil || string(gotBytes) != "hello" {
		t.Fatalf("OpenFile(/added.txt) = (%q, %v), want (hello, nil)", gotBytes, err)
	}
	if _, err := rc.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Read after Close error = %v, want io.ErrClosedPipe", err)
	}
	if string(addedEntry.Xattrs["user.k"]) != "v" {
		t.Fatalf("addedEntry xattr = %q, want v", addedEntry.Xattrs["user.k"])
	}

	sub, err := st.exportFromTreeIDs(ctx, targetMeta.ID, "", ExportTreeOptions{
		Mode:    ExportModeSubpath,
		Subpath: "/opt/bowl/tools/demo",
	})
	if err != nil {
		t.Fatalf("exportFromTreeIDs(subpath) error = %v", err)
	}
	if len(sub.Entries) != 3 {
		t.Fatalf("subpath entries = %+v, want 3 entries", sub.Entries)
	}
	if sub.Entries[1].Path != "/opt/bowl/tools/demo/a.txt" || sub.Entries[1].HardlinkPath != "" {
		t.Fatalf("first link inside subpath must materialize standalone, got %+v", sub.Entries[1])
	}
	if sub.Entries[2].Path != "/opt/bowl/tools/demo/b.txt" || sub.Entries[2].HardlinkPath != "/opt/bowl/tools/demo/a.txt" {
		t.Fatalf("second link inside subpath must hardlink in-bounds, got %+v", sub.Entries[2])
	}
	rcSub, err := sub.OpenFile(ctx, sub.Entries[1])
	if err != nil {
		t.Fatalf("OpenFile(subpath a.txt) error = %v", err)
	}
	subData, _ := io.ReadAll(rcSub)
	_ = rcSub.Close()
	if string(subData) != "shared" {
		t.Fatalf("subpath a.txt data = %q, want shared", subData)
	}

	diffExp, err := st.exportFromTreeIDs(ctx, targetMeta.ID, baseMeta.ID, ExportTreeOptions{
		Mode:    ExportModeDiff,
		BaseRef: "base",
	})
	if err != nil {
		t.Fatalf("exportFromTreeIDs(diff) error = %v", err)
	}
	var gotDiffSummary []string
	for _, e := range diffExp.Entries {
		if e.Whiteout {
			gotDiffSummary = append(gotDiffSummary, "WH:"+e.Path)
		} else {
			gotDiffSummary = append(gotDiffSummary, "ENTRY:"+e.Path)
		}
	}
	wantDiffSummary := []string{
		"ENTRY:/added.txt",
		"WH:/rm-dir",
		"WH:/type-flip",
		"ENTRY:/type-flip",
	}
	if !slices.Equal(gotDiffSummary, wantDiffSummary) {
		t.Fatalf("diff export = %v, want %v", gotDiffSummary, wantDiffSummary)
	}
}

func TestExportFileReaderViaReadAt(t *testing.T) {
	st, mem := newStubExportStore()
	ctx := t.Context()

	tr, err := mem.Create(ctx)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	payload := []byte{0, 0, 'A', 'A', 'A', 'A', 0, 0, 0, 0, 'B', 'B', 'B', 'B', 0, 0}
	ino := mem.putEntry(tr.ID, "/sparse.bin", fstree.KindRegular, payload, nil)

	exp := &TreeExport{
		TreeID: tr.ID,
		trees:  st.trees,
	}
	entry := ExportEntry{
		Path: "/sparse.bin",
		Attr: Attr{Ino: ino, Kind: EntryKindRegular, Size: int64(len(payload))},
	}
	rc, err := exp.OpenFile(ctx, entry)
	if err != nil {
		t.Fatalf("OpenFile(sparse) error = %v", err)
	}
	var got []byte
	buf := make([]byte, 3)
	for {
		n, err := rc.Read(buf)
		got = append(got, buf[:n]...)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Read() error = %v", err)
		}
	}
	_ = rc.Close()

	if !bytes.Equal(got, payload) {
		t.Fatalf("sparse read = %x, want %x", got, payload)
	}
}

func TestValidateExportTreeOptions(t *testing.T) {
	cases := []struct {
		name    string
		opts    ExportTreeOptions
		wantErr bool
	}{
		{"whole", ExportTreeOptions{Mode: ExportModeWhole}, false},
		{"whole_root_subpath", ExportTreeOptions{Mode: ExportModeWhole, Subpath: "/"}, false},
		{"whole_nonroot_subpath", ExportTreeOptions{Mode: ExportModeWhole, Subpath: "/opt"}, true},
		{"subpath_ok", ExportTreeOptions{Mode: ExportModeSubpath, Subpath: "/opt/bowl/tools/uv"}, false},
		{"subpath_empty", ExportTreeOptions{Mode: ExportModeSubpath}, true},
		{"subpath_root", ExportTreeOptions{Mode: ExportModeSubpath, Subpath: "/"}, true},
		{"diff_ok", ExportTreeOptions{Mode: ExportModeDiff, BaseRef: "main"}, false},
		{"diff_missing_base", ExportTreeOptions{Mode: ExportModeDiff}, true},
		{"invalid_mode", ExportTreeOptions{Mode: "bad"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateExportTreeOptions(tc.opts)
			if tc.wantErr && !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("validateExportTreeOptions(%+v) = %v, want ErrInvalidInput", tc.opts, err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateExportTreeOptions(%+v) = %v, want nil", tc.opts, err)
			}
		})
	}
}
