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

	"github.com/starsrc/bowl/internal/objectstore"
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
	mu      sync.Mutex
	seq     int
	trees   map[fstree.TreeID]*memTree
	objects map[objectstore.ObjectKey][]byte
	deleted []fstree.TreeID
}

func newMemTreeStore() *memTreeStore {
	return &memTreeStore{
		trees:   make(map[fstree.TreeID]*memTree),
		objects: make(map[objectstore.ObjectKey][]byte),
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

func (m *memTreeStore) Seal(ctx context.Context, id fstree.TreeID) (fstree.TreeMeta, error) {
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

func (m *memTreeStore) Clone(ctx context.Context, baseID fstree.TreeID) (fstree.TreeMeta, error) {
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

func (m *memTreeStore) Delete(ctx context.Context, id fstree.TreeID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.trees[id]; !ok {
		return fstree.ErrNotFound
	}
	delete(m.trees, id)
	m.deleted = append(m.deleted, id)
	return nil
}

func (m *memTreeStore) ResolvePath(_ context.Context, id fstree.TreeID, p string, _ bool) (fstree.Attr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return fstree.Attr{}, fstree.ErrNotFound
	}
	clean := path.Clean("/" + p)
	cur := tr.inodes[fstree.RootIno]
	if clean == "/" {
		return cur.attr, nil
	}
	for seg := range strings.SplitSeq(clean[1:], "/") {
		if cur.attr.Kind != fstree.KindDir {
			return fstree.Attr{}, fstree.ErrNotDir
		}
		nextIno, ok := cur.entries[seg]
		if !ok {
			return fstree.Attr{}, fstree.ErrNotFound
		}
		cur = tr.inodes[nextIno]
	}
	return cur.attr, nil
}

func (m *memTreeStore) ReadDir(_ context.Context, id fstree.TreeID, dirIno fstree.Ino) ([]fstree.DirEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return nil, fstree.ErrNotFound
	}
	dir, ok := tr.inodes[dirIno]
	if !ok {
		return nil, fstree.ErrNotFound
	}
	if dir.attr.Kind != fstree.KindDir {
		return nil, fstree.ErrNotDir
	}
	out := make([]fstree.DirEntry, 0, len(dir.entries))
	for name, childIno := range dir.entries {
		out = append(out, fstree.DirEntry{
			Name: name,
			Ino:  childIno,
			Kind: tr.inodes[childIno].attr.Kind,
		})
	}
	slices.SortFunc(out, func(a, b fstree.DirEntry) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

func (m *memTreeStore) ApplyTreeOpsBatch(_ context.Context, id fstree.TreeID, ops []fstree.TreeOp, _ fstree.TreeBatchOptions) (fstree.TreeBatchResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return fstree.TreeBatchResult{}, fstree.ErrNotFound
	}
	if tr.sealed {
		return fstree.TreeBatchResult{}, fstree.ErrReadOnly
	}
	tempToIno := make(map[uint32]fstree.Ino)
	resolveRef := func(ref fstree.BatchIno) (fstree.Ino, error) {
		if ref.TempID != 0 {
			ino, ok := tempToIno[ref.TempID]
			if !ok {
				return 0, fstree.ErrInvalidInput
			}
			return ino, nil
		}
		return ref.Ino, nil
	}
	now := time.Now().UTC()
	applyCreateTimes := func(meta fstree.CreateMeta) (time.Time, time.Time, time.Time) {
		at, mt, ct := now, now, now
		if meta.Atime != nil {
			at = *meta.Atime
		}
		if meta.Mtime != nil {
			mt = *meta.Mtime
		}
		if meta.Ctime != nil {
			ct = *meta.Ctime
		}
		return at, mt, ct
	}
	for _, op := range ops {
		switch op.Kind {
		case fstree.TreeOpCreateFile, fstree.TreeOpMkdir, fstree.TreeOpSymlink, fstree.TreeOpMknod:
			dirIno, err := resolveRef(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			dir := tr.inodes[dirIno]
			if dir == nil || dir.attr.Kind != fstree.KindDir {
				return fstree.TreeBatchResult{}, fstree.ErrNotDir
			}
			if _, dup := dir.entries[op.Name]; dup {
				return fstree.TreeBatchResult{}, fstree.ErrAlreadyExists
			}
			ino := tr.nextIno
			tr.nextIno++
			at, mt, ct := applyCreateTimes(op.CreateMeta)
			kind := fstree.KindRegular
			var nlink uint32 = 1
			var size int64
			var entries map[string]fstree.Ino
			switch op.Kind {
			case fstree.TreeOpMkdir:
				kind = fstree.KindDir
				nlink = 2
				entries = make(map[string]fstree.Ino)
				dir.attr.Nlink++
			case fstree.TreeOpSymlink:
				kind = fstree.KindSymlink
				size = int64(len(op.SymlinkTarget))
			case fstree.TreeOpMknod:
				kind = op.EntryKind
			}
			tr.inodes[ino] = &memInode{
				attr: fstree.Attr{
					Ino:   ino,
					Kind:  kind,
					Mode:  op.CreateMeta.Mode,
					UID:   op.CreateMeta.UID,
					GID:   op.CreateMeta.GID,
					Nlink: nlink,
					Size:  size,
					Rdev:  op.CreateMeta.Rdev,
					Atime: at,
					Mtime: mt,
					Ctime: ct,
				},
				parentIno:     dirIno,
				symlinkTarget: op.SymlinkTarget,
				entries:       entries,
			}
			dir.entries[op.Name] = ino
			if op.AssignTempID != 0 {
				tempToIno[op.AssignTempID] = ino
			}
		case fstree.TreeOpLink:
			dirIno, err := resolveRef(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			targetIno, err := resolveRef(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			dir := tr.inodes[dirIno]
			target := tr.inodes[targetIno]
			if _, dup := dir.entries[op.Name]; dup {
				return fstree.TreeBatchResult{}, fstree.ErrAlreadyExists
			}
			dir.entries[op.Name] = targetIno
			target.attr.Nlink++
		case fstree.TreeOpUnlink:
			dirIno, err := resolveRef(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			dir := tr.inodes[dirIno]
			childIno, ok := dir.entries[op.Name]
			if !ok {
				return fstree.TreeBatchResult{}, fstree.ErrNotFound
			}
			child := tr.inodes[childIno]
			if child.attr.Kind == fstree.KindDir {
				return fstree.TreeBatchResult{}, fstree.ErrIsDir
			}
			delete(dir.entries, op.Name)
			child.attr.Nlink--
			if child.attr.Nlink == 0 {
				delete(tr.inodes, childIno)
			}
		case fstree.TreeOpRmdir:
			dirIno, err := resolveRef(op.Dir)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			dir := tr.inodes[dirIno]
			childIno, ok := dir.entries[op.Name]
			if !ok {
				return fstree.TreeBatchResult{}, fstree.ErrNotFound
			}
			child := tr.inodes[childIno]
			if child.attr.Kind != fstree.KindDir {
				return fstree.TreeBatchResult{}, fstree.ErrNotDir
			}
			if len(child.entries) > 0 {
				return fstree.TreeBatchResult{}, fstree.ErrNotEmpty
			}
			delete(dir.entries, op.Name)
			delete(tr.inodes, childIno)
			if dir.attr.Nlink > 2 {
				dir.attr.Nlink--
			}
		case fstree.TreeOpSetAttr:
			targetIno, err := resolveRef(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			node := tr.inodes[targetIno]
			if op.SetAttr.Mode != nil {
				node.attr.Mode = *op.SetAttr.Mode
			}
			if op.SetAttr.UID != nil {
				node.attr.UID = *op.SetAttr.UID
			}
			if op.SetAttr.GID != nil {
				node.attr.GID = *op.SetAttr.GID
			}
			if op.SetAttr.Atime != nil {
				node.attr.Atime = *op.SetAttr.Atime
			}
			if op.SetAttr.Mtime != nil {
				node.attr.Mtime = *op.SetAttr.Mtime
			}
			if op.SetAttr.Ctime != nil {
				node.attr.Ctime = *op.SetAttr.Ctime
			}
		case fstree.TreeOpSetXattr:
			targetIno, err := resolveRef(op.Target)
			if err != nil {
				return fstree.TreeBatchResult{}, err
			}
			node := tr.inodes[targetIno]
			if node.xattrs == nil {
				node.xattrs = make(map[string][]byte)
			}
			node.xattrs[op.XattrName] = bytes.Clone(op.XattrValue)
		default:
			return fstree.TreeBatchResult{}, fstree.ErrInvalidInput
		}
	}
	return fstree.TreeBatchResult{TempToIno: tempToIno}, nil
}

func (m *memTreeStore) WriteFilesBatch(_ context.Context, id fstree.TreeID, writes []fstree.FileDataWrite) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.trees[id]
	if !ok {
		return fstree.ErrNotFound
	}
	if tr.sealed {
		return fstree.ErrReadOnly
	}
	for _, w := range writes {
		node, ok := tr.inodes[w.Ino]
		if !ok {
			return fstree.ErrNotFound
		}
		payload, err := io.ReadAll(w.Reader)
		if err != nil {
			return err
		}
		node.data = payload
		node.attr.Size = int64(len(payload))
		node.attr.Mtime = time.Now().UTC()
	}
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
		} else if node.attr.Kind == fstree.KindRegular && len(node.data) > 0 {
			key := objectstore.ObjectKey(fmt.Sprintf("obj-%s-%d", id, node.attr.Ino))
			m.objects[key] = bytes.Clone(node.data)
			exp.Extents = []fstree.FileExtent{{
				FileOffset:   0,
				Length:       int64(len(node.data)),
				Key:          key,
				ObjectOffset: 0,
			}}
		}
		out = append(out, exp)
	}
	slices.SortFunc(out, func(a, b fstree.ExportedInode) int {
		return cmp.Compare(a.Attr.Ino, b.Attr.Ino)
	})
	return out, nil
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

func (m *memTreeStore) ReadExtent(_ context.Context, ext fstree.FileExtent, dst []byte, relOff int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objects[ext.Key]
	if !ok {
		return 0, objectstore.ErrNotFound
	}
	start := ext.ObjectOffset + relOff
	if start >= int64(len(data)) {
		return 0, io.EOF
	}
	n := copy(dst, data[start:])
	return n, nil
}

func (m *memTreeStore) Lookup(context.Context, fstree.TreeID, fstree.Ino, string) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
}
func (m *memTreeStore) GetAttr(context.Context, fstree.TreeID, fstree.Ino) (fstree.Attr, error) {
	return fstree.Attr{}, errors.New("unused")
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
func (m *memTreeStore) ReadAt(context.Context, fstree.TreeID, fstree.Ino, []byte, int64) (int, error) {
	return 0, errors.New("unused")
}
func (m *memTreeStore) WriteFile(context.Context, fstree.TreeID, fstree.Ino, io.Reader) (int64, error) {
	return 0, errors.New("unused")
}
func (m *memTreeStore) ExportTreeDelta(context.Context, fstree.TreeID, fstree.TreeID) (fstree.TreeDelta, error) {
	return fstree.TreeDelta{}, errors.New("unused")
}

func newStubBridgeStore() (*Store, *memTreeStore) {
	mem := newMemTreeStore()
	st := &Store{
		trees:           mem,
		defaultMaxBytes: DefaultMaxBytes,
		logger:          slog.New(slog.DiscardHandler),
		now:             time.Now,
	}
	return st, mem
}

func TestMaterializeTreeCloneRollbackAndReclaim(t *testing.T) {
	st, mem := newStubBridgeStore()
	ctx := t.Context()

	ts := time.Unix(1700000000, 0).UTC()
	largePayload := bytes.Repeat([]byte("L"), materializeSmallFileLimit+1024)

	baseTreeID, baseUsage, err := st.MaterializeTree(ctx, "", func(w *TreeMaterializer) error {
		if err := w.Mkdir(ctx, "/etc", EntryMeta{Mode: 0o755, Mtime: &ts}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/etc/os-release", bytes.NewReader([]byte("ID=ubuntu\n")), 10, EntryMeta{
			Mode:   0o644,
			Mtime:  &ts,
			Xattrs: map[string][]byte{"user.tag": []byte("base")},
		}); err != nil {
			return err
		}
		if err := w.Link(ctx, "/etc/os-release.hard", "/etc/os-release"); err != nil {
			return err
		}
		if err := w.Symlink(ctx, "/etc/os.lnk", "os-release", EntryMeta{Mode: 0o777}); err != nil {
			return err
		}
		if err := w.Mknod(ctx, "/etc/pipe0", EntryKindFIFO, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.Mkdir(ctx, "/dropme", EntryMeta{Mode: 0o755}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/dropme/a.txt", bytes.NewReader([]byte("gone")), 4, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.Mkdir(ctx, "/opq", EntryMeta{Mode: 0o755}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/opq/old.txt", bytes.NewReader([]byte("old")), 3, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/big.bin", bytes.NewReader(largePayload), int64(len(largePayload)), EntryMeta{
			Mode:  0o644,
			Mtime: &ts,
		}); err != nil {
			return err
		}

		attr, exists, err := w.Stat(ctx, "/etc/os-release")
		if err != nil || !exists || attr.Kind != EntryKindRegular || attr.Size != 10 {
			return fmt.Errorf("Stat(/etc/os-release) = (%+v, %v, %v)", attr, exists, err)
		}
		if _, exists, err := w.Stat(ctx, "/missing"); err != nil || exists {
			return fmt.Errorf("Stat(/missing) = (%v, %v), want false, nil", exists, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MaterializeTree(base) error = %v", err)
	}
	wantBytes := int64(10 + 4 + 3 + len(largePayload))
	if baseUsage.Bytes != wantBytes || baseUsage.Files != 9 {
		t.Fatalf("baseUsage = %+v, want Bytes=%d Files=9", baseUsage, wantBytes)
	}

	childTreeID, childUsage, err := st.MaterializeTree(ctx, baseTreeID, func(w *TreeMaterializer) error {
		attr, exists, err := w.Stat(ctx, "/etc/os-release")
		if err != nil || !exists || attr.Kind != EntryKindRegular {
			return fmt.Errorf("child Stat(/etc/os-release) = (%+v, %v, %v)", attr, exists, err)
		}
		if err := w.WriteFile(ctx, "/etc/os-release", bytes.NewReader([]byte("ID=bowl\n")), 8, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.Remove(ctx, "/dropme"); err != nil {
			return err
		}
		if err := w.ClearDir(ctx, "/opq"); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/opq/new.txt", bytes.NewReader([]byte("new!")), 4, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.MkdirAll(ctx, "/opt/bowl/tools/uv/bin", 0o755, 0, 0); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/opt/bowl/tools/uv/bin/uv", bytes.NewReader([]byte("bin")), 3, EntryMeta{Mode: 0o755}); err != nil {
			return err
		}
		if err := w.Link(ctx, "/opt/bowl/tools/uv/bin/uvx", "/opt/bowl/tools/uv/bin/uv"); err != nil {
			return err
		}
		if _, exists, err := w.Stat(ctx, "/dropme/a.txt"); err != nil || exists {
			return fmt.Errorf("Stat(/dropme/a.txt) after Remove = (%v, %v)", exists, err)
		}
		if _, exists, err := w.Stat(ctx, "/opq/old.txt"); err != nil || exists {
			return fmt.Errorf("Stat(/opq/old.txt) after ClearDir = (%v, %v)", exists, err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MaterializeTree(child) error = %v", err)
	}
	if childUsage.Bytes != int64(10+8+4+3+len(largePayload)) {
		t.Fatalf("childUsage.Bytes = %d, want %d (hardlink target preserved)", childUsage.Bytes, 10+8+4+3+len(largePayload))
	}

	failErr := errors.New("boom during apply")
	treesBefore := len(mem.trees)
	if _, _, err := st.MaterializeTree(ctx, childTreeID, func(w *TreeMaterializer) error {
		_ = w.WriteFile(ctx, "/tmp.txt", bytes.NewReader([]byte("x")), 1, EntryMeta{Mode: 0o644})
		return failErr
	}); !errors.Is(err, failErr) {
		t.Fatalf("MaterializeTree(fail) error = %v, want %v", err, failErr)
	}
	if len(mem.trees) != treesBefore {
		t.Fatalf("leaked tree after rollback: got %d trees, want %d", len(mem.trees), treesBefore)
	}

	if err := st.ReclaimCachedTree(ctx, childTreeID); err != nil {
		t.Fatalf("ReclaimCachedTree() error = %v", err)
	}
	if err := st.ReclaimCachedTree(ctx, childTreeID); err != nil {
		t.Fatalf("ReclaimCachedTree(idempotent) error = %v", err)
	}
	if _, ok := mem.trees[childTreeID]; ok {
		t.Fatalf("childTreeID still present after ReclaimCachedTree")
	}
}

func TestMaterializeTreeSameBatchOverwriteAndHardlink(t *testing.T) {
	st, _ := newStubBridgeStore()
	ctx := t.Context()

	treeID, usage, err := st.MaterializeTree(ctx, "", func(w *TreeMaterializer) error {
		if err := w.WriteFile(ctx, "/dir/solo.txt", bytes.NewReader([]byte("v1")), 2, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/dir/solo.txt", bytes.NewReader([]byte("v2-updated")), 10, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/dir/linked.txt", bytes.NewReader([]byte("orig-link")), 9, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.Link(ctx, "/dir/link-copy.txt", "/dir/linked.txt"); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/dir/linked.txt", bytes.NewReader([]byte("replaced")), 8, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("MaterializeTree(same-batch overwrite) error = %v", err)
	}
	if usage.Bytes != 10+9+8 || usage.Files != 4 {
		t.Fatalf("usage = %+v, want Bytes=27 Files=4", usage)
	}

	exp, err := st.exportFromTreeIDs(ctx, treeID, "", ExportTreeOptions{Mode: ExportModeWhole})
	if err != nil {
		t.Fatalf("exportFromTreeIDs() error = %v", err)
	}
	gotContent := make(map[string]string)
	for _, e := range exp.Entries {
		if e.Attr.Kind != EntryKindRegular {
			continue
		}
		rc, err := exp.OpenFile(ctx, e)
		if err != nil {
			t.Fatalf("OpenFile(%s) error = %v", e.Path, err)
		}
		b, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll(%s) error = %v", e.Path, err)
		}
		gotContent[e.Path] = string(b)
	}
	wantContent := map[string]string{
		"/dir/solo.txt":      "v2-updated",
		"/dir/link-copy.txt": "orig-link",
		"/dir/linked.txt":    "replaced",
	}
	if !maps.Equal(gotContent, wantContent) {
		t.Fatalf("same-batch overwrite content = %v, want %v", gotContent, wantContent)
	}
}

func TestExportTreeWholeSubpathDiffAndOpenFile(t *testing.T) {
	st, _ := newStubBridgeStore()
	ctx := t.Context()

	baseTreeID, _, err := st.MaterializeTree(ctx, "", func(w *TreeMaterializer) error {
		if err := w.WriteFile(ctx, "/keep.txt", bytes.NewReader([]byte("keep")), 4, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/rm-dir/nested.txt", bytes.NewReader([]byte("nested")), 6, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/type-flip/sub.txt", bytes.NewReader([]byte("sub")), 3, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/shared-outside.txt", bytes.NewReader([]byte("shared")), 6, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		if err := w.Link(ctx, "/opt/bowl/tools/demo/a.txt", "/shared-outside.txt"); err != nil {
			return err
		}
		return w.Link(ctx, "/opt/bowl/tools/demo/b.txt", "/shared-outside.txt")
	})
	if err != nil {
		t.Fatalf("MaterializeTree(base) error = %v", err)
	}

	targetTreeID, _, err := st.MaterializeTree(ctx, baseTreeID, func(w *TreeMaterializer) error {
		if err := w.Remove(ctx, "/rm-dir"); err != nil {
			return err
		}
		if err := w.Remove(ctx, "/type-flip"); err != nil {
			return err
		}
		if err := w.WriteFile(ctx, "/type-flip", bytes.NewReader([]byte("now-file")), 8, EntryMeta{Mode: 0o644}); err != nil {
			return err
		}
		return w.WriteFile(ctx, "/added.txt", bytes.NewReader([]byte("hello")), 5, EntryMeta{
			Mode:   0o644,
			Xattrs: map[string][]byte{"user.k": []byte("v")},
		})
	})
	if err != nil {
		t.Fatalf("MaterializeTree(target) error = %v", err)
	}

	whole, err := st.exportFromTreeIDs(ctx, targetTreeID, "", ExportTreeOptions{Mode: ExportModeWhole})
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
	if string(addedEntry.Xattrs["user.k"]) != "v" {
		t.Fatalf("addedEntry xattr = %q, want v", addedEntry.Xattrs["user.k"])
	}

	sub, err := st.exportFromTreeIDs(ctx, targetTreeID, "", ExportTreeOptions{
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

	diffExp, err := st.exportFromTreeIDs(ctx, targetTreeID, baseTreeID, ExportTreeOptions{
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

func TestExportFileReaderSparseAndMultiExtent(t *testing.T) {
	st, mem := newStubBridgeStore()
	mem.objects["ext-a"] = []byte("XXAAAAYY")
	mem.objects["ext-b"] = []byte("BBBB")

	exp := &TreeExport{
		TreeID: "mem-tree-1",
		trees:  st.trees,
	}
	entry := ExportEntry{
		Path: "/sparse.bin",
		Attr: Attr{Kind: EntryKindRegular, Size: 16},
		extents: []fstree.FileExtent{
			{FileOffset: 2, Length: 4, Key: "ext-a", ObjectOffset: 2},
			{FileOffset: 10, Length: 4, Key: "ext-b", ObjectOffset: 0},
		},
	}
	rc, err := exp.OpenFile(t.Context(), entry)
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

	want := []byte{0, 0, 'A', 'A', 'A', 'A', 0, 0, 0, 0, 'B', 'B', 'B', 'B', 0, 0}
	if !bytes.Equal(got, want) {
		t.Fatalf("sparse read = %x, want %x", got, want)
	}
}

func TestNewVolumeSpecComposedSourceValidation(t *testing.T) {
	st, _ := newStubBridgeStore()

	spec, err := st.newVolumeSpec(CreateOptions{
		Kind: KindData,
		Composed: &ComposedSource{
			BaseTreeID:  "tree-1",
			BaseUsage:   Usage{Bytes: 100, Files: 2},
			LayerRefs:   []string{"local://skills:1.0"},
			RuntimeJSON: []byte(`{"env":{"A":"1"}}`),
		},
	})
	if err != nil {
		t.Fatalf("newVolumeSpec(data with composed) error = %v", err)
	}
	if spec.parentTreeID != "tree-1" || !slices.Equal(spec.layerRefs, []string{"local://skills:1.0"}) || string(spec.runtimeJSON) != `{"env":{"A":"1"}}` {
		t.Fatalf("unexpected data composed spec: %+v", spec)
	}

	if _, err := st.newVolumeSpec(CreateOptions{
		Kind: KindRootfs,
		Composed: &ComposedSource{
			BaseTreeID: "tree-1",
			LayerRefs:  []string{"oci://ubuntu:24.04", "local://uv:0.6.12"},
		},
	}); err != nil {
		t.Fatalf("newVolumeSpec(rootfs with layerRefs only) error = %v", err)
	}

	if _, err := st.newVolumeSpec(CreateOptions{
		Kind: KindRootfs,
		Composed: &ComposedSource{
			BaseTreeID:  "tree-1",
			ImageRef:    "oci://ubuntu:24.04",
			RuntimeJSON: []byte("{invalid"),
		},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid runtime json err = %v, want ErrInvalidInput", err)
	}

	if _, err := st.newVolumeSpec(CreateOptions{
		Kind:  KindData,
		Quota: Quota{MaxFiles: 1},
		Composed: &ComposedSource{
			BaseTreeID: "tree-1",
			BaseUsage:  Usage{Files: 2},
		},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("quota exceeded err = %v, want ErrQuotaExceeded", err)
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
