package layer

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

type TreeOpKind uint8

const (
	TreeOpCreateFile TreeOpKind = iota + 1
	TreeOpMkdir
	TreeOpSymlink
	TreeOpMknod
	TreeOpLink
	TreeOpUnlink
	TreeOpRmdir
	TreeOpRename
	TreeOpSetAttr
	TreeOpSetXattr
	TreeOpRemoveXattr
)

type BatchIno struct {
	Ino    Ino
	TempID uint32
}

type TreeOp struct {
	Kind          TreeOpKind
	AssignTempID  uint32
	Dir           BatchIno
	Name          string
	NewDir        BatchIno
	NewName       string
	Target        BatchIno
	EntryKind     Kind
	SymlinkTarget string
	CreateMeta    CreateMeta
	SetAttr       SetAttrInput
	XattrName     string
	XattrValue    []byte
}

type TreeBatchOptions struct {
	CheckQuota func(filesDelta, bytesDelta int64) error
}

type TreeBatchResult struct {
	TempToIno  map[uint32]Ino
	FilesDelta int64
	BytesDelta int64
}

func validateBatchInoRef(ref BatchIno, assigned map[uint32]struct{}) error {
	if ref.TempID > 0 {
		if ref.Ino != 0 {
			return fmt.Errorf("%w: batch inode cannot set both Ino %d and TempID %d", ErrInvalidInput, ref.Ino, ref.TempID)
		}
		if _, ok := assigned[ref.TempID]; !ok {
			return fmt.Errorf("%w: unknown temp inode %d", ErrInvalidInput, ref.TempID)
		}
		return nil
	}
	return validateIno(ref.Ino)
}

func validateSymlinkTarget(target string) error {
	if len(target) == 0 {
		return fmt.Errorf("%w: symlink target must not be empty", ErrInvalidInput)
	}
	if !utf8.ValidString(target) {
		return fmt.Errorf("%w: symlink target is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(target, 0) >= 0 {
		return fmt.Errorf("%w: symlink target must not contain NUL byte", ErrInvalidInput)
	}
	return nil
}

func validateTreeOps(ops []TreeOp) error {
	assigned := make(map[uint32]struct{})
	for i, op := range ops {
		switch op.Kind {
		case TreeOpCreateFile, TreeOpMkdir, TreeOpSymlink, TreeOpMknod:
			if err := validateBatchInoRef(op.Dir, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := ValidateEntryName(op.Name); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := validateMode(op.CreateMeta.Mode); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if op.Kind == TreeOpSymlink {
				if err := validateSymlinkTarget(op.SymlinkTarget); err != nil {
					return fmt.Errorf("op %d: %w", i, err)
				}
			}
			if op.Kind == TreeOpMknod && !op.EntryKind.IsSpecial() {
				return fmt.Errorf("op %d: %w: mknod kind %s must be fifo, char, block, or socket", i, ErrInvalidInput, op.EntryKind)
			}
			if op.AssignTempID != 0 {
				if _, dup := assigned[op.AssignTempID]; dup {
					return fmt.Errorf("op %d: %w: duplicate AssignTempID %d", i, ErrInvalidInput, op.AssignTempID)
				}
				assigned[op.AssignTempID] = struct{}{}
			}
		case TreeOpLink:
			if op.AssignTempID != 0 {
				return fmt.Errorf("op %d: %w: AssignTempID only valid on create ops", i, ErrInvalidInput)
			}
			if err := validateBatchInoRef(op.Dir, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := ValidateEntryName(op.Name); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := validateBatchInoRef(op.Target, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
		case TreeOpUnlink, TreeOpRmdir:
			if op.AssignTempID != 0 {
				return fmt.Errorf("op %d: %w: AssignTempID only valid on create ops", i, ErrInvalidInput)
			}
			if err := validateBatchInoRef(op.Dir, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := ValidateEntryName(op.Name); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
		case TreeOpRename:
			if op.AssignTempID != 0 {
				return fmt.Errorf("op %d: %w: AssignTempID only valid on create ops", i, ErrInvalidInput)
			}
			if err := validateBatchInoRef(op.Dir, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := ValidateEntryName(op.Name); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := validateBatchInoRef(op.NewDir, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := ValidateEntryName(op.NewName); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
		case TreeOpSetAttr:
			if op.AssignTempID != 0 {
				return fmt.Errorf("op %d: %w: AssignTempID only valid on create ops", i, ErrInvalidInput)
			}
			if err := validateBatchInoRef(op.Target, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if op.SetAttr.Mode != nil {
				if err := validateMode(*op.SetAttr.Mode); err != nil {
					return fmt.Errorf("op %d: %w", i, err)
				}
			}
		case TreeOpSetXattr, TreeOpRemoveXattr:
			if op.AssignTempID != 0 {
				return fmt.Errorf("op %d: %w: AssignTempID only valid on create ops", i, ErrInvalidInput)
			}
			if err := validateBatchInoRef(op.Target, assigned); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := ValidateXattrName(op.XattrName); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
		default:
			return fmt.Errorf("op %d: %w: unknown tree op kind %d", i, ErrInvalidInput, op.Kind)
		}
	}
	return nil
}

type simInode struct {
	ino           Ino
	isNew         bool
	origRow       sqlcgen.LayerInode
	kind          Kind
	mode          int32
	uid           int32
	gid           int32
	nlink         int32
	size          int64
	rdev          int64
	atimeNS       int64
	mtimeNS       int64
	ctimeNS       int64
	parentIno     int64
	entryCount    int64
	symlinkTarget string
	xattrs        map[string]string
	xattrsLoaded  bool
	xattrsDirty   bool
	modified      bool
	deleted       bool
}

type simDirDelta struct {
	initialIno map[string]Ino
	currentIno map[string]Ino
}

type treeBatchPlan struct {
	ctx        context.Context
	q          *sqlcgen.Queries
	layerRow   *sqlcgen.LayerLayer
	nowNS      int64
	tempToIno  map[uint32]Ino
	inodes     map[Ino]*simInode
	dirDeltas  map[Ino]*simDirDelta
	filesDelta int64
	bytesDelta int64
}

func newTreeBatchPlan(ctx context.Context, q *sqlcgen.Queries, layerRow *sqlcgen.LayerLayer, nowNS int64) *treeBatchPlan {
	return &treeBatchPlan{
		ctx:       ctx,
		q:         q,
		layerRow:  layerRow,
		nowNS:     nowNS,
		tempToIno: make(map[uint32]Ino),
		inodes:    make(map[Ino]*simInode),
		dirDeltas: make(map[Ino]*simDirDelta),
	}
}

func (p *treeBatchPlan) resolveRef(ref BatchIno) (Ino, error) {
	if ref.TempID > 0 {
		ino, ok := p.tempToIno[ref.TempID]
		if !ok {
			return 0, fmt.Errorf("%w: unknown temp inode %d", ErrInvalidInput, ref.TempID)
		}
		return ino, nil
	}
	return ref.Ino, nil
}

func (p *treeBatchPlan) getInode(ino Ino) (*simInode, error) {
	if st, ok := p.inodes[ino]; ok {
		if st.deleted {
			return nil, ErrNotFound
		}
		return st, nil
	}
	row, err := lookupInodeRead(p.ctx, p.q, p.layerRow.InodeTreeRoot, ino)
	if err != nil {
		return nil, err
	}
	st := &simInode{
		ino:           ino,
		origRow:       row,
		kind:          Kind(row.Kind),
		mode:          row.Mode,
		uid:           row.Uid,
		gid:           row.Gid,
		nlink:         row.Nlink,
		size:          row.Size,
		rdev:          row.Rdev,
		atimeNS:       row.AtimeNs,
		mtimeNS:       row.MtimeNs,
		ctimeNS:       row.CtimeNs,
		parentIno:     row.ParentIno,
		entryCount:    row.EntryCount,
		symlinkTarget: row.SymlinkTarget,
	}
	p.inodes[ino] = st
	return st, nil
}

func (p *treeBatchPlan) ensureDirDelta(dirIno Ino) *simDirDelta {
	dd := p.dirDeltas[dirIno]
	if dd == nil {
		dd = &simDirDelta{
			initialIno: make(map[string]Ino),
			currentIno: make(map[string]Ino),
		}
		p.dirDeltas[dirIno] = dd
	}
	return dd
}

func (p *treeBatchPlan) lookupDirEntry(dir *simInode, name string) (Ino, bool, error) {
	if dd := p.dirDeltas[dir.ino]; dd != nil {
		if cur, ok := dd.currentIno[name]; ok {
			return cur, cur != 0, nil
		}
	}
	if dir.isNew {
		return 0, false, nil
	}
	ino, exists, err := dirLookup(p.ctx, p.q, nullableInt64(dir.origRow.DirRootID), name)
	if err != nil {
		return 0, false, err
	}
	dd := p.ensureDirDelta(dir.ino)
	if !exists {
		ino = 0
	}
	dd.initialIno[name] = ino
	dd.currentIno[name] = ino
	return ino, exists, nil
}

func (p *treeBatchPlan) setDirEntry(dir *simInode, name string, childIno Ino) {
	dd := p.ensureDirDelta(dir.ino)
	dd.currentIno[name] = childIno
	dir.modified = true
}

func (p *treeBatchPlan) ensureXattrsLoaded(st *simInode) error {
	if st.xattrsLoaded {
		return nil
	}
	if st.isNew {
		st.xattrs = make(map[string]string)
		st.xattrsLoaded = true
		return nil
	}
	x, err := unmarshalXattrs(st.origRow.Xattrs)
	if err != nil {
		return err
	}
	st.xattrs = x
	st.xattrsLoaded = true
	return nil
}

func (p *treeBatchPlan) applyOp(op TreeOp) error {
	switch op.Kind {
	case TreeOpCreateFile, TreeOpMkdir, TreeOpSymlink, TreeOpMknod:
		return p.simCreate(op)
	case TreeOpLink:
		return p.simLink(op)
	case TreeOpUnlink:
		return p.simUnlink(op)
	case TreeOpRmdir:
		return p.simRmdir(op)
	case TreeOpRename:
		return p.simRename(op)
	case TreeOpSetAttr:
		return p.simSetAttr(op)
	case TreeOpSetXattr:
		return p.simSetXattr(op)
	case TreeOpRemoveXattr:
		return p.simRemoveXattr(op)
	default:
		return fmt.Errorf("%w: unknown tree op kind %d", ErrInvalidInput, op.Kind)
	}
}

func (p *treeBatchPlan) simCreate(op TreeOp) error {
	dirIno, err := p.resolveRef(op.Dir)
	if err != nil {
		return err
	}
	dir, err := p.getInode(dirIno)
	if err != nil {
		return err
	}
	if dir.kind != KindDir {
		return ErrNotDir
	}

	var kind Kind
	switch op.Kind {
	case TreeOpCreateFile:
		kind = KindRegular
	case TreeOpMkdir:
		kind = KindDir
	case TreeOpSymlink:
		kind = KindSymlink
	case TreeOpMknod:
		kind = op.EntryKind
	}

	if kind == KindDir && dir.nlink == math.MaxInt32 {
		return fmt.Errorf("%w: directory link count overflow", ErrInvalidInput)
	}
	if _, exists, err := p.lookupDirEntry(dir, op.Name); err != nil {
		return err
	} else if exists {
		return ErrAlreadyExists
	}

	if p.layerRow.NextIno <= 0 || p.layerRow.NextIno == math.MaxInt64 {
		return fmt.Errorf("%w: inode number space exhausted", ErrInvalidInput)
	}
	newIno := Ino(p.layerRow.NextIno)
	p.layerRow.NextIno++
	if op.AssignTempID != 0 {
		p.tempToIno[op.AssignTempID] = newIno
	}

	var (
		nlink     int32 = 1
		parentIno int64
		size      int64
		rdev      int64
		symlink   string
	)
	switch kind {
	case KindDir:
		nlink = 2
		parentIno = int64(dirIno)
	case KindSymlink:
		symlink = op.SymlinkTarget
		size = int64(len(symlink))
	case KindFIFO, KindChar, KindBlock, KindSocket:
		rdev = int64(op.CreateMeta.Rdev)
	}

	p.inodes[newIno] = &simInode{
		ino:           newIno,
		isNew:         true,
		kind:          kind,
		mode:          int32(op.CreateMeta.Mode),
		uid:           int32(op.CreateMeta.UID),
		gid:           int32(op.CreateMeta.GID),
		nlink:         nlink,
		size:          size,
		rdev:          rdev,
		atimeNS:       timeOrNow(op.CreateMeta.Atime, p.nowNS),
		mtimeNS:       timeOrNow(op.CreateMeta.Mtime, p.nowNS),
		ctimeNS:       timeOrNow(op.CreateMeta.Ctime, p.nowNS),
		parentIno:     parentIno,
		symlinkTarget: symlink,
		xattrs:        make(map[string]string),
		xattrsLoaded:  true,
	}

	p.setDirEntry(dir, op.Name, newIno)
	dir.entryCount++
	if kind == KindDir {
		dir.nlink++
	}
	dir.mtimeNS = p.nowNS
	dir.ctimeNS = p.nowNS
	dir.modified = true
	p.filesDelta++
	return nil
}

func (p *treeBatchPlan) simLink(op TreeOp) error {
	dirIno, err := p.resolveRef(op.Dir)
	if err != nil {
		return err
	}
	targetIno, err := p.resolveRef(op.Target)
	if err != nil {
		return err
	}

	dir, err := p.getInode(dirIno)
	if err != nil {
		return err
	}
	if dir.kind != KindDir {
		return ErrNotDir
	}
	if _, exists, err := p.lookupDirEntry(dir, op.Name); err != nil {
		return err
	} else if exists {
		return ErrAlreadyExists
	}

	target, err := p.getInode(targetIno)
	if err != nil {
		return err
	}
	if target.kind == KindDir {
		return ErrIsDir
	}
	if target.nlink == math.MaxInt32 {
		return fmt.Errorf("%w: inode link count overflow", ErrInvalidInput)
	}

	target.nlink++
	target.ctimeNS = p.nowNS
	target.modified = true

	p.setDirEntry(dir, op.Name, targetIno)
	dir.entryCount++
	dir.mtimeNS = p.nowNS
	dir.ctimeNS = p.nowNS
	dir.modified = true
	return nil
}

func (p *treeBatchPlan) simUnlink(op TreeOp) error {
	dirIno, err := p.resolveRef(op.Dir)
	if err != nil {
		return err
	}
	dir, err := p.getInode(dirIno)
	if err != nil {
		return err
	}
	if dir.kind != KindDir {
		return ErrNotDir
	}
	targetIno, exists, err := p.lookupDirEntry(dir, op.Name)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	target, err := p.getInode(targetIno)
	if err != nil {
		return err
	}
	if target.kind == KindDir {
		return ErrIsDir
	}

	if target.nlink <= 1 {
		target.nlink = 0
		target.deleted = true
		p.filesDelta--
		if target.kind == KindRegular {
			p.bytesDelta -= target.size
		}
	} else {
		target.nlink--
		target.ctimeNS = p.nowNS
		target.modified = true
	}

	p.setDirEntry(dir, op.Name, 0)
	dir.entryCount--
	dir.mtimeNS = p.nowNS
	dir.ctimeNS = p.nowNS
	dir.modified = true
	return nil
}

func (p *treeBatchPlan) simRmdir(op TreeOp) error {
	dirIno, err := p.resolveRef(op.Dir)
	if err != nil {
		return err
	}
	dir, err := p.getInode(dirIno)
	if err != nil {
		return err
	}
	if dir.kind != KindDir {
		return ErrNotDir
	}
	targetIno, exists, err := p.lookupDirEntry(dir, op.Name)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	if targetIno == RootIno {
		return fmt.Errorf("%w: cannot remove root directory", ErrInvalidInput)
	}
	target, err := p.getInode(targetIno)
	if err != nil {
		return err
	}
	if target.kind != KindDir {
		return ErrNotDir
	}
	if target.entryCount > 0 {
		return ErrNotEmpty
	}

	target.nlink = 0
	target.deleted = true
	p.filesDelta--

	p.setDirEntry(dir, op.Name, 0)
	dir.entryCount--
	if dir.nlink > 0 {
		dir.nlink--
	}
	dir.mtimeNS = p.nowNS
	dir.ctimeNS = p.nowNS
	dir.modified = true
	return nil
}

func (p *treeBatchPlan) simRename(op TreeOp) error {
	oldDirIno, err := p.resolveRef(op.Dir)
	if err != nil {
		return err
	}
	newDirIno, err := p.resolveRef(op.NewDir)
	if err != nil {
		return err
	}

	oldDir, err := p.getInode(oldDirIno)
	if err != nil {
		return err
	}
	if oldDir.kind != KindDir {
		return ErrNotDir
	}

	newDir := oldDir
	if newDirIno != oldDirIno {
		newDir, err = p.getInode(newDirIno)
		if err != nil {
			return err
		}
		if newDir.kind != KindDir {
			return ErrNotDir
		}
	}

	srcIno, srcExists, err := p.lookupDirEntry(oldDir, op.Name)
	if err != nil {
		return err
	}
	if !srcExists {
		return ErrNotFound
	}
	if srcIno == RootIno {
		return fmt.Errorf("%w: cannot rename root directory", ErrInvalidInput)
	}
	if oldDirIno == newDirIno && op.Name == op.NewName {
		return nil
	}

	src, err := p.getInode(srcIno)
	if err != nil {
		return err
	}

	dstIno, dstExists, err := p.lookupDirEntry(newDir, op.NewName)
	if err != nil {
		return err
	}
	var dst *simInode
	if dstExists {
		if dstIno == srcIno {
			return nil
		}
		if dstIno == RootIno {
			return fmt.Errorf("%w: cannot overwrite root directory", ErrInvalidInput)
		}
		dst, err = p.getInode(dstIno)
		if err != nil {
			return err
		}
		if src.kind == KindDir {
			if dst.kind != KindDir {
				return ErrNotDir
			}
			if dst.entryCount > 0 {
				return ErrNotEmpty
			}
		} else if dst.kind == KindDir {
			return ErrIsDir
		}
	}

	if src.kind == KindDir && oldDirIno != newDirIno {
		if !dstExists && newDir.nlink == math.MaxInt32 {
			return fmt.Errorf("%w: directory link count overflow", ErrInvalidInput)
		}
		cur := newDirIno
		for {
			if cur == srcIno {
				return fmt.Errorf("%w: cannot move directory into its own descendant", ErrInvalidInput)
			}
			if cur == RootIno {
				break
			}
			curNode, err := p.getInode(cur)
			if err != nil {
				return err
			}
			next := Ino(curNode.parentIno)
			if next == 0 || next == cur {
				break
			}
			cur = next
		}
	}

	src.ctimeNS = p.nowNS
	src.modified = true
	if src.kind == KindDir && oldDirIno != newDirIno {
		src.parentIno = int64(newDirIno)
	}

	if dstExists {
		if dst.kind == KindDir || dst.nlink <= 1 {
			dst.nlink = 0
			dst.deleted = true
			p.filesDelta--
			if dst.kind == KindRegular {
				p.bytesDelta -= dst.size
			}
		} else {
			dst.nlink--
			dst.ctimeNS = p.nowNS
			dst.modified = true
		}
	}

	p.setDirEntry(oldDir, op.Name, 0)
	p.setDirEntry(newDir, op.NewName, srcIno)

	if oldDirIno == newDirIno {
		if dstExists {
			oldDir.entryCount--
			if dst.kind == KindDir && oldDir.nlink > 0 {
				oldDir.nlink--
			}
		}
		oldDir.mtimeNS = p.nowNS
		oldDir.ctimeNS = p.nowNS
		oldDir.modified = true
	} else {
		oldDir.entryCount--
		if src.kind == KindDir && oldDir.nlink > 0 {
			oldDir.nlink--
		}
		oldDir.mtimeNS = p.nowNS
		oldDir.ctimeNS = p.nowNS
		oldDir.modified = true

		if !dstExists {
			newDir.entryCount++
			if src.kind == KindDir {
				newDir.nlink++
			}
		}
		newDir.mtimeNS = p.nowNS
		newDir.ctimeNS = p.nowNS
		newDir.modified = true
	}

	return nil
}

func (p *treeBatchPlan) simSetAttr(op TreeOp) error {
	targetIno, err := p.resolveRef(op.Target)
	if err != nil {
		return err
	}
	target, err := p.getInode(targetIno)
	if err != nil {
		return err
	}
	if op.SetAttr.Mode != nil {
		target.mode = int32(*op.SetAttr.Mode)
	}
	if op.SetAttr.UID != nil {
		target.uid = int32(*op.SetAttr.UID)
	}
	if op.SetAttr.GID != nil {
		target.gid = int32(*op.SetAttr.GID)
	}
	if op.SetAttr.Rdev != nil {
		target.rdev = int64(*op.SetAttr.Rdev)
	}
	if op.SetAttr.Atime != nil {
		target.atimeNS = op.SetAttr.Atime.UTC().UnixNano()
	}
	if op.SetAttr.Mtime != nil {
		target.mtimeNS = op.SetAttr.Mtime.UTC().UnixNano()
	}
	if op.SetAttr.Ctime != nil {
		target.ctimeNS = op.SetAttr.Ctime.UTC().UnixNano()
	} else {
		target.ctimeNS = p.nowNS
	}
	target.modified = true
	return nil
}

func (p *treeBatchPlan) simSetXattr(op TreeOp) error {
	targetIno, err := p.resolveRef(op.Target)
	if err != nil {
		return err
	}
	target, err := p.getInode(targetIno)
	if err != nil {
		return err
	}
	if err := p.ensureXattrsLoaded(target); err != nil {
		return err
	}
	target.xattrs[op.XattrName] = base64.StdEncoding.EncodeToString(op.XattrValue)
	target.xattrsDirty = true
	target.ctimeNS = p.nowNS
	target.modified = true
	return nil
}

func (p *treeBatchPlan) simRemoveXattr(op TreeOp) error {
	targetIno, err := p.resolveRef(op.Target)
	if err != nil {
		return err
	}
	target, err := p.getInode(targetIno)
	if err != nil {
		return err
	}
	if err := p.ensureXattrsLoaded(target); err != nil {
		return err
	}
	if _, ok := target.xattrs[op.XattrName]; !ok {
		return ErrXattrNotFound
	}
	delete(target.xattrs, op.XattrName)
	target.xattrsDirty = true
	target.ctimeNS = p.nowNS
	target.modified = true
	return nil
}

type dirSetOp struct {
	name string
	ino  Ino
}

type dirMutationPlan struct {
	ino        Ino
	targetIdx  int
	netDeletes []string
	netSets    []dirSetOp
}

func (p *treeBatchPlan) execute(origNextIno int64) (map[Ino]sqlcgen.LayerInode, []string, error) {
	affectedInos := make([]Ino, 0, len(p.inodes))
	for ino, st := range p.inodes {
		if st.isNew {
			if !st.deleted {
				affectedInos = append(affectedInos, ino)
			}
			continue
		}
		if st.deleted || st.modified {
			affectedInos = append(affectedInos, ino)
		}
	}
	slices.Sort(affectedInos)

	if len(affectedInos) == 0 {
		if p.layerRow.NextIno != origNextIno {
			if err := p.q.UpdateLayerTree(p.ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            p.layerRow.ID,
				InodeTreeRoot: p.layerRow.InodeTreeRoot,
				NextIno:       p.layerRow.NextIno,
			}); err != nil {
				return nil, nil, err
			}
		}
		return nil, nil, nil
	}

	prepared, err := ensureInodeTreePaths(p.ctx, p.q, p.layerRow, affectedInos)
	if err != nil {
		return nil, nil, err
	}

	existingTargetIDs := make([]int64, 0, len(affectedInos))
	for _, ino := range affectedInos {
		if !p.inodes[ino].isNew {
			id := prepared.InodeID(ino)
			if id == 0 {
				return nil, nil, fmt.Errorf("%w: missing inode id for existing ino %d", ErrIntegrityMismatch, ino)
			}
			existingTargetIDs = append(existingTargetIDs, id)
		}
	}
	lockedInodes, err := lockInodesOrdered(p.ctx, p.q, prepared, existingTargetIDs)
	if err != nil {
		return nil, nil, err
	}

	dirtyLeaves := make(map[int64]*sqlcgen.LayerInodeTreeNode)
	decInodeCounts := make(map[int64]int64)
	decDirRoots := make(map[int64]int64)
	mustNotDeleteInodeIDs := make(map[int64]struct{})
	liveRows := make(map[Ino]sqlcgen.LayerInode, len(affectedInos))
	needsRowUpdate := make(map[Ino]bool, len(affectedInos))
	clonedExisting := make(map[Ino]bool)
	objDeltas := make(map[string]int64)

	for _, ino := range affectedInos {
		st := p.inodes[ino]
		if st.isNew {
			xattrsRaw := []byte("{}")
			if st.xattrsDirty {
				xattrsRaw, err = marshalXattrs(st.xattrs)
				if err != nil {
					return nil, nil, err
				}
			}
			inserted, err := p.q.InsertInode(p.ctx, sqlcgen.InsertInodeParams{
				RefCount:      1,
				Ino:           int64(ino),
				Kind:          int16(st.kind),
				Mode:          st.mode,
				Uid:           st.uid,
				Gid:           st.gid,
				Nlink:         st.nlink,
				Size:          st.size,
				Rdev:          st.rdev,
				AtimeNs:       st.atimeNS,
				MtimeNs:       st.mtimeNS,
				CtimeNs:       st.ctimeNS,
				ParentIno:     st.parentIno,
				EntryCount:    st.entryCount,
				DirRootID:     pgtype.Int8{Valid: false},
				SymlinkTarget: st.symlinkTarget,
				Xattrs:        xattrsRaw,
				Extents:       []byte("[]"),
				ObjectKeys:    []string{},
			})
			if err != nil {
				return nil, nil, err
			}
			if err := prepared.stageInodeID(ino, inserted.ID, dirtyLeaves); err != nil {
				return nil, nil, err
			}
			liveRows[ino] = inserted
			if st.kind == KindDir && st.entryCount > 0 {
				needsRowUpdate[ino] = true
			}
			continue
		}

		orig := lockedInodes[prepared.InodeID(ino)]
		if st.deleted {
			if err := prepared.stageInodeID(ino, 0, dirtyLeaves); err != nil {
				return nil, nil, err
			}
			decInodeCounts[orig.ID]++
			continue
		}

		xattrsRaw := slices.Clone(orig.Xattrs)
		if st.xattrsDirty {
			xattrsRaw, err = marshalXattrs(st.xattrs)
			if err != nil {
				return nil, nil, err
			}
		} else if len(xattrsRaw) == 0 {
			xattrsRaw = []byte("{}")
		}

		if orig.RefCount > 1 {
			extentsRaw := slices.Clone(orig.Extents)
			if len(extentsRaw) == 0 {
				extentsRaw = []byte("[]")
			}
			objKeys := slices.Clone(orig.ObjectKeys)
			if objKeys == nil {
				objKeys = []string{}
			}
			clone, err := p.q.InsertInode(p.ctx, sqlcgen.InsertInodeParams{
				RefCount:      1,
				Ino:           orig.Ino,
				Kind:          int16(st.kind),
				Mode:          st.mode,
				Uid:           st.uid,
				Gid:           st.gid,
				Nlink:         st.nlink,
				Size:          st.size,
				Rdev:          st.rdev,
				AtimeNs:       st.atimeNS,
				MtimeNs:       st.mtimeNS,
				CtimeNs:       st.ctimeNS,
				ParentIno:     st.parentIno,
				EntryCount:    st.entryCount,
				DirRootID:     pgtype.Int8{Valid: false},
				SymlinkTarget: st.symlinkTarget,
				Xattrs:        xattrsRaw,
				Extents:       extentsRaw,
				ObjectKeys:    objKeys,
			})
			if err != nil {
				return nil, nil, err
			}
			clone.DirRootID = orig.DirRootID
			if err := prepared.stageInodeID(ino, clone.ID, dirtyLeaves); err != nil {
				return nil, nil, err
			}
			decInodeCounts[orig.ID]++
			mustNotDeleteInodeIDs[orig.ID] = struct{}{}
			clonedExisting[ino] = true
			for _, k := range normalizeKeySet(orig.ObjectKeys) {
				objDeltas[k]++
			}
			liveRows[ino] = clone
			if st.kind == KindDir && st.entryCount > 0 {
				needsRowUpdate[ino] = true
			}
		} else {
			orig.Mode = st.mode
			orig.Uid = st.uid
			orig.Gid = st.gid
			orig.Nlink = st.nlink
			orig.Size = st.size
			orig.Rdev = st.rdev
			orig.AtimeNs = st.atimeNS
			orig.MtimeNs = st.mtimeNS
			orig.CtimeNs = st.ctimeNS
			orig.ParentIno = st.parentIno
			orig.EntryCount = st.entryCount
			orig.SymlinkTarget = st.symlinkTarget
			orig.Xattrs = xattrsRaw
			if st.kind == KindDir && st.entryCount == 0 && orig.DirRootID.Valid && orig.DirRootID.Int64 > 0 {
				decDirRoots[orig.DirRootID.Int64]++
				orig.DirRootID = pgtype.Int8{Valid: false}
				if err := updateInodeRow(p.ctx, p.q, orig); err != nil {
					return nil, nil, err
				}
				liveRows[ino] = orig
			} else if st.kind != KindDir {
				if err := updateInodeRow(p.ctx, p.q, orig); err != nil {
					return nil, nil, err
				}
				liveRows[ino] = orig
			} else {
				liveRows[ino] = orig
				needsRowUpdate[ino] = true
			}
		}
	}

	if err := flushDirtyInodeTreeLeaves(p.ctx, p.q, dirtyLeaves); err != nil {
		return nil, nil, err
	}

	if decIDs, decDeltas := sortedInt64MapEntries(decInodeCounts); len(decIDs) > 0 {
		deleted, err := p.q.DecInodeRefs(p.ctx, sqlcgen.DecInodeRefsParams{
			Ids:    decIDs,
			Deltas: decDeltas,
		})
		if err != nil {
			return nil, nil, err
		}
		for _, del := range deleted {
			if _, bad := mustNotDeleteInodeIDs[del.ID]; bad {
				return nil, nil, fmt.Errorf("%w: unexpected deletion of shared inode %d during ApplyTreeOpsBatch", ErrIntegrityMismatch, del.ID)
			}
			if del.DirRootID.Valid && del.DirRootID.Int64 > 0 {
				decDirRoots[del.DirRootID.Int64]++
			}
			for _, k := range normalizeKeySet(del.ObjectKeys) {
				objDeltas[k]--
			}
		}
	}

	incDirRoots := make(map[int64]int64)
	var targets []dirTreePathTarget
	var dirPlans []dirMutationPlan
	var buildFreshDirs []Ino

	for _, ino := range affectedInos {
		st := p.inodes[ino]
		if st.deleted || st.kind != KindDir {
			continue
		}
		row := liveRows[ino]
		if st.isNew {
			if st.entryCount > 0 {
				buildFreshDirs = append(buildFreshDirs, ino)
			}
			continue
		}

		origRootID := nullableInt64(row.DirRootID)
		if st.entryCount == 0 {
			row.DirRootID = pgtype.Int8{Valid: false}
			liveRows[ino] = row
			continue
		}

		if origRootID == 0 {
			buildFreshDirs = append(buildFreshDirs, ino)
			needsRowUpdate[ino] = true
			continue
		}

		if clonedExisting[ino] {
			incDirRoots[origRootID]++
			needsRowUpdate[ino] = true
		}

		dd := p.dirDeltas[ino]
		if dd == nil {
			continue
		}
		var netDeletes []string
		var netSets []dirSetOp
		for name, curIno := range dd.currentIno {
			if curIno == dd.initialIno[name] {
				continue
			}
			if curIno == 0 {
				netDeletes = append(netDeletes, name)
			} else {
				netSets = append(netSets, dirSetOp{name: name, ino: curIno})
			}
		}
		if len(netDeletes) == 0 && len(netSets) == 0 {
			continue
		}
		slices.Sort(netDeletes)
		slices.SortFunc(netSets, func(a, b dirSetOp) int {
			return cmp.Compare(a.name, b.name)
		})

		firstIdx := len(targets)
		for _, name := range netDeletes {
			targets = append(targets, dirTreePathTarget{RootID: origRootID, Name: name})
		}
		for _, op := range netSets {
			targets = append(targets, dirTreePathTarget{RootID: origRootID, Name: op.name})
		}
		dirPlans = append(dirPlans, dirMutationPlan{
			ino:        ino,
			targetIdx:  firstIdx,
			netDeletes: netDeletes,
			netSets:    netSets,
		})
		needsRowUpdate[ino] = true
	}

	var ensuredRoots []int64
	if len(incDirRoots) > 0 || len(decDirRoots) > 0 || len(targets) > 0 {
		ensuredRoots, err = dirTreeEnsureExclusive(p.ctx, p.q, incDirRoots, decDirRoots, targets)
		if err != nil {
			return nil, nil, err
		}
	}

	obsoleteDirRoots := make(map[int64]int64)
	for _, dp := range dirPlans {
		curRoot := ensuredRoots[dp.targetIdx]
		for _, name := range dp.netDeletes {
			newRoot, obRoot, err := dirDeleteExclusive(p.ctx, p.q, curRoot, name)
			if err != nil {
				return nil, nil, err
			}
			if obRoot > 0 {
				obsoleteDirRoots[obRoot]++
			}
			curRoot = newRoot
		}
		for _, op := range dp.netSets {
			newRoot, err := dirSetExclusive(p.ctx, p.q, curRoot, op.name, op.ino)
			if err != nil {
				return nil, nil, err
			}
			curRoot = newRoot
		}
		row := liveRows[dp.ino]
		row.DirRootID = toNullableInt64(curRoot)
		liveRows[dp.ino] = row
	}

	for _, ino := range buildFreshDirs {
		dd := p.dirDeltas[ino]
		entries := make(map[string]uint64)
		if dd != nil {
			for name, childIno := range dd.currentIno {
				if childIno != 0 {
					entries[name] = uint64(childIno)
				}
			}
		}
		if int64(len(entries)) != p.inodes[ino].entryCount {
			return nil, nil, fmt.Errorf("%w: dir ino %d entry count mismatch (%d != %d)", ErrIntegrityMismatch, ino, len(entries), p.inodes[ino].entryCount)
		}
		newRoot, err := insertDirSubtreeFromEntries(p.ctx, p.q, 0, entries)
		if err != nil {
			return nil, nil, err
		}
		row := liveRows[ino]
		row.DirRootID = toNullableInt64(newRoot)
		liveRows[ino] = row
		needsRowUpdate[ino] = true
	}

	for _, ino := range affectedInos {
		if needsRowUpdate[ino] {
			if err := updateInodeRow(p.ctx, p.q, liveRows[ino]); err != nil {
				return nil, nil, err
			}
		}
	}

	if obIDs, obDeltas := sortedInt64MapEntries(obsoleteDirRoots); len(obIDs) > 0 {
		if _, err := p.q.DecDirNodeRefs(p.ctx, sqlcgen.DecDirNodeRefsParams{
			Ids:    obIDs,
			Deltas: obDeltas,
		}); err != nil {
			return nil, nil, err
		}
	}

	zeroedKeys, err := applyObjectRefDeltas(p.ctx, p.q, objDeltas, p.nowNS)
	if err != nil {
		return nil, nil, err
	}

	if prepared.RootChanged() || p.layerRow.NextIno != origNextIno {
		if err := p.q.UpdateLayerTree(p.ctx, sqlcgen.UpdateLayerTreeParams{
			ID:            p.layerRow.ID,
			InodeTreeRoot: p.layerRow.InodeTreeRoot,
			NextIno:       p.layerRow.NextIno,
		}); err != nil {
			return nil, nil, err
		}
	}

	return liveRows, zeroedKeys, nil
}

func (s *Store) applyTreeOps(ctx context.Context, id LayerID, ops []TreeOp, opts TreeBatchOptions) (TreeBatchResult, map[Ino]Attr, error) {
	if ctx == nil {
		return TreeBatchResult{}, nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return TreeBatchResult{}, nil, err
	}
	if err := validateTreeOps(ops); err != nil {
		return TreeBatchResult{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return TreeBatchResult{}, nil, err
	}

	if len(ops) == 0 {
		if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
			row, err := q.GetLayer(ctx, string(id))
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return ErrNotFound
				}
				return err
			}
			if row.State != string(StateWritable) {
				return ErrReadOnly
			}
			return nil
		}); err != nil {
			return TreeBatchResult{}, nil, err
		}
		if opts.CheckQuota != nil {
			if err := opts.CheckQuota(0, 0); err != nil {
				return TreeBatchResult{}, nil, err
			}
		}
		return TreeBatchResult{TempToIno: map[uint32]Ino{}}, nil, nil
	}

	nowNS := s.nowNS()
	var (
		res        TreeBatchResult
		attrs      map[Ino]Attr
		zeroedKeys []string
	)
	if err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := loadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		origNextIno := layerRow.NextIno

		plan := newTreeBatchPlan(ctx, q, &layerRow, nowNS)
		for _, op := range ops {
			if err := plan.applyOp(op); err != nil {
				return err
			}
		}
		if opts.CheckQuota != nil {
			if err := opts.CheckQuota(plan.filesDelta, plan.bytesDelta); err != nil {
				return err
			}
		}

		liveRows, zk, err := plan.execute(origNextIno)
		if err != nil {
			return err
		}
		zeroedKeys = zk
		attrs = make(map[Ino]Attr, len(liveRows))
		for ino, row := range liveRows {
			attrs[ino] = inodeToAttr(row)
		}
		res = TreeBatchResult{
			TempToIno:  plan.tempToIno,
			FilesDelta: plan.filesDelta,
			BytesDelta: plan.bytesDelta,
		}
		return nil
	}); err != nil {
		return TreeBatchResult{}, nil, err
	}

	if len(zeroedKeys) > 0 {
		s.sweepPendingObjects(ctx, zeroedKeys, false)
	}
	return res, attrs, nil
}

func (s *Store) ApplyTreeOpsBatch(ctx context.Context, id LayerID, ops []TreeOp, opts TreeBatchOptions) (TreeBatchResult, error) {
	res, _, err := s.applyTreeOps(ctx, id, ops, opts)
	return res, err
}
