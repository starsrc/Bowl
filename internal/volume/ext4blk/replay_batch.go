package ext4blk

import (
	"context"
	"fmt"

	"github.com/starsrc/bowl/internal/volume/fstree"
)

const batchTempInoMask fstree.Ino = 1 << 63

type TreeBatchUpperWriter interface {
	ApplyTreeOpsBatch(ctx context.Context, ops []fstree.TreeOp) (fstree.TreeBatchResult, error)
}

func tempTreeIno(tempID uint32) fstree.Ino {
	return batchTempInoMask | fstree.Ino(tempID)
}

func isTempTreeIno(ino fstree.Ino) bool {
	return ino&batchTempInoMask != 0
}

func tempIDOfTreeIno(ino fstree.Ino) uint32 {
	return uint32(ino &^ batchTempInoMask)
}

func toBatchIno(ino fstree.Ino) fstree.BatchIno {
	if isTempTreeIno(ino) {
		return fstree.BatchIno{TempID: tempIDOfTreeIno(ino)}
	}
	return fstree.BatchIno{Ino: ino}
}

func (r *diffReplayer) renameOp(ctx context.Context, oldDir fstree.Ino, oldName string, newDir fstree.Ino, newName string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, fstree.TreeOp{
			Kind:    fstree.TreeOpRename,
			Dir:     toBatchIno(oldDir),
			Name:    oldName,
			NewDir:  toBatchIno(newDir),
			NewName: newName,
		})
		return nil
	}
	if err := r.upper.Rename(ctx, oldDir, oldName, newDir, newName); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) unlinkOp(ctx context.Context, dir fstree.Ino, name string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, fstree.TreeOp{
			Kind: fstree.TreeOpUnlink,
			Dir:  toBatchIno(dir),
			Name: name,
		})
		return nil
	}
	if err := r.upper.Unlink(ctx, dir, name); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) rmdirOp(ctx context.Context, dir fstree.Ino, name string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, fstree.TreeOp{
			Kind: fstree.TreeOpRmdir,
			Dir:  toBatchIno(dir),
			Name: name,
		})
		return nil
	}
	if err := r.upper.Rmdir(ctx, dir, name); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) linkOp(ctx context.Context, dir fstree.Ino, name string, target fstree.Ino) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, fstree.TreeOp{
			Kind:   fstree.TreeOpLink,
			Dir:    toBatchIno(dir),
			Name:   name,
			Target: toBatchIno(target),
		})
		return nil
	}
	if _, err := r.upper.Link(ctx, dir, name, target); err != nil {
		return err
	}
	r.mutated = true
	return nil
}

func (r *diffReplayer) createEntry(ctx context.Context, parentLayer fstree.Ino, name string, child *ParsedInode) error {
	meta := createMetaFromParsed(child)
	if r.batchWriter != nil {
		r.nextTempID++
		tid := r.nextTempID
		op := fstree.TreeOp{
			AssignTempID: tid,
			Dir:          toBatchIno(parentLayer),
			Name:         name,
			CreateMeta:   meta,
		}
		switch child.Kind {
		case fstree.KindDir:
			op.Kind = fstree.TreeOpMkdir
		case fstree.KindRegular:
			op.Kind = fstree.TreeOpCreateFile
		case fstree.KindSymlink:
			op.Kind = fstree.TreeOpSymlink
			op.SymlinkTarget = child.SymlinkTarget
		case fstree.KindFIFO, fstree.KindChar, fstree.KindBlock, fstree.KindSocket:
			op.Kind = fstree.TreeOpMknod
			op.EntryKind = child.Kind
		default:
			return fmt.Errorf("%w: unsupported inode kind %v", ErrInvalidFormat, child.Kind)
		}
		r.batchOps = append(r.batchOps, op)
		newIno := tempTreeIno(tid)
		r.ext4ToLayer[child.Ext4Ino] = newIno
		r.createdInos[newIno] = true
		r.tracker.addLink(parentLayer, name, newIno, child.Kind)
		r.mutatedDirs[parentLayer] = true
		return nil
	}

	var (
		attr fstree.Attr
		err  error
	)
	switch child.Kind {
	case fstree.KindDir:
		attr, err = r.upper.Mkdir(ctx, parentLayer, name, meta)
	case fstree.KindRegular:
		attr, err = r.upper.CreateFile(ctx, parentLayer, name, meta)
	case fstree.KindSymlink:
		attr, err = r.upper.Symlink(ctx, parentLayer, name, child.SymlinkTarget, meta)
	case fstree.KindFIFO, fstree.KindChar, fstree.KindBlock, fstree.KindSocket:
		attr, err = r.upper.Mknod(ctx, parentLayer, name, child.Kind, meta)
	default:
		return fmt.Errorf("%w: unsupported inode kind %v", ErrInvalidFormat, child.Kind)
	}
	if err != nil {
		return fmt.Errorf("create %q in dir %d: %w", name, parentLayer, err)
	}
	r.mutated = true
	r.ext4ToLayer[child.Ext4Ino] = attr.Ino
	r.createdInos[attr.Ino] = true
	r.tracker.addLink(parentLayer, name, attr.Ino, child.Kind)
	r.mutatedDirs[parentLayer] = true
	return nil
}

func (r *diffReplayer) flushNamespaceBatch(ctx context.Context) error {
	if r.batchWriter == nil || len(r.batchOps) == 0 {
		return nil
	}
	ops := r.batchOps
	r.batchOps = nil
	res, err := r.batchWriter.ApplyTreeOpsBatch(ctx, ops)
	if err != nil {
		return fmt.Errorf("apply tree ops batch: %w", err)
	}
	r.mutated = true
	r.appliedTreeOps += len(ops)
	if len(res.TempToIno) > 0 {
		r.remapBatchTempInos(res.TempToIno)
	}
	return nil
}

func (r *diffReplayer) remapBatchTempInos(tempToIno map[uint32]fstree.Ino) {
	resolve := func(ino fstree.Ino) fstree.Ino {
		if !isTempTreeIno(ino) {
			return ino
		}
		return tempToIno[tempIDOfTreeIno(ino)]
	}
	for ext4Ino, lino := range r.ext4ToLayer {
		if isTempTreeIno(lino) {
			r.ext4ToLayer[ext4Ino] = resolve(lino)
		}
	}
	if len(r.createdInos) > 0 {
		remapped := make(map[fstree.Ino]bool, len(r.createdInos))
		for lino, v := range r.createdInos {
			remapped[resolve(lino)] = v
		}
		r.createdInos = remapped
	}
	if len(r.mutatedDirs) > 0 {
		remapped := make(map[fstree.Ino]bool, len(r.mutatedDirs))
		for lino, v := range r.mutatedDirs {
			remapped[resolve(lino)] = v
		}
		r.mutatedDirs = remapped
	}
	if r.tracker != nil {
		remappedParents := make(map[fstree.Ino]fstree.Ino, len(r.tracker.dirParent))
		for child, parent := range r.tracker.dirParent {
			remappedParents[resolve(child)] = resolve(parent)
		}
		r.tracker.dirParent = remappedParents

		remappedLinks := make(map[fstree.Ino][]upperLink, len(r.tracker.inoLinks))
		for child, links := range r.tracker.inoLinks {
			for i := range links {
				links[i].parent = resolve(links[i].parent)
			}
			remappedLinks[resolve(child)] = links
		}
		r.tracker.inoLinks = remappedLinks
	}
}

func (r *diffReplayer) flushMetadataBatch(ctx context.Context) error {
	if r.batchWriter == nil || len(r.batchOps) == 0 {
		return nil
	}
	ops := r.batchOps
	r.batchOps = nil
	if _, err := r.batchWriter.ApplyTreeOpsBatch(ctx, ops); err != nil {
		return fmt.Errorf("apply metadata ops batch: %w", err)
	}
	r.mutated = true
	r.appliedTreeOps += len(ops)
	return nil
}
