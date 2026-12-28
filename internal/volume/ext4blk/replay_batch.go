package ext4blk

import (
	"context"
	"fmt"

	"github.com/starsrc/bowl/internal/layer"
)

const batchTempInoMask layer.Ino = 1 << 63

type TreeBatchUpperWriter interface {
	ApplyTreeOpsBatch(ctx context.Context, ops []layer.TreeOp) (layer.TreeBatchResult, error)
}

func tempLayerIno(tempID uint32) layer.Ino {
	return batchTempInoMask | layer.Ino(tempID)
}

func isTempLayerIno(ino layer.Ino) bool {
	return ino&batchTempInoMask != 0
}

func tempIDOfLayerIno(ino layer.Ino) uint32 {
	return uint32(ino &^ batchTempInoMask)
}

func toBatchIno(ino layer.Ino) layer.BatchIno {
	if isTempLayerIno(ino) {
		return layer.BatchIno{TempID: tempIDOfLayerIno(ino)}
	}
	return layer.BatchIno{Ino: ino}
}

func (r *diffReplayer) renameOp(ctx context.Context, oldDir layer.Ino, oldName string, newDir layer.Ino, newName string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind:    layer.TreeOpRename,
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

func (r *diffReplayer) unlinkOp(ctx context.Context, dir layer.Ino, name string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind: layer.TreeOpUnlink,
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

func (r *diffReplayer) rmdirOp(ctx context.Context, dir layer.Ino, name string) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind: layer.TreeOpRmdir,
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

func (r *diffReplayer) linkOp(ctx context.Context, dir layer.Ino, name string, target layer.Ino) error {
	if r.batchWriter != nil {
		r.batchOps = append(r.batchOps, layer.TreeOp{
			Kind:   layer.TreeOpLink,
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

func (r *diffReplayer) createEntry(ctx context.Context, parentLayer layer.Ino, name string, child *ParsedInode) error {
	meta := createMetaFromParsed(child)
	if r.batchWriter != nil {
		r.nextTempID++
		tid := r.nextTempID
		op := layer.TreeOp{
			AssignTempID: tid,
			Dir:          toBatchIno(parentLayer),
			Name:         name,
			CreateMeta:   meta,
		}
		switch child.Kind {
		case layer.KindDir:
			op.Kind = layer.TreeOpMkdir
		case layer.KindRegular:
			op.Kind = layer.TreeOpCreateFile
		case layer.KindSymlink:
			op.Kind = layer.TreeOpSymlink
			op.SymlinkTarget = child.SymlinkTarget
		case layer.KindFIFO, layer.KindChar, layer.KindBlock, layer.KindSocket:
			op.Kind = layer.TreeOpMknod
			op.EntryKind = child.Kind
		default:
			return fmt.Errorf("%w: unsupported inode kind %v", ErrInvalidFormat, child.Kind)
		}
		r.batchOps = append(r.batchOps, op)
		newIno := tempLayerIno(tid)
		r.ext4ToLayer[child.Ext4Ino] = newIno
		r.createdInos[newIno] = true
		r.tracker.addLink(parentLayer, name, newIno, child.Kind)
		r.mutatedDirs[parentLayer] = true
		return nil
	}

	var (
		attr layer.Attr
		err  error
	)
	switch child.Kind {
	case layer.KindDir:
		attr, err = r.upper.Mkdir(ctx, parentLayer, name, meta)
	case layer.KindRegular:
		attr, err = r.upper.CreateFile(ctx, parentLayer, name, meta)
	case layer.KindSymlink:
		attr, err = r.upper.Symlink(ctx, parentLayer, name, child.SymlinkTarget, meta)
	case layer.KindFIFO, layer.KindChar, layer.KindBlock, layer.KindSocket:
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

func (r *diffReplayer) remapBatchTempInos(tempToIno map[uint32]layer.Ino) {
	resolve := func(ino layer.Ino) layer.Ino {
		if !isTempLayerIno(ino) {
			return ino
		}
		return tempToIno[tempIDOfLayerIno(ino)]
	}
	for ext4Ino, lino := range r.ext4ToLayer {
		if isTempLayerIno(lino) {
			r.ext4ToLayer[ext4Ino] = resolve(lino)
		}
	}
	if len(r.createdInos) > 0 {
		remapped := make(map[layer.Ino]bool, len(r.createdInos))
		for lino, v := range r.createdInos {
			remapped[resolve(lino)] = v
		}
		r.createdInos = remapped
	}
	if len(r.mutatedDirs) > 0 {
		remapped := make(map[layer.Ino]bool, len(r.mutatedDirs))
		for lino, v := range r.mutatedDirs {
			remapped[resolve(lino)] = v
		}
		r.mutatedDirs = remapped
	}
	if r.tracker != nil {
		remappedParents := make(map[layer.Ino]layer.Ino, len(r.tracker.dirParent))
		for child, parent := range r.tracker.dirParent {
			remappedParents[resolve(child)] = resolve(parent)
		}
		r.tracker.dirParent = remappedParents

		remappedLinks := make(map[layer.Ino][]upperLink, len(r.tracker.inoLinks))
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
