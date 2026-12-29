package layer

import "context"

func (s *Store) SetAttr(ctx context.Context, id LayerID, ino Ino, in SetAttrInput) (Attr, error) {
	_, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:    TreeOpSetAttr,
		Target:  BatchIno{Ino: ino},
		SetAttr: in,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[ino], nil
}

func (s *Store) CreateFile(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:         TreeOpCreateFile,
		AssignTempID: 1,
		Dir:          BatchIno{Ino: dirIno},
		Name:         name,
		CreateMeta:   meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.TempToIno[1]], nil
}

func (s *Store) Mkdir(ctx context.Context, id LayerID, dirIno Ino, name string, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:         TreeOpMkdir,
		AssignTempID: 1,
		Dir:          BatchIno{Ino: dirIno},
		Name:         name,
		CreateMeta:   meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.TempToIno[1]], nil
}

func (s *Store) Symlink(ctx context.Context, id LayerID, dirIno Ino, name, target string, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:          TreeOpSymlink,
		AssignTempID:  1,
		Dir:           BatchIno{Ino: dirIno},
		Name:          name,
		SymlinkTarget: target,
		CreateMeta:    meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.TempToIno[1]], nil
}

func (s *Store) Mknod(ctx context.Context, id LayerID, dirIno Ino, name string, kind Kind, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:         TreeOpMknod,
		AssignTempID: 1,
		Dir:          BatchIno{Ino: dirIno},
		Name:         name,
		EntryKind:    kind,
		CreateMeta:   meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.TempToIno[1]], nil
}

func (s *Store) Link(ctx context.Context, id LayerID, dirIno Ino, name string, targetIno Ino) (Attr, error) {
	_, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:   TreeOpLink,
		Dir:    BatchIno{Ino: dirIno},
		Name:   name,
		Target: BatchIno{Ino: targetIno},
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[targetIno], nil
}

func (s *Store) Unlink(ctx context.Context, id LayerID, dirIno Ino, name string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind: TreeOpUnlink,
		Dir:  BatchIno{Ino: dirIno},
		Name: name,
	}}, TreeBatchOptions{})
	return err
}

func (s *Store) Rmdir(ctx context.Context, id LayerID, dirIno Ino, name string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind: TreeOpRmdir,
		Dir:  BatchIno{Ino: dirIno},
		Name: name,
	}}, TreeBatchOptions{})
	return err
}

func (s *Store) Rename(ctx context.Context, id LayerID, oldDirIno Ino, oldName string, newDirIno Ino, newName string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:    TreeOpRename,
		Dir:     BatchIno{Ino: oldDirIno},
		Name:    oldName,
		NewDir:  BatchIno{Ino: newDirIno},
		NewName: newName,
	}}, TreeBatchOptions{})
	return err
}
