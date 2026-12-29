package fstree

import "context"

func (s *Store) SetAttr(ctx context.Context, id TreeID, ino Ino, in SetAttrInput) (Attr, error) {
	_, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:    TreeOpSetAttr,
		Target:  ino,
		SetAttr: in,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[ino], nil
}

func (s *Store) CreateFile(ctx context.Context, id TreeID, dirIno Ino, name string, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:       TreeOpCreateFile,
		Dir:        dirIno,
		Name:       name,
		CreateMeta: meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.CreatedInos[0]], nil
}

func (s *Store) Mkdir(ctx context.Context, id TreeID, dirIno Ino, name string, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:       TreeOpMkdir,
		Dir:        dirIno,
		Name:       name,
		CreateMeta: meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.CreatedInos[0]], nil
}

func (s *Store) Symlink(ctx context.Context, id TreeID, dirIno Ino, name, target string, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:          TreeOpSymlink,
		Dir:           dirIno,
		Name:          name,
		SymlinkTarget: target,
		CreateMeta:    meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.CreatedInos[0]], nil
}

func (s *Store) Mknod(ctx context.Context, id TreeID, dirIno Ino, name string, kind Kind, meta CreateMeta) (Attr, error) {
	res, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:       TreeOpMknod,
		Dir:        dirIno,
		Name:       name,
		EntryKind:  kind,
		CreateMeta: meta,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[res.CreatedInos[0]], nil
}

func (s *Store) Link(ctx context.Context, id TreeID, dirIno Ino, name string, targetIno Ino) (Attr, error) {
	_, attrs, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:   TreeOpLink,
		Dir:    dirIno,
		Name:   name,
		Target: targetIno,
	}}, TreeBatchOptions{})
	if err != nil {
		return Attr{}, err
	}
	return attrs[targetIno], nil
}

func (s *Store) Unlink(ctx context.Context, id TreeID, dirIno Ino, name string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind: TreeOpUnlink,
		Dir:  dirIno,
		Name: name,
	}}, TreeBatchOptions{})
	return err
}

func (s *Store) Rmdir(ctx context.Context, id TreeID, dirIno Ino, name string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind: TreeOpRmdir,
		Dir:  dirIno,
		Name: name,
	}}, TreeBatchOptions{})
	return err
}

func (s *Store) Rename(ctx context.Context, id TreeID, oldDirIno Ino, oldName string, newDirIno Ino, newName string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:    TreeOpRename,
		Dir:     oldDirIno,
		Name:    oldName,
		NewDir:  newDirIno,
		NewName: newName,
	}}, TreeBatchOptions{})
	return err
}
