package volume

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
	"github.com/starsrc/bowl/pkg/pg"
)

const (
	defaultFileMode uint32 = 0o644
	defaultDirMode  uint32 = 0o755
	maxFileMode     uint32 = 0o7777
)

type Attr struct {
	Kind          Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Size          int64
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
	ContentHash   string
}

type DirEntry struct {
	Name          string
	Kind          Kind
	Mode          uint32
	UID           uint32
	GID           uint32
	Size          int64
	Mtime         time.Time
	Ctime         time.Time
	SymlinkTarget string
}

type WritePathOptions struct {
	Mode         uint32
	MountID      MountID
	MkdirParents bool
}

type DeletePathOptions struct {
	MountID   MountID
	Recursive bool
	OnlyDir   bool
	OnlyFile  bool
}

type SetAttrOptions struct {
	MountID MountID
	Mode    *uint32
	UID     *uint32
	GID     *uint32
	Mtime   *time.Time
	Size    *int64
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (s *Store) StatPath(ctx context.Context, volID VolumeID, ref, p string) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if ref == "" {
		return Attr{}, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	var (
		attr   Attr
		target refTarget
	)
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		target, err = resolveRefTargetTx(ctx, q, volID, ref)
		if err != nil || target.workspaceID != "" {
			return err
		}
		if clean == "/" {
			attr = Attr{Kind: KindDir, Mode: defaultDirMode}
			return nil
		}
		entry, err := lookupPath(ctx, q, target.rootHash, segs, nil)
		if err != nil {
			return err
		}
		attr = Attr{
			Kind:          entry.Kind,
			Mode:          entry.Mode,
			UID:           entry.UID,
			GID:           entry.GID,
			Size:          entry.Size,
			Mtime:         time.Unix(0, entry.MtimeNs).UTC(),
			Ctime:         time.Unix(0, entry.CtimeNs).UTC(),
			SymlinkTarget: entry.SymlinkTarget,
			ContentHash:   entry.ContentHash,
		}
		return nil
	}); err != nil {
		return Attr{}, err
	}
	if target.workspaceID == "" {
		return attr, nil
	}
	va, err := s.lookupVFSPath(ctx, target.workspaceID, segs)
	if err != nil {
		return Attr{}, err
	}
	attr = attrFromVFS(va)
	if va.Kind == vfs.KindSymlink {
		linkTarget, err := s.vfs.ReadLink(ctx, target.workspaceID, va.Ino)
		if err != nil {
			return Attr{}, mapVFSErr(err)
		}
		attr.SymlinkTarget = linkTarget
	}
	return attr, nil
}

func (s *Store) ReadDir(ctx context.Context, volID VolumeID, ref, p string) ([]DirEntry, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, err
	}
	if ref == "" {
		return nil, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return nil, err
	}
	var (
		out    []DirEntry
		target refTarget
	)
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		target, err = resolveRefTargetTx(ctx, q, volID, ref)
		if err != nil || target.workspaceID != "" {
			return err
		}
		dirHash := target.rootHash
		if clean != "/" {
			entry, err := lookupPath(ctx, q, target.rootHash, segs, nil)
			if err != nil {
				return err
			}
			if entry.Kind != KindDir {
				return fmt.Errorf("%w: not a directory", ErrInvalidInput)
			}
			dirHash = entry.NodeHash
		}
		node, err := loadTreeNode(ctx, q, dirHash, nil)
		if err != nil {
			return err
		}
		out = make([]DirEntry, len(node.Entries))
		for i, e := range node.Entries {
			out[i] = DirEntry{
				Name:          e.Name,
				Kind:          e.Kind,
				Mode:          e.Mode,
				UID:           e.UID,
				GID:           e.GID,
				Size:          e.Size,
				Mtime:         time.Unix(0, e.MtimeNs).UTC(),
				Ctime:         time.Unix(0, e.CtimeNs).UTC(),
				SymlinkTarget: e.SymlinkTarget,
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if target.workspaceID == "" {
		return out, nil
	}
	dirIno := vfs.RootIno
	if clean != "/" {
		va, err := s.lookupVFSPath(ctx, target.workspaceID, segs)
		if err != nil {
			return nil, err
		}
		dirIno = va.Ino
	}
	vfsEntries, err := s.vfs.ReadDir(ctx, target.workspaceID, dirIno, true)
	if err != nil {
		return nil, mapVFSErr(err)
	}
	out = make([]DirEntry, len(vfsEntries))
	for i, e := range vfsEntries {
		de := DirEntry{
			Name:  e.Name,
			Kind:  Kind(e.Kind),
			Mode:  e.Attr.Mode,
			UID:   e.Attr.UID,
			GID:   e.Attr.GID,
			Size:  e.Attr.Size,
			Mtime: time.Unix(0, e.Attr.MtimeNs).UTC(),
			Ctime: time.Unix(0, e.Attr.CtimeNs).UTC(),
		}
		if e.Kind == vfs.KindSymlink {
			linkTarget, err := s.vfs.ReadLink(ctx, target.workspaceID, e.Ino)
			if err != nil {
				return nil, mapVFSErr(err)
			}
			de.SymlinkTarget = linkTarget
		}
		out[i] = de
	}
	return out, nil
}

func (s *Store) ReadFile(ctx context.Context, volID VolumeID, ref, p string) ([]byte, error) {
	data, _, err := s.ReadFileRange(ctx, volID, ref, p, 0, math.MaxInt64)
	return data, err
}

func (s *Store) ReadFileRange(ctx context.Context, volID VolumeID, ref, p string, off, length int64) ([]byte, int64, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return nil, 0, err
	}
	if ref == "" {
		return nil, 0, fmt.Errorf("%w: ref must not be empty", ErrInvalidInput)
	}
	if off < 0 || length < 0 {
		return nil, 0, fmt.Errorf("%w: negative offset or length", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return nil, 0, err
	}
	if clean == "/" {
		return nil, 0, fmt.Errorf("%w: path is a directory", ErrInvalidInput)
	}

	var (
		entry  Entry
		target refTarget
	)
	if err := pg.ReadTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		var err error
		target, err = resolveRefTargetTx(ctx, q, volID, ref)
		if err != nil || target.workspaceID != "" {
			return err
		}
		entry, err = lookupPath(ctx, q, target.rootHash, segs, nil)
		if err != nil {
			return err
		}
		if entry.Kind != KindRegular {
			return fmt.Errorf("%w: not a regular file", ErrInvalidInput)
		}
		return nil
	}); err != nil {
		return nil, 0, err
	}
	if target.workspaceID != "" {
		va, err := s.lookupVFSPath(ctx, target.workspaceID, segs)
		if err != nil {
			return nil, 0, err
		}
		if va.Kind != vfs.KindRegular {
			return nil, 0, fmt.Errorf("%w: not a regular file", ErrInvalidInput)
		}
		if off >= va.Size || length == 0 {
			return []byte{}, va.Size, nil
		}
		var buf bytes.Buffer
		if _, err := s.vfs.Read(ctx, target.workspaceID, va.Ino, off, min(length, va.Size-off), &buf); err != nil {
			return nil, 0, mapVFSErr(err)
		}
		return buf.Bytes(), va.Size, nil
	}

	if off >= entry.Size || length == 0 {
		return []byte{}, entry.Size, nil
	}
	want := min(length, entry.Size-off)
	buf := make([]byte, want)
	var fileOff, written, crossed int64
	for _, ext := range entry.Extents {
		extEnd := fileOff + ext.Length
		if extEnd <= off {
			fileOff = extEnd
			continue
		}
		if written >= want {
			break
		}
		crossed++
		startInExt := max(off+written-fileOff, 0)
		take := min(ext.Length-startInExt, want-written)
		if ext.Key != "" {
			if _, err := objectstore.ReadExact(ctx, s.objects, ext.Key, buf[written:written+take], ext.Offset+startInExt); err != nil {
				if errors.Is(err, objectstore.ErrIntegrityMismatch) {
					return nil, 0, fmt.Errorf("%w: %w", ErrIntegrityMismatch, err)
				}
				return nil, 0, err
			}
		}
		written += take
		fileOff = extEnd
	}
	s.stats.readOps.Add(1)
	s.stats.readExtents.Add(crossed)
	return buf[:written], entry.Size, nil
}

func (s *Store) WriteFile(ctx context.Context, volID VolumeID, branch, p string, data []byte, opts WritePathOptions) (Branch, error) {
	return s.WriteFileStream(ctx, volID, branch, p, bytes.NewReader(data), opts)
}

func (s *Store) WriteFileStream(ctx context.Context, volID VolumeID, branch, p string, r io.Reader, opts WritePathOptions) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Branch{}, err
	}
	if opts.Mode > maxFileMode {
		return Branch{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, opts.Mode)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Branch{}, err
	}
	if clean == "/" {
		return Branch{}, fmt.Errorf("%w: cannot write file at root", ErrInvalidInput)
	}

	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, opts.MountID)
	if err != nil {
		return Branch{}, err
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	parent := vfs.RootIno
	for _, dir := range dirs {
		a, err := s.vfs.Lookup(ctx, wsID, parent, dir)
		if errors.Is(err, vfs.ErrNotFound) {
			if !opts.MkdirParents {
				return Branch{}, ErrNotFound
			}
			a, err = s.vfs.Mkdir(ctx, wsID, parent, dir, defaultDirMode, 0, 0)
			if errors.Is(err, vfs.ErrAlreadyExists) {
				a, err = s.vfs.Lookup(ctx, wsID, parent, dir)
			}
		}
		if err != nil {
			return Branch{}, mapVFSErr(err)
		}
		parent = a.Ino
	}

	sid := vfs.SessionID(opts.MountID)
	cr := &countingReader{r: r}
	existing, err := s.vfs.Lookup(ctx, wsID, parent, name)
	if err != nil && !errors.Is(err, vfs.ErrNotFound) {
		return Branch{}, mapVFSErr(err)
	}
	if errors.Is(err, vfs.ErrNotFound) || existing.Kind == vfs.KindSymlink {
		if err == nil {
			if err := s.vfs.Unlink(ctx, wsID, sid, parent, name); err != nil {
				return Branch{}, mapVFSErr(err)
			}
		}
		mode := opts.Mode
		if mode == 0 {
			mode = defaultFileMode
		}
		created, err := s.vfs.Create(ctx, wsID, parent, name, mode, 0, 0, true)
		if err != nil {
			return Branch{}, mapVFSErr(err)
		}
		if _, err := s.vfs.WriteAt(ctx, wsID, created.Ino, 0, cr); err != nil {
			_ = s.vfs.Unlink(ctx, wsID, sid, parent, name)
			return Branch{}, mapVFSErr(err)
		}
	} else {
		if existing.Kind == vfs.KindDir {
			return Branch{}, fmt.Errorf("%w: path is a directory", ErrInvalidInput)
		}
		written, err := s.vfs.WriteAt(ctx, wsID, existing.Ino, 0, cr)
		if err != nil {
			return Branch{}, mapVFSErr(err)
		}
		var setOpts vfs.SetAttrOptions
		if cr.n < written.Size {
			sz := cr.n
			setOpts.Size = &sz
		}
		if opts.Mode != 0 && opts.Mode != written.Mode {
			m := opts.Mode
			setOpts.Mode = &m
		}
		if setOpts.Size != nil || setOpts.Mode != nil {
			if _, err := s.vfs.SetAttr(ctx, wsID, existing.Ino, setOpts); err != nil {
				return Branch{}, mapVFSErr(err)
			}
		}
	}

	return s.GetBranch(ctx, volID, branch)
}

func (s *Store) WriteFileAt(ctx context.Context, volID VolumeID, branch, p string, offset int64, r io.Reader, opts WritePathOptions) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Branch{}, err
	}
	if offset < 0 {
		return Branch{}, fmt.Errorf("%w: offset must not be negative", ErrInvalidInput)
	}
	if opts.Mode > maxFileMode {
		return Branch{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, opts.Mode)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Branch{}, err
	}
	if clean == "/" {
		return Branch{}, fmt.Errorf("%w: cannot write file at root", ErrInvalidInput)
	}

	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, opts.MountID)
	if err != nil {
		return Branch{}, err
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	parent := vfs.RootIno
	for _, dir := range dirs {
		a, err := s.vfs.Lookup(ctx, wsID, parent, dir)
		if errors.Is(err, vfs.ErrNotFound) {
			if !opts.MkdirParents {
				return Branch{}, ErrNotFound
			}
			a, err = s.vfs.Mkdir(ctx, wsID, parent, dir, defaultDirMode, 0, 0)
		}
		if err != nil {
			return Branch{}, mapVFSErr(err)
		}
		parent = a.Ino
	}

	existing, err := s.vfs.Lookup(ctx, wsID, parent, name)
	if err != nil && !errors.Is(err, vfs.ErrNotFound) {
		return Branch{}, mapVFSErr(err)
	}
	if errors.Is(err, vfs.ErrNotFound) {
		mode := opts.Mode
		if mode == 0 {
			mode = defaultFileMode
		}
		created, err := s.vfs.Create(ctx, wsID, parent, name, mode, 0, 0, true)
		if err != nil {
			return Branch{}, mapVFSErr(err)
		}
		if _, err := s.vfs.WriteAt(ctx, wsID, created.Ino, offset, r); err != nil {
			_ = s.vfs.Unlink(ctx, wsID, vfs.SessionID(opts.MountID), parent, name)
			return Branch{}, mapVFSErr(err)
		}
	} else {
		if existing.Kind != vfs.KindRegular {
			return Branch{}, fmt.Errorf("%w: not a regular file", ErrInvalidInput)
		}
		if _, err := s.vfs.WriteAt(ctx, wsID, existing.Ino, offset, r); err != nil {
			return Branch{}, mapVFSErr(err)
		}
	}

	return s.GetBranch(ctx, volID, branch)
}

func (s *Store) DeletePath(ctx context.Context, volID VolumeID, branch, p string, opts DeletePathOptions) (Branch, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Branch{}, err
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Branch{}, err
	}
	if clean == "/" {
		return Branch{}, fmt.Errorf("%w: cannot delete root", ErrInvalidInput)
	}
	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, opts.MountID)
	if err != nil {
		return Branch{}, err
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	parentAttr, err := s.lookupVFSPath(ctx, wsID, dirs)
	if err != nil {
		return Branch{}, err
	}
	target, err := s.vfs.Lookup(ctx, wsID, parentAttr.Ino, name)
	if err != nil {
		return Branch{}, mapVFSErr(err)
	}
	if opts.OnlyDir && target.Kind != vfs.KindDir {
		return Branch{}, fmt.Errorf("%w: not a directory", ErrInvalidInput)
	}
	if opts.OnlyFile && target.Kind == vfs.KindDir {
		return Branch{}, fmt.Errorf("%w: is a directory", ErrInvalidInput)
	}

	sid := vfs.SessionID(opts.MountID)
	if target.Kind != vfs.KindDir {
		if err := s.vfs.Unlink(ctx, wsID, sid, parentAttr.Ino, name); err != nil {
			return Branch{}, mapVFSErr(err)
		}
	} else {
		if opts.Recursive {
			var rmDir func(dirIno vfs.Ino) error
			rmDir = func(dirIno vfs.Ino) error {
				entries, err := s.vfs.ReadDir(ctx, wsID, dirIno, false)
				if err != nil {
					return mapVFSErr(err)
				}
				for _, e := range entries {
					if e.Kind == vfs.KindDir {
						if err := rmDir(e.Ino); err != nil {
							return err
						}
						if err := s.vfs.Rmdir(ctx, wsID, dirIno, e.Name); err != nil {
							return mapVFSErr(err)
						}
					} else if err := s.vfs.Unlink(ctx, wsID, sid, dirIno, e.Name); err != nil {
						return mapVFSErr(err)
					}
				}
				return nil
			}
			if err := rmDir(target.Ino); err != nil {
				return Branch{}, err
			}
		}
		if err := s.vfs.Rmdir(ctx, wsID, parentAttr.Ino, name); err != nil {
			return Branch{}, mapVFSErr(err)
		}
	}
	return s.GetBranch(ctx, volID, branch)
}

func (s *Store) Mkdir(ctx context.Context, volID VolumeID, branch, p string, mode uint32, mountID MountID) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Attr{}, err
	}
	if mode > maxFileMode {
		return Attr{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, mode)
	}
	if mode == 0 {
		mode = defaultDirMode
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	if clean == "/" {
		return Attr{}, ErrAlreadyExists
	}
	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, mountID)
	if err != nil {
		return Attr{}, err
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	parentAttr, err := s.lookupVFSPath(ctx, wsID, dirs)
	if err != nil {
		return Attr{}, err
	}
	va, err := s.vfs.Mkdir(ctx, wsID, parentAttr.Ino, name, mode, 0, 0)
	if err != nil {
		return Attr{}, mapVFSErr(err)
	}
	return attrFromVFS(va), nil
}

func (s *Store) Symlink(ctx context.Context, volID VolumeID, branch, p, target string, mountID MountID) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Attr{}, err
	}
	if target == "" || !utf8.ValidString(target) || strings.IndexByte(target, 0) >= 0 {
		return Attr{}, fmt.Errorf("%w: invalid symlink target", ErrInvalidInput)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	if clean == "/" {
		return Attr{}, ErrAlreadyExists
	}
	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, mountID)
	if err != nil {
		return Attr{}, err
	}
	dirs, name := segs[:len(segs)-1], segs[len(segs)-1]
	parentAttr, err := s.lookupVFSPath(ctx, wsID, dirs)
	if err != nil {
		return Attr{}, err
	}
	va, err := s.vfs.Symlink(ctx, wsID, parentAttr.Ino, name, target, 0, 0)
	if err != nil {
		return Attr{}, mapVFSErr(err)
	}
	attr := attrFromVFS(va)
	attr.SymlinkTarget = target
	return attr, nil
}

func (s *Store) Rename(ctx context.Context, volID VolumeID, branch, oldPath, newPath string, mountID MountID) error {
	if err := ValidateVolumeID(volID); err != nil {
		return err
	}
	if err := ValidateRefName(branch); err != nil {
		return err
	}
	cleanOld, oldSegs, err := normalizePath(oldPath)
	if err != nil {
		return err
	}
	cleanNew, newSegs, err := normalizePath(newPath)
	if err != nil {
		return err
	}
	if cleanOld == "/" || cleanNew == "/" {
		return fmt.Errorf("%w: cannot rename root", ErrInvalidInput)
	}
	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, mountID)
	if err != nil {
		return err
	}
	oldParent, err := s.lookupVFSPath(ctx, wsID, oldSegs[:len(oldSegs)-1])
	if err != nil {
		return err
	}
	newParent, err := s.lookupVFSPath(ctx, wsID, newSegs[:len(newSegs)-1])
	if err != nil {
		return err
	}
	return mapVFSErr(s.vfs.Rename(ctx, wsID, vfs.SessionID(mountID), oldParent.Ino, oldSegs[len(oldSegs)-1], newParent.Ino, newSegs[len(newSegs)-1], 0))
}

func (s *Store) SetAttr(ctx context.Context, volID VolumeID, branch, p string, opts SetAttrOptions) (Attr, error) {
	if err := ValidateVolumeID(volID); err != nil {
		return Attr{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Attr{}, err
	}
	if opts.Mode != nil && *opts.Mode > maxFileMode {
		return Attr{}, fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, *opts.Mode)
	}
	clean, segs, err := normalizePath(p)
	if err != nil {
		return Attr{}, err
	}
	if clean == "/" {
		return Attr{Kind: KindDir, Mode: defaultDirMode}, nil
	}
	wsID, err := s.ensureBranchWorkspace(ctx, volID, branch, opts.MountID)
	if err != nil {
		return Attr{}, err
	}
	target, err := s.lookupVFSPath(ctx, wsID, segs)
	if err != nil {
		return Attr{}, err
	}
	vopts := vfs.SetAttrOptions{
		Mode: opts.Mode,
		UID:  opts.UID,
		GID:  opts.GID,
		Size: opts.Size,
	}
	if opts.Mtime != nil {
		mt := opts.Mtime.UTC().UnixNano()
		vopts.MtimeNs = &mt
	}
	va, err := s.vfs.SetAttr(ctx, wsID, target.Ino, vopts)
	if err != nil {
		return Attr{}, mapVFSErr(err)
	}
	attr := attrFromVFS(va)
	if va.Kind == vfs.KindSymlink {
		linkTarget, err := s.vfs.ReadLink(ctx, wsID, va.Ino)
		if err != nil {
			return Attr{}, mapVFSErr(err)
		}
		attr.SymlinkTarget = linkTarget
	}
	return attr, nil
}

func (s *Store) ensureBranchWorkspace(ctx context.Context, volID VolumeID, branch string, mountID MountID) (vfs.WorkspaceID, error) {
	now := time.Now().UTC().UnixNano()
	var wsID vfs.WorkspaceID
	if err := pg.WriteTx(ctx, s.db, func(tx pgx.Tx) error {
		q := sqlcgen.New(tx)
		vol, err := q.GetVolumeForShare(ctx, string(volID))
		if err != nil {
			return mapNotFoundErr(err)
		}
		if err := s.assertWriter(ctx, tx, q, volID, branch, mountID, now); err != nil {
			return err
		}
		b, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(volID),
			Name:     branch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if b.WorkspaceID.Valid {
			wsID = vfs.WorkspaceID(b.WorkspaceID.String)
			return nil
		}
		workNode, err := q.GetTreeNode(ctx, b.WorkRootHash)
		if err != nil {
			return mapNotFoundErr(err)
		}
		wsID, err = s.vfs.CreateWorkspaceTx(ctx, tx, vfs.CreateWorkspaceOptions{
			BaseRootHash: b.WorkRootHash,
			UsedBytes:    workNode.SubtreeBytes,
			UsedFiles:    workNode.SubtreeFiles,
			MaxBytes:     vol.MaxBytes,
			MaxFiles:     vol.MaxFiles,
		})
		if err != nil {
			return err
		}
		return q.UpdateBranchWorkspace(ctx, sqlcgen.UpdateBranchWorkspaceParams{
			VolumeID:    string(volID),
			Name:        branch,
			WorkspaceID: pgtype.Text{String: string(wsID), Valid: true},
			UpdatedAtNs: now,
		})
	}); err != nil {
		return "", err
	}
	return wsID, nil
}

func (s *Store) lookupVFSPath(ctx context.Context, ws vfs.WorkspaceID, segs []string) (vfs.Attr, error) {
	if len(segs) == 0 {
		attr, err := s.vfs.GetAttr(ctx, ws, vfs.RootIno)
		return attr, mapVFSErr(err)
	}
	parent := vfs.RootIno
	var attr vfs.Attr
	for _, seg := range segs {
		var err error
		attr, err = s.vfs.Lookup(ctx, ws, parent, seg)
		if err != nil {
			return vfs.Attr{}, mapVFSErr(err)
		}
		parent = attr.Ino
	}
	return attr, nil
}

func normalizePath(raw string) (string, []string, error) {
	if !utf8.ValidString(raw) || strings.IndexByte(raw, 0) >= 0 {
		return "", nil, fmt.Errorf("%w: invalid path", ErrInvalidInput)
	}
	clean := path.Clean("/" + raw)
	if clean == "/" {
		return "/", nil, nil
	}
	segs := strings.Split(clean[1:], "/")
	for _, seg := range segs {
		if len(seg) > 255 {
			return "", nil, fmt.Errorf("%w: invalid path segment %q", ErrInvalidInput, seg)
		}
	}
	return clean, segs, nil
}

func lookupPath(ctx context.Context, q *sqlcgen.Queries, rootHash string, segs []string, cache map[string]treeNode) (Entry, error) {
	curHash := rootHash
	for i, seg := range segs {
		node, err := loadTreeNode(ctx, q, curHash, cache)
		if err != nil {
			return Entry{}, err
		}
		idx, found := slices.BinarySearchFunc(node.Entries, seg, func(e Entry, target string) int {
			return cmp.Compare(e.Name, target)
		})
		if !found {
			return Entry{}, ErrNotFound
		}
		e := node.Entries[idx]
		if i == len(segs)-1 {
			return e, nil
		}
		if e.Kind != KindDir {
			return Entry{}, fmt.Errorf("%w: not a directory", ErrInvalidInput)
		}
		curHash = e.NodeHash
	}
	return Entry{}, ErrNotFound
}

func attrFromVFS(a vfs.Attr) Attr {
	return Attr{
		Kind:  Kind(a.Kind),
		Mode:  a.Mode,
		UID:   a.UID,
		GID:   a.GID,
		Size:  a.Size,
		Mtime: time.Unix(0, a.MtimeNs).UTC(),
		Ctime: time.Unix(0, a.CtimeNs).UTC(),
	}
}

func mapVFSErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, vfs.ErrNotFound):
		return ErrNotFound
	case errors.Is(err, vfs.ErrAlreadyExists):
		return ErrAlreadyExists
	case errors.Is(err, vfs.ErrQuotaExceeded):
		return ErrQuotaExceeded
	case errors.Is(err, vfs.ErrNotEmpty):
		return fmt.Errorf("%w: directory not empty", ErrConflict)
	case errors.Is(err, vfs.ErrNotDir), errors.Is(err, vfs.ErrIsDir), errors.Is(err, vfs.ErrInvalidInput):
		return fmt.Errorf("%w: %v", ErrInvalidInput, err)
	case errors.Is(err, vfs.ErrSessionClosed):
		return ErrMountActive
	default:
		return err
	}
}
