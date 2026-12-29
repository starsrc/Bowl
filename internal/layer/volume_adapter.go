package layer

import (
	"context"
	"fmt"
	"io"

	"github.com/starsrc/bowl/internal/volume"
)

type volumeBackendAdapter struct {
	store *volume.Store
}

func NewVolumeBackend(store *volume.Store) VolumeBackend {
	if store == nil {
		return nil
	}
	return &volumeBackendAdapter{store: store}
}

func (a *volumeBackendAdapter) MaterializeTree(ctx context.Context, baseTreeID volume.TreeID, apply func(w TreeWriter) error) (volume.TreeID, volume.Usage, error) {
	if apply == nil {
		return "", volume.Usage{}, fmt.Errorf("%w: apply function must not be nil", ErrInvalidInput)
	}
	return a.store.MaterializeTree(ctx, baseTreeID, func(w *volume.TreeMaterializer) error {
		return apply(&volumeTreeWriter{w: w})
	})
}

func (a *volumeBackendAdapter) ReclaimCachedTree(ctx context.Context, treeID volume.TreeID) error {
	return a.store.ReclaimCachedTree(ctx, treeID)
}

func (a *volumeBackendAdapter) ExportTree(ctx context.Context, req ExportTreeRequest, visit func(ExportedEntry) error) (ExportTreeResult, error) {
	if visit == nil {
		return ExportTreeResult{}, fmt.Errorf("%w: visit function must not be nil", ErrInvalidInput)
	}
	commit, err := a.store.ResolveRef(ctx, req.VolumeID, req.Ref)
	if err != nil {
		return ExportTreeResult{}, err
	}
	res := ExportTreeResult{CommitID: string(commit.ID)}
	if req.Mode == ExtractModeDiff && req.BaseRef != "" {
		baseCommit, err := a.store.ResolveRef(ctx, req.VolumeID, req.BaseRef)
		if err != nil {
			return ExportTreeResult{}, err
		}
		res.BaseCommitID = string(baseCommit.ID)
	}

	exp, err := a.store.ExportTree(ctx, req.VolumeID, req.Ref, volume.ExportTreeOptions{
		Mode:    volume.ExportMode(req.Mode),
		Subpath: req.Subpath,
		BaseRef: req.BaseRef,
	})
	if err != nil {
		return ExportTreeResult{}, err
	}

	for _, entry := range exp.Entries {
		e := entry
		ee := ExportedEntry{
			Path:          e.Path,
			Attr:          e.Attr,
			SymlinkTarget: e.SymlinkTarget,
			HardlinkPath:  e.HardlinkPath,
			Xattrs:        e.Xattrs,
			Whiteout:      e.Whiteout,
			OpaqueDir:     e.OpaqueDir,
		}
		if !e.Whiteout && !e.OpaqueDir && e.HardlinkPath == "" && e.Attr.Kind == volume.EntryKindRegular {
			ee.Open = func() (io.ReadCloser, error) {
				return exp.OpenFile(ctx, e)
			}
		}
		if err := visit(ee); err != nil {
			return ExportTreeResult{}, err
		}
	}
	return res, nil
}

type volumeTreeWriter struct {
	w *volume.TreeMaterializer
}

func toVolumeEntryMeta(m EntryMeta) volume.EntryMeta {
	return volume.EntryMeta{
		Mode:   m.Mode,
		UID:    m.UID,
		GID:    m.GID,
		Rdev:   m.Rdev,
		Atime:  m.Atime,
		Mtime:  m.Mtime,
		Ctime:  m.Ctime,
		Xattrs: m.Xattrs,
	}
}

func (w *volumeTreeWriter) Stat(ctx context.Context, p string) (volume.Attr, bool, error) {
	return w.w.Stat(ctx, p)
}

func (w *volumeTreeWriter) MkdirAll(ctx context.Context, p string, mode, uid, gid uint32) error {
	return w.w.MkdirAll(ctx, p, mode, uid, gid)
}

func (w *volumeTreeWriter) Mkdir(ctx context.Context, p string, meta EntryMeta) error {
	return w.w.Mkdir(ctx, p, toVolumeEntryMeta(meta))
}

func (w *volumeTreeWriter) WriteFile(ctx context.Context, p string, r io.Reader, size int64, meta EntryMeta) error {
	return w.w.WriteFile(ctx, p, r, size, toVolumeEntryMeta(meta))
}

func (w *volumeTreeWriter) Symlink(ctx context.Context, p, target string, meta EntryMeta) error {
	return w.w.Symlink(ctx, p, target, toVolumeEntryMeta(meta))
}

func (w *volumeTreeWriter) Mknod(ctx context.Context, p string, kind volume.EntryKind, meta EntryMeta) error {
	return w.w.Mknod(ctx, p, kind, toVolumeEntryMeta(meta))
}

func (w *volumeTreeWriter) Link(ctx context.Context, p, targetPath string) error {
	return w.w.Link(ctx, p, targetPath)
}

func (w *volumeTreeWriter) Remove(ctx context.Context, p string) error {
	return w.w.Remove(ctx, p)
}

func (w *volumeTreeWriter) ClearDir(ctx context.Context, p string) error {
	return w.w.ClearDir(ctx, p)
}

func (w *volumeTreeWriter) Flush(ctx context.Context) error {
	return w.w.Flush(ctx)
}
