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
