package export

import (
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

const exportBatchSize = 4096

type Store struct {
	base *core.Base
}

func New(base *core.Base) *Store {
	return &Store{base: base}
}

func decodeXattrs(raw []byte) (map[string][]byte, error) {
	encoded, err := core.UnmarshalXattrs(raw)
	if err != nil {
		return nil, err
	}
	if len(encoded) == 0 {
		return nil, nil
	}
	out := make(map[string][]byte, len(encoded))
	for name, val := range encoded {
		decoded, err := base64.StdEncoding.DecodeString(val)
		if err != nil {
			return nil, fmt.Errorf("%w: decode xattr %q: %w", core.ErrIntegrityMismatch, name, err)
		}
		if decoded == nil {
			decoded = []byte{}
		}
		out[name] = decoded
	}
	return out, nil
}

func loadExportedInodes(ctx context.Context, q *sqlcgen.Queries, inodeIDs []int64, resolveAllKinds bool) ([]core.ExportedInode, error) {
	if len(inodeIDs) == 0 {
		return []core.ExportedInode{}, nil
	}

	uniqIDs := slices.Clone(inodeIDs)
	slices.Sort(uniqIDs)
	uniqIDs = slices.Compact(uniqIDs)

	rows := make([]sqlcgen.LayerInode, 0, len(uniqIDs))
	for start := 0; start < len(uniqIDs); start += exportBatchSize {
		end := min(start+exportBatchSize, len(uniqIDs))
		batch, err := q.GetInodesByIDs(ctx, uniqIDs[start:end])
		if err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
	}
	if len(rows) != len(uniqIDs) {
		return nil, fmt.Errorf("%w: loaded %d inodes, expected %d", core.ErrIntegrityMismatch, len(rows), len(uniqIDs))
	}

	slices.SortFunc(rows, func(a, b sqlcgen.LayerInode) int {
		return cmp.Compare(a.Ino, b.Ino)
	})

	kindByIno := make(map[core.Ino]core.Kind, len(rows))
	var dirRootIDs []int64
	for _, row := range rows {
		kind := core.Kind(row.Kind)
		kindByIno[core.Ino(row.Ino)] = kind
		if kind == core.KindDir && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			dirRootIDs = append(dirRootIDs, row.DirRootID.Int64)
		}
	}

	dirEntriesByRoot := make(map[int64][]core.DirEntry, len(dirRootIDs))
	if len(dirRootIDs) > 0 {
		slices.Sort(dirRootIDs)
		dirRootIDs = slices.Compact(dirRootIDs)
		for start := 0; start < len(dirRootIDs); start += exportBatchSize {
			end := min(start+exportBatchSize, len(dirRootIDs))
			leaves, err := q.CollectDirLeafEntriesBatch(ctx, dirRootIDs[start:end])
			if err != nil {
				return nil, err
			}
			for _, leaf := range leaves {
				m, err := core.UnmarshalDirEntries(leaf.Entries)
				if err != nil {
					return nil, err
				}
				list := dirEntriesByRoot[leaf.OriginRootID]
				for name, childIno := range m {
					list = append(list, core.DirEntry{
						Name: name,
						Ino:  core.Ino(childIno),
					})
				}
				dirEntriesByRoot[leaf.OriginRootID] = list
			}
		}
	}

	out := make([]core.ExportedInode, len(rows))
	for i, row := range rows {
		xattrs, err := decodeXattrs(row.Xattrs)
		if err != nil {
			return nil, err
		}
		exp := core.ExportedInode{
			Attr:          core.InodeToAttr(row),
			ParentIno:     core.Ino(row.ParentIno),
			SymlinkTarget: row.SymlinkTarget,
			Xattrs:        xattrs,
		}
		switch exp.Attr.Kind {
		case core.KindRegular:
			extents, err := core.UnmarshalExtents(row.Extents)
			if err != nil {
				return nil, err
			}
			exp.Extents = extents
		case core.KindDir:
			entries := dirEntriesByRoot[core.NullableInt64(row.DirRootID)]
			if entries == nil {
				entries = []core.DirEntry{}
			} else {
				entries = slices.Clone(entries)
			}
			slices.SortFunc(entries, func(a, b core.DirEntry) int {
				return cmp.Compare(a.Name, b.Name)
			})
			for j := range entries {
				if k, ok := kindByIno[entries[j].Ino]; ok {
					entries[j].Kind = k
				} else if resolveAllKinds {
					return nil, fmt.Errorf("%w: dir ino %d references missing child ino %d", core.ErrIntegrityMismatch, exp.Attr.Ino, entries[j].Ino)
				}
			}
			exp.Entries = entries
		}
		out[i] = exp
	}

	return out, nil
}

func (s *Store) ExportTree(ctx context.Context, id core.LayerID) ([]core.ExportedInode, error) {
	if ctx == nil {
		return nil, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var result []core.ExportedInode
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if layerRow.State != string(core.StateSealed) {
			return core.ErrNotSealed
		}

		inodeIDs, err := q.ListInodeTreeInodeIDs(ctx, layerRow.InodeTreeRoot)
		if err != nil {
			return err
		}
		result, err = loadExportedInodes(ctx, q, inodeIDs, true)
		return err
	}); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Store) ExportTreeDelta(ctx context.Context, baseID, targetID core.LayerID) (core.TreeDelta, error) {
	if ctx == nil {
		return core.TreeDelta{}, core.ErrNilContext
	}
	if err := core.ValidateLayerID(baseID); err != nil {
		return core.TreeDelta{}, err
	}
	if err := core.ValidateLayerID(targetID); err != nil {
		return core.TreeDelta{}, err
	}
	if err := ctx.Err(); err != nil {
		return core.TreeDelta{}, err
	}

	var delta core.TreeDelta
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		baseLayer, err := q.GetLayer(ctx, string(baseID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if baseLayer.State != string(core.StateSealed) {
			return core.ErrNotSealed
		}
		if baseID == targetID {
			delta = core.TreeDelta{SameTree: true}
			return nil
		}

		targetLayer, err := q.GetLayer(ctx, string(targetID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		if targetLayer.State != string(core.StateSealed) {
			return core.ErrNotSealed
		}
		if baseLayer.InodeTreeRoot == targetLayer.InodeTreeRoot {
			delta = core.TreeDelta{SameTree: true}
			return nil
		}

		changes, err := core.CollectInodeChanges(ctx, q, baseLayer.InodeTreeRoot, targetLayer.InodeTreeRoot)
		if err != nil {
			return err
		}
		if len(changes) == 0 {
			delta = core.TreeDelta{SameTree: true}
			return nil
		}

		var deletedInos []core.Ino
		var upsertedIDs []int64
		for ino, ch := range changes {
			if ch.NewID == 0 {
				deletedInos = append(deletedInos, ino)
			} else {
				upsertedIDs = append(upsertedIDs, ch.NewID)
			}
		}
		slices.Sort(deletedInos)

		upserted, err := loadExportedInodes(ctx, q, upsertedIDs, false)
		if err != nil {
			return err
		}
		delta = core.TreeDelta{
			SameTree:    false,
			DeletedInos: deletedInos,
			Upserted:    upserted,
		}
		return nil
	}); err != nil {
		return core.TreeDelta{}, err
	}
	return delta, nil
}
