package xattr

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/core"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

type Store struct {
	base *core.Base
}

func New(base *core.Base) *Store {
	return &Store{base: base}
}

func (s *Store) GetXattr(ctx context.Context, id core.LayerID, ino core.Ino, name string) ([]byte, error) {
	if ctx == nil {
		return nil, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := core.ValidateIno(ino); err != nil {
		return nil, err
	}
	if err := core.ValidateXattrName(name); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var value []byte
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrs, err := core.UnmarshalXattrs(inodeRow.Xattrs)
		if err != nil {
			return err
		}
		encoded, ok := xattrs[name]
		if !ok {
			return core.ErrXattrNotFound
		}
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return fmt.Errorf("%w: decode xattr %q: %w", core.ErrIntegrityMismatch, name, err)
		}
		if decoded == nil {
			decoded = []byte{}
		}
		value = decoded
		return nil
	}); err != nil {
		return nil, err
	}
	return value, nil
}

func (s *Store) SetXattr(ctx context.Context, id core.LayerID, ino core.Ino, name string, value []byte) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := core.ValidateIno(ino); err != nil {
		return err
	}
	if err := core.ValidateXattrName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.base.NowNS()
	encoded := base64.StdEncoding.EncodeToString(value)

	return s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		if _, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino); err != nil {
			return err
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.InodeID(ino)
		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{targetID})
		if err != nil {
			return err
		}
		row, cloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[targetID])
		if err != nil {
			return err
		}

		xattrs, err := core.UnmarshalXattrs(row.Xattrs)
		if err != nil {
			return err
		}
		xattrs[name] = encoded
		raw, err := core.MarshalXattrs(xattrs)
		if err != nil {
			return err
		}
		row.Xattrs = raw
		row.CtimeNs = nowNS

		if cloned && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
				Ids:    []int64{row.DirRootID.Int64},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		if err := core.UpdateInodeRow(ctx, q, row); err != nil {
			return err
		}

		if cloned && len(row.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(row.ObjectKeys))
			for _, k := range core.NormalizeKeySet(row.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := core.ApplyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
				return err
			}
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) RemoveXattr(ctx context.Context, id core.LayerID, ino core.Ino, name string) error {
	if ctx == nil {
		return core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return err
	}
	if err := core.ValidateIno(ino); err != nil {
		return err
	}
	if err := core.ValidateXattrName(name); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nowNS := s.base.NowNS()
	return s.base.WithWriteTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := core.LoadLayerWritableForUpdate(ctx, q, id)
		if err != nil {
			return err
		}
		readInode, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrsCheck, err := core.UnmarshalXattrs(readInode.Xattrs)
		if err != nil {
			return err
		}
		if _, ok := xattrsCheck[name]; !ok {
			return core.ErrXattrNotFound
		}

		prepared, err := core.EnsureInodeTreePaths(ctx, q, &layerRow, []core.Ino{ino})
		if err != nil {
			return err
		}
		targetID := prepared.InodeID(ino)
		lockedInodes, err := core.LockInodesOrdered(ctx, q, prepared, []int64{targetID})
		if err != nil {
			return err
		}
		row, cloned, err := core.CowInodeForMutation(ctx, q, prepared, lockedInodes[targetID])
		if err != nil {
			return err
		}

		xattrs, err := core.UnmarshalXattrs(row.Xattrs)
		if err != nil {
			return err
		}
		if _, ok := xattrs[name]; !ok {
			return core.ErrXattrNotFound
		}
		delete(xattrs, name)
		raw, err := core.MarshalXattrs(xattrs)
		if err != nil {
			return err
		}
		row.Xattrs = raw
		row.CtimeNs = nowNS

		if cloned && row.DirRootID.Valid && row.DirRootID.Int64 > 0 {
			if err := q.IncDirNodeRefs(ctx, sqlcgen.IncDirNodeRefsParams{
				Ids:    []int64{row.DirRootID.Int64},
				Deltas: []int64{1},
			}); err != nil {
				return err
			}
		}

		if err := core.UpdateInodeRow(ctx, q, row); err != nil {
			return err
		}

		if cloned && len(row.ObjectKeys) > 0 {
			deltas := make(map[string]int64, len(row.ObjectKeys))
			for _, k := range core.NormalizeKeySet(row.ObjectKeys) {
				deltas[k] = 1
			}
			if _, err := core.ApplyObjectRefDeltas(ctx, q, deltas, nowNS); err != nil {
				return err
			}
		}

		if prepared.RootChanged() {
			if err := q.UpdateLayerTree(ctx, sqlcgen.UpdateLayerTreeParams{
				ID:            layerRow.ID,
				InodeTreeRoot: layerRow.InodeTreeRoot,
				NextIno:       layerRow.NextIno,
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) ListXattr(ctx context.Context, id core.LayerID, ino core.Ino) ([]string, error) {
	if ctx == nil {
		return nil, core.ErrNilContext
	}
	if err := core.ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := core.ValidateIno(ino); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var names []string
	if err := s.base.WithReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return core.ErrNotFound
			}
			return err
		}
		inodeRow, err := core.LookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrs, err := core.UnmarshalXattrs(inodeRow.Xattrs)
		if err != nil {
			return err
		}
		names = make([]string, 0, len(xattrs))
		for k := range xattrs {
			names = append(names, k)
		}
		slices.Sort(names)
		return nil
	}); err != nil {
		return nil, err
	}
	return names, nil
}
