package layer

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer/metadata/sqlcgen"
)

func (s *Store) GetXattr(ctx context.Context, id LayerID, ino Ino, name string) ([]byte, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := validateIno(ino); err != nil {
		return nil, err
	}
	if err := ValidateXattrName(name); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var value []byte
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrs, err := unmarshalXattrs(inodeRow.Xattrs)
		if err != nil {
			return err
		}
		encoded, ok := xattrs[name]
		if !ok {
			return ErrXattrNotFound
		}
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return fmt.Errorf("%w: decode xattr %q: %w", ErrIntegrityMismatch, name, err)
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

func (s *Store) SetXattr(ctx context.Context, id LayerID, ino Ino, name string, value []byte) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:       TreeOpSetXattr,
		Target:     BatchIno{Ino: ino},
		XattrName:  name,
		XattrValue: value,
	}}, TreeBatchOptions{})
	return err
}

func (s *Store) RemoveXattr(ctx context.Context, id LayerID, ino Ino, name string) error {
	_, _, err := s.applyTreeOps(ctx, id, []TreeOp{{
		Kind:      TreeOpRemoveXattr,
		Target:    BatchIno{Ino: ino},
		XattrName: name,
	}}, TreeBatchOptions{})
	return err
}

func (s *Store) ListXattr(ctx context.Context, id LayerID, ino Ino) ([]string, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ValidateLayerID(id); err != nil {
		return nil, err
	}
	if err := validateIno(ino); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var names []string
	if err := s.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		layerRow, err := q.GetLayer(ctx, string(id))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		inodeRow, err := lookupInodeRead(ctx, q, layerRow.InodeTreeRoot, ino)
		if err != nil {
			return err
		}
		xattrs, err := unmarshalXattrs(inodeRow.Xattrs)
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
