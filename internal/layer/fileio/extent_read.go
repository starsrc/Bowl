package fileio

import (
	"context"

	"github.com/starsrc/bowl/internal/layer/core"
)

func (s *Store) ReadExtent(ctx context.Context, ext core.FileExtent, dst []byte, relOff int64) (int, error) {
	return core.ReadExtent(ctx, s.base.Objects, ext, dst, relOff)
}

func (s *Store) ReadExtentBatch(ctx context.Context, reqs []core.ExtentReadRequest) ([]core.ExtentReadResult, error) {
	return core.ReadExtentBatch(ctx, s.base.Objects, reqs)
}
