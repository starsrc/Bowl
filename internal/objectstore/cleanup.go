package objectstore

import (
	"context"
	"time"
)

const (
	pendingSweepBatchSize = 256
	cleanupTimeout        = 10 * time.Second
)

type PendingSweepOptions struct {
	ListPending   func(ctx context.Context, limit int) ([]string, error)
	DeletePending func(ctx context.Context, keys []string) error
}

func CleanupPutObjects(objects Deleter, extentGroups ...[]Extent) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	for _, group := range extentGroups {
		for _, ext := range group {
			_ = objects.Delete(ctx, ext.Key)
		}
	}
}

func SweepPendingDeletes(ctx context.Context, objects Deleter, keys []string, opts PendingSweepOptions) {
	attempted := make(map[string]struct{}, len(keys))
	sweep := func(batch []string) bool {
		var done []string
		progressed := false
		for _, k := range batch {
			if _, seen := attempted[k]; seen {
				continue
			}
			attempted[k] = struct{}{}
			progressed = true
			if err := objects.Delete(ctx, ObjectKey(k)); err != nil {
				continue
			}
			done = append(done, k)
		}
		if len(done) > 0 {
			_ = opts.DeletePending(ctx, done)
		}
		return progressed
	}

	sweep(keys)
	if opts.ListPending == nil {
		return
	}
	for ctx.Err() == nil {
		rows, err := opts.ListPending(ctx, pendingSweepBatchSize)
		if err != nil || !sweep(rows) || len(rows) < pendingSweepBatchSize {
			return
		}
	}
}
