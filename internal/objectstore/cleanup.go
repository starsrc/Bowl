package objectstore

import (
	"context"
	"errors"
	"time"
)

const (
	DefaultPendingSweepBatchSize = 256
	DefaultCleanupTimeout        = 10 * time.Second
)

type PendingSweepOptions struct {
	BatchSize        int
	ListPending      func(ctx context.Context, limit int) ([]string, error)
	DeletePendingKey func(ctx context.Context, key string) error
	DeletePending    func(ctx context.Context, keys []string) error
}

type Deleter interface {
	Delete(ctx context.Context, key ObjectKey) error
}

func CleanupPutObjects(objects Deleter, extentGroups ...[]Extent) {
	if objects == nil {
		return
	}
	var seen map[ObjectKey]struct{}
	var keys []ObjectKey
	for _, group := range extentGroups {
		for _, ext := range group {
			if ext.Key == "" {
				continue
			}
			if seen == nil {
				seen = make(map[ObjectKey]struct{}, len(group))
			}
			if _, ok := seen[ext.Key]; ok {
				continue
			}
			seen[ext.Key] = struct{}{}
			keys = append(keys, ext.Key)
		}
	}
	if len(keys) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), DefaultCleanupTimeout)
	defer cancel()
	for _, key := range keys {
		_ = objects.Delete(cleanupCtx, key)
	}
}

func SweepPendingDeletes(ctx context.Context, objects Deleter, keys []string, opts PendingSweepOptions) {
	if objects == nil || ctx == nil || ctx.Err() != nil {
		return
	}
	batchSize := opts.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultPendingSweepBatchSize
	}

	attempted := make(map[string]struct{}, len(keys))
	sweepBatch := func(batch []string) {
		var done []string
		for _, k := range batch {
			if ctx.Err() != nil {
				break
			}
			if k == "" {
				continue
			}
			if _, seen := attempted[k]; seen {
				continue
			}
			attempted[k] = struct{}{}
			err := objects.Delete(ctx, ObjectKey(k))
			if err != nil && !errors.Is(err, ErrNotFound) {
				continue
			}
			if opts.DeletePendingKey != nil {
				_ = opts.DeletePendingKey(ctx, k)
			} else if opts.DeletePending != nil {
				done = append(done, k)
			}
		}
		if len(done) > 0 && opts.DeletePending != nil {
			_ = opts.DeletePending(ctx, done)
		}
	}

	if len(keys) > 0 {
		sweepBatch(keys)
	}

	if opts.ListPending == nil {
		return
	}

	for {
		if ctx.Err() != nil {
			return
		}
		rows, err := opts.ListPending(ctx, batchSize)
		if err != nil || len(rows) == 0 {
			return
		}
		var next []string
		for _, k := range rows {
			if k == "" {
				continue
			}
			if _, seen := attempted[k]; seen {
				continue
			}
			next = append(next, k)
		}
		if len(next) == 0 {
			return
		}
		sweepBatch(next)
		if len(rows) < batchSize {
			return
		}
	}
}
