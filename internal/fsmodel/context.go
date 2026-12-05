package fsmodel

import "context"

type epochCtxKey struct{}

func WithWriterEpoch(ctx context.Context, epoch uint64) context.Context {
	return context.WithValue(ctx, epochCtxKey{}, epoch)
}

func WriterEpochFromContext(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	v, ok := ctx.Value(epochCtxKey{}).(uint64)
	if !ok {
		return 0
	}
	return v
}
