package env

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

type flightCall[V any] struct {
	done chan struct{}
	val  V
	err  error
}

type flightGroup[K comparable, V any] struct {
	mu    sync.Mutex
	calls map[K]*flightCall[V]
}

func (g *flightGroup[K, V]) do(ctx context.Context, key K, fn func(context.Context) (V, error)) (V, error) {
	var zero V
	for {
		g.mu.Lock()
		if g.calls == nil {
			g.calls = make(map[K]*flightCall[V])
		}
		if call, ok := g.calls[key]; ok {
			g.mu.Unlock()
			select {
			case <-call.done:
			case <-ctx.Done():
				return zero, ctx.Err()
			}
			if call.err != nil {
				if (errors.Is(call.err, context.Canceled) || errors.Is(call.err, context.DeadlineExceeded)) && ctx.Err() == nil {
					continue
				}
				return zero, call.err
			}
			return call.val, nil
		}

		call := &flightCall[V]{done: make(chan struct{})}
		g.calls[key] = call
		g.mu.Unlock()

		completed := false
		func() {
			defer func() {
				if !completed {
					g.mu.Lock()
					if g.calls[key] == call {
						delete(g.calls, key)
						call.err = fmt.Errorf("%w: singleflight panicked", ErrInvalidFormat)
						close(call.done)
					}
					g.mu.Unlock()
				}
			}()
			call.val, call.err = fn(ctx)
			completed = true
			g.mu.Lock()
			delete(g.calls, key)
			close(call.done)
			g.mu.Unlock()
		}()
		return call.val, call.err
	}
}
