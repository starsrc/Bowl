package bowlvs

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
)

type netnsTask struct {
	fn   func() error
	done chan error
}

type NetNSWorker struct {
	name      string
	tasks     chan netnsTask
	stopCh    chan struct{}
	exitedCh  chan struct{}
	closeOnce sync.Once
}

func NewNetNSWorker(name string) (*NetNSWorker, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || strings.Contains(trimmed, "/") {
		return nil, fmt.Errorf("%w: invalid netns name %q", ErrInvalidConfig, name)
	}
	return NewNetNSWorkerWithInit(trimmed, func() error {
		return enterOrCreateNetNS(trimmed)
	})
}

func NewNetNSWorkerWithInit(name string, initFn func() error) (*NetNSWorker, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || strings.Contains(trimmed, "/") {
		return nil, fmt.Errorf("%w: invalid netns name %q", ErrInvalidConfig, name)
	}

	w := &NetNSWorker{
		name:     trimmed,
		tasks:    make(chan netnsTask),
		stopCh:   make(chan struct{}),
		exitedCh: make(chan struct{}),
	}

	initErrCh := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer close(w.exitedCh)

		if initFn != nil {
			if err := initFn(); err != nil {
				initErrCh <- err
				return
			}
		}
		initErrCh <- nil

		for {
			select {
			case <-w.stopCh:
				return
			case task := <-w.tasks:
				task.done <- task.fn()
			}
		}
	}()

	if err := <-initErrCh; err != nil {
		<-w.exitedCh
		return nil, err
	}
	return w, nil
}

func (w *NetNSWorker) Name() string {
	return w.name
}

func (w *NetNSWorker) Do(ctx context.Context, fn func() error) error {
	if fn == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	task := netnsTask{
		fn:   fn,
		done: make(chan error, 1),
	}
	select {
	case <-w.stopCh:
		return ErrWorkerClosed
	case <-ctx.Done():
		return ctx.Err()
	case w.tasks <- task:
	}

	select {
	case err := <-task.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *NetNSWorker) Close() error {
	w.closeOnce.Do(func() {
		close(w.stopCh)
	})
	<-w.exitedCh
	return nil
}
