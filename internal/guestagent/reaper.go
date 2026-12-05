package guestagent

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type ExitStatus struct {
	PID      int
	ExitCode int
	Signal   int
	Exited   bool
}

type Wait4Func func() (pid int, status ExitStatus, ok bool, err error)

type ReaperOptions struct {
	Wait4      Wait4Func
	PollPeriod time.Duration
}

type WaitHandle struct {
	pid    int
	done   chan struct{}
	once   sync.Once
	mu     sync.Mutex
	status ExitStatus
}

func newWaitHandle(pid int) *WaitHandle {
	return &WaitHandle{
		pid:  pid,
		done: make(chan struct{}),
	}
}

func (h *WaitHandle) complete(st ExitStatus) {
	h.once.Do(func() {
		h.mu.Lock()
		h.status = st
		h.mu.Unlock()
		close(h.done)
	})
}

func (h *WaitHandle) PID() int { return h.pid }

func (h *WaitHandle) Done() <-chan struct{} { return h.done }

func (h *WaitHandle) Wait(ctx context.Context) (ExitStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-h.done:
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.status, nil
	case <-ctx.Done():
		return ExitStatus{}, ctx.Err()
	}
}

func (h *WaitHandle) Status() (ExitStatus, bool) {
	select {
	case <-h.done:
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.status, true
	default:
		return ExitStatus{}, false
	}
}

type Reaper struct {
	wait4      Wait4Func
	pollPeriod time.Duration

	mu            sync.Mutex
	tracked       map[int]*WaitHandle
	unclaimed     map[int]ExitStatus
	pendingStarts int
	started       bool
	closed        bool
	cancel        context.CancelFunc

	wakeCh        chan struct{}
	orphansReaped atomic.Uint64
	wg            sync.WaitGroup
}

func NewReaper(opts ReaperOptions) *Reaper {
	w4 := opts.Wait4
	if w4 == nil {
		w4 = defaultWait4NoHang
	}
	poll := opts.PollPeriod
	if poll <= 0 {
		poll = 25 * time.Millisecond
	}
	return &Reaper{
		wait4:      w4,
		pollPeriod: poll,
		tracked:    make(map[int]*WaitHandle),
		unclaimed:  make(map[int]ExitStatus),
		wakeCh:     make(chan struct{}, 1),
	}
}

func (r *Reaper) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.started || r.closed {
		r.mu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	r.started = true
	r.cancel = cancel
	r.mu.Unlock()

	sigCh := make(chan os.Signal, 32)
	notifySIGCHLD(sigCh)

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer stopSIGCHLD(sigCh)
		ticker := time.NewTicker(r.pollPeriod)
		defer ticker.Stop()
		for {
			r.ReapOnce()
			select {
			case <-loopCtx.Done():
				r.ReapOnce()
				return
			case <-sigCh:
			case <-r.wakeCh:
			case <-ticker.C:
			}
		}
	}()
}

func (r *Reaper) Notify() {
	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

func (r *Reaper) Spawn(startFn func() (int, error)) (*WaitHandle, error) {
	if startFn == nil {
		return nil, ErrInvalidArgument
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, ErrAgentShuttingDown
	}
	r.pendingStarts++
	r.mu.Unlock()

	pid, err := startFn()

	r.mu.Lock()
	r.pendingStarts--
	var handle *WaitHandle
	if err == nil {
		handle = newWaitHandle(pid)
		if st, alreadyReaped := r.unclaimed[pid]; alreadyReaped {
			delete(r.unclaimed, pid)
			handle.complete(st)
		} else {
			r.tracked[pid] = handle
		}
	}
	if r.pendingStarts == 0 && len(r.unclaimed) > 0 {
		r.orphansReaped.Add(uint64(len(r.unclaimed)))
		clear(r.unclaimed)
	}
	r.mu.Unlock()

	if err != nil {
		return nil, err
	}
	r.Notify()
	return handle, nil
}

func (r *Reaper) ReapOnce() int {
	reaped := 0
	for {
		pid, status, ok, err := r.wait4()
		if err != nil || !ok || pid <= 0 {
			break
		}
		reaped++
		r.mu.Lock()
		if handle, exists := r.tracked[pid]; exists {
			delete(r.tracked, pid)
			r.mu.Unlock()
			handle.complete(status)
			continue
		}
		if r.pendingStarts > 0 {
			r.unclaimed[pid] = status
			r.mu.Unlock()
			continue
		}
		r.mu.Unlock()
		r.orphansReaped.Add(1)
	}
	return reaped
}

func (r *Reaper) OrphansReaped() uint64 {
	return r.orphansReaped.Load()
}

func (r *Reaper) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	cancel := r.cancel
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
	return nil
}
