package sandbox

import (
	"context"
	"strings"
	"time"
)

func (m *Manager) StartIdleReaper(ctx context.Context) {
	if m.opts.IdleTimeout <= 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.reaperMu.Lock()
	if m.reaperCancel != nil {
		m.reaperMu.Unlock()
		return
	}
	rCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	m.reaperCancel = cancel
	m.reaperDone = done
	m.reaperMu.Unlock()

	go func() {
		defer close(done)
		ticker := time.NewTicker(m.opts.IdleReaperInterval)
		defer ticker.Stop()
		for {
			select {
			case <-rCtx.Done():
				return
			case <-ticker.C:
				m.reapIdleOnce(rCtx)
			}
		}
	}()
}

func (m *Manager) StopIdleReaper() {
	m.reaperMu.Lock()
	cancel := m.reaperCancel
	done := m.reaperDone
	m.reaperCancel = nil
	m.reaperDone = nil
	m.reaperMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (m *Manager) reapIdleOnce(ctx context.Context) {
	if m.opts.IdleTimeout <= 0 || ctx.Err() != nil {
		return
	}
	now := m.now().UTC()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	candidates := make([]*activeSandbox, 0, len(m.active))
	for _, inst := range m.active {
		if inst.activeOps.Load() > 0 {
			continue
		}
		if now.Sub(inst.lastActiveAt()) >= m.opts.IdleTimeout {
			candidates = append(candidates, inst)
		}
	}
	m.mu.Unlock()

	for _, inst := range candidates {
		if ctx.Err() != nil {
			return
		}
		if inst.activeOps.Load() > 0 {
			continue
		}
		if m.now().UTC().Sub(inst.lastActiveAt()) < m.opts.IdleTimeout {
			continue
		}
		if m.guestHasRunningProcesses(ctx, inst) {
			continue
		}
		if inst.activeOps.Load() > 0 {
			continue
		}
		if _, err := m.HibernateSandbox(ctx, inst.sandboxID); err != nil {
			m.logger.Warn("idle reaper failed to hibernate sandbox",
				"sandbox_id", inst.sandboxID,
				"error", err,
			)
		}
	}
}

func (m *Manager) guestHasRunningProcesses(ctx context.Context, inst *activeSandbox) bool {
	if inst == nil || inst.guest == nil {
		return true
	}
	checkCtx, cancel := context.WithTimeout(ctx, m.opts.GuestReadyTimeout)
	defer cancel()
	resp, err := inst.guest.ProcList(checkCtx)
	if err != nil {
		return true
	}
	for i := range resp.Processes {
		state := strings.TrimSpace(resp.Processes[i].State)
		if !strings.EqualFold(state, "exited") {
			return true
		}
	}
	return false
}
