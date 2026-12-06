package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/computestore"
)

func (m *Manager) HibernateSandbox(ctx context.Context, sandboxID string) (Info, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Info{}, err
	}
	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return Info{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	unlock := m.lockSandboxOp(id)
	defer unlock()

	m.mu.Lock()
	inst := m.active[id]
	m.mu.Unlock()

	if inst == nil {
		rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, id)
		if err != nil {
			if errors.Is(err, computestore.ErrNotFound) {
				return Info{}, ErrNotFound
			}
			return Info{}, err
		}
		if rec.State == computestore.StateHibernated {
			return infoFromRecord(rec), nil
		}
		return Info{}, fmt.Errorf("%w: %s", ErrNotRunning, id)
	}

	snapInfo, err := m.captureSnapshotLocked(ctx, inst, CheckpointRequest{
		SandboxID: id,
		Kind:      computestore.SnapshotKindHibernate,
		Message:   "hibernate:" + id,
	}, false)
	if err != nil {
		return Info{}, fmt.Errorf("capture hibernate snapshot: %w", err)
	}

	hibRec, err := m.teardownForHibernateLocked(ctx, inst, snapInfo.SnapshotID)
	if err != nil {
		return Info{}, err
	}
	return infoFromRecord(hibRec), nil
}

func (m *Manager) teardownForHibernateLocked(
	ctx context.Context,
	inst *activeSandbox,
	hibernateSnapshotID string,
) (computestore.SandboxRecord, error) {
	inst.stopWatcher()

	acquired, acqErr := m.beginTeardown(ctx, inst)
	if acqErr != nil {
		return computestore.SandboxRecord{}, acqErr
	}
	if !acquired {
		rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, inst.sandboxID)
		if err != nil {
			return computestore.SandboxRecord{}, err
		}
		return rec, nil
	}

	cleanCtx := context.WithoutCancel(ctx)
	_, _ = m.opts.ComputeStore.MarkStopping(cleanCtx, inst.instanceUID)

	var vmStopErr error
	if inst.guest != nil {
		_ = callWithRecover("close guest "+inst.sandboxID, inst.guest.Close)
	}
	if inst.vm != nil {
		vmStopErr = callWithRecover("stop vm for hibernate "+inst.sandboxID, func() error {
			return inst.vm.Stop(cleanCtx)
		})
	}
	vmStopped := vmStopErr == nil

	wsErr := shutdownWSChan(cleanCtx, inst.wsServer, inst.wsListener, inst.wsServeDone)
	pagerErr := m.releaseInstancePager(inst)

	var (
		blkErr  error
		netErr  error
		hibRec  computestore.SandboxRecord
		markErr error
	)
	if vmStopped {
		if inst.blkDev != nil {
			blkErr = callWithRecover("detach ublk for hibernate "+inst.sandboxID, func() error {
				return inst.blkDev.Detach(cleanCtx, false)
			})
		}
		netErr = m.releaseInstanceNetwork(cleanCtx, inst)
	}
	if vmStopped && blkErr == nil && netErr == nil {
		hibRec, markErr = m.opts.ComputeStore.MarkHibernated(cleanCtx, inst.instanceUID, hibernateSnapshotID)
	}

	succeeded := vmStopped && blkErr == nil && netErr == nil && markErr == nil
	m.finishTeardown(inst, succeeded)

	if err := errors.Join(vmStopErr, wsErr, pagerErr, blkErr, netErr, markErr); err != nil {
		return computestore.SandboxRecord{}, err
	}
	return hibRec, nil
}

func (m *Manager) WakeSandbox(ctx context.Context, sandboxID string) (Info, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Info{}, err
	}
	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return Info{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Info{}, ErrManagerClosed
	}
	_, alreadyActive := m.active[id]
	m.mu.Unlock()
	if alreadyActive {
		return m.GetSandbox(ctx, id)
	}

	m.wakeMu.Lock()
	if call, inFlight := m.wakeInFlight[id]; inFlight {
		m.wakeMu.Unlock()
		select {
		case <-call.done:
			return call.info, call.err
		case <-ctx.Done():
			return Info{}, ctx.Err()
		}
	}
	call := &wakeCall{done: make(chan struct{})}
	m.wakeInFlight[id] = call
	m.wakeMu.Unlock()

	wakeTimeout := max(m.opts.GuestReadyTimeout*2, 30*time.Second)
	wakeCtx, wakeCancel := context.WithTimeout(context.WithoutCancel(ctx), wakeTimeout)
	go func() {
		defer wakeCancel()
		info, err := m.wakeSandboxOnce(wakeCtx, id)
		call.info = info
		call.err = err
		m.wakeMu.Lock()
		if m.wakeInFlight[id] == call {
			delete(m.wakeInFlight, id)
		}
		m.wakeMu.Unlock()
		close(call.done)
	}()

	select {
	case <-call.done:
		return call.info, call.err
	case <-ctx.Done():
		return Info{}, ctx.Err()
	}
}

func (m *Manager) wakeSandboxOnce(ctx context.Context, sandboxID string) (Info, error) {
	unlock := m.lockSandboxOp(sandboxID)
	defer unlock()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return Info{}, ErrManagerClosed
	}
	_, alreadyActive := m.active[sandboxID]
	m.mu.Unlock()
	if alreadyActive {
		return m.GetSandbox(ctx, sandboxID)
	}

	hibRec, wakeRec, err := m.opts.ComputeStore.ReserveWakeIntent(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, computestore.ErrNotFound) {
			return Info{}, ErrNotFound
		}
		if errors.Is(err, computestore.ErrInvalidStateTransition) {
			return Info{}, fmt.Errorf("%w: %w", ErrNotRunning, err)
		}
		return Info{}, err
	}

	abortWake := func(rbCtx context.Context) error {
		_, aErr := m.opts.ComputeStore.AbortWake(rbCtx, wakeRec.SandboxInstanceUID)
		if errors.Is(aErr, computestore.ErrNotFound) {
			return nil
		}
		return aErr
	}

	lineage, err := m.opts.ComputeStore.SnapshotLineage(ctx, hibRec.HibernateSnapshotID)
	if err != nil {
		_ = abortWake(context.WithoutCancel(ctx))
		if errors.Is(err, computestore.ErrSnapshotNotFound) {
			return Info{}, ErrSnapshotNotFound
		}
		return Info{}, err
	}
	for i := range lineage {
		if lineage[i].State != computestore.SnapshotStateReady {
			_ = abortWake(context.WithoutCancel(ctx))
			return Info{}, fmt.Errorf("%w: snapshot %s is in state %s", computestore.ErrSnapshotNotReady, lineage[i].SnapshotID, lineage[i].State)
		}
	}

	wakeNetMode := effectiveNetworkMode(lineage[0].NetworkMode, hibRec.NetworkMode)
	wakePolicy := lineage[0].EgressPolicy.Clone()
	if wakePolicy == nil {
		wakePolicy = hibRec.EgressPolicy.Clone()
	}

	_, runningRec, err := m.restoreSandboxFromSnapshot(ctx, restoreSandboxParams{
		sandboxID:    sandboxID,
		rec:          wakeRec,
		lineage:      lineage,
		wsReadOnly:   false,
		wsMountPoint: m.opts.WorkspaceMountPoint,
		networkMode:  wakeNetMode,
		egressPolicy: wakePolicy,
		onFailStore:  abortWake,
	})
	if err != nil {
		return Info{}, err
	}

	return infoFromRecord(runningRec), nil
}

func (m *Manager) hasWakeInFlight(sandboxID string) bool {
	m.wakeMu.Lock()
	_, ok := m.wakeInFlight[sandboxID]
	m.wakeMu.Unlock()
	return ok
}

func (m *Manager) ensureRunningForMutatingOp(ctx context.Context, sandboxID string) (*activeSandbox, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return nil, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	m.mu.Lock()
	inst := m.active[id]
	m.mu.Unlock()
	if inst != nil {
		return inst, nil
	}

	shouldWake := m.hasWakeInFlight(id)
	if !shouldWake {
		rec, err := m.opts.ComputeStore.GetBySandboxID(ctx, id)
		if err == nil && (rec.State == computestore.StateHibernated || (rec.State == computestore.StateSpawning && rec.HibernateSnapshotID != "")) {
			shouldWake = true
		}
	}
	if shouldWake {
		if _, wakeErr := m.WakeSandbox(ctx, id); wakeErr != nil {
			return nil, wakeErr
		}
		m.mu.Lock()
		inst = m.active[id]
		m.mu.Unlock()
		if inst != nil {
			return inst, nil
		}
	}

	return m.runningInstanceOrStateErr(ctx, id)
}
