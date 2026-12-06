package guestagent

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
)

const (
	defaultFreezeWatchdog = 30 * time.Second
	rollbackThawTimeout   = 5 * time.Second
)

type freezeCmdKind uint8

const (
	freezeCmdFreeze freezeCmdKind = iota + 1
	freezeCmdThaw
)

type freezeCmd struct {
	kind freezeCmdKind
	fd   int
	resp chan error
}

type freezeWorker struct {
	ops    SysOps
	cmdCh  chan freezeCmd
	stopCh chan struct{}
	doneCh chan struct{}
	once   sync.Once
}

func newFreezeWorker(ops SysOps) *freezeWorker {
	w := &freezeWorker{
		ops:    ops,
		cmdCh:  make(chan freezeCmd),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *freezeWorker) loop() {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(w.doneCh)

	for {
		select {
		case <-w.stopCh:
			return
		case cmd := <-w.cmdCh:
			var err error
			switch cmd.kind {
			case freezeCmdFreeze:
				err = w.ops.FIFreeze(cmd.fd)
			case freezeCmdThaw:
				err = w.ops.FIThaw(cmd.fd)
			default:
				err = ErrInvalidArgument
			}
			cmd.resp <- err
		}
	}
}

func (w *freezeWorker) do(ctx context.Context, kind freezeCmdKind, fd int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	resp := make(chan error, 1)
	cmd := freezeCmd{kind: kind, fd: fd, resp: resp}
	select {
	case <-w.stopCh:
		return ErrAgentShuttingDown
	case <-ctx.Done():
		return ctx.Err()
	case w.cmdCh <- cmd:
	}
	select {
	case err := <-resp:
		return err
	case <-w.stopCh:
		return ErrAgentShuttingDown
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *freezeWorker) close() {
	if w == nil {
		return
	}
	w.once.Do(func() {
		close(w.stopCh)
	})
	<-w.doneCh
}

func isAlreadyThawedErr(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.EBUSY)
}

func (a *Agent) isQuiesced() bool {
	a.freezeMu.Lock()
	q := a.quiesced
	a.freezeMu.Unlock()
	return q
}

func (a *Agent) stopWatchdogLocked() {
	if a.freezeTimer != nil {
		a.freezeTimer.Stop()
		a.freezeTimer = nil
	}
	a.freezeGen++
}

func (a *Agent) failClosedThaw(cause error) {
	_, _ = fmt.Fprintf(a.cfg.Stderr, "bowl-guest: fatal thaw failure, failing closed: %v\n", cause)
	if a.cfg.OnFatalThaw != nil {
		a.cfg.OnFatalThaw(cause)
		return
	}
	go func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		_ = a.Shutdown(shutCtx)
	}()
}

func (a *Agent) rollbackQuiesceLocked(cgroupDir string, cgroupFrozen, wsQuiesced, fsFrozen bool, lowerFD int) {
	rbCtx, cancel := context.WithTimeout(context.Background(), rollbackThawTimeout)
	defer cancel()
	if fsFrozen && lowerFD >= 0 {
		_ = a.freezeWorker.do(rbCtx, freezeCmdThaw, lowerFD)
	}
	if wsQuiesced {
		_ = a.workspace.Resume(rbCtx)
	}
	if cgroupFrozen && cgroupDir != "" {
		_ = a.sysOps.ThawCgroup(rbCtx, cgroupDir)
	}
}

func (a *Agent) handleQuiesce(ctx context.Context, req guestproto.QuiesceRequest) (guestproto.QuiesceResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	shuttingDown := a.shuttingDn
	a.mu.Unlock()
	if shuttingDown {
		return guestproto.QuiesceResponse{}, ErrAgentShuttingDown
	}

	a.freezeMu.Lock()
	defer a.freezeMu.Unlock()

	if a.quiesced {
		return guestproto.QuiesceResponse{
			Quiesced:          true,
			CgroupFrozen:      a.cgroupFrozen,
			WorkspaceQuiesced: a.workspaceQuiesced,
			FSFrozen:          a.fsFrozen,
			PinnedOpenInos:    append([]uint64(nil), a.pinnedOpenInos...),
		}, nil
	}

	qCtx := ctx
	var cancel context.CancelFunc
	if req.TimeoutMillis > 0 {
		qCtx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMillis)*time.Millisecond)
		defer cancel()
	}

	cgroupDir := a.WorkloadCgroupDir()
	lowerFD, hasLowerFD := a.LowerExt4FD()

	var (
		cgroupFrozen bool
		wsQuiesced   bool
		fsFrozen     bool
		pinnedInos   []uint64
	)

	if cgroupDir != "" {
		if err := a.sysOps.FreezeCgroup(qCtx, cgroupDir); err != nil {
			a.rollbackQuiesceLocked(cgroupDir, true, false, false, -1)
			return guestproto.QuiesceResponse{}, fmt.Errorf("freeze workload cgroup: %w", err)
		}
		cgroupFrozen = true
	}

	if a.workspace.IsMounted() {
		inos, err := a.workspace.Quiesce(qCtx)
		if err != nil {
			a.rollbackQuiesceLocked(cgroupDir, cgroupFrozen, false, false, -1)
			return guestproto.QuiesceResponse{}, fmt.Errorf("quiesce workspace: %w", err)
		}
		wsQuiesced = true
		pinnedInos = inos
	}

	if hasLowerFD {
		if err := a.freezeWorker.do(qCtx, freezeCmdFreeze, lowerFD); err != nil {
			a.rollbackQuiesceLocked(cgroupDir, cgroupFrozen, wsQuiesced, true, lowerFD)
			return guestproto.QuiesceResponse{}, fmt.Errorf("fifreeze lower ext4: %w", err)
		}
		fsFrozen = true
	}

	if err := qCtx.Err(); err != nil {
		a.rollbackQuiesceLocked(cgroupDir, cgroupFrozen, wsQuiesced, fsFrozen, lowerFD)
		return guestproto.QuiesceResponse{}, err
	}

	a.quiesced = true
	a.cgroupFrozen = cgroupFrozen
	a.workspaceQuiesced = wsQuiesced
	a.fsFrozen = fsFrozen
	a.pinnedOpenInos = append([]uint64(nil), pinnedInos...)

	watchdog := a.defaultFreezeWatchdog
	if req.FreezeWatchdogMillis > 0 {
		watchdog = time.Duration(req.FreezeWatchdogMillis) * time.Millisecond
	}
	a.stopWatchdogLocked()
	gen := a.freezeGen
	if watchdog > 0 {
		a.freezeTimer = time.AfterFunc(watchdog, func() {
			a.watchdogThaw(gen)
		})
	}

	return guestproto.QuiesceResponse{
		Quiesced:          true,
		CgroupFrozen:      cgroupFrozen,
		WorkspaceQuiesced: wsQuiesced,
		FSFrozen:          fsFrozen,
		PinnedOpenInos:    append([]uint64(nil), pinnedInos...),
	}, nil
}

func (a *Agent) watchdogThaw(gen uint64) {
	a.freezeMu.Lock()
	if !a.quiesced || a.freezeGen != gen {
		a.freezeMu.Unlock()
		return
	}
	a.stopWatchdogLocked()
	tCtx, cancel := context.WithTimeout(context.Background(), rollbackThawTimeout)
	_, _, _, err := a.thawLocked(tCtx)
	cancel()
	a.freezeMu.Unlock()

	if err != nil {
		a.failClosedThaw(err)
	}
}

func (a *Agent) thawLocked(ctx context.Context) (fsThawed, wsResumed, cgThawed bool, err error) {
	lowerFD, hasLowerFD := a.LowerExt4FD()
	if a.fsFrozen && hasLowerFD {
		if tErr := a.freezeWorker.do(ctx, freezeCmdThaw, lowerFD); tErr != nil && !isAlreadyThawedErr(tErr) {
			return false, false, false, fmt.Errorf("fithaw lower ext4: %w", tErr)
		}
		a.fsFrozen = false
		fsThawed = true
	}

	if a.workspaceQuiesced {
		if rErr := a.workspace.Resume(ctx); rErr != nil {
			return fsThawed, false, false, fmt.Errorf("resume workspace: %w", rErr)
		}
		a.workspaceQuiesced = false
		wsResumed = true
	}

	cgroupDir := a.WorkloadCgroupDir()
	if a.cgroupFrozen && cgroupDir != "" {
		if cErr := a.sysOps.ThawCgroup(ctx, cgroupDir); cErr != nil {
			return fsThawed, wsResumed, false, fmt.Errorf("thaw workload cgroup: %w", cErr)
		}
		a.cgroupFrozen = false
		cgThawed = true
	}

	a.quiesced = false
	a.pinnedOpenInos = nil
	return fsThawed, wsResumed, cgThawed, nil
}

func (a *Agent) handleThaw(ctx context.Context, req guestproto.ThawRequest) (guestproto.ThawResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tCtx := ctx
	var cancel context.CancelFunc
	if req.TimeoutMillis > 0 {
		tCtx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMillis)*time.Millisecond)
		defer cancel()
	}

	a.freezeMu.Lock()
	a.stopWatchdogLocked()
	fsThawed, wsResumed, cgThawed, err := a.thawLocked(tCtx)
	a.freezeMu.Unlock()

	if err != nil {
		a.failClosedThaw(err)
		return guestproto.ThawResponse{}, err
	}
	return guestproto.ThawResponse{
		Thawed:           true,
		FSThawed:         fsThawed,
		WorkspaceResumed: wsResumed,
		CgroupThawed:     cgThawed,
	}, nil
}

func (a *Agent) handlePostRestore(ctx context.Context, req guestproto.PostRestoreRequest) (guestproto.PostRestoreResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	a.mu.Lock()
	shuttingDown := a.shuttingDn
	a.mu.Unlock()
	if shuttingDown {
		return guestproto.PostRestoreResponse{}, ErrAgentShuttingDown
	}

	pCtx := ctx
	var cancel context.CancelFunc
	if req.TimeoutMillis > 0 {
		pCtx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutMillis)*time.Millisecond)
		defer cancel()
	}

	a.freezeMu.Lock()
	a.stopWatchdogLocked()

	var resp guestproto.PostRestoreResponse

	if req.Workspace != nil {
		token := strings.TrimSpace(req.Workspace.Token)
		if token == "" {
			a.freezeMu.Unlock()
			return guestproto.PostRestoreResponse{}, fmt.Errorf("%w: workspace rebind token is required", ErrInvalidArgument)
		}
		var diskID uuid.UUID
		if rawDisk := strings.TrimSpace(req.Workspace.DiskID); rawDisk != "" {
			parsed, pErr := uuid.Parse(rawDisk)
			if pErr != nil || parsed == uuid.Nil {
				a.freezeMu.Unlock()
				return guestproto.PostRestoreResponse{}, fmt.Errorf("%w: invalid disk_id %q", ErrInvalidArgument, rawDisk)
			}
			diskID = parsed
		}
		var sandboxUID uuid.UUID
		if rawUID := strings.TrimSpace(req.Workspace.SandboxInstanceUID); rawUID != "" {
			parsed, pErr := uuid.Parse(rawUID)
			if pErr != nil || parsed == uuid.Nil {
				a.freezeMu.Unlock()
				return guestproto.PostRestoreResponse{}, fmt.Errorf("%w: invalid sandbox_instance_uid %q", ErrInvalidArgument, rawUID)
			}
			sandboxUID = parsed
		}
		rebindRes, rErr := a.workspace.Rebind(pCtx, guestfs.RebindRequest{
			Endpoint:           strings.TrimSpace(req.Workspace.Endpoint),
			DiskID:             diskID,
			Branch:             strings.TrimSpace(req.Workspace.Branch),
			ReadOnly:           req.Workspace.ReadOnly,
			Token:              token,
			SandboxInstanceUID: sandboxUID,
			WriterEpoch:        req.Workspace.WriterEpoch,
		})
		if rErr != nil {
			a.freezeMu.Unlock()
			return guestproto.PostRestoreResponse{}, fmt.Errorf("rebind workspace: %w", rErr)
		}
		resp.WorkspaceRebound = true
		resp.Branch = rebindRes.Branch
		resp.WriterEpoch = rebindRes.WriterEpoch
	} else if a.workspace.IsMounted() {
		a.freezeMu.Unlock()
		return guestproto.PostRestoreResponse{}, fmt.Errorf("%w: workspace rebind params required for mounted workspace", ErrInvalidArgument)
	}

	if len(req.EntropySeed) > 0 {
		if eErr := a.sysOps.AddEntropy(req.EntropySeed); eErr != nil {
			a.freezeMu.Unlock()
			return guestproto.PostRestoreResponse{}, fmt.Errorf("add entropy: %w", eErr)
		}
		resp.EntropyReseeded = true
	}
	if vmGenID := strings.TrimSpace(req.VMGenID); vmGenID != "" {
		if vErr := a.sysOps.NotifyVMGenID(vmGenID); vErr != nil {
			a.freezeMu.Unlock()
			return guestproto.PostRestoreResponse{}, fmt.Errorf("notify vmgenid: %w", vErr)
		}
		resp.EntropyReseeded = true
	}
	if req.WallClockUnixNano > 0 {
		if cErr := a.sysOps.SetWallClock(time.Unix(0, req.WallClockUnixNano)); cErr != nil {
			a.freezeMu.Unlock()
			return guestproto.PostRestoreResponse{}, fmt.Errorf("set wall clock: %w", cErr)
		}
		resp.ClockSynced = true
	}
	if req.DropCaches {
		if dErr := a.sysOps.DropCaches(); dErr != nil {
			a.freezeMu.Unlock()
			return guestproto.PostRestoreResponse{}, fmt.Errorf("drop caches: %w", dErr)
		}
		resp.CachesDropped = true
	}
	if a.workspace.InvalidateCache() {
		resp.CacheInvalidated = true
	}

	fsThawed, _, cgThawed, thawErr := a.thawLocked(pCtx)
	a.freezeMu.Unlock()

	if thawErr != nil {
		a.failClosedThaw(thawErr)
		return guestproto.PostRestoreResponse{}, thawErr
	}

	resp.FSThawed = fsThawed
	resp.CgroupThawed = cgThawed
	resp.Restored = true
	return resp, nil
}
