package sandbox

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
)

func TestShortUDSPathRejectsLongPathNoTmpFallback(t *testing.T) {
	shortDir := "/tmp/bowl-short"
	got, err := shortUDSPath(shortDir, "blk")
	if err != nil {
		t.Fatalf("shortUDSPath(%q, %q): %v", shortDir, "blk", err)
	}
	if want := filepath.Join(shortDir, "blk.sock"); got != want {
		t.Errorf("shortUDSPath = %q, want %q", got, want)
	}

	longDir := "/" + strings.Repeat("a", 95)
	if p, err := shortUDSPath(longDir, "blk"); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("shortUDSPath(long) = (%q, %v), want ErrInvalidInput", p, err)
	}
}

func TestCreateJailerRollbackCleansChrootAndChmodsRootfsSock(t *testing.T) {
	chrootBase := shortTempDir(t, "bowl-j-*")
	wantErr := errors.New("simulated start failure")
	vmmDrv := &failingJailerVMM{
		chrootBase: chrootBase,
		startErr:   wantErr,
	}

	mgr := newTestManager(t, ManagerOptions{
		VMM: vmmDrv,
	})

	_, err := mgr.Create(t.Context(), CreateOptions{
		ID: "sbj1",
		Existing: &ExistingVolumeSpec{
			VolumeID: "vol-1",
			Branch:   "main",
		},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Create err = %v, want %v", err, wantErr)
	}
	if vmmDrv.observedMode != 0o660 {
		t.Errorf("blk.sock mode observed in VMM.Start = %o, want 0660", vmmDrv.observedMode)
	}
	chrootInstDir := filepath.Dir(vmmDrv.SandboxRuntimePaths("sbj1").ChrootDir)
	if _, statErr := os.Stat(chrootInstDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("os.Stat(%q) = %v, want ErrNotExist", chrootInstDir, statErr)
	}
}

func TestSandboxesDirTightenedPermissions(t *testing.T) {
	dir := t.TempDir()
	_ = newTestManager(t, ManagerOptions{
		BlockDriver: vhostblk.NewMockDriver(),
		WorkDir:     dir,
	})

	sbDir := filepath.Join(dir, "sandboxes")
	fi, err := os.Stat(sbDir)
	if err != nil {
		t.Fatalf("os.Stat(%q): %v", sbDir, err)
	}
	if got, want := fi.Mode().Perm(), os.FileMode(0o700); got != want {
		t.Errorf("sandboxes dir perm = %o, want %o", got, want)
	}
}

func TestCreateBlockServerSurvivesRequestContextCancel(t *testing.T) {
	blkDrv := &fakeBlockDriver{}
	mgr := newTestManager(t, ManagerOptions{
		BlockDriver: blkDrv,
	})

	reqCtx, cancelReq := context.WithCancel(t.Context())
	sb, err := mgr.Create(reqCtx, CreateOptions{
		ID:       "sb-blk-lifetime",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	cancelReq()

	serveCtx := blkDrv.lastServeCtx()
	if serveCtx == nil {
		t.Fatalf("blockDriver.Serve was not called")
	}
	if serveCtx.Err() != nil {
		t.Errorf("block server context err after request cancel = %v, want nil", serveCtx.Err())
	}
	if blkDrv.closed.Load() {
		t.Errorf("block server closed after Create request context was canceled")
	}
	if _, err := os.Stat(sb.VhostSocket); err != nil {
		t.Errorf("os.Stat(%q) = %v, want nil", sb.VhostSocket, err)
	}

	if err := mgr.Destroy(t.Context(), sb.ID); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if !blkDrv.closed.Load() {
		t.Errorf("block server was not closed on Destroy")
	}
}

func TestCreateBootstrapEnvAndExecMerge(t *testing.T) {
	var (
		execMu      sync.Mutex
		lastExecEnv []string
	)
	drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
		OnExec: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
			execMu.Lock()
			lastExecEnv = slices.Clone(req.Env)
			execMu.Unlock()
			return agentproto.ExecResponse{ExitCode: 0}, nil
		},
	})

	mgr := newTestManager(t, ManagerOptions{
		VMM: drv,
	})

	ctx := t.Context()
	sb, err := mgr.Create(ctx, CreateOptions{
		ID:       "sb-env-1",
		Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		Env:      map[string]string{"SANDBOX_ENV": "base", "OVERRIDE": "base"},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mvm, ok := drv.VM(string(sb.ID))
	if !ok {
		t.Fatalf("missing FakeVM for %s", sb.ID)
	}
	bootReq, ok := mvm.LastBootstrap()
	if !ok {
		t.Fatalf("Bootstrap was not called")
	}
	if !slices.Contains(bootReq.Env, "SANDBOX_ENV=base") || !slices.Contains(bootReq.Env, "OVERRIDE=base") {
		t.Errorf("BootstrapRequest.Env = %v, want SANDBOX_ENV=base and OVERRIDE=base", bootReq.Env)
	}

	if _, err := mgr.Exec(ctx, sb.ID, ExecRequest{
		Command: "echo",
		Env:     []string{"OVERRIDE=exec", "EXTRA=1"},
	}); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	execMu.Lock()
	gotExecEnv := slices.Clone(lastExecEnv)
	execMu.Unlock()
	if !slices.Contains(gotExecEnv, "SANDBOX_ENV=base") ||
		!slices.Contains(gotExecEnv, "OVERRIDE=exec") ||
		!slices.Contains(gotExecEnv, "EXTRA=1") ||
		slices.Contains(gotExecEnv, "OVERRIDE=base") {
		t.Errorf("Exec env = %v, want SANDBOX_ENV=base, OVERRIDE=exec, EXTRA=1 without OVERRIDE=base", gotExecEnv)
	}

	if err := mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
}

func TestWrapSubpackageErr(t *testing.T) {
	cases := []struct {
		name  string
		inner error
		want  error
	}{
		{name: "vm_stopped", inner: vmm.ErrVMStopped, want: ErrNotRunning},
		{name: "vhostblk_unsupported", inner: vhostblk.ErrUnsupported, want: ErrUnsupported},
		{name: "agent_unsupported", inner: agentproto.ErrUnsupported, want: ErrUnsupported},
		{name: "vmm_api_failed", inner: vmm.ErrAPIFailed, want: ErrUpstream},
		{name: "vmm_handshake_failed", inner: vmm.ErrHandshakeFailed, want: ErrUpstream},
		{name: "ingress_invalid", inner: ingress.ErrInvalidInput, want: ErrInvalidInput},
		{name: "ingress_forbidden_port", inner: ingress.ErrForbiddenPort, want: ErrInvalidInput},
		{name: "vmm_invalid_config", inner: vmm.ErrInvalidConfig, want: ErrInvalidInput},
		{name: "vhostblk_invalid_arg", inner: vhostblk.ErrInvalidArgument, want: ErrInvalidInput},
		{name: "agent_invalid_req", inner: agentproto.ErrInvalidRequest, want: ErrInvalidInput},
		{name: "agent_frame_too_large", inner: agentproto.ErrFrameTooLarge, want: ErrInvalidInput},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := wrapSubpackageErr("op", tc.inner)
			if !errors.Is(wrapped, tc.want) {
				t.Errorf("errors.Is(wrapSubpackageErr(%v), %v) = false, want true", tc.inner, tc.want)
			}
			if !errors.Is(wrapped, tc.inner) {
				t.Errorf("errors.Is(wrapSubpackageErr(%v), inner) = false, want true", tc.inner)
			}
			rewrapped := wrapSubpackageErr("outer", wrapped)
			if rewrapped != wrapped {
				t.Errorf("wrapSubpackageErr was not idempotent: got %q, want %q", rewrapped, wrapped)
			}
		})
	}

	if got := wrapSubpackageErr("op", nil); got != nil {
		t.Errorf("wrapSubpackageErr(nil) = %v, want nil", got)
	}
	other := errors.New("other")
	if got := wrapSubpackageErr("op", other); got != other {
		t.Errorf("wrapSubpackageErr(other) = %v, want %v", got, other)
	}
}

func TestReadPathsDoNotBlockOnCommitMu(t *testing.T) {
	ctx := t.Context()
	routeStore := ingress.NewMemoryRouteStore()
	mgr := newTestManager(t, ManagerOptions{
		Ingress: routeStore,
	})
	sb, err := mgr.Create(ctx, CreateOptions{
		ID:           "sb-lock-split",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	mgr.mu.RLock()
	inst := mgr.sandboxes[sb.ID]
	mgr.mu.RUnlock()

	inst.commitMu.Lock()
	defer inst.commitMu.Unlock()

	done := make(chan error, 1)
	go func() {
		if _, err := mgr.Get(ctx, sb.ID); err != nil {
			done <- err
			return
		}
		if _, err := mgr.List(ctx, ListOptions{IncludeStopped: true}); err != nil {
			done <- err
			return
		}
		if _, err := mgr.MintIngressToken(ctx, sb.ID, time.Minute); err != nil {
			done <- err
			return
		}
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("read path failed while commitMu held: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatalf("read path deadlocked on commitMu")
	}
}

type fakeBlockSnapshotter struct {
	snap          *volume.BlockSnapshot
	snapshotErr   error
	snapshotCalls atomic.Int32
	abortCalls    atomic.Int32
}

func (f *fakeBlockSnapshotter) Snapshot() (*volume.BlockSnapshot, error) {
	f.snapshotCalls.Add(1)
	if f.snapshotErr != nil {
		return nil, f.snapshotErr
	}
	if f.snap != nil {
		return f.snap, nil
	}
	return &volume.BlockSnapshot{}, nil
}

func (f *fakeBlockSnapshotter) AbortSnapshot(*volume.BlockSnapshot) error {
	f.abortCalls.Add(1)
	return nil
}

func TestCommitFreezeFailureTriggersFallbackThaw(t *testing.T) {
	t.Run("FreezeRPCError", func(t *testing.T) {
		var thawCalled atomic.Int32
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
			OnFreeze: func(_ context.Context, _ *vmmtest.FakeVM, _ agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
				return agentproto.FreezeResponse{}, errors.New("simulated freeze failure")
			},
			OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
				thawCalled.Add(1)
				return agentproto.ThawResponse{Thawed: true, AlreadyThawed: true, MountPath: req.MountPath}, nil
			},
		})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})

		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-freeze-err",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		if _, err := mgr.CommitActiveMount(t.Context(), sb.ID, CommitOptions{}); err == nil {
			t.Fatal("CommitActiveMount() err = nil, want freeze error")
		}
		if got := thawCalled.Load(); got != 1 {
			t.Errorf("fallback Thaw calls = %d, want 1", got)
		}
	})

	t.Run("FreezeContextTimeout", func(t *testing.T) {
		freezeStarted := make(chan struct{})
		releaseFreeze := make(chan struct{})
		t.Cleanup(func() { close(releaseFreeze) })

		var thawCalled atomic.Int32
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
			OnFreeze: func(ctx context.Context, _ *vmmtest.FakeVM, _ agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
				close(freezeStarted)
				select {
				case <-releaseFreeze:
				case <-ctx.Done():
				}
				return agentproto.FreezeResponse{}, errors.New("freeze aborted")
			},
			OnThaw: func(ctx context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
				if ctx.Err() != nil {
					t.Errorf("fallback Thaw received canceled ctx: %v", ctx.Err())
				}
				thawCalled.Add(1)
				return agentproto.ThawResponse{Thawed: true, AlreadyThawed: true, MountPath: req.MountPath}, nil
			},
		})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})

		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-freeze-timeout",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		commitCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		_, err = mgr.CommitActiveMount(commitCtx, sb.ID, CommitOptions{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("CommitActiveMount() err = %v, want %v", err, context.DeadlineExceeded)
		}
		select {
		case <-freezeStarted:
		case <-time.After(time.Second):
			t.Fatal("OnFreeze was not invoked")
		}
		if got := thawCalled.Load(); got != 0 {
			t.Errorf("fallback Thaw calls on timeout = %d, want 0", got)
		}
		mgr.mu.RLock()
		inst := mgr.sandboxes[sb.ID]
		mgr.mu.RUnlock()
		if !inst.freezeTimedOut.Load() {
			t.Errorf("inst.freezeTimedOut = false, want true")
		}
	})

	t.Run("ClosedAgentSkipsFallbackThaw", func(t *testing.T) {
		var thawCalled atomic.Int32
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
			OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
				thawCalled.Add(1)
				return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
			},
		})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})

		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-freeze-closed",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		mgr.mu.RLock()
		inst := mgr.sandboxes[sb.ID]
		mgr.mu.RUnlock()
		_ = inst.agent.Close()

		_, err = mgr.CommitActiveMount(t.Context(), sb.ID, CommitOptions{})
		if !errors.Is(err, agentproto.ErrClosed) {
			t.Fatalf("CommitActiveMount() err = %v, want %v", err, agentproto.ErrClosed)
		}
		if got := thawCalled.Load(); got != 0 {
			t.Errorf("fallback Thaw calls after ErrClosed = %d, want 0", got)
		}
	})
}

func TestQuiesceAndSnapshotTornSnapshotGuard(t *testing.T) {
	t.Run("AlreadyThawedAbortsSnapshot", func(t *testing.T) {
		var gotTimeoutMs atomic.Int64
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
			OnFreeze: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
				gotTimeoutMs.Store(req.TimeoutMs)
				return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
			},
			OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
				return agentproto.ThawResponse{
					Thawed:        false,
					AlreadyThawed: true,
					MountPath:     req.MountPath,
				}, nil
			},
		})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})
		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-torn-snap",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		mgr.mu.RLock()
		inst := mgr.sandboxes[sb.ID]
		mgr.mu.RUnlock()

		fakeBlk := &fakeBlockSnapshotter{}
		snap, _, err := mgr.quiesceAndSnapshotWithTimeout(t.Context(), inst.id, inst.agent, fakeBlk, liveFreezeTimeout, mgr.effectiveLiveFreezeRPCTimeout())
		if !errors.Is(err, ErrUpstream) {
			t.Fatalf("quiesceAndSnapshotWithTimeout() err = %v, want %v", err, ErrUpstream)
		}
		if snap != nil {
			t.Errorf("snap = %v, want nil when AlreadyThawed", snap)
		}
		if got := gotTimeoutMs.Load(); got != liveFreezeTimeout.Milliseconds() {
			t.Errorf("Freeze TimeoutMs = %d, want %d", got, liveFreezeTimeout.Milliseconds())
		}
		if fakeBlk.snapshotCalls.Load() != 1 || fakeBlk.abortCalls.Load() != 1 {
			t.Errorf("snapshotCalls=%d abortCalls=%d, want 1 and 1", fakeBlk.snapshotCalls.Load(), fakeBlk.abortCalls.Load())
		}
	})

	t.Run("ThawErrorAbortsSnapshot", func(t *testing.T) {
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
			OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, _ agentproto.ThawRequest) (agentproto.ThawResponse, error) {
				return agentproto.ThawResponse{}, errors.New("thaw failed")
			},
		})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})
		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-thaw-err",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		mgr.mu.RLock()
		inst := mgr.sandboxes[sb.ID]
		mgr.mu.RUnlock()

		fakeBlk := &fakeBlockSnapshotter{}
		snap, _, err := mgr.quiesceAndSnapshotWithTimeout(t.Context(), inst.id, inst.agent, fakeBlk, liveFreezeTimeout, mgr.effectiveLiveFreezeRPCTimeout())
		if err == nil {
			t.Fatal("quiesceAndSnapshotWithTimeout() err = nil, want thaw error")
		}
		if snap != nil {
			t.Errorf("snap = %v, want nil on thaw error", snap)
		}
		if fakeBlk.abortCalls.Load() != 1 {
			t.Errorf("abortCalls = %d, want 1", fakeBlk.abortCalls.Load())
		}
	})

	t.Run("SnapshotErrorStillThaws", func(t *testing.T) {
		var thawCalls atomic.Int32
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{
			OnThaw: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
				thawCalls.Add(1)
				return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
			},
		})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})
		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-snap-err",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		mgr.mu.RLock()
		inst := mgr.sandboxes[sb.ID]
		mgr.mu.RUnlock()

		wantErr := errors.New("snapshot failed")
		fakeBlk := &fakeBlockSnapshotter{snapshotErr: wantErr}
		snap, _, err := mgr.quiesceAndSnapshotWithTimeout(t.Context(), inst.id, inst.agent, fakeBlk, liveFreezeTimeout, mgr.effectiveLiveFreezeRPCTimeout())
		if !errors.Is(err, wantErr) {
			t.Fatalf("quiesceAndSnapshotWithTimeout() err = %v, want %v", err, wantErr)
		}
		if snap != nil {
			t.Errorf("snap = %v, want nil", snap)
		}
		if fakeBlk.abortCalls.Load() != 0 {
			t.Errorf("abortCalls = %d, want 0 when Snapshot failed", fakeBlk.abortCalls.Load())
		}
		if thawCalls.Load() != 1 {
			t.Errorf("thawCalls = %d, want 1", thawCalls.Load())
		}
	})

	t.Run("Success", func(t *testing.T) {
		drv := vmmtest.NewFakeDriver(vmmtest.Hooks{})
		mgr := newTestManager(t, ManagerOptions{VMM: drv})
		sb, err := mgr.Create(t.Context(), CreateOptions{
			ID:       "sb-quiesce-ok",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		mgr.mu.RLock()
		inst := mgr.sandboxes[sb.ID]
		mgr.mu.RUnlock()

		wantSnap := &volume.BlockSnapshot{}
		fakeBlk := &fakeBlockSnapshotter{snap: wantSnap}
		snap, _, err := mgr.quiesceAndSnapshotWithTimeout(t.Context(), inst.id, inst.agent, fakeBlk, liveFreezeTimeout, mgr.effectiveLiveFreezeRPCTimeout())
		if err != nil {
			t.Fatalf("quiesceAndSnapshotWithTimeout() err = %v", err)
		}
		if snap != wantSnap {
			t.Errorf("snap = %p, want %p", snap, wantSnap)
		}
		if fakeBlk.abortCalls.Load() != 0 {
			t.Errorf("abortCalls = %d, want 0", fakeBlk.abortCalls.Load())
		}
	})
}

func TestNewManagerFlushOptionsValidation(t *testing.T) {
	base := ManagerOptions{
		Volumes:     &stubVolumeStore{},
		VMM:         vmmtest.NewFakeDriver(vmmtest.Hooks{}),
		BlockDriver: &fakeBlockDriver{},
		WorkDir:     shortTempDir(t, "bowl-sb-opt-*"),
	}

	cases := []struct {
		name   string
		mutate func(*ManagerOptions)
	}{
		{
			name:   "negative_threshold",
			mutate: func(o *ManagerOptions) { o.BlockFlushThresholdBytes = -1 },
		},
		{
			name:   "negative_min_interval",
			mutate: func(o *ManagerOptions) { o.BlockFlushMinInterval = -time.Second },
		},
		{
			name:   "negative_shutdown_timeout",
			mutate: func(o *ManagerOptions) { o.ShutdownFlushTimeout = -time.Second },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := base
			tc.mutate(&opts)
			if _, err := NewManager(opts); !errors.Is(err, ErrInvalidInput) {
				t.Errorf("NewManager err = %v, want ErrInvalidInput", err)
			}
		})
	}
}
