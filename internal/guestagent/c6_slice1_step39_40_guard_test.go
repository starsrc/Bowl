package guestagent

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
)

type recordingSessionController struct {
	mu           sync.Mutex
	ops          *fakeSysOps
	openInodes   []uint64
	quiesceErr   error
	resumeErr    error
	rebindErr    error
	rebindResult guestfs.RebindResult
	gotRebind    guestfs.RebindRequest
	rebindCalls  int
	invCalls     int
}

func (r *recordingSessionController) Quiesce(_ context.Context) error {
	r.ops.recordEvent("ws_quiesce")
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.quiesceErr
}

func (r *recordingSessionController) Resume(_ context.Context) error {
	r.ops.recordEvent("ws_resume")
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resumeErr
}

func (r *recordingSessionController) InvalidateCache() {
	r.ops.recordEvent("ws_invalidate_cache")
	r.mu.Lock()
	r.invCalls++
	r.mu.Unlock()
}

func (r *recordingSessionController) Rebind(_ context.Context, req guestfs.RebindRequest) (guestfs.RebindResult, error) {
	r.ops.recordEvent("ws_rebind")
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gotRebind = req
	r.rebindCalls++
	if r.rebindErr != nil {
		return guestfs.RebindResult{}, r.rebindErr
	}
	res := r.rebindResult
	if res.MountID == uuid.Nil {
		res.MountID = uuid.New()
	}
	if res.Branch == "" {
		res.Branch = req.Branch
	}
	if res.WriterEpoch == 0 {
		res.WriterEpoch = req.WriterEpoch
	}
	return res, nil
}

func (r *recordingSessionController) OpenInodes() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.openInodes...)
}

func makeRecordingWorkspaceRunner(ctrl *recordingSessionController) WorkspaceRunner {
	return func(ctx context.Context, cfg guestfs.Config, _ io.Writer) error {
		if cfg.OnSessionReady != nil {
			cfg.OnSessionReady(ctrl)
		}
		if cfg.OnReady != nil {
			cfg.OnReady()
		}
		<-ctx.Done()
		return nil
	}
}

func TestC6Step39_GuestAgent_WorkloadCgroupIsolation_ExecBackgroundAndPTYUseCgroupFDWhilePID1AndWorkspaceStayOutside(t *testing.T) {
	ops := newFakeSysOps()
	ops.openCgroupErr = nil
	ops.cgroupFD = 77

	var (
		mu             sync.Mutex
		spawnedCgroups []int
		wsRan          bool
	)
	starter := func(binPath string, argv []string, attr *os.ProcAttr, cgroupFD int) (int, error) {
		mu.Lock()
		spawnedCgroups = append(spawnedCgroups, cgroupFD)
		mu.Unlock()
		proc, err := os.StartProcess(binPath, argv, &os.ProcAttr{
			Dir:   attr.Dir,
			Env:   attr.Env,
			Files: attr.Files,
			Sys:   workloadSysProcAttr(false, -1),
		})
		if err != nil {
			return 0, err
		}
		pid := proc.Pid
		_ = proc.Release()
		return pid, nil
	}

	ctrl := &recordingSessionController{ops: ops}
	agent, client, cleanup := startTestAgentPair(t, AgentConfig{
		Bootstrap: BootstrapConfig{
			SkipPseudoFS:      true,
			WorkloadCgroupDir: DefaultWorkloadCgroupDir,
		},
		SysOps:         ops,
		PTYBackend:     &fakePTYBackend{t: t},
		ProcessStarter: starter,
		WorkspaceRunner: func(ctx context.Context, cfg guestfs.Config, stderr io.Writer) error {
			mu.Lock()
			wsRan = true
			mu.Unlock()
			return makeRecordingWorkspaceRunner(ctrl)(ctx, cfg, stderr)
		},
	})
	defer cleanup()

	cgFD, ok := agent.WorkloadCgroupFD()
	require.True(t, ok)
	require.Equal(t, 77, cgFD)
	require.Equal(t, DefaultWorkloadCgroupDir, agent.WorkloadCgroupDir())

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	mntResp, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
		Endpoint:   "vsock://2:9000",
		Token:      "tok-isolate",
		MountPoint: "/workspace",
	})
	require.NoError(t, err)
	require.True(t, mntResp.Mounted)

	mu.Lock()
	require.True(t, wsRan)
	require.Empty(t, spawnedCgroups, "workspace FUSE server must stay outside workload cgroup")
	mu.Unlock()

	_, err = client.Exec(ctx, guestproto.ExecStartRequest{
		Command: []string{"/bin/sh", "-c", "true"},
	}, io.Discard, io.Discard)
	require.NoError(t, err)

	bg, err := client.ExecStart(ctx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "true"},
		Background: true,
	})
	require.NoError(t, err)
	_, err = client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: bg.ProcID})
	require.NoError(t, err)

	ptyResp, err := client.PTYSpawn(ctx, guestproto.PTYSpawnRequest{
		Command: []string{"/bin/sh", "-c", "true"},
	})
	require.NoError(t, err)
	_, err = client.ProcWait(ctx, guestproto.ProcWaitRequest{ProcID: ptyResp.PTYID})
	require.NoError(t, err)

	mu.Lock()
	require.Equal(t, []int{77, 77, 77}, spawnedCgroups, "foreground exec, background exec, and PTY spawn must all use workload cgroup FD")
	mu.Unlock()

	require.NoError(t, agent.Shutdown(context.Background()))
	ops.mu.Lock()
	require.Contains(t, ops.closedCgroup, 77)
	ops.mu.Unlock()
}

func TestC6Step39_GuestAgent_QuiesceRollback_OnMidStepErrors_RollsBackInReverseOrder(t *testing.T) {
	t.Run("FIFreezeErrorRollsBackFIThawWorkspaceAndCgroup", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 88
		ops.fiFreezeErr = errors.New("fifreeze failed")

		ctrl := &recordingSessionController{ops: ops, openInodes: []uint64{101, 202}}
		agent, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps:          ops,
			WorkspaceRunner: makeRecordingWorkspaceRunner(ctrl),
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-rb",
			MountPoint: "/workspace",
		})
		require.NoError(t, err)

		_, err = client.Quiesce(ctx, guestproto.QuiesceRequest{TimeoutMillis: 2000})
		require.Error(t, err)
		require.False(t, agent.isQuiesced())

		events := ops.snapshotEvents()
		want := []string{
			"open_cgroup:/sys/fs/cgroup/workload",
			"freeze_cgroup:/sys/fs/cgroup/workload",
			"ws_quiesce",
			"fifreeze:40",
			"fithaw:40",
			"ws_resume",
			"thaw_cgroup:/sys/fs/cgroup/workload",
		}
		require.Equal(t, want, events)
	})

	t.Run("WorkspaceQuiesceErrorRollsBackCgroupWithoutFIFreeze", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 89

		ctrl := &recordingSessionController{
			ops:        ops,
			quiesceErr: errors.New("workspace drain timeout"),
		}
		agent, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps:          ops,
			WorkspaceRunner: makeRecordingWorkspaceRunner(ctrl),
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-rb2",
			MountPoint: "/workspace",
		})
		require.NoError(t, err)

		_, err = client.Quiesce(ctx, guestproto.QuiesceRequest{TimeoutMillis: 2000})
		require.Error(t, err)
		require.False(t, agent.isQuiesced())

		events := ops.snapshotEvents()
		want := []string{
			"open_cgroup:/sys/fs/cgroup/workload",
			"freeze_cgroup:/sys/fs/cgroup/workload",
			"ws_quiesce",
			"thaw_cgroup:/sys/fs/cgroup/workload",
		}
		require.Equal(t, want, events)
	})
}

func TestC6Step39_GuestAgent_FreezeWatchdogAndIdempotentThawAndFailClosedOnThawError(t *testing.T) {
	t.Run("BoundedWatchdogAutoThawsFrozenGuest", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 91
		ctrl := &recordingSessionController{ops: ops}

		agent, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps:          ops,
			WorkspaceRunner: makeRecordingWorkspaceRunner(ctrl),
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-wd",
			MountPoint: "/workspace",
		})
		require.NoError(t, err)

		qResp, err := client.Quiesce(ctx, guestproto.QuiesceRequest{
			FreezeWatchdogMillis: 60,
		})
		require.NoError(t, err)
		require.True(t, qResp.Quiesced)
		require.True(t, qResp.FSFrozen)
		require.True(t, agent.isQuiesced())

		require.Eventually(t, func() bool {
			return !agent.isQuiesced()
		}, 2*time.Second, 10*time.Millisecond, "bounded freeze watchdog must auto-thaw")

		events := ops.snapshotEvents()
		require.Contains(t, events, "fithaw:40")
		require.Contains(t, events, "ws_resume")
		require.Contains(t, events, "thaw_cgroup:/sys/fs/cgroup/workload")
	})

	t.Run("IdempotentThawToleratesEINVALAndEBUSYAndRepeatedCalls", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 92
		ops.fiThawErrs = []error{syscall.EINVAL, syscall.EBUSY}

		var fatalCalled atomic.Bool
		_, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps: ops,
			OnFatalThaw: func(error) {
				fatalCalled.Store(true)
			},
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.Quiesce(ctx, guestproto.QuiesceRequest{FreezeWatchdogMillis: 5000})
		require.NoError(t, err)
		tResp1, err := client.Thaw(ctx, guestproto.ThawRequest{})
		require.NoError(t, err, "EINVAL from FITHAW must be treated as idempotent success")
		require.True(t, tResp1.Thawed)

		tRespRepeat, err := client.Thaw(ctx, guestproto.ThawRequest{})
		require.NoError(t, err, "repeated Thaw when already thawed must succeed")
		require.True(t, tRespRepeat.Thawed)

		_, err = client.Quiesce(ctx, guestproto.QuiesceRequest{FreezeWatchdogMillis: 5000})
		require.NoError(t, err)
		tResp2, err := client.Thaw(ctx, guestproto.ThawRequest{})
		require.NoError(t, err, "EBUSY from FITHAW must be treated as idempotent success")
		require.True(t, tResp2.Thawed)
		require.False(t, fatalCalled.Load())
	})

	t.Run("RealThawFailureTriggersFailClosedCallback", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 93
		ops.fiThawErr = syscall.EIO

		fatalCh := make(chan error, 1)
		_, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps: ops,
			OnFatalThaw: func(err error) {
				fatalCh <- err
			},
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.Quiesce(ctx, guestproto.QuiesceRequest{FreezeWatchdogMillis: 5000})
		require.NoError(t, err)

		_, err = client.Thaw(ctx, guestproto.ThawRequest{})
		require.Error(t, err)

		select {
		case fErr := <-fatalCh:
			require.ErrorIs(t, fErr, syscall.EIO)
		case <-time.After(time.Second):
			t.Fatal("OnFatalThaw fail-closed callback was not triggered on real FITHAW error")
		}
	})
}

func TestC6Step39_GuestAgent_NoMlockallFutureAndCgroupEventsParser(t *testing.T) {
	dirs := []string{".", filepath.Join("..", "..", "cmd", "bowl-guest")}
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			raw, readErr := os.ReadFile(filepath.Join(dir, entry.Name()))
			require.NoError(t, readErr)
			src := string(raw)
			require.NotContains(t, src, "Mlockall", "file %s must not call mlockall", entry.Name())
			require.NotContains(t, src, "MCL_FUTURE", "file %s must not use MCL_FUTURE", entry.Name())
		}
	}

	freezeSrc, err := os.ReadFile("freeze.go")
	require.NoError(t, err)
	require.Contains(t, string(freezeSrc), "runtime.LockOSThread()")

	frozen, ok := parseCgroupFrozen([]byte("populated 1\nfrozen 1\n"))
	require.True(t, ok)
	require.True(t, frozen)

	frozen, ok = parseCgroupFrozen([]byte("populated 0\nfrozen 0\n"))
	require.True(t, ok)
	require.False(t, frozen)

	_, ok = parseCgroupFrozen([]byte("populated 1\n"))
	require.False(t, ok)
}

type fakePeerConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *fakePeerConn) Close() error {
	c.closed.Store(true)
	return nil
}

func TestC6Step40_GuestAgent_VsockAcceptHostOnly_RejectsAndClosesNonHostCIDs(t *testing.T) {
	c0 := &fakePeerConn{}
	c1 := &fakePeerConn{}
	c3 := &fakePeerConn{}
	cNoSA := &fakePeerConn{}
	cHost := &fakePeerConn{}

	type attempt struct {
		conn   net.Conn
		cid    uint32
		hasCID bool
	}
	queue := []attempt{
		{conn: c0, cid: 0, hasCID: true},
		{conn: c1, cid: 1, hasCID: true},
		{conn: c3, cid: 3, hasCID: true},
		{conn: cNoSA, cid: 2, hasCID: false},
		{conn: cHost, cid: VMAddrCIDHost, hasCID: true},
	}
	idx := 0

	got, err := acceptHostOnly(func() (net.Conn, uint32, bool, error) {
		a := queue[idx]
		idx++
		return a.conn, a.cid, a.hasCID, nil
	})
	require.NoError(t, err)
	require.Same(t, cHost, got)
	require.True(t, c0.closed.Load(), "CID 0 peer must be closed")
	require.True(t, c1.closed.Load(), "VMADDR_CID_LOCAL (1) peer must be closed")
	require.True(t, c3.closed.Load(), "guest self CID (3) peer must be closed")
	require.True(t, cNoSA.closed.Load(), "non-SockaddrVM peer must be closed")
	require.False(t, cHost.closed.Load(), "VMADDR_CID_HOST (2) peer must stay open")
}

func TestC6Step40_GuestAgent_PostRestore_EnforcesPreThawFreshnessOrderingAndFailClosedPreThaw(t *testing.T) {
	t.Run("StrictPreThawOrderingBeforeFIThawAndCgroupThaw", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 95

		diskID := uuid.New()
		sandboxUID := uuid.New()
		ctrl := &recordingSessionController{
			ops:        ops,
			openInodes: []uint64{11, 22},
			rebindResult: guestfs.RebindResult{
				MountID:     uuid.New(),
				Branch:      "fork-restored",
				WriterEpoch: 9,
			},
		}

		agent, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps:          ops,
			WorkspaceRunner: makeRecordingWorkspaceRunner(ctrl),
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-initial",
			DiskID:     diskID.String(),
			Branch:     "main",
			MountPoint: "/workspace",
		})
		require.NoError(t, err)

		qResp, err := client.Quiesce(ctx, guestproto.QuiesceRequest{FreezeWatchdogMillis: 10000})
		require.NoError(t, err)
		require.Equal(t, []uint64{11, 22}, qResp.PinnedOpenInos)

		ops.mu.Lock()
		ops.events = nil
		ops.mu.Unlock()

		wantClock := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
		prResp, err := client.PostRestore(ctx, guestproto.PostRestoreRequest{
			Workspace: &guestproto.WorkspaceRebindParams{
				Endpoint:           "vsock://2:9002",
				Token:              "tok-rebind-fresh",
				DiskID:             diskID.String(),
				Branch:             "fork-restored",
				SandboxInstanceUID: sandboxUID.String(),
				WriterEpoch:        9,
			},
			EntropySeed:       []byte("fresh-entropy-32-bytes-seed-data"),
			VMGenID:           "vmgen-restored-1",
			WallClockUnixNano: wantClock.UnixNano(),
			DropCaches:        true,
			TimeoutMillis:     3000,
		})
		require.NoError(t, err)
		require.True(t, prResp.Restored)
		require.True(t, prResp.WorkspaceRebound)
		require.Equal(t, "fork-restored", prResp.Branch)
		require.Equal(t, uint64(9), prResp.WriterEpoch)
		require.True(t, prResp.EntropyReseeded)
		require.True(t, prResp.ClockSynced)
		require.True(t, prResp.CachesDropped)
		require.True(t, prResp.CacheInvalidated)
		require.True(t, prResp.FSThawed)
		require.True(t, prResp.CgroupThawed)
		require.False(t, agent.isQuiesced())

		wantOrder := []string{
			"ws_rebind",
			"add_entropy",
			"notify_vmgenid:vmgen-restored-1",
			"set_wall_clock",
			"drop_caches",
			"ws_invalidate_cache",
			"fithaw:40",
			"ws_resume",
			"thaw_cgroup:/sys/fs/cgroup/workload",
		}
		require.Equal(t, wantOrder, ops.snapshotEvents())

		agent.workspace.mu.Lock()
		storedToken := agent.workspace.grant.token
		agent.workspace.mu.Unlock()
		require.Empty(t, storedToken, "PostRestore rebind token must not be retained in WorkspaceManager")
	})

	t.Run("PreThawRebindFailureLeavesFSAndCgroupFrozen", func(t *testing.T) {
		ops := newFakeSysOps()
		ops.openCgroupErr = nil
		ops.cgroupFD = 96
		ctrl := &recordingSessionController{
			ops:       ops,
			rebindErr: errors.New("rebind token rejected"),
		}

		agent, client, cleanup := startTestAgentPair(t, AgentConfig{
			Bootstrap: BootstrapConfig{
				MountOverlay:    true,
				LowerSource:     "/dev/pmem0",
				UpperSource:     "/dev/vda",
				LowerMountDir:   "/mnt/lower",
				UpperMountDir:   "/mnt/upper",
				OverlayMountDir: "/mnt/root",
			},
			SysOps:          ops,
			WorkspaceRunner: makeRecordingWorkspaceRunner(ctrl),
		})
		defer cleanup()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		_, err := client.MountWorkspace(ctx, guestproto.MountWorkspaceRequest{
			Endpoint:   "vsock://2:9000",
			Token:      "tok-pre-fail",
			MountPoint: "/workspace",
		})
		require.NoError(t, err)

		_, err = client.Quiesce(ctx, guestproto.QuiesceRequest{FreezeWatchdogMillis: 10000})
		require.NoError(t, err)

		ops.mu.Lock()
		ops.events = nil
		ops.mu.Unlock()

		_, err = client.PostRestore(ctx, guestproto.PostRestoreRequest{
			Workspace: &guestproto.WorkspaceRebindParams{
				Token: "bad-token",
			},
			EntropySeed: []byte("seed"),
			DropCaches:  true,
		})
		require.Error(t, err)
		require.True(t, agent.isQuiesced(), "guest must stay frozen if pre-thaw rebind fails")

		events := ops.snapshotEvents()
		require.Equal(t, []string{"ws_rebind"}, events)
		require.False(t, slices.Contains(events, "fithaw:40"))
		require.False(t, slices.Contains(events, "thaw_cgroup:/sys/fs/cgroup/workload"))
	})
}

func TestC6Step40_41_GuestAgent_ServeListeners_EndToEndQuiesceResetAndControlOnlyPostRestore(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "ga-c6-e2e-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	ctrlPath := filepath.Join(sockDir, "ctrl.sock")
	dataPath := filepath.Join(sockDir, "data.sock")

	ctrlLn, err := ListenAddr("unix://" + ctrlPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctrlLn.Close() })
	dataLn, err := ListenAddr("unix://" + dataPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dataLn.Close() })

	ops := newFakeSysOps()
	ops.openCgroupErr = nil
	ops.cgroupFD = 99
	ctrl := &recordingSessionController{
		ops:        ops,
		openInodes: []uint64{55},
		rebindResult: guestfs.RebindResult{
			MountID:     uuid.New(),
			Branch:      "fork-e2e",
			WriterEpoch: 4,
		},
	}

	agent, err := NewAgent(AgentConfig{
		Bootstrap: BootstrapConfig{
			MountOverlay:    true,
			LowerSource:     "/dev/pmem0",
			UpperSource:     "/dev/vda",
			LowerMountDir:   "/mnt/lower",
			UpperMountDir:   "/mnt/upper",
			OverlayMountDir: "/mnt/root",
		},
		SysOps:          ops,
		WorkspaceRunner: makeRecordingWorkspaceRunner(ctrl),
		ProcessStarter: func(binPath string, argv []string, attr *os.ProcAttr, _ int) (int, error) {
			proc, sErr := os.StartProcess(binPath, argv, &os.ProcAttr{
				Dir:   attr.Dir,
				Env:   attr.Env,
				Files: attr.Files,
				Sys:   workloadSysProcAttr(false, -1),
			})
			if sErr != nil {
				return 0, sErr
			}
			pid := proc.Pid
			_ = proc.Release()
			return pid, nil
		},
	})
	require.NoError(t, err)
	require.NoError(t, agent.Bootstrap())

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = agent.ServeListeners(ctx, ctrlLn, dataLn)
	}()
	t.Cleanup(func() {
		_ = agent.Shutdown(context.Background())
		cancel()
		<-serveDone
	})

	ctrlConn1, err := net.Dial("unix", ctrlPath)
	require.NoError(t, err)
	dataConn1, err := net.Dial("unix", dataPath)
	require.NoError(t, err)
	cli1 := guestproto.NewClient(ctrlConn1, dataConn1, guestproto.ClientOptions{})

	rpcCtx, rpcCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer rpcCancel()

	_, err = cli1.MountWorkspace(rpcCtx, guestproto.MountWorkspaceRequest{
		Endpoint:   "vsock://2:9000",
		Token:      "tok-before-snap",
		Branch:     "main",
		MountPoint: "/workspace",
	})
	require.NoError(t, err)

	bg, err := cli1.ExecStart(rpcCtx, guestproto.ExecStartRequest{
		Command:    []string{"/bin/sh", "-c", "exec sleep 30"},
		Background: true,
	})
	require.NoError(t, err)

	waitDone := make(chan struct{})
	go func() {
		defer close(waitDone)
		_, _ = cli1.ProcWait(context.Background(), guestproto.ProcWaitRequest{ProcID: bg.ProcID})
	}()
	time.Sleep(40 * time.Millisecond)

	qResp, err := cli1.Quiesce(rpcCtx, guestproto.QuiesceRequest{FreezeWatchdogMillis: 15000})
	require.NoError(t, err)
	require.True(t, qResp.Quiesced)
	require.True(t, qResp.FSFrozen)
	require.True(t, qResp.CgroupFrozen)
	require.Equal(t, []uint64{55}, qResp.PinnedOpenInos)

	_ = cli1.Close()
	select {
	case <-waitDone:
	case <-time.After(time.Second):
		t.Fatal("in-flight ProcWait did not unwind on simulated vsock reset")
	}

	ctrlConn2, err := net.Dial("unix", ctrlPath)
	require.NoError(t, err)
	cli2 := guestproto.NewClient(ctrlConn2, nil, guestproto.ClientOptions{})
	defer func() { _ = cli2.Close() }()

	prResp, err := cli2.PostRestore(rpcCtx, guestproto.PostRestoreRequest{
		Workspace: &guestproto.WorkspaceRebindParams{
			Endpoint:    "vsock://2:9005",
			Token:       "tok-after-restore",
			Branch:      "fork-e2e",
			WriterEpoch: 4,
		},
		EntropySeed:       []byte("restored-vm-entropy-seed-32bytes"),
		WallClockUnixNano: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC).UnixNano(),
		DropCaches:        true,
	})
	require.NoError(t, err)
	require.True(t, prResp.Restored)
	require.True(t, prResp.WorkspaceRebound)
	require.Equal(t, "fork-e2e", prResp.Branch)
	require.Equal(t, uint64(4), prResp.WriterEpoch)
	require.True(t, prResp.FSThawed)
	require.True(t, prResp.CgroupThawed)
	require.False(t, agent.isQuiesced())

	dataConn2, err := net.Dial("unix", dataPath)
	require.NoError(t, err)
	_ = cli2.Close()
	ctrlConn3, err := net.Dial("unix", ctrlPath)
	require.NoError(t, err)
	cli3 := guestproto.NewClient(ctrlConn3, dataConn2, guestproto.ClientOptions{})
	defer func() { _ = cli3.Close() }()

	var outBuf strings.Builder
	res, err := cli3.Exec(rpcCtx, guestproto.ExecStartRequest{
		Command: []string{"/bin/sh", "-c", "printf post-restore-ok"},
	}, &outBuf, io.Discard)
	require.NoError(t, err)
	require.Zero(t, res.ExitCode)
	require.Equal(t, "post-restore-ok", outBuf.String())
}
