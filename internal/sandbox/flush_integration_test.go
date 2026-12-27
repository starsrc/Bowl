package sandbox_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/vmm/vmmtest"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestAutoFlushThresholdMakesWritesVisibleWithoutCommitOrDestroy(t *testing.T) {
	var guestFSMu sync.Mutex
	env := setupSandboxEnvWithOptions(t, nil, func(opts *sandbox.ManagerOptions) {
		opts.BlockFlushThresholdBytes = 64 << 10
		opts.BlockFlushMinInterval = 50 * time.Millisecond
	}, vmmtest.Hooks{
		OnFreeze: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			guestFSMu.Lock()
			guestFSMu.Unlock()
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
	})
	ctx := t.Context()

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "auto-flush-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	dev := env.blockDevice(t, sb.ID)
	payload1 := bytes.Repeat([]byte("A"), 96<<10)
	f1 := filepath.Join(t.TempDir(), "auto1.bin")
	if err := os.WriteFile(f1, payload1, 0o644); err != nil {
		t.Fatalf("WriteFile auto1: %v", err)
	}
	guestFSMu.Lock()
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /auto1.bin", f1),
	})
	guestFSMu.Unlock()

	waitUntil(t, 5*time.Second, "first auto-flush", func() bool {
		return env.mgr.FlushStats().AutoFlushCount >= 1
	})

	got1, err := env.volumes.ReadFile(ctx, sb.VolumeID, sb.Branch, "/auto1.bin")
	if err != nil || !bytes.Equal(got1, payload1) {
		t.Fatalf("ReadFile(/auto1.bin) = (len=%d, %v), want len=%d", len(got1), err, len(payload1))
	}

	br, err := env.volumes.GetBranch(ctx, sb.VolumeID, sb.Branch)
	if err != nil {
		t.Fatalf("GetBranch: %v", err)
	}
	if !br.HasUncommittedUpper || br.CommitID != sb.BaseCommitID {
		t.Errorf("branch after auto-flush = %+v, want HasUncommittedUpper=true CommitID=%s", br, sb.BaseCommitID)
	}

	if _, err := env.mgr.Fork(ctx, sb.ID, sandbox.ForkOptions{
		NewBranch: "blocked-dirty-fork",
	}); !errors.Is(err, volume.ErrUpperDirty) {
		t.Errorf("Fork on dirty upper = %v, want volume.ErrUpperDirty", err)
	}

	payload2 := bytes.Repeat([]byte("B"), 96<<10)
	f2 := filepath.Join(t.TempDir(), "auto2.bin")
	if err := os.WriteFile(f2, payload2, 0o644); err != nil {
		t.Fatalf("WriteFile auto2: %v", err)
	}
	guestFSMu.Lock()
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /auto2.bin", f2),
	})
	guestFSMu.Unlock()

	waitUntil(t, 5*time.Second, "second auto-flush after cooldown", func() bool {
		return env.mgr.FlushStats().AutoFlushCount >= 2
	})

	got2, err := env.volumes.ReadFile(ctx, sb.VolumeID, sb.Branch, "/auto2.bin")
	if err != nil || !bytes.Equal(got2, payload2) {
		t.Fatalf("ReadFile(/auto2.bin) = (len=%d, %v), want len=%d", len(got2), err, len(payload2))
	}

	c2, err := env.mgr.CommitActiveMount(ctx, sb.ID, volume.CommitOptions{
		Message: "commit after auto-flushes",
	})
	if err != nil {
		t.Fatalf("CommitActiveMount: %v", err)
	}

	brAfterCommit, err := env.volumes.GetBranch(ctx, sb.VolumeID, sb.Branch)
	if err != nil {
		t.Fatalf("GetBranch after commit: %v", err)
	}
	if brAfterCommit.HasUncommittedUpper || brAfterCommit.CommitID != c2.ID {
		t.Errorf("branch after commit = %+v, want clean CommitID=%s", brAfterCommit, c2.ID)
	}

	child, err := env.mgr.Fork(ctx, sb.ID, sandbox.ForkOptions{
		NewBranch: "after-commit-fork",
	})
	if err != nil {
		t.Fatalf("Fork after commit: %v", err)
	}
	if err := env.mgr.Destroy(ctx, child.ID); err != nil {
		t.Fatalf("Destroy child: %v", err)
	}
	if err := env.mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy parent: %v", err)
	}
}

func TestShutdownFlushFreezeFailureSkipsGracefullyAndPreservesPriorUpper(t *testing.T) {
	var (
		failFreeze atomic.Bool
		guestFSMu  sync.Mutex
	)
	env := setupSandboxEnvWithOptions(t, nil, func(opts *sandbox.ManagerOptions) {
		opts.BlockFlushThresholdBytes = 64 << 10
		opts.BlockFlushMinInterval = 50 * time.Millisecond
	}, vmmtest.Hooks{
		OnFreeze: func(_ context.Context, _ *vmmtest.FakeVM, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
			guestFSMu.Lock()
			guestFSMu.Unlock()
			if failFreeze.Load() {
				return agentproto.FreezeResponse{}, errors.New("guest agent unreachable")
			}
			return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
		},
	})
	ctx := t.Context()

	sb, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef:   "bowl/base:v8",
			VolumeName: "shutdown-freeze-skip-vol",
		},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	dev := env.blockDevice(t, sb.ID)
	payload := bytes.Repeat([]byte("P"), 96<<10)
	fFlushed := filepath.Join(t.TempDir(), "flushed.bin")
	if err := os.WriteFile(fFlushed, payload, 0o644); err != nil {
		t.Fatalf("WriteFile flushed: %v", err)
	}
	guestFSMu.Lock()
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /flushed.bin", fFlushed),
	})
	guestFSMu.Unlock()

	waitUntil(t, 5*time.Second, "prior auto-flush before freeze failure", func() bool {
		return env.mgr.FlushStats().AutoFlushCount >= 1
	})

	failFreeze.Store(true)

	fLost := filepath.Join(t.TempDir(), "lost.txt")
	if err := os.WriteFile(fLost, []byte("lost-on-crash\n"), 0o644); err != nil {
		t.Fatalf("WriteFile lost: %v", err)
	}
	mutateSandboxFS(t, dev, []string{
		fmt.Sprintf("write %s /lost.txt", fLost),
	})

	if err := env.mgr.Destroy(ctx, sb.ID); err != nil {
		t.Fatalf("Destroy when Freeze fails: %v", err)
	}

	if got := env.mgr.ActiveCount(); got != 0 {
		t.Errorf("ActiveCount after Destroy = %d, want 0", got)
	}
	stats := env.mgr.FlushStats()
	if stats.ShutdownFlushSkipped != 1 {
		t.Errorf("ShutdownFlushSkipped = %d, want 1", stats.ShutdownFlushSkipped)
	}
	if stats.ShutdownFlushCount != 0 {
		t.Errorf("ShutdownFlushCount = %d, want 0", stats.ShutdownFlushCount)
	}

	gotPreserved, err := env.volumes.ReadFile(ctx, sb.VolumeID, sb.Branch, "/flushed.bin")
	if err != nil || !bytes.Equal(gotPreserved, payload) {
		t.Errorf("ReadFile(/flushed.bin) = (len=%d, %v), want len=%d", len(gotPreserved), err, len(payload))
	}
	if _, err := env.volumes.ReadFile(ctx, sb.VolumeID, sb.Branch, "/lost.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("ReadFile(/lost.txt) = %v, want ErrNotFound", err)
	}

	mounts, err := env.volumes.ListMounts(ctx, sb.VolumeID)
	if err != nil {
		t.Fatalf("ListMounts: %v", err)
	}
	if len(mounts) != 0 {
		t.Errorf("mounts after Destroy = %d, want 0", len(mounts))
	}
	env.assertNoVolumeDeltaEntries(t, sb.VolumeID)
}

func TestExplicitCommitMountAndDefaultBranchResolution(t *testing.T) {
	env := setupSandboxEnv(t, nil)
	ctx := t.Context()

	vol, _, err := env.volumes.CreateVolume(ctx, volume.CreateOptions{
		Name:          "commit-mount-vol",
		Kind:          volume.KindRootfs,
		DefaultBranch: "trunk",
		Rootfs: &volume.RootfsSource{
			ImageRef:    "bowl/base:v8",
			BaseLayerID: env.baseLayer,
			BaseUsage:   env.baseUsage,
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	sb1, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			Branch:   "",
		},
	})
	if err != nil {
		t.Fatalf("Create with empty branch: %v", err)
	}
	if sb1.Branch != "trunk" {
		t.Errorf("sb1.Branch = %q, want %q", sb1.Branch, "trunk")
	}

	dev1 := env.blockDevice(t, sb1.ID)
	payloadDir := t.TempDir()
	fV1 := filepath.Join(payloadDir, "v1.txt")
	if err := os.WriteFile(fV1, []byte("version-1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile v1: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /v1.txt", fV1),
	})

	c1, err := env.mgr.CommitActiveMount(ctx, sb1.ID, volume.CommitOptions{Message: "commit v1"})
	if err != nil {
		t.Fatalf("CommitActiveMount v1: %v", err)
	}

	fV2 := filepath.Join(payloadDir, "v2.txt")
	if err := os.WriteFile(fV2, []byte("dirty-upper-v2\n"), 0o644); err != nil {
		t.Fatalf("WriteFile v2: %v", err)
	}
	mutateSandboxFS(t, dev1, []string{
		fmt.Sprintf("write %s /v2.txt", fV2),
	})
	if err := env.mgr.Destroy(ctx, sb1.ID); err != nil {
		t.Fatalf("Destroy sb1: %v", err)
	}

	if _, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			CommitID: c1.ID,
			ReadOnly: false,
		},
	}); !errors.Is(err, volume.ErrReadOnly) {
		t.Errorf("Create(CommitID, ReadOnly=false) = %v, want volume.ErrReadOnly", err)
	}

	sbCommitRO, err := env.mgr.Create(ctx, sandbox.CreateOptions{
		Existing: &sandbox.ExistingVolumeSpec{
			VolumeID: vol.ID,
			CommitID: c1.ID,
			ReadOnly: true,
		},
	})
	if err != nil {
		t.Fatalf("Create(CommitID, ReadOnly=true): %v", err)
	}
	if sbCommitRO.Branch != "" || sbCommitRO.CommitID != c1.ID || sbCommitRO.BaseCommitID != c1.ID || !sbCommitRO.ReadOnly {
		t.Errorf("sbCommitRO = %+v, want Branch=\"\" CommitID=%s BaseCommitID=%s ReadOnly=true", sbCommitRO, c1.ID, c1.ID)
	}

	devRO := env.blockDevice(t, sbCommitRO.ID)
	parsedRO, err := ext4blk.ReadFS(devRO)
	if err != nil {
		t.Fatalf("ReadFS sbCommitRO: %v", err)
	}
	if got, err := parsedRO.ReadFile(parsedRO.ByPath["/v1.txt"]); err != nil || string(got) != "version-1\n" {
		t.Errorf("sbCommitRO /v1.txt = (%q, %v), want %q", string(got), err, "version-1\n")
	}
	if _, exists := parsedRO.ByPath["/v2.txt"]; exists {
		t.Errorf("sbCommitRO saw dirty upper /v2.txt from trunk")
	}

	forkedFromCommit, err := env.mgr.Fork(ctx, sbCommitRO.ID, sandbox.ForkOptions{
		NewBranch: "from-commit",
	})
	if err != nil {
		t.Fatalf("Fork from pinned CommitID RO sandbox: %v", err)
	}
	if forkedFromCommit.Branch != "from-commit" || forkedFromCommit.BaseCommitID != c1.ID {
		t.Errorf("forkedFromCommit = %+v, want Branch=from-commit BaseCommitID=%s", forkedFromCommit, c1.ID)
	}
	if _, err := env.volumes.ReadFile(ctx, vol.ID, "from-commit", "/v2.txt"); !errors.Is(err, volume.ErrNotFound) {
		t.Errorf("ReadFile(from-commit, /v2.txt) = %v, want ErrNotFound", err)
	}

	if err := env.mgr.Destroy(ctx, forkedFromCommit.ID); err != nil {
		t.Fatalf("Destroy forkedFromCommit: %v", err)
	}
	if err := env.mgr.Destroy(ctx, sbCommitRO.ID); err != nil {
		t.Fatalf("Destroy sbCommitRO: %v", err)
	}
}
