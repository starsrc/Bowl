package sandbox

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/pgtest"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
)

func TestPostgresMetadataPersistenceReconciliationAndMintIngressToken(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()

	routeStore := ingress.NewMemoryRouteStore()
	mgr1 := newTestManager(t, ManagerOptions{
		DB:      pool,
		Ingress: routeStore,
	})

	sb1, err := mgr1.Create(ctx, CreateOptions{
		ID:           "sb-pg-1",
		Existing:     &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		VCPUCount:    2,
		MemSizeMiB:   256,
		ExposedPorts: []uint16{8080},
		Ingress:      &IngressOptions{MaxConns: 16, MaxBytesPerSec: 8192},
	})
	if err != nil {
		t.Fatalf("Create sb-pg-1: %v", err)
	}

	sb2, err := mgr1.Create(ctx, CreateOptions{
		ID:         "sb-pg-2",
		Existing:   &ExistingVolumeSpec{VolumeID: "vol-2", Branch: "dev", ReadOnly: true},
		VCPUCount:  4,
		MemSizeMiB: 1024,
	})
	if err != nil {
		t.Fatalf("Create sb-pg-2: %v", err)
	}

	t.Run("mint_token_while_running", func(t *testing.T) {
		tok, err := mgr1.MintIngressToken(ctx, sb1.ID, 5*time.Minute)
		if err != nil {
			t.Fatalf("MintIngressToken: %v", err)
		}
		route1, ok := routeStore.Lookup(string(sb1.ID))
		if !ok {
			t.Fatalf("missing route for %s", sb1.ID)
		}
		if _, err := ingress.VerifyToken(route1.AuthSecret, string(sb1.ID), tok.Token, time.Now().UTC()); err != nil {
			t.Errorf("VerifyToken: %v", err)
		}
	})

	t.Run("destroy_marks_stopped_and_blocks_ops", func(t *testing.T) {
		if err := mgr1.Destroy(ctx, sb1.ID); err != nil {
			t.Fatalf("Destroy sb-pg-1: %v", err)
		}

		gotStopped, err := mgr1.Get(ctx, sb1.ID)
		if err != nil {
			t.Fatalf("Get stopped sb-pg-1: %v", err)
		}
		if gotStopped.Status != StatusStopped || gotStopped.StoppedAt.IsZero() {
			t.Errorf("gotStopped = (status=%q, stoppedAt=%v), want stopped with non-zero StoppedAt", gotStopped.Status, gotStopped.StoppedAt)
		}
		if gotStopped.VCPUCount != 2 || gotStopped.MemSizeMiB != 256 || !slices.Equal(gotStopped.ExposedPorts, []uint16{8080}) {
			t.Errorf("persisted metadata = %+v, want vcpu=2 mem=256 ports=[8080]", gotStopped)
		}
		if gotStopped.Ingress == nil || gotStopped.Ingress.Public || gotStopped.Ingress.MaxConns != 16 || gotStopped.Ingress.MaxBytesPerSec != 8192 {
			t.Errorf("persisted IngressSummary = %+v, want private maxConns=16 maxBytesPerSec=8192", gotStopped.Ingress)
		}

		if _, err := mgr1.MintIngressToken(ctx, sb1.ID, time.Minute); !errors.Is(err, ErrNotRunning) {
			t.Errorf("MintIngressToken(stopped) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr1.Exec(ctx, sb1.ID, ExecRequest{Command: "echo"}); !errors.Is(err, ErrNotRunning) {
			t.Errorf("Exec(stopped) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr1.CommitActiveMount(ctx, sb1.ID, CommitOptions{}); !errors.Is(err, ErrNotRunning) {
			t.Errorf("CommitActiveMount(stopped) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr1.Fork(ctx, sb1.ID, ForkOptions{NewBranch: "fork-stopped"}); !errors.Is(err, ErrNotRunning) {
			t.Errorf("Fork(stopped) = %v, want ErrNotRunning", err)
		}
		if err := mgr1.Destroy(ctx, sb1.ID); !errors.Is(err, ErrNotRunning) {
			t.Errorf("Destroy(stopped) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr1.MintIngressToken(ctx, "sb-does-not-exist", time.Minute); !errors.Is(err, ErrNotFound) {
			t.Errorf("MintIngressToken(missing) = %v, want ErrNotFound", err)
		}
		if _, err := mgr1.Create(ctx, CreateOptions{
			ID:       sb1.ID,
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		}); !errors.Is(err, ErrAlreadyExists) {
			t.Errorf("Create(duplicate stopped ID) = %v, want ErrAlreadyExists", err)
		}

		runningOnly, err := mgr1.List(ctx, ListOptions{})
		if err != nil || len(runningOnly) != 1 || runningOnly[0].ID != sb2.ID {
			t.Errorf("List(false) = (%+v, %v), want [%s]", runningOnly, err, sb2.ID)
		}
		allList, err := mgr1.List(ctx, ListOptions{IncludeStopped: true})
		if err != nil || len(allList) != 2 {
			t.Errorf("List(true) = (len=%d, %v), want (2, nil)", len(allList), err)
		}
	})

	t.Run("restart_reconciles_and_close_persists_stopped", func(t *testing.T) {
		mgr2 := newTestManager(t, ManagerOptions{
			DB:      pool,
			Ingress: ingress.NewMemoryRouteStore(),
		})

		reconciled, err := mgr2.Get(ctx, sb2.ID)
		if err != nil {
			t.Fatalf("Get reconciled sb-pg-2: %v", err)
		}
		if reconciled.Status != StatusStopped || reconciled.StoppedAt.IsZero() {
			t.Errorf("reconciled sb-pg-2 = (status=%q, stoppedAt=%v), want stopped with non-zero StoppedAt", reconciled.Status, reconciled.StoppedAt)
		}
		if !reconciled.ReadOnly || reconciled.VCPUCount != 4 || reconciled.MemSizeMiB != 1024 {
			t.Errorf("reconciled fields = %+v, want readOnly=true vcpu=4 mem=1024", reconciled)
		}

		runningAfterRestart, err := mgr2.List(ctx, ListOptions{IncludeStopped: false})
		if err != nil || len(runningAfterRestart) != 0 {
			t.Errorf("List(false) after restart = (%+v, %v), want empty", runningAfterRestart, err)
		}
		allAfterRestart, err := mgr2.List(ctx, ListOptions{IncludeStopped: true})
		if err != nil || len(allAfterRestart) != 2 {
			t.Errorf("List(true) after restart = (len=%d, %v), want (2, nil)", len(allAfterRestart), err)
		}
		if _, err := mgr2.MintIngressToken(ctx, sb2.ID, time.Minute); !errors.Is(err, ErrNotRunning) {
			t.Errorf("MintIngressToken(reconciled) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr2.Exec(ctx, sb2.ID, ExecRequest{Command: "echo"}); !errors.Is(err, ErrNotRunning) {
			t.Errorf("Exec(reconciled) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr2.CommitActiveMount(ctx, sb2.ID, CommitOptions{}); !errors.Is(err, ErrNotRunning) {
			t.Errorf("CommitActiveMount(reconciled) = %v, want ErrNotRunning", err)
		}
		if _, err := mgr2.Fork(ctx, sb2.ID, ForkOptions{NewBranch: "fork-reconciled"}); !errors.Is(err, ErrNotRunning) {
			t.Errorf("Fork(reconciled) = %v, want ErrNotRunning", err)
		}
		if err := mgr2.Destroy(ctx, sb2.ID); !errors.Is(err, ErrNotRunning) {
			t.Errorf("Destroy(reconciled) = %v, want ErrNotRunning", err)
		}

		sb3, err := mgr2.Create(ctx, CreateOptions{
			ID:       "sb-pg-3",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-3", Branch: "main"},
		})
		if err != nil {
			t.Fatalf("Create sb-pg-3: %v", err)
		}
		if err := mgr2.Close(); err != nil {
			t.Fatalf("mgr2.Close: %v", err)
		}
		row3, err := sqlcgen.New(pool).GetSandbox(ctx, string(sb3.ID))
		if err != nil {
			t.Fatalf("GetSandbox sb-pg-3 after Close: %v", err)
		}
		if row3.Status != string(StatusStopped) || row3.StoppedAtNs <= 0 {
			t.Errorf("sb-pg-3 after Close = (status=%q, stoppedAtNs=%d), want stopped with >0 timestamp", row3.Status, row3.StoppedAtNs)
		}
	})

	t.Run("failed_boot_does_not_leak_db_row", func(t *testing.T) {
		mgr3 := newTestManager(t, ManagerOptions{
			DB:  pool,
			VMM: &failingStartVMM{startErr: errors.New("boot failed")},
		})

		if _, err := mgr3.Create(ctx, CreateOptions{
			ID:       "sb-boot-err",
			Existing: &ExistingVolumeSpec{VolumeID: "vol-1", Branch: "main"},
		}); err == nil {
			t.Fatalf("Create(boot failure) = nil, want error")
		}
		if _, err := mgr3.Get(ctx, "sb-boot-err"); !errors.Is(err, ErrNotFound) {
			t.Errorf("Get(sb-boot-err) = %v, want ErrNotFound", err)
		}
	})
}
