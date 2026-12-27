package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
	"github.com/starsrc/bowl/internal/volume"
)

func TestMigrateInvalidInputs(t *testing.T) {
	if err := Migrate(nil, nil); !errors.Is(err, ErrNilContext) {
		t.Errorf("Migrate(nil, nil) = %v, want ErrNilContext", err)
	}
	if err := Migrate(t.Context(), nil); !errors.Is(err, ErrInvalidInput) {
		t.Errorf("Migrate(ctx, nil) = %v, want ErrInvalidInput", err)
	}
}

func TestSandboxRowConversionRoundTrip(t *testing.T) {
	createdAt := time.Unix(1700000000, 123456789).UTC()
	stoppedAt := time.Unix(1700000100, 987654321).UTC()
	orig := Sandbox{
		ID:             "sb-rt-1",
		Status:         StatusStopped,
		VolumeID:       volume.VolumeID("vol-1"),
		Branch:         "main",
		BaseCommitID:   volume.CommitID("commit-1"),
		BaseLayerID:    layer.LayerID("layer-1"),
		MountID:        volume.MountID("mount-1"),
		ReadOnly:       true,
		VCPUCount:      4,
		MemSizeMiB:     1024,
		EgressPolicyID: egress.PolicyID("pol-1"),
		WorkDir:        "/tmp/sb-rt-1",
		VhostSocket:    "/tmp/sb-rt-1/blk.sock",
		ExposedPorts:   []uint16{3000, 8080},
		Ingress: &IngressSummary{
			Public:         false,
			MaxConns:       32,
			MaxBytesPerSec: 1 << 20,
		},
		CreatedAt: createdAt,
		StoppedAt: stoppedAt,
	}

	params := insertSandboxParams(orig)
	got := sandboxFromRow(sqlcgen.SandboxSandbox{
		ID:                    params.ID,
		Status:                params.Status,
		VolumeID:              params.VolumeID,
		Branch:                params.Branch,
		BaseCommitID:          params.BaseCommitID,
		BaseLayerID:           params.BaseLayerID,
		MountID:               params.MountID,
		ReadOnly:              params.ReadOnly,
		VCPUCount:             params.VCPUCount,
		MemSizeMiB:            params.MemSizeMiB,
		EgressPolicyID:        params.EgressPolicyID,
		ExposedPorts:          params.ExposedPorts,
		IngressPublic:         params.IngressPublic,
		IngressMaxConns:       params.IngressMaxConns,
		IngressMaxBytesPerSec: params.IngressMaxBytesPerSec,
		WorkDir:               params.WorkDir,
		VhostSocket:           params.VhostSocket,
		CreatedAtNs:           params.CreatedAtNs,
		StoppedAtNs:           params.StoppedAtNs,
	})

	if got.ID != orig.ID || got.Status != orig.Status || got.VolumeID != orig.VolumeID ||
		got.Branch != orig.Branch || got.BaseCommitID != orig.BaseCommitID ||
		got.BaseLayerID != orig.BaseLayerID || got.MountID != orig.MountID ||
		got.ReadOnly != orig.ReadOnly || got.VCPUCount != orig.VCPUCount ||
		got.MemSizeMiB != orig.MemSizeMiB || got.EgressPolicyID != orig.EgressPolicyID ||
		got.WorkDir != orig.WorkDir || got.VhostSocket != orig.VhostSocket ||
		!slices.Equal(got.ExposedPorts, orig.ExposedPorts) ||
		!got.CreatedAt.Equal(orig.CreatedAt) || !got.StoppedAt.Equal(orig.StoppedAt) {
		t.Errorf("sandboxFromRow round-trip mismatch:\n got: %+v\nwant: %+v", got, orig)
	}
	if got.Ingress == nil || *got.Ingress != *orig.Ingress {
		t.Errorf("Ingress = %+v, want %+v", got.Ingress, orig.Ingress)
	}

	noIng := sandboxFromRow(sqlcgen.SandboxSandbox{
		ID:          "sb-no-ing",
		Status:      string(StatusRunning),
		CreatedAtNs: createdAt.UnixNano(),
	})
	if noIng.Ingress != nil {
		t.Errorf("noIng.Ingress = %+v, want nil", noIng.Ingress)
	}
	if !noIng.StoppedAt.IsZero() {
		t.Errorf("noIng.StoppedAt = %v, want zero", noIng.StoppedAt)
	}
}

type stubSandboxRow struct {
	row *sqlcgen.SandboxSandbox
}

func (r stubSandboxRow) Scan(dest ...any) error {
	if r.row == nil {
		return pgx.ErrNoRows
	}
	if len(dest) != 19 {
		return fmt.Errorf("stubSandboxRow.Scan: got %d destinations, want 19", len(dest))
	}
	*(dest[0].(*string)) = r.row.ID
	*(dest[1].(*string)) = r.row.Status
	*(dest[2].(*string)) = r.row.VolumeID
	*(dest[3].(*string)) = r.row.Branch
	*(dest[4].(*string)) = r.row.BaseCommitID
	*(dest[5].(*string)) = r.row.BaseLayerID
	*(dest[6].(*string)) = r.row.MountID
	*(dest[7].(*bool)) = r.row.ReadOnly
	*(dest[8].(*int32)) = r.row.VCPUCount
	*(dest[9].(*int32)) = r.row.MemSizeMiB
	*(dest[10].(*string)) = r.row.EgressPolicyID
	*(dest[11].(*[]int32)) = r.row.ExposedPorts
	*(dest[12].(*bool)) = r.row.IngressPublic
	*(dest[13].(*int32)) = r.row.IngressMaxConns
	*(dest[14].(*int64)) = r.row.IngressMaxBytesPerSec
	*(dest[15].(*string)) = r.row.WorkDir
	*(dest[16].(*string)) = r.row.VhostSocket
	*(dest[17].(*int64)) = r.row.CreatedAtNs
	*(dest[18].(*int64)) = r.row.StoppedAtNs
	return nil
}

type stubSandboxDB struct {
	rows map[string]sqlcgen.SandboxSandbox
}

func (db *stubSandboxDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (db *stubSandboxDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query call")
}

func (db *stubSandboxDB) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	if len(args) == 1 {
		if id, ok := args[0].(string); ok {
			if row, found := db.rows[id]; found {
				cp := row
				return stubSandboxRow{row: &cp}
			}
		}
	}
	return stubSandboxRow{}
}

func TestStoppedPersistedSandboxReturnsErrNotRunning(t *testing.T) {
	ctx := t.Context()
	mgr := newTestManager(t, ManagerOptions{})

	now := time.Now().UTC().UnixNano()
	mgr.meta = newMetadataStore(&stubSandboxDB{
		rows: map[string]sqlcgen.SandboxSandbox{
			"sb-stopped-1": {
				ID:          "sb-stopped-1",
				Status:      string(StatusStopped),
				VolumeID:    "vol-1",
				Branch:      "main",
				CreatedAtNs: now - int64(time.Minute),
				StoppedAtNs: now,
			},
		},
	})

	got, err := mgr.Get(ctx, "sb-stopped-1")
	if err != nil {
		t.Fatalf("Get(stopped): %v", err)
	}
	if got.Status != StatusStopped {
		t.Errorf("Get(stopped).Status = %q, want %q", got.Status, StatusStopped)
	}

	ops := []struct {
		name string
		call func(id ID) error
	}{
		{name: "Exec", call: func(id ID) error { _, err := mgr.Exec(ctx, id, ExecRequest{Command: "echo"}); return err }},
		{name: "CommitActiveMount", call: func(id ID) error { _, err := mgr.CommitActiveMount(ctx, id, CommitOptions{}); return err }},
		{name: "Fork", call: func(id ID) error { _, err := mgr.Fork(ctx, id, ForkOptions{NewBranch: "fork-1"}); return err }},
		{name: "Destroy", call: func(id ID) error { return mgr.Destroy(ctx, id) }},
		{name: "DialIngress", call: func(id ID) error { _, err := mgr.DialIngress(ctx, id, 8080); return err }},
		{name: "MintIngressToken", call: func(id ID) error { _, err := mgr.MintIngressToken(ctx, id, time.Minute); return err }},
	}

	for _, op := range ops {
		t.Run("stopped/"+op.name, func(t *testing.T) {
			if err := op.call("sb-stopped-1"); !errors.Is(err, ErrNotRunning) {
				t.Errorf("%s(stopped) = %v, want ErrNotRunning", op.name, err)
			}
		})
		t.Run("missing/"+op.name, func(t *testing.T) {
			if err := op.call("sb-missing-1"); !errors.Is(err, ErrNotFound) {
				t.Errorf("%s(missing) = %v, want ErrNotFound", op.name, err)
			}
		})
	}
}
