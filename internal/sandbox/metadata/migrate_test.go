package metadata_test

import (
	"slices"
	"testing"

	"github.com/starsrc/bowl/internal/pgmigrate/migratetest"
	"github.com/starsrc/bowl/internal/pgtest"
	"github.com/starsrc/bowl/internal/sandbox/metadata"
	"github.com/starsrc/bowl/internal/sandbox/metadata/sqlcgen"
)

func TestMigrateInvalidInputs(t *testing.T) {
	migratetest.AssertInvalidInputs(t, metadata.Migrate, metadata.ErrNilContext, metadata.ErrInvalidInput)
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	migratetest.AssertIdempotentAndConcurrent(t, metadata.Migrate, metadata.ErrNilContext, "sandbox", 1)
}

func TestSandboxMetadataQueries(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("metadata.Migrate() error = %v", err)
	}

	q := sqlcgen.New(pool)

	if err := q.InsertSandbox(ctx, sqlcgen.InsertSandboxParams{
		ID:                    "sb-1",
		Status:                "running",
		VolumeID:              "vol-1",
		Branch:                "main",
		BaseCommitID:          "commit-1",
		BaseLayerID:           "layer-1",
		MountID:               "mount-1",
		ReadOnly:              false,
		VCPUCount:             2,
		MemSizeMiB:            512,
		EgressPolicyID:        "pol-1",
		ExposedPorts:          []int32{3000, 8080},
		IngressPublic:         false,
		IngressMaxConns:       32,
		IngressMaxBytesPerSec: 1024,
		WorkDir:               "/tmp/sb-1",
		VhostSocket:           "/tmp/sb-1/blk.sock",
		CreatedAtNs:           100,
		StoppedAtNs:           0,
	}); err != nil {
		t.Fatalf("InsertSandbox(sb-1) error = %v", err)
	}

	if err := q.InsertSandbox(ctx, sqlcgen.InsertSandboxParams{
		ID:           "sb-2",
		Status:       "running",
		VolumeID:     "vol-2",
		Branch:       "dev",
		BaseCommitID: "commit-2",
		BaseLayerID:  "layer-2",
		ExposedPorts: []int32{},
		CreatedAtNs:  200,
	}); err != nil {
		t.Fatalf("InsertSandbox(sb-2) error = %v", err)
	}

	got, err := q.GetSandbox(ctx, "sb-1")
	if err != nil {
		t.Fatalf("GetSandbox(sb-1) error = %v", err)
	}
	if got.ID != "sb-1" {
		t.Errorf("GetSandbox(sb-1).ID = %q, want %q", got.ID, "sb-1")
	}
	if got.VCPUCount != 2 {
		t.Errorf("GetSandbox(sb-1).VCPUCount = %d, want 2", got.VCPUCount)
	}
	if got.MemSizeMiB != 512 {
		t.Errorf("GetSandbox(sb-1).MemSizeMiB = %d, want 512", got.MemSizeMiB)
	}
	if got.EgressPolicyID != "pol-1" {
		t.Errorf("GetSandbox(sb-1).EgressPolicyID = %q, want %q", got.EgressPolicyID, "pol-1")
	}
	if want := []int32{3000, 8080}; !slices.Equal(got.ExposedPorts, want) {
		t.Errorf("GetSandbox(sb-1).ExposedPorts = %v, want %v", got.ExposedPorts, want)
	}

	updated, err := q.MarkSandboxStopped(ctx, sqlcgen.MarkSandboxStoppedParams{
		ID:          "sb-1",
		StoppedAtNs: 150,
	})
	if err != nil {
		t.Fatalf("MarkSandboxStopped(sb-1) error = %v", err)
	}
	if updated != 1 {
		t.Errorf("MarkSandboxStopped(sb-1) = %d, want 1", updated)
	}

	all, err := q.ListSandboxes(ctx)
	if err != nil {
		t.Fatalf("ListSandboxes() error = %v", err)
	}
	gotIDs := make([]string, len(all))
	for i, sb := range all {
		gotIDs[i] = sb.ID
	}
	if want := []string{"sb-2", "sb-1"}; !slices.Equal(gotIDs, want) {
		t.Errorf("ListSandboxes() IDs = %v, want %v", gotIDs, want)
	}

	reconciled, err := q.ReconcileRunningSandboxes(ctx, 300)
	if err != nil {
		t.Fatalf("ReconcileRunningSandboxes(300) error = %v", err)
	}
	if reconciled != 1 {
		t.Errorf("ReconcileRunningSandboxes(300) = %d, want 1", reconciled)
	}

	got2, err := q.GetSandbox(ctx, "sb-2")
	if err != nil {
		t.Fatalf("GetSandbox(sb-2) error = %v", err)
	}
	if got2.Status != "stopped" || got2.StoppedAtNs != 300 {
		t.Errorf("GetSandbox(sb-2) after reconcile = (status=%q, stoppedAtNs=%d), want (\"stopped\", 300)", got2.Status, got2.StoppedAtNs)
	}

	deleted, err := q.DeleteSandbox(ctx, "sb-1")
	if err != nil {
		t.Fatalf("DeleteSandbox(sb-1) error = %v", err)
	}
	if deleted != 1 {
		t.Errorf("DeleteSandbox(sb-1) = %d, want 1", deleted)
	}
}
