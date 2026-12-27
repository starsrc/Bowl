package metadata_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

func mustInsertVolume(t *testing.T, q *sqlcgen.Queries, arg sqlcgen.InsertVolumeParams) sqlcgen.VolumeVolume {
	t.Helper()
	v, err := q.InsertVolume(t.Context(), arg)
	if err != nil {
		t.Fatalf("InsertVolume(%q) error = %v", arg.ID, err)
	}
	return v
}

func mustInsertCommit(t *testing.T, q *sqlcgen.Queries, volID, id, layerID string, parents []string, mergedSubpath string, ts int64) {
	t.Helper()
	_, err := q.InsertCommit(t.Context(), sqlcgen.InsertCommitParams{
		ID:            id,
		VolumeID:      volID,
		LayerID:       layerID,
		ParentIDs:     parents,
		MergedSubpath: mergedSubpath,
		Message:       "msg-" + id,
		Author:        "tester",
		SnapshotBytes: ts,
		SnapshotFiles: 1,
		CreatedAtNs:   ts,
	})
	if err != nil {
		t.Fatalf("InsertCommit(%q, %q) error = %v", volID, id, err)
	}
}

func TestVolumeQueries(t *testing.T) {
	pool := openMigratedDB(t)
	ctx := t.Context()
	q := sqlcgen.New(pool)

	v1 := mustInsertVolume(t, q, sqlcgen.InsertVolumeParams{
		ID:            "vol-1",
		Name:          "primary",
		DefaultBranch: "main",
		MaxBytes:      1024,
		MaxFiles:      10,
		CreatedAtNs:   100,
		UpdatedAtNs:   100,
		Kind:          "data",
		ImageRef:      "",
	})
	if v1.ID != "vol-1" || v1.DefaultBranch != "main" || v1.MaxBytes != 1024 || v1.MaxFiles != 10 || v1.Kind != "data" {
		t.Errorf("InsertVolume(vol-1) = %+v, want id=vol-1 branch=main maxBytes=1024 maxFiles=10 kind=data", v1)
	}

	v2 := mustInsertVolume(t, q, sqlcgen.InsertVolumeParams{
		ID:            "vol-2",
		Name:          "secondary",
		DefaultBranch: "main",
		MaxBytes:      0,
		MaxFiles:      0,
		CreatedAtNs:   200,
		UpdatedAtNs:   200,
		Kind:          "rootfs",
		ImageRef:      "alpine:3.20",
	})
	if v2.Kind != "rootfs" || v2.ImageRef != "alpine:3.20" {
		t.Errorf("InsertVolume(vol-2) = %+v, want kind=rootfs imageRef=alpine:3.20", v2)
	}

	gotV1, err := q.GetVolume(ctx, "vol-1")
	if err != nil {
		t.Fatalf("GetVolume(vol-1) error = %v", err)
	}
	if gotV1.ID != "vol-1" {
		t.Errorf("GetVolume(vol-1).ID = %q, want %q", gotV1.ID, "vol-1")
	}

	vols, err := q.ListVolumes(ctx)
	if err != nil {
		t.Fatalf("ListVolumes() error = %v", err)
	}
	if len(vols) != 2 || vols[0].ID != "vol-1" || vols[1].ID != "vol-2" {
		t.Errorf("ListVolumes() = %+v, want [vol-1 vol-2]", vols)
	}

	updatedV1, err := q.UpdateVolumeQuota(ctx, sqlcgen.UpdateVolumeQuotaParams{
		ID:          "vol-1",
		MaxBytes:    2048,
		MaxFiles:    20,
		UpdatedAtNs: 150,
	})
	if err != nil {
		t.Fatalf("UpdateVolumeQuota(vol-1) error = %v", err)
	}
	if updatedV1.MaxBytes != 2048 || updatedV1.MaxFiles != 20 || updatedV1.UpdatedAtNs != 150 {
		t.Errorf("UpdateVolumeQuota(vol-1) = %+v, want maxBytes=2048 maxFiles=20 updatedAtNs=150", updatedV1)
	}

	deletedVols, err := q.DeleteVolume(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteVolume(vol-1) error = %v", err)
	}
	if deletedVols != 1 {
		t.Errorf("DeleteVolume(vol-1) = %d, want 1", deletedVols)
	}
}

func TestBranchCommitAndReclaimQueries(t *testing.T) {
	pool := openMigratedDB(t)
	ctx := t.Context()
	q := sqlcgen.New(pool)

	mustInsertVolume(t, q, sqlcgen.InsertVolumeParams{
		ID: "vol-1", Name: "primary", DefaultBranch: "main",
		MaxBytes: 1024, MaxFiles: 10, CreatedAtNs: 100, UpdatedAtNs: 100, Kind: "data",
	})
	mustInsertVolume(t, q, sqlcgen.InsertVolumeParams{
		ID: "vol-2", Name: "secondary", DefaultBranch: "main",
		CreatedAtNs: 200, UpdatedAtNs: 200, Kind: "rootfs", ImageRef: "alpine:3.20",
	})

	mustInsertCommit(t, q, "vol-1", "c0", "layer-c0", []string{}, "", 1)
	mustInsertCommit(t, q, "vol-1", "c1", "layer-c1", []string{"c0"}, "", 2)
	mustInsertCommit(t, q, "vol-1", "f1", "layer-f1", []string{"c0"}, "", 3)
	mustInsertCommit(t, q, "vol-1", "m1", "layer-m1", []string{"c1", "f1"}, "/sub", 4)
	mustInsertCommit(t, q, "vol-1", "f2", "layer-f2", []string{"f1"}, "", 5)
	mustInsertCommit(t, q, "vol-1", "o1", "layer-o1", []string{"c0"}, "", 7)
	mustInsertCommit(t, q, "vol-1", "o2", "layer-o2", []string{"o1"}, "", 8)
	mustInsertCommit(t, q, "vol-2", "v2-c0", "layer-v2-c0", []string{}, "", 1)

	gotM1, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{VolumeID: "vol-1", ID: "m1"})
	if err != nil {
		t.Fatalf("GetCommit(vol-1, m1) error = %v", err)
	}
	if gotM1.MergedSubpath != "/sub" {
		t.Errorf("GetCommit(m1).MergedSubpath = %q, want %q", gotM1.MergedSubpath, "/sub")
	}
	if !slices.Equal(gotM1.ParentIDs, []string{"c1", "f1"}) {
		t.Errorf("GetCommit(m1).ParentIDs = %v, want [c1 f1]", gotM1.ParentIDs)
	}

	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "main", CommitID: "m1", CreatedAtNs: 10, UpdatedAtNs: 10,
	}); err != nil {
		t.Fatalf("InsertBranch(vol-1, main) error = %v", err)
	}
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "feature", CommitID: "f2", CreatedAtNs: 11, UpdatedAtNs: 11,
	}); err != nil {
		t.Fatalf("InsertBranch(vol-1, feature) error = %v", err)
	}
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-2", Name: "main", CommitID: "v2-c0", CreatedAtNs: 12, UpdatedAtNs: 12,
	}); err != nil {
		t.Fatalf("InsertBranch(vol-2, main) error = %v", err)
	}

	gotMainBranch, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{VolumeID: "vol-1", Name: "main"})
	if err != nil {
		t.Fatalf("GetBranch(vol-1, main) error = %v", err)
	}
	if gotMainBranch.CommitID != "m1" {
		t.Errorf("GetBranch(vol-1, main).CommitID = %q, want %q", gotMainBranch.CommitID, "m1")
	}

	branches, err := q.ListBranches(ctx, "vol-1")
	if err != nil {
		t.Fatalf("ListBranches(vol-1) error = %v", err)
	}
	if len(branches) != 2 || branches[0].Name != "feature" || branches[1].Name != "main" {
		t.Errorf("ListBranches(vol-1) = %+v, want [feature main]", branches)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx error = %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	qtx := q.WithTx(tx)
	if _, err := qtx.GetVolumeForUpdate(ctx, "vol-1"); err != nil {
		t.Fatalf("GetVolumeForUpdate(vol-1) error = %v", err)
	}
	if _, err := qtx.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{VolumeID: "vol-1", Name: "main"}); err != nil {
		t.Fatalf("GetBranchForUpdate(vol-1, main) error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit tx error = %v", err)
	}

	reclaimed, err := q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits(vol-1) error = %v", err)
	}
	if want := []string{"layer-o1", "layer-o2"}; !slices.Equal(reclaimed, want) {
		t.Errorf("DeleteUnreachableCommits(vol-1) = %v, want %v", reclaimed, want)
	}

	deletedBranches, err := q.DeleteBranch(ctx, sqlcgen.DeleteBranchParams{VolumeID: "vol-1", Name: "feature"})
	if err != nil {
		t.Fatalf("DeleteBranch(vol-1, feature) error = %v", err)
	}
	if deletedBranches != 1 {
		t.Errorf("DeleteBranch(vol-1, feature) = %d, want 1", deletedBranches)
	}

	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits(vol-1) after feature delete error = %v", err)
	}
	if want := []string{"layer-f2"}; !slices.Equal(reclaimed, want) {
		t.Errorf("DeleteUnreachableCommits(vol-1) after feature delete = %v, want %v", reclaimed, want)
	}

	updatedBranch, err := q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
		VolumeID:    "vol-1",
		Name:        "main",
		CommitID:    "c0",
		UpdatedAtNs: 20,
	})
	if err != nil {
		t.Fatalf("UpdateBranchHead(vol-1, main) error = %v", err)
	}
	if updatedBranch.CommitID != "c0" {
		t.Errorf("UpdateBranchHead(vol-1, main).CommitID = %q, want %q", updatedBranch.CommitID, "c0")
	}

	reclaimed, err = q.DeleteUnreachableCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteUnreachableCommits(vol-1) after reset error = %v", err)
	}
	if want := []string{"layer-c1", "layer-f1", "layer-m1"}; !slices.Equal(reclaimed, want) {
		t.Errorf("DeleteUnreachableCommits(vol-1) after reset = %v, want %v", reclaimed, want)
	}

	remainingLayers, err := q.ListVolumeLayersForReclaim(ctx, "vol-1")
	if err != nil {
		t.Fatalf("ListVolumeLayersForReclaim(vol-1) error = %v", err)
	}
	if want := []string{"layer-c0"}; !slices.Equal(remainingLayers, want) {
		t.Errorf("ListVolumeLayersForReclaim(vol-1) = %v, want %v", remainingLayers, want)
	}

	remainingCommits, err := q.ListVolumeCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("ListVolumeCommits(vol-1) error = %v", err)
	}
	if len(remainingCommits) != 1 || remainingCommits[0].ID != "c0" {
		t.Errorf("ListVolumeCommits(vol-1) = %+v, want [c0]", remainingCommits)
	}

	v2Layers, err := q.ListVolumeLayersForReclaim(ctx, "vol-2")
	if err != nil {
		t.Fatalf("ListVolumeLayersForReclaim(vol-2) error = %v", err)
	}
	if want := []string{"layer-v2-c0"}; !slices.Equal(v2Layers, want) {
		t.Errorf("ListVolumeLayersForReclaim(vol-2) = %v, want %v", v2Layers, want)
	}

	deletedVols, err := q.DeleteVolume(ctx, "vol-1")
	if err != nil {
		t.Fatalf("DeleteVolume(vol-1) error = %v", err)
	}
	if deletedVols != 1 {
		t.Errorf("DeleteVolume(vol-1) = %d, want 1", deletedVols)
	}

	afterDelCommits, err := q.ListVolumeCommits(ctx, "vol-1")
	if err != nil {
		t.Fatalf("ListVolumeCommits(vol-1) after delete error = %v", err)
	}
	if len(afterDelCommits) != 0 {
		t.Errorf("ListVolumeCommits(vol-1) after delete = %+v, want empty", afterDelCommits)
	}
}

func TestMountQueries(t *testing.T) {
	pool := openMigratedDB(t)
	ctx := t.Context()
	q := sqlcgen.New(pool)

	mustInsertVolume(t, q, sqlcgen.InsertVolumeParams{
		ID: "vol-1", Name: "primary", DefaultBranch: "main",
		MaxBytes: 1024, MaxFiles: 10, CreatedAtNs: 100, UpdatedAtNs: 100, Kind: "data",
	})
	mustInsertCommit(t, q, "vol-1", "c0", "layer-c0", []string{}, "", 1)
	if _, err := q.InsertBranch(ctx, sqlcgen.InsertBranchParams{
		VolumeID: "vol-1", Name: "main", CommitID: "c0", CreatedAtNs: 10, UpdatedAtNs: 10,
	}); err != nil {
		t.Fatalf("InsertBranch(vol-1, main) error = %v", err)
	}

	mRW, err := q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:             "mnt-rw-1",
		VolumeID:       "vol-1",
		Branch:         pgtype.Text{String: "main", Valid: true},
		Mode:           "rw",
		HolderID:       "sb-1",
		CreatedAtNs:    100,
		HeartbeatAtNs:  100,
		ExpiresAtNs:    500,
		PinnedLayerID:  "layer-c0",
		StagingLayerID: "",
	})
	if err != nil {
		t.Fatalf("InsertMount(mnt-rw-1) error = %v", err)
	}
	if mRW.ID != "mnt-rw-1" || mRW.PinnedLayerID != "layer-c0" {
		t.Errorf("InsertMount(mnt-rw-1) = %+v, want id=mnt-rw-1 pinned=layer-c0", mRW)
	}

	_, err = q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:            "mnt-rw-2",
		VolumeID:      "vol-1",
		Branch:        pgtype.Text{String: "main", Valid: true},
		Mode:          "rw",
		HolderID:      "sb-2",
		CreatedAtNs:   101,
		HeartbeatAtNs: 101,
		ExpiresAtNs:   500,
		PinnedLayerID: "layer-c0",
	})
	if err == nil {
		t.Fatalf("InsertMount(second rw) error = nil, want unique violation 23505")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Errorf("InsertMount(second rw) error = %v, want pg error code 23505", err)
	}

	if _, err := q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:             "mnt-ro-1",
		VolumeID:       "vol-1",
		Branch:         pgtype.Text{String: "main", Valid: true},
		Mode:           "ro",
		HolderID:       "sb-ro-1",
		CreatedAtNs:    102,
		HeartbeatAtNs:  102,
		ExpiresAtNs:    200,
		PinnedLayerID:  "layer-upper-old",
		StagingLayerID: "layer-staging-orphan",
	}); err != nil {
		t.Fatalf("InsertMount(mnt-ro-1) error = %v", err)
	}

	mCommitRO, err := q.InsertMount(ctx, sqlcgen.InsertMountParams{
		ID:            "mnt-commit-ro-1",
		VolumeID:      "vol-1",
		CommitID:      pgtype.Text{String: "c0", Valid: true},
		Mode:          "ro",
		HolderID:      "sb-commit-ro",
		CreatedAtNs:   103,
		HeartbeatAtNs: 103,
		ExpiresAtNs:   900,
		PinnedLayerID: "layer-c0",
	})
	if err != nil {
		t.Fatalf("InsertMount(mnt-commit-ro-1) error = %v", err)
	}
	if mCommitRO.Branch.Valid || !mCommitRO.CommitID.Valid || mCommitRO.CommitID.String != "c0" {
		t.Errorf("InsertMount(commit ro) = %+v, want nil branch and commit_id=c0", mCommitRO)
	}

	hbMount, err := q.HeartbeatMount(ctx, sqlcgen.HeartbeatMountParams{
		ID:          "mnt-rw-1",
		NowNs:       250,
		ExpiresAtNs: 800,
	})
	if err != nil {
		t.Fatalf("HeartbeatMount(mnt-rw-1) error = %v", err)
	}
	if hbMount.HeartbeatAtNs != 250 || hbMount.ExpiresAtNs != 800 {
		t.Errorf("HeartbeatMount(mnt-rw-1) = (heartbeat=%d, expires=%d), want (250, 800)", hbMount.HeartbeatAtNs, hbMount.ExpiresAtNs)
	}

	stagedRows, err := q.SetMountStagingLayer(ctx, sqlcgen.SetMountStagingLayerParams{
		ID:             "mnt-rw-1",
		StagingLayerID: "layer-staging-1",
		NowNs:          250,
	})
	if err != nil || stagedRows != 1 {
		t.Fatalf("SetMountStagingLayer() = (%d, %v), want (1, nil)", stagedRows, err)
	}

	swappedBranch, err := q.SwapBranchUpper(ctx, sqlcgen.SwapBranchUpperParams{
		VolumeID:     "vol-1",
		Name:         "main",
		UpperLayerID: "layer-upper-1",
		UpperBytes:   123,
		UpperFiles:   4,
		UpdatedAtNs:  260,
	})
	if err != nil {
		t.Fatalf("SwapBranchUpper() error = %v", err)
	}
	if swappedBranch.UpperLayerID != "layer-upper-1" || swappedBranch.UpperBytes != 123 || swappedBranch.UpperFiles != 4 {
		t.Errorf("SwapBranchUpper() = %+v, want upper=layer-upper-1 bytes=123 files=4", swappedBranch)
	}

	reclaimAll, err := q.ListVolumeLayersForReclaim(ctx, "vol-1")
	if err != nil {
		t.Fatalf("ListVolumeLayersForReclaim() error = %v", err)
	}
	wantAll := []string{"layer-c0", "layer-staging-1", "layer-staging-orphan", "layer-upper-1", "layer-upper-old"}
	if !slices.Equal(reclaimAll, wantAll) {
		t.Errorf("ListVolumeLayersForReclaim() = %v, want %v", reclaimAll, wantAll)
	}

	clearedBranch, err := q.ClearBranchUpper(ctx, sqlcgen.ClearBranchUpperParams{
		VolumeID:    "vol-1",
		Name:        "main",
		UpdatedAtNs: 270,
	})
	if err != nil || clearedBranch.UpperLayerID != "" || clearedBranch.UpperBytes != 0 || clearedBranch.UpperFiles != 0 {
		t.Errorf("ClearBranchUpper() = (%+v, %v), want empty upper", clearedBranch, err)
	}

	rwMount, err := q.GetActiveBranchRWMount(ctx, sqlcgen.GetActiveBranchRWMountParams{
		VolumeID: "vol-1",
		Branch:   pgtype.Text{String: "main", Valid: true},
		NowNs:    250,
	})
	if err != nil || rwMount.ID != "mnt-rw-1" {
		t.Errorf("GetActiveBranchRWMount() = (%+v, %v), want mnt-rw-1", rwMount, err)
	}

	pinnedCount, err := q.CountActiveMountsByPinnedLayer(ctx, sqlcgen.CountActiveMountsByPinnedLayerParams{
		PinnedLayerID: "layer-c0",
		NowNs:         250,
	})
	if err != nil || pinnedCount != 2 {
		t.Errorf("CountActiveMountsByPinnedLayer(layer-c0) = (%d, %v), want (2, nil)", pinnedCount, err)
	}

	volMountCount, err := q.CountActiveVolumeMounts(ctx, sqlcgen.CountActiveVolumeMountsParams{
		VolumeID: "vol-1",
		NowNs:    250,
	})
	if err != nil {
		t.Fatalf("CountActiveVolumeMounts(vol-1) error = %v", err)
	}
	if volMountCount != 2 {
		t.Errorf("CountActiveVolumeMounts(vol-1) = %d, want 2", volMountCount)
	}

	branchMountCount, err := q.CountActiveBranchMounts(ctx, sqlcgen.CountActiveBranchMountsParams{
		VolumeID: "vol-1",
		Branch:   pgtype.Text{String: "main", Valid: true},
		NowNs:    250,
	})
	if err != nil {
		t.Fatalf("CountActiveBranchMounts(vol-1, main) error = %v", err)
	}
	if branchMountCount != 1 {
		t.Errorf("CountActiveBranchMounts(vol-1, main) = %d, want 1", branchMountCount)
	}

	activeMounts, err := q.ListActiveVolumeMounts(ctx, sqlcgen.ListActiveVolumeMountsParams{
		VolumeID: "vol-1",
		NowNs:    250,
	})
	if err != nil {
		t.Fatalf("ListActiveVolumeMounts(vol-1) error = %v", err)
	}
	if len(activeMounts) != 2 || activeMounts[0].ID != "mnt-rw-1" || activeMounts[1].ID != "mnt-commit-ro-1" {
		t.Errorf("ListActiveVolumeMounts(vol-1) = %+v, want [mnt-rw-1 mnt-commit-ro-1]", activeMounts)
	}

	deletedExpired, err := q.DeleteExpiredMounts(ctx, 250)
	if err != nil {
		t.Fatalf("DeleteExpiredMounts(250) error = %v", err)
	}
	if len(deletedExpired) != 1 || deletedExpired[0].StagingLayerID != "layer-staging-orphan" || deletedExpired[0].PinnedLayerID != "layer-upper-old" {
		t.Errorf("DeleteExpiredMounts(250) = %+v, want 1 expired row with staging/pinned", deletedExpired)
	}

	delRow, err := q.DeleteMount(ctx, "mnt-rw-1")
	if err != nil {
		t.Fatalf("DeleteMount(mnt-rw-1) error = %v", err)
	}
	if delRow.StagingLayerID != "layer-staging-1" || delRow.PinnedLayerID != "layer-c0" {
		t.Errorf("DeleteMount(mnt-rw-1) = %+v, want staging=layer-staging-1 pinned=layer-c0", delRow)
	}
	if _, err := q.DeleteMount(ctx, "mnt-commit-ro-1"); err != nil {
		t.Fatalf("DeleteMount(mnt-commit-ro-1) error = %v", err)
	}
}

func TestLayerCacheQueriesAndConstraints(t *testing.T) {
	pool := openMigratedDB(t)
	ctx := t.Context()
	q := sqlcgen.New(pool)

	rows, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
		LayerID:                 "layer-1",
		ParentLayerID:           "",
		FormatVersion:           1,
		Ext4DiskSizeBytes:       128 << 20,
		RawMetaExtents:          []byte(`[{"Key":"k1","Offset":0,"Length":10}]`),
		RawMetaBytes:            100,
		RawMetaCompressedBytes:  10,
		Ext4MetaExtents:         []byte(`[{"Key":"k2","Offset":0,"Length":20}]`),
		Ext4MetaBytes:           200,
		Ext4MetaCompressedBytes: 20,
		InodeCount:              3,
		CreatedAtNs:             1000,
	})
	if err != nil {
		t.Fatalf("InsertLayerCacheEntry(layer-1) error = %v", err)
	}
	if rows != 1 {
		t.Errorf("InsertLayerCacheEntry(layer-1) = %d, want 1", rows)
	}

	dupRows, err := q.InsertLayerCacheEntry(ctx, sqlcgen.InsertLayerCacheEntryParams{
		LayerID:                 "layer-1",
		ParentLayerID:           "",
		FormatVersion:           1,
		Ext4DiskSizeBytes:       128 << 20,
		RawMetaExtents:          []byte(`[]`),
		RawMetaBytes:            0,
		RawMetaCompressedBytes:  0,
		Ext4MetaExtents:         []byte(`[]`),
		Ext4MetaBytes:           0,
		Ext4MetaCompressedBytes: 0,
		InodeCount:              0,
		CreatedAtNs:             2000,
	})
	if err != nil {
		t.Fatalf("duplicate InsertLayerCacheEntry(layer-1) error = %v", err)
	}
	if dupRows != 0 {
		t.Errorf("duplicate InsertLayerCacheEntry(layer-1) = %d, want 0", dupRows)
	}

	got, err := q.GetLayerCacheEntry(ctx, "layer-1")
	if err != nil {
		t.Fatalf("GetLayerCacheEntry(layer-1) error = %v", err)
	}
	if got.LayerID != "layer-1" || got.InodeCount != 3 || got.Ext4DiskSizeBytes != 128<<20 {
		t.Errorf("GetLayerCacheEntry(layer-1) = %+v, want layerID=layer-1 inodeCount=3 diskSize=%d", got, 128<<20)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx error = %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	tq := sqlcgen.New(tx)
	if _, err := tq.GetLayerCacheEntryForShare(ctx, "layer-1"); err != nil {
		t.Fatalf("GetLayerCacheEntryForShare(layer-1) error = %v", err)
	}
	if _, err := tq.GetLayerCacheEntryForUpdate(ctx, "layer-1"); err != nil {
		t.Fatalf("GetLayerCacheEntryForUpdate(layer-1) error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit tx error = %v", err)
	}

	if err := q.IncLayerCacheObjectRefs(ctx, sqlcgen.IncLayerCacheObjectRefsParams{
		ObjectKeys: []string{"k1", "k2"},
		Deltas:     []int64{2, 1},
	}); err != nil {
		t.Fatalf("IncLayerCacheObjectRefs() error = %v", err)
	}

	zeroed, err := q.DecLayerCacheObjectRefs(ctx, sqlcgen.DecLayerCacheObjectRefsParams{
		ObjectKeys: []string{"k1", "k2"},
		Deltas:     []int64{1, 1},
	})
	if err != nil {
		t.Fatalf("DecLayerCacheObjectRefs() error = %v", err)
	}
	if want := []string{"k2"}; !slices.Equal(zeroed, want) {
		t.Errorf("DecLayerCacheObjectRefs() = %v, want %v", zeroed, want)
	}

	if err := q.InsertLayerCachePendingObjectDeletes(ctx, sqlcgen.InsertLayerCachePendingObjectDeletesParams{
		CreatedAtNs: 5000,
		ObjectKeys:  zeroed,
	}); err != nil {
		t.Fatalf("InsertLayerCachePendingObjectDeletes() error = %v", err)
	}

	pending, err := q.ListLayerCachePendingObjectDeletes(ctx, 10)
	if err != nil {
		t.Fatalf("ListLayerCachePendingObjectDeletes(10) error = %v", err)
	}
	if want := []string{"k2"}; !slices.Equal(pending, want) {
		t.Errorf("ListLayerCachePendingObjectDeletes(10) = %v, want %v", pending, want)
	}

	if err := q.DeleteLayerCachePendingObjectDeletes(ctx, []string{"k2"}); err != nil {
		t.Fatalf("DeleteLayerCachePendingObjectDeletes([k2]) error = %v", err)
	}

	pending, err = q.ListLayerCachePendingObjectDeletes(ctx, 10)
	if err != nil {
		t.Fatalf("ListLayerCachePendingObjectDeletes(10) after delete error = %v", err)
	}
	if len(pending) != 0 {
		t.Errorf("ListLayerCachePendingObjectDeletes(10) after delete = %v, want empty", pending)
	}

	delRows, err := q.DeleteLayerCacheEntry(ctx, "layer-1")
	if err != nil {
		t.Fatalf("DeleteLayerCacheEntry(layer-1) error = %v", err)
	}
	if delRows != 1 {
		t.Errorf("DeleteLayerCacheEntry(layer-1) = %d, want 1", delRows)
	}
}
