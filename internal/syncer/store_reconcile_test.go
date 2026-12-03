package syncer

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestMemObjectStore_ConditionalWritesQuotedETagsAndPermanentDeleteGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	store := NewMemObjectStore(func() time.Time { return now })

	diskID := uuid.MustParse("01937a00-0000-7000-8000-000000000001")
	mKey := ManifestKey(diskID)
	lKey := GCLockKey(diskID)

	meta1, err := store.PutObject(ctx, mKey, []byte(`{"v":1}`), PutOptions{IfNoneMatch: "*"})
	require.NoError(t, err)
	require.True(t, len(meta1.ETag) >= 2 && meta1.ETag[0] == '"' && meta1.ETag[len(meta1.ETag)-1] == '"', "quoted ETag must be preserved verbatim")
	require.Equal(t, now, meta1.LastModified)
	require.Equal(t, now, meta1.ServerDate)

	_, err = store.PutObject(ctx, mKey, []byte(`{"v":2}`), PutOptions{IfNoneMatch: "*"})
	require.ErrorIs(t, err, ErrPreconditionFailed)

	unquoted := meta1.ETag[1 : len(meta1.ETag)-1]
	_, err = store.PutObject(ctx, mKey, []byte(`{"v":2}`), PutOptions{IfMatch: unquoted})
	require.ErrorIs(t, err, ErrPreconditionFailed, "If-Match must compare quoted ETags verbatim")

	now = now.Add(10 * time.Minute)
	meta2, err := store.PutObject(ctx, mKey, []byte(`{"v":2}`), PutOptions{IfMatch: meta1.ETag})
	require.NoError(t, err)
	require.NotEqual(t, meta1.ETag, meta2.ETag)
	require.Equal(t, now, meta2.LastModified)

	_, err = store.PutObject(ctx, lKey, []byte(`{"state":"locked"}`), PutOptions{IfNoneMatch: "*"})
	require.NoError(t, err)

	err = store.DeleteObject(ctx, mKey)
	require.ErrorIs(t, err, ErrPermanentObjectDeleteForbidden)
	err = store.DeleteObject(ctx, lKey)
	require.ErrorIs(t, err, ErrPermanentObjectDeleteForbidden)
	require.Equal(t, int64(2), store.PermanentDeleteViolations())

	require.ErrorIs(t, ClassifyConditionalWriteError(412, "PreconditionFailed"), ErrPreconditionFailed)
	require.ErrorIs(t, ClassifyConditionalWriteError(409, "ConditionalRequestConflict"), ErrPreconditionFailed)
	require.NoError(t, ClassifyConditionalWriteError(200, ""))
}

func TestReconcileBranches_NineCellsStep17ModifyDeleteAndOverrides(t *testing.T) {
	t.Parallel()

	c1 := uuid.MustParse("01937a00-0001-7000-8000-000000000001")
	c2 := uuid.MustParse("01937a00-0002-7000-8000-000000000002")
	c3 := uuid.MustParse("01937a00-0003-7000-8000-000000000003")

	cleanDirtyCheck := func(_ string) (bool, error) { return false, nil }
	alwaysDirtyCheck := func(_ string) (bool, error) { return true, nil }

	t.Run("modify_delete_local_modified_remote_deleted_auto_resurrects", func(t *testing.T) {
		t.Parallel()
		plan, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1, "feat": c2},
			map[string]uuid.UUID{"main": c1},
			"main",
			ConflictPolicyDefault,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Empty(t, conflicts)
		require.Equal(t, c2, plan.TargetBranches["feat"])
		require.Len(t, plan.Resurrected, 1)
		require.Equal(t, "feat", plan.Resurrected[0].Branch)
		require.Equal(t, c2, plan.Resurrected[0].CommitID)
		require.Equal(t, ResurrectLocalToRemote, plan.Resurrected[0].Direction)
	})

	t.Run("modify_delete_local_deleted_remote_modified_auto_resurrects", func(t *testing.T) {
		t.Parallel()
		plan, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1},
			map[string]uuid.UUID{"main": c1, "feat": c3},
			"main",
			ConflictPolicyDefault,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Empty(t, conflicts)
		require.Equal(t, c3, plan.TargetBranches["feat"])
		require.Equal(t, localBranchCreate, plan.LocalActions["feat"].Kind)
		require.Len(t, plan.Resurrected, 1)
		require.Equal(t, "feat", plan.Resurrected[0].Branch)
		require.Equal(t, c3, plan.Resurrected[0].CommitID)
		require.Equal(t, ResurrectRemoteToLocal, plan.Resurrected[0].Direction)
	})

	t.Run("modify_delete_prefer_local_deletes_remote_and_prefer_remote_deletes_clean_local", func(t *testing.T) {
		t.Parallel()
		planLocal, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1},
			map[string]uuid.UUID{"main": c1, "feat": c3},
			"main",
			ConflictPolicyPreferLocal,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Empty(t, conflicts)
		_, stillPresent := planLocal.TargetBranches["feat"]
		require.False(t, stillPresent)

		planRemote, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1, "feat": c2},
			map[string]uuid.UUID{"main": c1},
			"main",
			ConflictPolicyPreferRemote,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Empty(t, conflicts)
		_, stillPresent = planRemote.TargetBranches["feat"]
		require.False(t, stillPresent)
		require.Equal(t, localBranchDelete, planRemote.LocalActions["feat"].Kind)

		_, dirtyConflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1, "feat": c2},
			map[string]uuid.UUID{"main": c1},
			"main",
			ConflictPolicyPreferRemote,
			alwaysDirtyCheck,
		)
		require.NoError(t, err)
		require.Len(t, dirtyConflicts, 1)
		require.Equal(t, ConflictKindDirtyWorkLayer, dirtyConflicts[0].Kind)
	})

	t.Run("remote_delete_on_unchanged_dirty_work_layer_returns_dirty_conflict", func(t *testing.T) {
		t.Parallel()
		_, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1, "feat": c1},
			map[string]uuid.UUID{"main": c1},
			"main",
			ConflictPolicyDefault,
			func(branch string) (bool, error) { return branch == "feat", nil },
		)
		require.NoError(t, err)
		require.Len(t, conflicts, 1)
		require.Equal(t, "feat", conflicts[0].Branch)
		require.Equal(t, ConflictKindDirtyWorkLayer, conflicts[0].Kind)
	})

	t.Run("diverged_pauses_by_default_and_respects_overrides", func(t *testing.T) {
		t.Parallel()
		_, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1},
			map[string]uuid.UUID{"main": c2},
			map[string]uuid.UUID{"main": c3},
			"main",
			ConflictPolicyDefault,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Len(t, conflicts, 1)
		require.Equal(t, ConflictKindDiverged, conflicts[0].Kind)

		planLocal, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1},
			map[string]uuid.UUID{"main": c2},
			map[string]uuid.UUID{"main": c3},
			"main",
			ConflictPolicyPreferLocal,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Empty(t, conflicts)
		require.Equal(t, c2, planLocal.TargetBranches["main"])

		planRemote, conflicts, err := reconcileBranches(
			map[string]uuid.UUID{"main": c1},
			map[string]uuid.UUID{"main": c2},
			map[string]uuid.UUID{"main": c3},
			"main",
			ConflictPolicyPreferRemote,
			cleanDirtyCheck,
		)
		require.NoError(t, err)
		require.Empty(t, conflicts)
		require.Equal(t, c3, planRemote.TargetBranches["main"])
		require.Equal(t, localBranchUpdate, planRemote.LocalActions["main"].Kind)
	})
}
