package computestore_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func TestC9Step69_SandboxRecordPersistsC9SecurityFieldsAcrossReopenAndWake(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 210000,
		UIDPoolEnd:   210010,
	})
	require.NoError(t, err)

	secretNames := []string{"OPENAI_API_KEY", "CANARY_AWS_KEY"}
	rules := []computestore.HITLRuleRecord{
		{
			DomainPatterns: []string{"*.stripe.com", "api.github.com"},
			Action:         computestore.HITLActionWait,
			TimeoutMillis:  15000,
		},
		{
			DomainPatterns: []string{"*.evil.example"},
			Action:         computestore.HITLActionDeny,
			TimeoutMillis:  5000,
		},
	}

	rec, err := store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:    "sb-c9-sec",
		NetworkMode:  computestore.NetworkModeEgress,
		SecretNames:  secretNames,
		HITLRules:    rules,
		MITMEnabled:  true,
		TraceEnabled: true,
	})
	require.NoError(t, err)

	secretNames[0] = "MUTATED_SECRET"
	rules[0].DomainPatterns[0] = "mutated.example"

	require.Equal(t, []string{"OPENAI_API_KEY", "CANARY_AWS_KEY"}, rec.SecretNames)
	require.Len(t, rec.HITLRules, 2)
	require.Equal(t, []string{"*.stripe.com", "api.github.com"}, rec.HITLRules[0].DomainPatterns)
	require.Equal(t, computestore.HITLActionWait, rec.HITLRules[0].Action)
	require.Equal(t, int64(15000), rec.HITLRules[0].TimeoutMillis)
	require.True(t, rec.MITMEnabled)
	require.True(t, rec.TraceEnabled)

	_, err = store.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 4242})
	require.NoError(t, err)

	_, err = store.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:         "snap-c9-hib",
		SandboxID:          "sb-c9-sec",
		SandboxInstanceUID: rec.SandboxInstanceUID,
		Kind:               computestore.SnapshotKindHibernate,
		MemMode:            computestore.SnapshotMemModeFull,
		NetworkMode:        computestore.NetworkModeEgress,
	})
	require.NoError(t, err)
	_, err = store.MarkSnapshotReady(ctx, "snap-c9-hib", computestore.SnapshotReadyUpdate{
		VMStatePath: "/tmp/c9-hib/vmstate",
		MemFilePath: "/tmp/c9-hib/mem",
	})
	require.NoError(t, err)

	hib, err := store.MarkHibernated(ctx, rec.SandboxInstanceUID, "snap-c9-hib")
	require.NoError(t, err)
	require.Equal(t, []string{"OPENAI_API_KEY", "CANARY_AWS_KEY"}, hib.SecretNames)
	require.True(t, hib.MITMEnabled)
	require.True(t, hib.TraceEnabled)

	require.NoError(t, store.Close())

	reopened, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 210000,
		UIDPoolEnd:   210010,
	})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	got, err := reopened.GetBySandboxID(ctx, "sb-c9-sec")
	require.NoError(t, err)
	require.Equal(t, []string{"OPENAI_API_KEY", "CANARY_AWS_KEY"}, got.SecretNames)
	require.Len(t, got.HITLRules, 2)
	require.Equal(t, []string{"*.stripe.com", "api.github.com"}, got.HITLRules[0].DomainPatterns)
	require.True(t, got.MITMEnabled)
	require.True(t, got.TraceEnabled)

	_, wakeRec, err := reopened.ReserveWakeIntent(ctx, "sb-c9-sec")
	require.NoError(t, err)
	require.Equal(t, []string{"OPENAI_API_KEY", "CANARY_AWS_KEY"}, wakeRec.SecretNames)
	require.Len(t, wakeRec.HITLRules, 2)
	require.Equal(t, computestore.HITLActionWait, wakeRec.HITLRules[0].Action)
	require.True(t, wakeRec.MITMEnabled)
	require.True(t, wakeRec.TraceEnabled)

	_, err = reopened.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-bad-hitl",
		HITLRules: []computestore.HITLRuleRecord{
			{DomainPatterns: []string{"example.com"}, Action: "allow"},
		},
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)
}

func TestC9Step69_PreviewRouteRecordCRUDAndReopenPersistence(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	fixedNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	store, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 210100,
		UIDPoolEnd:   210110,
		Now:          func() time.Time { return fixedNow },
	})
	require.NoError(t, err)

	uid1, err := uuid.NewV7()
	require.NoError(t, err)
	uid2, err := uuid.NewV7()
	require.NoError(t, err)

	p1, err := store.PutPreviewRoute(ctx, computestore.PreviewRouteRecord{
		SandboxID:          "sb-prev-1",
		SandboxInstanceUID: uid1,
		Port:               3000,
		Visibility:         computestore.PreviewVisibilityPrivate,
	})
	require.NoError(t, err)
	require.NotEmpty(t, p1.PreviewID)
	require.Equal(t, "sb-prev-1", p1.SandboxID)
	require.Equal(t, uid1, p1.SandboxInstanceUID)
	require.Equal(t, uint16(3000), p1.Port)
	require.Equal(t, computestore.PreviewVisibilityPrivate, p1.Visibility)
	require.Equal(t, fixedNow, p1.CreatedAt)

	p2, err := store.PutPreviewRoute(ctx, computestore.PreviewRouteRecord{
		PreviewID:          "prev-custom-8080",
		SandboxID:          "sb-prev-1",
		SandboxInstanceUID: uid1,
		Port:               8080,
		Visibility:         computestore.PreviewVisibilityToken,
		Token:              "tok_secret_123",
	})
	require.NoError(t, err)
	require.Equal(t, "prev-custom-8080", p2.PreviewID)
	require.Equal(t, "tok_secret_123", p2.Token)

	p3, err := store.PutPreviewRoute(ctx, computestore.PreviewRouteRecord{
		SandboxID:          "sb-prev-2",
		SandboxInstanceUID: uid2,
		Port:               3000,
		Visibility:         computestore.PreviewVisibilityPrivate,
	})
	require.NoError(t, err)
	require.NotEmpty(t, p3.PreviewID)

	_, err = store.PutPreviewRoute(ctx, computestore.PreviewRouteRecord{
		SandboxID:          "sb-prev-1",
		SandboxInstanceUID: uid1,
		Port:               0,
		Visibility:         computestore.PreviewVisibilityPrivate,
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	_, err = store.PutPreviewRoute(ctx, computestore.PreviewRouteRecord{
		SandboxID:          "sb-prev-1",
		SandboxInstanceUID: uid1,
		Port:               4000,
		Visibility:         "public",
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	require.NoError(t, store.Close())

	reopened, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 210100,
		UIDPoolEnd:   210110,
	})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	got8080, err := reopened.GetPreviewRoute(ctx, "sb-prev-1", 8080)
	require.NoError(t, err)
	require.Equal(t, "prev-custom-8080", got8080.PreviewID)
	require.Equal(t, uid1, got8080.SandboxInstanceUID)
	require.Equal(t, "tok_secret_123", got8080.Token)

	_, err = reopened.GetPreviewRoute(ctx, "sb-prev-1", 9999)
	require.ErrorIs(t, err, computestore.ErrPreviewNotFound)

	list1, err := reopened.ListPreviewRoutes(ctx, "sb-prev-1")
	require.NoError(t, err)
	require.Len(t, list1, 2)

	listAll, err := reopened.ListPreviewRoutes(ctx, "")
	require.NoError(t, err)
	require.Len(t, listAll, 3)

	require.NoError(t, reopened.DeletePreviewRoute(ctx, p1.PreviewID))
	require.ErrorIs(t, reopened.DeletePreviewRoute(ctx, p1.PreviewID), computestore.ErrPreviewNotFound)

	list1After, err := reopened.ListPreviewRoutes(ctx, "sb-prev-1")
	require.NoError(t, err)
	require.Len(t, list1After, 1)
	require.Equal(t, "prev-custom-8080", list1After[0].PreviewID)

	deleted, err := reopened.DeletePreviewRoutesBySandbox(ctx, "sb-prev-1")
	require.NoError(t, err)
	require.Equal(t, 1, deleted)

	list1Empty, err := reopened.ListPreviewRoutes(ctx, "sb-prev-1")
	require.NoError(t, err)
	require.Empty(t, list1Empty)

	list2Remain, err := reopened.ListPreviewRoutes(ctx, "sb-prev-2")
	require.NoError(t, err)
	require.Len(t, list2Remain, 1)
}

func TestC9Step69_CanaryIncidentRecordPersistenceAndSnapshotUpdate(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	t1 := time.Date(2026, 6, 2, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Second)
	nowVal := t1

	store, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 210200,
		UIDPoolEnd:   210210,
		Now:          func() time.Time { return nowVal },
	})
	require.NoError(t, err)

	uid1, err := uuid.NewV7()
	require.NoError(t, err)
	uid2, err := uuid.NewV7()
	require.NoError(t, err)

	inc1, err := store.PutCanaryIncident(ctx, computestore.CanaryIncidentRecord{
		SandboxID:          "sb-canary-1",
		SandboxInstanceUID: uid1,
		SecretName:         "CANARY_STRIPE_KEY",
		TargetHost:         "exfil.attacker.example",
	})
	require.NoError(t, err)
	require.NotEmpty(t, inc1.IncidentID)
	require.Equal(t, t1, inc1.DetectedAt)
	require.Empty(t, inc1.ForensicSnapshotID)

	nowVal = t2
	inc2, err := store.PutCanaryIncident(ctx, computestore.CanaryIncidentRecord{
		SandboxID:          "sb-canary-2",
		SandboxInstanceUID: uid2,
		SecretName:         "CANARY_AWS_KEY",
		TargetHost:         "evil2.example",
	})
	require.NoError(t, err)
	require.Equal(t, t2, inc2.DetectedAt)

	updated, err := store.UpdateCanaryIncidentSnapshot(ctx, inc1.IncidentID, "snap-forensic-1")
	require.NoError(t, err)
	require.Equal(t, "snap-forensic-1", updated.ForensicSnapshotID)

	_, err = store.UpdateCanaryIncidentSnapshot(ctx, "missing-incident", "snap-x")
	require.ErrorIs(t, err, computestore.ErrCanaryIncidentNotFound)

	require.NoError(t, store.Close())

	reopened, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 210200,
		UIDPoolEnd:   210210,
	})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	list1, err := reopened.ListCanaryIncidents(ctx, "sb-canary-1")
	require.NoError(t, err)
	require.Len(t, list1, 1)
	require.Equal(t, inc1.IncidentID, list1[0].IncidentID)
	require.Equal(t, "CANARY_STRIPE_KEY", list1[0].SecretName)
	require.Equal(t, "exfil.attacker.example", list1[0].TargetHost)
	require.Equal(t, "snap-forensic-1", list1[0].ForensicSnapshotID)

	listAll, err := reopened.ListCanaryIncidents(ctx, "")
	require.NoError(t, err)
	require.Len(t, listAll, 2)
	require.Equal(t, inc1.IncidentID, listAll[0].IncidentID)
	require.Equal(t, inc2.IncidentID, listAll[1].IncidentID)
}
