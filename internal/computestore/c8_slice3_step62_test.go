package computestore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/computestore"
)

func TestC8Step62_SandboxRecordPersistsNetworkStateBeforeVMStartAndSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 200000,
		UIDPoolEnd:   200010,
	})
	require.NoError(t, err)

	policy := &computestore.EgressPolicy{
		DefaultDeny:     true,
		AllowedCIDRs:    []string{"1.1.1.0/24"},
		DeniedCIDRs:     []string{"169.254.0.0/16"},
		AllowedDomains:  []string{"api.github.com"},
		DeniedDomains:   []string{"evil.example"},
		AllowedPorts:    []uint16{443},
		DeniedPorts:     []uint16{25},
		RateBytesPerSec: 10485760,
		MaxConns:        128,
		MaxDNSQPS:       25,
	}

	rec, err := store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:    "sb-net-1",
		NetworkMode:  computestore.NetworkModeEgress,
		EgressPolicy: policy,
	})
	require.NoError(t, err)
	require.Equal(t, computestore.NetworkModeEgress, rec.NetworkMode)
	require.NotNil(t, rec.EgressPolicy)
	require.Equal(t, policy, rec.EgressPolicy)

	rec, err = store.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		CgroupPath:        "bowl/sb-net-1",
		ChrootDir:         "/tmp/chroot/sb-net-1",
		SlotIPv4:          "100.64.0.10",
		SlotIPv6:          "fd00:b001:64::a",
		TapName:           "bwl-000a",
		GuestMAC:          "02:b0:01:00:00:0a",
		NetworkGeneration: 3,
	})
	require.NoError(t, err)
	require.Equal(t, "100.64.0.10", rec.SlotIPv4)
	require.Equal(t, "fd00:b001:64::a", rec.SlotIPv6)
	require.Equal(t, "bwl-000a", rec.TapName)
	require.Equal(t, "02:b0:01:00:00:0a", rec.GuestMAC)
	require.Equal(t, uint64(3), rec.NetworkGeneration)

	require.NoError(t, store.Close())

	reopened, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 200000,
		UIDPoolEnd:   200010,
	})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	require.True(t, reopened.NeedsReconciliation())
	orphans := reopened.PendingOrphans()
	require.Len(t, orphans, 1)
	require.Equal(t, computestore.NetworkModeEgress, orphans[0].NetworkMode)
	require.Equal(t, "100.64.0.10", orphans[0].SlotIPv4)
	require.Equal(t, "fd00:b001:64::a", orphans[0].SlotIPv6)
	require.Equal(t, "bwl-000a", orphans[0].TapName)
	require.Equal(t, "02:b0:01:00:00:0a", orphans[0].GuestMAC)
	require.Equal(t, uint64(3), orphans[0].NetworkGeneration)
	require.Equal(t, policy, orphans[0].EgressPolicy)
}

func TestC8Step62_DefaultNetworkModeIsNoneAndSnapshotRetainsNetworkPolicyAfterParentDelete(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 200100,
		UIDPoolEnd:   200110,
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	defaultRec, err := store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID: "sb-default-none",
	})
	require.NoError(t, err)
	require.Equal(t, computestore.NetworkModeNone, defaultRec.NetworkMode)

	_, err = store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:   "sb-bad-mode",
		NetworkMode: computestore.NetworkMode("bridge"),
	})
	require.ErrorIs(t, err, computestore.ErrInvalidRequest)

	egressRec, err := store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:   "sb-parent-egress",
		NetworkMode: computestore.NetworkModeEgress,
		EgressPolicy: &computestore.EgressPolicy{
			DefaultDeny:    true,
			AllowedDomains: []string{"registry.npmjs.org"},
			AllowedPorts:   []uint16{443},
		},
	})
	require.NoError(t, err)
	egressRec, err = store.UpdateSpawnResources(ctx, egressRec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		SlotIPv4:          "100.64.0.12",
		SlotIPv6:          "fd00:b001:64::c",
		TapName:           "bwl-000c",
		GuestMAC:          "02:b0:01:00:00:0c",
		NetworkGeneration: 1,
	})
	require.NoError(t, err)
	_, err = store.MarkRunning(ctx, egressRec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 999})
	require.NoError(t, err)

	_, err = store.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:         "snap-egress-1",
		SandboxID:          egressRec.SandboxID,
		SandboxInstanceUID: egressRec.SandboxInstanceUID,
		Kind:               computestore.SnapshotKindCheckpoint,
		MemMode:            computestore.SnapshotMemModeFull,
		NetworkMode:        egressRec.NetworkMode,
		SlotIPv4:           egressRec.SlotIPv4,
		SlotIPv6:           egressRec.SlotIPv6,
		TapName:            egressRec.TapName,
		GuestMAC:           egressRec.GuestMAC,
		NetworkGeneration:  egressRec.NetworkGeneration,
		EgressPolicy:       egressRec.EgressPolicy,
	})
	require.NoError(t, err)

	_, err = store.MarkSnapshotReady(ctx, "snap-egress-1", computestore.SnapshotReadyUpdate{
		VMStatePath: "/tmp/snap-egress-1/vmstate",
		MemFilePath: "/tmp/snap-egress-1/mem",
	})
	require.NoError(t, err)

	_, err = store.MarkStopped(ctx, egressRec.SandboxInstanceUID)
	require.NoError(t, err)
	_, err = store.DeleteSandboxRecords(ctx, egressRec.SandboxID)
	require.NoError(t, err)

	snap, err := store.GetSnapshot(ctx, "snap-egress-1")
	require.NoError(t, err)
	require.Equal(t, computestore.NetworkModeEgress, snap.NetworkMode)
	require.Equal(t, "100.64.0.12", snap.SlotIPv4)
	require.Equal(t, "fd00:b001:64::c", snap.SlotIPv6)
	require.Equal(t, "bwl-000c", snap.TapName)
	require.Equal(t, "02:b0:01:00:00:0c", snap.GuestMAC)
	require.Equal(t, uint64(1), snap.NetworkGeneration)
	require.NotNil(t, snap.EgressPolicy)
	require.True(t, snap.EgressPolicy.DefaultDeny)
	require.Equal(t, []string{"registry.npmjs.org"}, snap.EgressPolicy.AllowedDomains)
	require.Equal(t, []uint16{443}, snap.EgressPolicy.AllowedPorts)
}

func TestC8Step62_HibernateAndWakePreserveNetworkModeAndPolicyWhileClearingEphemeralSlot(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store, err := computestore.Open(computestore.Options{
		Dir:          dir,
		UIDPoolStart: 200200,
		UIDPoolEnd:   200210,
	})
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	rec, err := store.ReserveSpawnIntent(ctx, computestore.SpawnIntentRequest{
		SandboxID:   "sb-hib-net",
		NetworkMode: computestore.NetworkModeEgress,
		EgressPolicy: &computestore.EgressPolicy{
			DefaultDeny:   true,
			AllowedPorts:  []uint16{443},
			MaxConns:      64,
			MaxDNSQPS:     10,
			AllowedCIDRs:  []string{"8.8.8.8/32"},
			DeniedDomains: []string{"bad.example"},
		},
	})
	require.NoError(t, err)
	rec, err = store.UpdateSpawnResources(ctx, rec.SandboxInstanceUID, computestore.SpawnResourcesUpdate{
		SlotIPv4:          "100.64.0.15",
		SlotIPv6:          "fd00:b001:64::f",
		TapName:           "bwl-000f",
		GuestMAC:          "02:b0:01:00:00:0f",
		NetworkGeneration: 2,
	})
	require.NoError(t, err)
	_, err = store.MarkRunning(ctx, rec.SandboxInstanceUID, computestore.RunningUpdate{VMPID: 888})
	require.NoError(t, err)

	_, err = store.CreateSnapshotIntent(ctx, computestore.CreateSnapshotIntentRequest{
		SnapshotID:         "snap-hib-1",
		SandboxID:          rec.SandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		Kind:               computestore.SnapshotKindHibernate,
		MemMode:            computestore.SnapshotMemModeFull,
		NetworkMode:        rec.NetworkMode,
		EgressPolicy:       rec.EgressPolicy,
	})
	require.NoError(t, err)
	_, err = store.MarkSnapshotReady(ctx, "snap-hib-1", computestore.SnapshotReadyUpdate{
		VMStatePath: "/tmp/hib/vmstate",
		MemFilePath: "/tmp/hib/mem",
	})
	require.NoError(t, err)

	hibRec, err := store.MarkHibernated(ctx, rec.SandboxInstanceUID, "snap-hib-1")
	require.NoError(t, err)
	require.Equal(t, computestore.NetworkModeEgress, hibRec.NetworkMode)
	require.NotNil(t, hibRec.EgressPolicy)
	require.Equal(t, []string{"8.8.8.8/32"}, hibRec.EgressPolicy.AllowedCIDRs)
	require.Empty(t, hibRec.TapName)
	require.Empty(t, hibRec.SlotIPv4)
	require.Empty(t, hibRec.SlotIPv6)
	require.Empty(t, hibRec.GuestMAC)
	require.Zero(t, hibRec.NetworkGeneration)

	_, wakeRec, err := store.ReserveWakeIntent(ctx, rec.SandboxID)
	require.NoError(t, err)
	require.Equal(t, computestore.NetworkModeEgress, wakeRec.NetworkMode)
	require.NotNil(t, wakeRec.EgressPolicy)
	require.Equal(t, []string{"8.8.8.8/32"}, wakeRec.EgressPolicy.AllowedCIDRs)
}

func TestC8Step62_OSOrphanCleanerInvokesTapCleanerWhenTapNamePresentAndPropagatesError(t *testing.T) {
	ctx := context.Background()

	var cleaned []string
	cleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		TapCleaner: func(_ context.Context, tapName string) error {
			cleaned = append(cleaned, tapName)
			return nil
		},
	})

	err := cleaner.CleanOrphan(ctx, computestore.SandboxRecord{
		SandboxID: "sb-no-tap",
	})
	require.NoError(t, err)
	require.Empty(t, cleaned)

	err = cleaner.CleanOrphan(ctx, computestore.SandboxRecord{
		SandboxID: "sb-with-tap",
		TapName:   "bwl-orphan01",
	})
	require.NoError(t, err)
	require.Equal(t, []string{"bwl-orphan01"}, cleaned)

	boom := errors.New("tap delete failed")
	failingCleaner := computestore.NewOSOrphanCleaner(computestore.OSOrphanCleanerOptions{
		TapCleaner: func(_ context.Context, _ string) error {
			return boom
		},
	})
	err = failingCleaner.CleanOrphan(ctx, computestore.SandboxRecord{
		SandboxID: "sb-fail-tap",
		TapName:   "bwl-orphan02",
	})
	require.ErrorIs(t, err, boom)
}
