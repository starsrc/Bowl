package computestore

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

const (
	defaultMemTableSize    uint64 = 512 << 10
	defaultWALBytesPerSync        = 512 << 10
)

var instanceKeyPrefix = []byte("inst/")

type Options struct {
	Dir          string
	UIDPoolStart uint32
	UIDPoolEnd   uint32
	Now          func() time.Time
}

type Store struct {
	mu                     sync.Mutex
	reconcileMu            sync.Mutex
	db                     *pebble.DB
	uidStart               uint32
	uidEnd                 uint32
	nextUID                uint32
	now                    func() time.Time
	closed                 bool
	reconciliationRequired bool
	records                map[uuid.UUID]SandboxRecord
	activeBySandboxID      map[string]uuid.UUID
	hibernatedBySandboxID  map[string]uuid.UUID
	usedUIDs               map[uint32]uuid.UUID
	usedUblkDevIDs         map[int32]uuid.UUID
	pendingOrphans         map[uuid.UUID]struct{}
	snapshots              map[string]SnapshotRecord
	pendingOrphanSnapshots map[string]struct{}
	previewRoutes          map[string]PreviewRouteRecord
	canaryIncidents        map[string]CanaryIncidentRecord
}

func Open(opts Options) (*Store, error) {
	dir := strings.TrimSpace(opts.Dir)
	if dir == "" || strings.Contains(dir, "\x00") {
		return nil, fmt.Errorf("%w: dir must be non-empty", ErrInvalidOptions)
	}
	if opts.UIDPoolStart == 0 {
		return nil, fmt.Errorf("%w: uid pool start must be greater than 0", ErrInvalidOptions)
	}
	if opts.UIDPoolEnd < opts.UIDPoolStart {
		return nil, fmt.Errorf("%w: uid pool end (%d) must be >= start (%d)", ErrInvalidOptions, opts.UIDPoolEnd, opts.UIDPoolStart)
	}

	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create compute state dir: %w", err)
	}

	db, err := pebble.Open(dir, &pebble.Options{
		MemTableSize:       defaultMemTableSize,
		WALBytesPerSync:    defaultWALBytesPerSync,
		FormatMajorVersion: pebble.FormatNewest,
	})
	if err != nil {
		return nil, fmt.Errorf("open compute pebble db: %w", err)
	}

	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	s := &Store{
		db:                     db,
		uidStart:               opts.UIDPoolStart,
		uidEnd:                 opts.UIDPoolEnd,
		nextUID:                opts.UIDPoolStart,
		now:                    nowFn,
		records:                make(map[uuid.UUID]SandboxRecord),
		activeBySandboxID:      make(map[string]uuid.UUID),
		hibernatedBySandboxID:  make(map[string]uuid.UUID),
		usedUIDs:               make(map[uint32]uuid.UUID),
		usedUblkDevIDs:         make(map[int32]uuid.UUID),
		pendingOrphans:         make(map[uuid.UUID]struct{}),
		snapshots:              make(map[string]SnapshotRecord),
		pendingOrphanSnapshots: make(map[string]struct{}),
		previewRoutes:          make(map[string]PreviewRouteRecord),
		canaryIncidents:        make(map[string]CanaryIncidentRecord),
	}

	if err := s.loadAllLocked(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("load compute state records: %w", err)
	}

	return s, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	db := s.db
	s.mu.Unlock()
	if db == nil {
		return nil
	}
	return db.Close()
}

func (s *Store) NeedsReconciliation() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reconciliationRequired
}

func (s *Store) PendingOrphans() []SandboxRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingOrphansLocked()
}

func (s *Store) ReconcileOrphans(ctx context.Context, cleaner OrphanCleaner) (ReconcileReport, error) {
	if err := ctx.Err(); err != nil {
		return ReconcileReport{}, err
	}

	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ReconcileReport{}, ErrStoreClosed
	}
	pending := s.pendingOrphansLocked()
	pendingSnaps := s.pendingOrphanSnapshotsLocked()
	if len(pending) == 0 && len(pendingSnaps) == 0 {
		s.reconciliationRequired = false
		s.mu.Unlock()
		return ReconcileReport{}, nil
	}
	s.mu.Unlock()

	if cleaner == nil {
		return ReconcileReport{
			Found:          len(pending) + len(pendingSnaps),
			SnapshotsFound: len(pendingSnaps),
		}, ErrNilOrphanCleaner
	}

	report := ReconcileReport{
		Found:          len(pending) + len(pendingSnaps),
		SnapshotsFound: len(pendingSnaps),
	}
	var joinedErr error

	for i := range pending {
		orphan := pending[i]
		if ctxErr := ctx.Err(); ctxErr != nil {
			joinedErr = errors.Join(joinedErr, ctxErr)
			report.Failed++
			continue
		}

		cleanErr := cleaner.CleanOrphan(ctx, cloneRecord(orphan))

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return report, errors.Join(joinedErr, ErrStoreClosed)
		}
		cur, ok := s.records[orphan.SandboxInstanceUID]
		if !ok {
			delete(s.pendingOrphans, orphan.SandboxInstanceUID)
			s.mu.Unlock()
			continue
		}

		if cleanErr != nil {
			cur.LastError = cleanErr.Error()
			cur.UpdatedAt = s.now().UTC()
			if persistErr := s.putRecordSyncLocked(cur); persistErr != nil {
				joinedErr = errors.Join(joinedErr, fmt.Errorf("persist orphan failure for %s: %w", cur.SandboxID, persistErr))
			} else {
				s.records[cur.SandboxInstanceUID] = cur
			}
			joinedErr = errors.Join(joinedErr, fmt.Errorf("clean orphan %s (%s): %w", cur.SandboxID, cur.SandboxInstanceUID, cleanErr))
			report.Failed++
			s.mu.Unlock()
			continue
		}

		cur.State = StateOrphaned
		cur.UpdatedAt = s.now().UTC()
		if cur.LastError == "" {
			cur.LastError = "reconciled orphan on startup"
		}
		if persistErr := s.putRecordSyncLocked(cur); persistErr != nil {
			joinedErr = errors.Join(joinedErr, fmt.Errorf("persist reconciled orphan %s (%s): %w", cur.SandboxID, cur.SandboxInstanceUID, persistErr))
			report.Failed++
			s.mu.Unlock()
			continue
		}

		s.records[cur.SandboxInstanceUID] = cur
		delete(s.pendingOrphans, cur.SandboxInstanceUID)
		s.releaseActiveResourcesLocked(cur)
		report.Cleaned++
		s.mu.Unlock()
	}

	if len(pendingSnaps) > 0 {
		var snapshotCleaner SnapshotOrphanCleaner
		if sc, ok := cleaner.(SnapshotOrphanCleaner); ok {
			snapshotCleaner = sc
		} else {
			snapshotCleaner = NewOSOrphanCleaner(OSOrphanCleanerOptions{})
		}
		if snapErr := s.reconcileOrphanSnapshots(ctx, pendingSnaps, snapshotCleaner, &report); snapErr != nil {
			joinedErr = errors.Join(joinedErr, snapErr)
		}
	}

	s.mu.Lock()
	if len(s.pendingOrphans) == 0 && len(s.pendingOrphanSnapshots) == 0 && joinedErr == nil {
		s.reconciliationRequired = false
	}
	s.mu.Unlock()

	return report, joinedErr
}

func (s *Store) ReserveSpawnIntent(ctx context.Context, req SpawnIntentRequest) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	sandboxID := strings.TrimSpace(req.SandboxID)
	if sandboxID == "" {
		return SandboxRecord{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	netMode, err := normalizeNetworkMode(req.NetworkMode)
	if err != nil {
		return SandboxRecord{}, err
	}
	secretNames, err := normalizeSecretNames(req.SecretNames)
	if err != nil {
		return SandboxRecord{}, err
	}
	hitlRules, err := normalizeHITLRules(req.HITLRules)
	if err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if s.reconciliationRequired {
		return SandboxRecord{}, ErrReconciliationRequired
	}
	if _, exists := s.activeBySandboxID[sandboxID]; exists {
		return SandboxRecord{}, fmt.Errorf("%w: %s", ErrSandboxAlreadyActive, sandboxID)
	}
	if _, hibernated := s.hibernatedBySandboxID[sandboxID]; hibernated {
		return SandboxRecord{}, fmt.Errorf("%w: %s", ErrSandboxHibernated, sandboxID)
	}
	if req.UblkDevID != nil {
		if _, inUse := s.usedUblkDevIDs[*req.UblkDevID]; inUse {
			return SandboxRecord{}, fmt.Errorf("%w: %d", ErrUblkDevIDInUse, *req.UblkDevID)
		}
	}

	uid, err := s.allocateUIDLocked()
	if err != nil {
		return SandboxRecord{}, err
	}

	instanceUID, err := uuid.NewV7()
	if err != nil {
		return SandboxRecord{}, fmt.Errorf("generate sandbox instance uid: %w", err)
	}

	now := s.now().UTC()
	rec := SandboxRecord{
		SandboxID:          sandboxID,
		SandboxInstanceUID: instanceUID,
		State:              StateSpawning,
		RootFSDiskID:       req.RootFSDiskID,
		RootFSBranch:       strings.TrimSpace(req.RootFSBranch),
		WorkspaceDiskID:    req.WorkspaceDiskID,
		WorkspaceBranch:    strings.TrimSpace(req.WorkspaceBranch),
		OwnsRootFSDisk:     req.OwnsRootFSDisk,
		OwnsWorkspaceDisk:  req.OwnsWorkspaceDisk,
		SourceSnapshotID:   strings.TrimSpace(req.SourceSnapshotID),
		ParentSandboxID:    strings.TrimSpace(req.ParentSandboxID),
		JailerUID:          uid,
		JailerGID:          uid,
		CgroupPath:         strings.TrimSpace(req.CgroupPath),
		ChrootDir:          strings.TrimSpace(req.ChrootDir),
		UblkDevID:          cloneInt32Ptr(req.UblkDevID),
		VsockUDSPath:       strings.TrimSpace(req.VsockUDSPath),
		NetworkMode:        netMode,
		SlotIPv4:           strings.TrimSpace(req.SlotIPv4),
		SlotIPv6:           strings.TrimSpace(req.SlotIPv6),
		TapName:            strings.TrimSpace(req.TapName),
		GuestMAC:           strings.TrimSpace(req.GuestMAC),
		NetworkGeneration:  req.NetworkGeneration,
		EgressPolicy:       req.EgressPolicy.Clone(),
		SecretNames:        secretNames,
		HITLRules:          hitlRules,
		MITMEnabled:        req.MITMEnabled,
		TraceEnabled:       req.TraceEnabled,
		CreatedAt:          now,
		UpdatedAt:          now,
	}

	if err := s.putRecordSyncLocked(rec); err != nil {
		return SandboxRecord{}, fmt.Errorf("persist spawn intent: %w", err)
	}

	s.records[instanceUID] = rec
	s.activeBySandboxID[sandboxID] = instanceUID
	s.usedUIDs[uid] = instanceUID
	if rec.UblkDevID != nil {
		s.usedUblkDevIDs[*rec.UblkDevID] = instanceUID
	}

	return cloneRecord(rec), nil
}

func (s *Store) UpdateSpawnResources(ctx context.Context, instanceUID uuid.UUID, update SpawnResourcesUpdate) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return SandboxRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	if cur.State != StateSpawning {
		return SandboxRecord{}, fmt.Errorf("%w: cannot update spawn resources from %s", ErrInvalidStateTransition, cur.State)
	}

	next := cloneRecord(cur)
	if cg := strings.TrimSpace(update.CgroupPath); cg != "" {
		next.CgroupPath = cg
	}
	if chroot := strings.TrimSpace(update.ChrootDir); chroot != "" {
		next.ChrootDir = chroot
	}
	if vsock := strings.TrimSpace(update.VsockUDSPath); vsock != "" {
		next.VsockUDSPath = vsock
	}
	if strings.TrimSpace(string(update.NetworkMode)) != "" {
		mode, mErr := normalizeNetworkMode(update.NetworkMode)
		if mErr != nil {
			return SandboxRecord{}, mErr
		}
		next.NetworkMode = mode
	}
	if v := strings.TrimSpace(update.SlotIPv4); v != "" {
		next.SlotIPv4 = v
	}
	if v := strings.TrimSpace(update.SlotIPv6); v != "" {
		next.SlotIPv6 = v
	}
	if v := strings.TrimSpace(update.TapName); v != "" {
		next.TapName = v
	}
	if v := strings.TrimSpace(update.GuestMAC); v != "" {
		next.GuestMAC = v
	}
	if update.NetworkGeneration > 0 {
		next.NetworkGeneration = update.NetworkGeneration
	}
	if update.EgressPolicy != nil {
		next.EgressPolicy = update.EgressPolicy.Clone()
	}
	if update.UblkDevID != nil {
		newDevID := *update.UblkDevID
		if holder, inUse := s.usedUblkDevIDs[newDevID]; inUse && holder != instanceUID {
			return SandboxRecord{}, fmt.Errorf("%w: %d", ErrUblkDevIDInUse, newDevID)
		}
		next.UblkDevID = cloneInt32Ptr(update.UblkDevID)
	}
	next.UpdatedAt = s.now().UTC()

	if err := s.putRecordSyncLocked(next); err != nil {
		return SandboxRecord{}, fmt.Errorf("persist spawn resources: %w", err)
	}

	if cur.UblkDevID != nil && (next.UblkDevID == nil || *cur.UblkDevID != *next.UblkDevID) {
		delete(s.usedUblkDevIDs, *cur.UblkDevID)
	}
	if next.UblkDevID != nil {
		s.usedUblkDevIDs[*next.UblkDevID] = instanceUID
	}
	s.records[instanceUID] = next

	return cloneRecord(next), nil
}

func (s *Store) MarkRunning(ctx context.Context, instanceUID uuid.UUID, update RunningUpdate) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return SandboxRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	if cur.State != StateSpawning {
		return SandboxRecord{}, fmt.Errorf("%w: cannot mark %s from %s", ErrInvalidStateTransition, StateRunning, cur.State)
	}

	next := cloneRecord(cur)
	next.State = StateRunning
	if update.VMPID > 0 {
		next.VMPID = update.VMPID
	}
	if vsock := strings.TrimSpace(update.VsockUDSPath); vsock != "" {
		next.VsockUDSPath = vsock
	}
	if update.UblkDevID != nil {
		newDevID := *update.UblkDevID
		if holder, inUse := s.usedUblkDevIDs[newDevID]; inUse && holder != instanceUID {
			return SandboxRecord{}, fmt.Errorf("%w: %d", ErrUblkDevIDInUse, newDevID)
		}
		next.UblkDevID = cloneInt32Ptr(update.UblkDevID)
	}
	next.UpdatedAt = s.now().UTC()

	hibUID, hasHib := s.hibernatedBySandboxID[cur.SandboxID]
	if hasHib && hibUID != instanceUID {
		batch := s.db.NewBatch()
		defer func() { _ = batch.Close() }()

		payload, marshalErr := json.Marshal(next)
		if marshalErr != nil {
			return SandboxRecord{}, fmt.Errorf("marshal running sandbox record: %w", marshalErr)
		}
		if setErr := batch.Set(instanceKey(instanceUID), payload, nil); setErr != nil {
			return SandboxRecord{}, fmt.Errorf("stage running state: %w", setErr)
		}
		if delErr := batch.Delete(instanceKey(hibUID), nil); delErr != nil {
			return SandboxRecord{}, fmt.Errorf("stage delete superseded hibernated record: %w", delErr)
		}
		if commitErr := batch.Commit(pebble.Sync); commitErr != nil {
			return SandboxRecord{}, fmt.Errorf("commit running state batch: %w", commitErr)
		}
		delete(s.hibernatedBySandboxID, cur.SandboxID)
		delete(s.records, hibUID)
	} else {
		if err := s.putRecordSyncLocked(next); err != nil {
			return SandboxRecord{}, fmt.Errorf("persist running state: %w", err)
		}
	}

	if cur.UblkDevID != nil && (next.UblkDevID == nil || *cur.UblkDevID != *next.UblkDevID) {
		delete(s.usedUblkDevIDs, *cur.UblkDevID)
	}
	if next.UblkDevID != nil {
		s.usedUblkDevIDs[*next.UblkDevID] = instanceUID
	}
	s.records[instanceUID] = next

	return cloneRecord(next), nil
}

func (s *Store) MarkStopping(ctx context.Context, instanceUID uuid.UUID) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return SandboxRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	if cur.State != StateSpawning && cur.State != StateRunning {
		return SandboxRecord{}, fmt.Errorf("%w: cannot mark %s from %s", ErrInvalidStateTransition, StateStopping, cur.State)
	}

	next := cloneRecord(cur)
	next.State = StateStopping
	next.UpdatedAt = s.now().UTC()

	if err := s.putRecordSyncLocked(next); err != nil {
		return SandboxRecord{}, fmt.Errorf("persist stopping state: %w", err)
	}

	s.records[instanceUID] = next
	return cloneRecord(next), nil
}

func (s *Store) MarkStopped(ctx context.Context, instanceUID uuid.UUID) (SandboxRecord, error) {
	return s.transitionToTerminal(ctx, instanceUID, StateStopped, "")
}

func (s *Store) MarkHibernated(ctx context.Context, instanceUID uuid.UUID, hibernateSnapshotID string) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	snapID := strings.TrimSpace(hibernateSnapshotID)
	if snapID == "" {
		return SandboxRecord{}, fmt.Errorf("%w: hibernate_snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return SandboxRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	if cur.State != StateRunning && cur.State != StateStopping {
		return SandboxRecord{}, fmt.Errorf("%w: cannot mark %s from %s", ErrInvalidStateTransition, StateHibernated, cur.State)
	}

	snap, snapExists := s.snapshots[snapID]
	if !snapExists {
		return SandboxRecord{}, fmt.Errorf("%w: %s", ErrSnapshotNotFound, snapID)
	}
	if snap.State != SnapshotStateReady {
		return SandboxRecord{}, fmt.Errorf("%w: snapshot %s is %s", ErrSnapshotNotReady, snapID, snap.State)
	}

	next := cloneRecord(cur)
	next.State = StateHibernated
	next.HibernateSnapshotID = snapID
	next.VMPID = 0
	next.UblkDevID = nil
	next.JailerUID = 0
	next.JailerGID = 0
	next.CgroupPath = ""
	next.ChrootDir = ""
	next.VsockUDSPath = ""
	next.SlotIPv4 = ""
	next.SlotIPv6 = ""
	next.TapName = ""
	next.GuestMAC = ""
	next.NetworkGeneration = 0
	next.LastError = ""
	next.UpdatedAt = s.now().UTC()

	oldHibUID, hasOldHib := s.hibernatedBySandboxID[cur.SandboxID]
	if hasOldHib && oldHibUID != instanceUID {
		batch := s.db.NewBatch()
		defer func() { _ = batch.Close() }()

		payload, marshalErr := json.Marshal(next)
		if marshalErr != nil {
			return SandboxRecord{}, fmt.Errorf("marshal hibernated sandbox record: %w", marshalErr)
		}
		if setErr := batch.Set(instanceKey(instanceUID), payload, nil); setErr != nil {
			return SandboxRecord{}, fmt.Errorf("stage hibernated state: %w", setErr)
		}
		if delErr := batch.Delete(instanceKey(oldHibUID), nil); delErr != nil {
			return SandboxRecord{}, fmt.Errorf("stage delete superseded hibernated record: %w", delErr)
		}
		if commitErr := batch.Commit(pebble.Sync); commitErr != nil {
			return SandboxRecord{}, fmt.Errorf("commit hibernated state batch: %w", commitErr)
		}
		delete(s.records, oldHibUID)
	} else {
		if err := s.putRecordSyncLocked(next); err != nil {
			return SandboxRecord{}, fmt.Errorf("persist hibernated state: %w", err)
		}
	}

	s.records[instanceUID] = next
	s.releaseActiveResourcesLocked(cur)
	s.hibernatedBySandboxID[next.SandboxID] = instanceUID

	return cloneRecord(next), nil
}

func (s *Store) ReserveWakeIntent(ctx context.Context, sandboxID string) (hibernated, wakeRec SandboxRecord, err error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return SandboxRecord{}, SandboxRecord{}, ctxErr
	}

	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return SandboxRecord{}, SandboxRecord{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, SandboxRecord{}, ErrStoreClosed
	}
	if s.reconciliationRequired {
		return SandboxRecord{}, SandboxRecord{}, ErrReconciliationRequired
	}
	if _, active := s.activeBySandboxID[id]; active {
		return SandboxRecord{}, SandboxRecord{}, fmt.Errorf("%w: %s", ErrSandboxAlreadyActive, id)
	}

	hibUID, hasHib := s.hibernatedBySandboxID[id]
	if !hasHib {
		for uid := range s.records {
			if s.records[uid].SandboxID == id {
				return SandboxRecord{}, SandboxRecord{}, fmt.Errorf("%w: sandbox %s is not hibernated", ErrInvalidStateTransition, id)
			}
		}
		return SandboxRecord{}, SandboxRecord{}, ErrNotFound
	}

	hib, ok := s.records[hibUID]
	if !ok || hib.State != StateHibernated {
		return SandboxRecord{}, SandboxRecord{}, fmt.Errorf("%w: sandbox %s is not hibernated", ErrInvalidStateTransition, id)
	}

	uid, allocErr := s.allocateUIDLocked()
	if allocErr != nil {
		return SandboxRecord{}, SandboxRecord{}, allocErr
	}

	wakeUID, uidErr := uuid.NewV7()
	if uidErr != nil {
		return SandboxRecord{}, SandboxRecord{}, fmt.Errorf("generate wake instance uid: %w", uidErr)
	}

	now := s.now().UTC()
	wakeRec = SandboxRecord{
		SandboxID:           hib.SandboxID,
		SandboxInstanceUID:  wakeUID,
		State:               StateSpawning,
		RootFSDiskID:        hib.RootFSDiskID,
		RootFSBranch:        hib.RootFSBranch,
		WorkspaceDiskID:     hib.WorkspaceDiskID,
		WorkspaceBranch:     hib.WorkspaceBranch,
		OwnsRootFSDisk:      hib.OwnsRootFSDisk,
		OwnsWorkspaceDisk:   hib.OwnsWorkspaceDisk,
		HibernateSnapshotID: hib.HibernateSnapshotID,
		SourceSnapshotID:    hib.SourceSnapshotID,
		ParentSandboxID:     hib.ParentSandboxID,
		NetworkMode:         defaultNetworkMode(hib.NetworkMode),
		EgressPolicy:        hib.EgressPolicy.Clone(),
		SecretNames:         cloneStringSlice(hib.SecretNames),
		HITLRules:           cloneHITLRules(hib.HITLRules),
		MITMEnabled:         hib.MITMEnabled,
		TraceEnabled:        hib.TraceEnabled,
		JailerUID:           uid,
		JailerGID:           uid,
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	if persistErr := s.putRecordSyncLocked(wakeRec); persistErr != nil {
		return SandboxRecord{}, SandboxRecord{}, fmt.Errorf("persist wake intent: %w", persistErr)
	}

	s.records[wakeUID] = wakeRec
	s.activeBySandboxID[id] = wakeUID
	s.usedUIDs[uid] = wakeUID

	return cloneRecord(hib), cloneRecord(wakeRec), nil
}

func (s *Store) AbortWake(ctx context.Context, wakeInstanceUID uuid.UUID) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[wakeInstanceUID]; pending {
		return SandboxRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.records[wakeInstanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	if cur.State != StateSpawning && cur.State != StateStopping {
		return SandboxRecord{}, fmt.Errorf("%w: cannot abort wake from %s", ErrInvalidStateTransition, cur.State)
	}

	hibUID, hasHib := s.hibernatedBySandboxID[cur.SandboxID]
	if !hasHib || hibUID == wakeInstanceUID {
		return SandboxRecord{}, fmt.Errorf("%w: sandbox %s has no hibernated record to restore", ErrInvalidStateTransition, cur.SandboxID)
	}
	hib, ok := s.records[hibUID]
	if !ok || hib.State != StateHibernated {
		return SandboxRecord{}, fmt.Errorf("%w: sandbox %s hibernated record missing", ErrInvalidStateTransition, cur.SandboxID)
	}

	if err := s.db.Delete(instanceKey(wakeInstanceUID), pebble.Sync); err != nil {
		return SandboxRecord{}, fmt.Errorf("delete aborted wake record: %w", err)
	}

	delete(s.records, wakeInstanceUID)
	s.releaseActiveResourcesLocked(cur)

	return cloneRecord(hib), nil
}

func (s *Store) DeleteSandboxRecord(ctx context.Context, instanceUID uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return ErrNotFound
	}
	if cur.State.IsActive() {
		return fmt.Errorf("%w: cannot delete active sandbox record in state %s", ErrInvalidStateTransition, cur.State)
	}
	if cur.State == StateHibernated {
		if _, waking := s.activeBySandboxID[cur.SandboxID]; waking {
			return fmt.Errorf("%w: cannot delete hibernated sandbox %s while wake is active", ErrInvalidStateTransition, cur.SandboxID)
		}
	}

	if err := s.db.Delete(instanceKey(instanceUID), pebble.Sync); err != nil {
		return fmt.Errorf("delete sandbox record: %w", err)
	}

	delete(s.records, instanceUID)
	if hibUID, ok := s.hibernatedBySandboxID[cur.SandboxID]; ok && hibUID == instanceUID {
		delete(s.hibernatedBySandboxID, cur.SandboxID)
	}
	return nil
}

func (s *Store) DeleteSandboxRecords(ctx context.Context, sandboxID string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return 0, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, ErrStoreClosed
	}

	var toDelete []uuid.UUID
	for uid := range s.records {
		rec := s.records[uid]
		if rec.SandboxID != id {
			continue
		}
		if _, pending := s.pendingOrphans[uid]; pending {
			return 0, ErrReconciliationRequired
		}
		if rec.State.IsActive() {
			return 0, fmt.Errorf("%w: sandbox %s has active record in state %s", ErrInvalidStateTransition, id, rec.State)
		}
		toDelete = append(toDelete, uid)
	}
	if len(toDelete) == 0 {
		return 0, ErrNotFound
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, uid := range toDelete {
		if err := batch.Delete(instanceKey(uid), nil); err != nil {
			return 0, fmt.Errorf("stage delete sandbox record %s: %w", uid, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return 0, fmt.Errorf("commit delete sandbox records batch: %w", err)
	}

	for _, uid := range toDelete {
		delete(s.records, uid)
	}
	delete(s.hibernatedBySandboxID, id)
	return len(toDelete), nil
}

func (s *Store) MarkFailed(ctx context.Context, instanceUID uuid.UUID, lastErr string) (SandboxRecord, error) {
	return s.transitionToTerminal(ctx, instanceUID, StateFailed, lastErr)
}

func (s *Store) transitionToTerminal(ctx context.Context, instanceUID uuid.UUID, target SandboxState, lastErr string) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return SandboxRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	allowFromHibernated := target == StateStopped && cur.State == StateHibernated
	if !cur.State.IsActive() && !allowFromHibernated {
		return SandboxRecord{}, fmt.Errorf("%w: cannot mark %s from %s", ErrInvalidStateTransition, target, cur.State)
	}
	if allowFromHibernated {
		if _, waking := s.activeBySandboxID[cur.SandboxID]; waking {
			return SandboxRecord{}, fmt.Errorf("%w: cannot mark %s from %s while wake is active", ErrInvalidStateTransition, target, cur.State)
		}
	}

	next := cloneRecord(cur)
	next.State = target
	if lastErr != "" {
		next.LastError = lastErr
	}
	next.UpdatedAt = s.now().UTC()

	if err := s.putRecordSyncLocked(next); err != nil {
		return SandboxRecord{}, fmt.Errorf("persist %s state: %w", target, err)
	}

	s.records[instanceUID] = next
	if cur.State.IsActive() {
		s.releaseActiveResourcesLocked(cur)
	}
	if hibUID, ok := s.hibernatedBySandboxID[cur.SandboxID]; ok && hibUID == instanceUID {
		delete(s.hibernatedBySandboxID, cur.SandboxID)
	}

	return cloneRecord(next), nil
}

func (s *Store) Release(ctx context.Context, instanceUID uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}
	if _, pending := s.pendingOrphans[instanceUID]; pending {
		return ErrReconciliationRequired
	}

	cur, ok := s.records[instanceUID]
	if !ok {
		return ErrNotFound
	}

	if err := s.db.Delete(instanceKey(instanceUID), pebble.Sync); err != nil {
		return fmt.Errorf("delete sandbox record: %w", err)
	}

	delete(s.records, instanceUID)
	if cur.State.IsActive() {
		s.releaseActiveResourcesLocked(cur)
	}
	if hibUID, ok := s.hibernatedBySandboxID[cur.SandboxID]; ok && hibUID == instanceUID {
		delete(s.hibernatedBySandboxID, cur.SandboxID)
	}
	return nil
}

func (s *Store) Get(ctx context.Context, instanceUID uuid.UUID) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	rec, ok := s.records[instanceUID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	return cloneRecord(rec), nil
}

func (s *Store) GetBySandboxID(ctx context.Context, sandboxID string) (SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return SandboxRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SandboxRecord{}, ErrStoreClosed
	}
	if activeUID, ok := s.activeBySandboxID[sandboxID]; ok {
		if rec, exists := s.records[activeUID]; exists {
			return cloneRecord(rec), nil
		}
	}
	if hibUID, ok := s.hibernatedBySandboxID[sandboxID]; ok {
		if rec, exists := s.records[hibUID]; exists {
			return cloneRecord(rec), nil
		}
	}

	var (
		found  bool
		latest SandboxRecord
	)
	for uid := range s.records {
		rec := s.records[uid]
		if rec.SandboxID != sandboxID {
			continue
		}
		if !found || compareRecords(rec, latest) > 0 {
			latest = rec
			found = true
		}
	}
	if !found {
		return SandboxRecord{}, ErrNotFound
	}
	return cloneRecord(latest), nil
}

func (s *Store) DiskReferences(ctx context.Context, diskID uuid.UUID, excludeSandboxID string) (DiskRefReport, error) {
	if err := ctx.Err(); err != nil {
		return DiskRefReport{}, err
	}
	if diskID == uuid.Nil {
		return DiskRefReport{}, fmt.Errorf("%w: disk_id must not be nil", ErrInvalidRequest)
	}

	exclude := strings.TrimSpace(excludeSandboxID)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return DiskRefReport{}, ErrStoreClosed
	}

	sandboxSet := make(map[string]struct{})
	for uid := range s.records {
		rec := s.records[uid]
		if exclude != "" && rec.SandboxID == exclude {
			continue
		}
		if rec.RootFSDiskID == diskID || rec.WorkspaceDiskID == diskID {
			sandboxSet[rec.SandboxID] = struct{}{}
		}
	}

	snapshotSet := make(map[string]struct{})
	for id := range s.snapshots {
		snap := s.snapshots[id]
		if snap.State == SnapshotStateDeleting {
			continue
		}
		if snap.RootFSDiskID == diskID || snap.WorkspaceDiskID == diskID {
			snapshotSet[snap.SnapshotID] = struct{}{}
		}
	}

	sandboxIDs := make([]string, 0, len(sandboxSet))
	for id := range sandboxSet {
		sandboxIDs = append(sandboxIDs, id)
	}
	slices.Sort(sandboxIDs)

	snapshotIDs := make([]string, 0, len(snapshotSet))
	for id := range snapshotSet {
		snapshotIDs = append(snapshotIDs, id)
	}
	slices.Sort(snapshotIDs)

	return DiskRefReport{
		DiskID:      diskID,
		SandboxIDs:  sandboxIDs,
		SnapshotIDs: snapshotIDs,
	}, nil
}

func (s *Store) List(ctx context.Context) ([]SandboxRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrStoreClosed
	}
	out := make([]SandboxRecord, 0, len(s.records))
	for uid := range s.records {
		out = append(out, cloneRecord(s.records[uid]))
	}
	slices.SortFunc(out, compareRecords)
	return out, nil
}

func (s *Store) loadAllLocked() error {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: instanceKeyPrefix,
		UpperBound: prefixUpperBound(instanceKeyPrefix),
	})
	if err != nil {
		return err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		uid, keyErr := decodeInstanceKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return keyErr
		}
		var rec SandboxRecord
		if decErr := json.Unmarshal(iter.Value(), &rec); decErr != nil {
			_ = iter.Close()
			return fmt.Errorf("decode record %s: %w", uid, decErr)
		}
		if rec.SandboxInstanceUID == uuid.Nil {
			rec.SandboxInstanceUID = uid
		}
		s.records[rec.SandboxInstanceUID] = rec
		if rec.State.IsActive() {
			s.activeBySandboxID[rec.SandboxID] = rec.SandboxInstanceUID
			s.usedUIDs[rec.JailerUID] = rec.SandboxInstanceUID
			if rec.UblkDevID != nil {
				s.usedUblkDevIDs[*rec.UblkDevID] = rec.SandboxInstanceUID
			}
			s.pendingOrphans[rec.SandboxInstanceUID] = struct{}{}
			s.reconciliationRequired = true
		} else if rec.State == StateHibernated {
			if existingUID, exists := s.hibernatedBySandboxID[rec.SandboxID]; !exists || compareRecords(rec, s.records[existingUID]) > 0 {
				s.hibernatedBySandboxID[rec.SandboxID] = rec.SandboxInstanceUID
			}
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return closeErr
	}
	if err := s.loadAllSnapshotsLocked(); err != nil {
		return err
	}
	if err := s.loadAllPreviewRoutesLocked(); err != nil {
		return err
	}
	return s.loadAllCanaryIncidentsLocked()
}

func (s *Store) pendingOrphansLocked() []SandboxRecord {
	if len(s.pendingOrphans) == 0 {
		return nil
	}
	out := make([]SandboxRecord, 0, len(s.pendingOrphans))
	for uid := range s.pendingOrphans {
		if rec, ok := s.records[uid]; ok {
			out = append(out, cloneRecord(rec))
		}
	}
	slices.SortFunc(out, compareRecords)
	return out
}

func (s *Store) allocateUIDLocked() (uint32, error) {
	span := uint64(s.uidEnd) - uint64(s.uidStart) + 1
	candidate := s.nextUID
	if candidate < s.uidStart || candidate > s.uidEnd {
		candidate = s.uidStart
	}
	for range span {
		if _, inUse := s.usedUIDs[candidate]; !inUse {
			if candidate == s.uidEnd {
				s.nextUID = s.uidStart
			} else {
				s.nextUID = candidate + 1
			}
			return candidate, nil
		}
		if candidate == s.uidEnd {
			candidate = s.uidStart
		} else {
			candidate++
		}
	}
	return 0, ErrUIDPoolExhausted
}

func (s *Store) releaseActiveResourcesLocked(rec SandboxRecord) {
	if activeUID, ok := s.activeBySandboxID[rec.SandboxID]; ok && activeUID == rec.SandboxInstanceUID {
		delete(s.activeBySandboxID, rec.SandboxID)
	}
	if holder, ok := s.usedUIDs[rec.JailerUID]; ok && holder == rec.SandboxInstanceUID {
		delete(s.usedUIDs, rec.JailerUID)
	}
	if rec.UblkDevID != nil {
		if holder, ok := s.usedUblkDevIDs[*rec.UblkDevID]; ok && holder == rec.SandboxInstanceUID {
			delete(s.usedUblkDevIDs, *rec.UblkDevID)
		}
	}
}

func (s *Store) putRecordSyncLocked(rec SandboxRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal sandbox record: %w", err)
	}
	return s.db.Set(instanceKey(rec.SandboxInstanceUID), payload, pebble.Sync)
}

func instanceKey(uid uuid.UUID) []byte {
	out := make([]byte, len(instanceKeyPrefix)+36)
	copy(out, instanceKeyPrefix)
	copy(out[len(instanceKeyPrefix):], uid.String())
	return out
}

func decodeInstanceKey(key []byte) (uuid.UUID, error) {
	if len(key) != len(instanceKeyPrefix)+36 || !bytes.HasPrefix(key, instanceKeyPrefix) {
		return uuid.Nil, fmt.Errorf("invalid compute instance key %q", string(key))
	}
	raw := string(key[len(instanceKeyPrefix):])
	uid, err := uuid.Parse(raw)
	if err != nil || uid == uuid.Nil || uid.String() != raw {
		return uuid.Nil, fmt.Errorf("invalid compute instance key uuid %q", raw)
	}
	return uid, nil
}

func prefixUpperBound(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

func cloneInt32Ptr(p *int32) *int32 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneStringSlice(in []string) []string {
	if in == nil {
		return nil
	}
	return append([]string(nil), in...)
}

func cloneHITLRules(in []HITLRuleRecord) []HITLRuleRecord {
	if in == nil {
		return nil
	}
	out := make([]HITLRuleRecord, len(in))
	for i := range in {
		out[i] = in[i].Clone()
	}
	return out
}

func normalizeSecretNames(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		name := strings.TrimSpace(raw)
		if name == "" {
			return nil, fmt.Errorf("%w: secret name must not be empty", ErrInvalidRequest)
		}
		out = append(out, name)
	}
	return out, nil
}

func normalizeHITLRules(in []HITLRuleRecord) ([]HITLRuleRecord, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]HITLRuleRecord, 0, len(in))
	for i := range in {
		rule := in[i].Clone()
		action := strings.ToLower(strings.TrimSpace(rule.Action))
		switch action {
		case "", HITLActionDeny, HITLActionWait:
		default:
			return nil, fmt.Errorf("%w: invalid hitl action %q", ErrInvalidRequest, rule.Action)
		}
		if rule.TimeoutMillis < 0 {
			return nil, fmt.Errorf("%w: hitl timeout_millis must be non-negative", ErrInvalidRequest)
		}
		rule.Action = action
		out = append(out, rule)
	}
	return out, nil
}

func cloneRecord(rec SandboxRecord) SandboxRecord {
	rec.UblkDevID = cloneInt32Ptr(rec.UblkDevID)
	rec.EgressPolicy = rec.EgressPolicy.Clone()
	rec.SecretNames = cloneStringSlice(rec.SecretNames)
	rec.HITLRules = cloneHITLRules(rec.HITLRules)
	return rec
}

func normalizeNetworkMode(raw NetworkMode) (NetworkMode, error) {
	trimmed := NetworkMode(strings.TrimSpace(string(raw)))
	if trimmed == "" {
		return NetworkModeNone, nil
	}
	if !trimmed.IsValid() {
		return "", fmt.Errorf("%w: invalid network_mode %q", ErrInvalidRequest, raw)
	}
	return trimmed, nil
}

func defaultNetworkMode(mode NetworkMode) NetworkMode {
	if strings.TrimSpace(string(mode)) == "" {
		return NetworkModeNone
	}
	return mode
}

func compareRecords(a, b SandboxRecord) int {
	if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
		return c
	}
	if c := cmp.Compare(a.SandboxID, b.SandboxID); c != 0 {
		return c
	}
	return bytes.Compare(a.SandboxInstanceUID[:], b.SandboxInstanceUID[:])
}
