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
	usedUIDs               map[uint32]uuid.UUID
	usedUblkDevIDs         map[int32]uuid.UUID
	pendingOrphans         map[uuid.UUID]struct{}
	snapshots              map[string]SnapshotRecord
	pendingOrphanSnapshots map[string]struct{}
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
		usedUIDs:               make(map[uint32]uuid.UUID),
		usedUblkDevIDs:         make(map[int32]uuid.UUID),
		pendingOrphans:         make(map[uuid.UUID]struct{}),
		snapshots:              make(map[string]SnapshotRecord),
		pendingOrphanSnapshots: make(map[string]struct{}),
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
		JailerUID:          uid,
		JailerGID:          uid,
		CgroupPath:         strings.TrimSpace(req.CgroupPath),
		ChrootDir:          strings.TrimSpace(req.ChrootDir),
		UblkDevID:          cloneInt32Ptr(req.UblkDevID),
		VsockUDSPath:       strings.TrimSpace(req.VsockUDSPath),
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

	if err := s.putRecordSyncLocked(next); err != nil {
		return SandboxRecord{}, fmt.Errorf("persist running state: %w", err)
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
	if !cur.State.IsActive() {
		return SandboxRecord{}, fmt.Errorf("%w: cannot mark %s from %s", ErrInvalidStateTransition, target, cur.State)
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
	s.releaseActiveResourcesLocked(cur)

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
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return closeErr
	}
	return s.loadAllSnapshotsLocked()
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

func cloneRecord(rec SandboxRecord) SandboxRecord {
	rec.UblkDevID = cloneInt32Ptr(rec.UblkDevID)
	return rec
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
