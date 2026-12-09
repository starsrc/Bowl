package computestore

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

var snapshotKeyPrefix = []byte("snap/")

var (
	ErrSnapshotNotFound       = errors.New("computestore: snapshot record not found")
	ErrSnapshotAlreadyExists  = errors.New("computestore: snapshot already exists")
	ErrSnapshotNotReady       = errors.New("computestore: snapshot is not ready")
	ErrSnapshotParentNotFound = errors.New("computestore: parent snapshot not found")
	ErrSnapshotParentNotReady = errors.New("computestore: parent snapshot is not ready")
	ErrSnapshotHasChildren    = errors.New("computestore: snapshot has active child snapshots")
	ErrSnapshotPinned         = errors.New("computestore: snapshot is pinned by sandboxes")
)

type SnapshotKind string

const (
	SnapshotKindCheckpoint SnapshotKind = "checkpoint"
	SnapshotKindHibernate  SnapshotKind = "hibernate"
	SnapshotKindForkBase   SnapshotKind = "fork_base"
)

func (k SnapshotKind) IsValid() bool {
	switch k {
	case SnapshotKindCheckpoint, SnapshotKindHibernate, SnapshotKindForkBase:
		return true
	default:
		return false
	}
}

type SnapshotMemMode string

const (
	SnapshotMemModeFull SnapshotMemMode = "full"
	SnapshotMemModeDiff SnapshotMemMode = "diff"
)

func (m SnapshotMemMode) IsValid() bool {
	switch m {
	case SnapshotMemModeFull, SnapshotMemModeDiff:
		return true
	default:
		return false
	}
}

type SnapshotState string

const (
	SnapshotStateCreating SnapshotState = "creating"
	SnapshotStateReady    SnapshotState = "ready"
	SnapshotStateDeleting SnapshotState = "deleting"
)

func (s SnapshotState) IsValid() bool {
	switch s {
	case SnapshotStateCreating, SnapshotStateReady, SnapshotStateDeleting:
		return true
	default:
		return false
	}
}

func (s SnapshotState) IsOrphanable() bool {
	return s == SnapshotStateCreating || s == SnapshotStateDeleting
}

type SnapshotRecord struct {
	SnapshotID         string          `json:"snapshot_id"`
	ParentSnapshotID   string          `json:"parent_snapshot_id,omitempty"`
	SandboxID          string          `json:"sandbox_id"`
	SandboxInstanceUID uuid.UUID       `json:"sandbox_instance_uid,omitempty"`
	Kind               SnapshotKind    `json:"kind"`
	MemMode            SnapshotMemMode `json:"mem_mode"`
	State              SnapshotState   `json:"state"`
	RootFSDiskID       uuid.UUID       `json:"rootfs_disk_id,omitempty"`
	RootFSBranch       string          `json:"rootfs_branch,omitempty"`
	RootFSCommitID     uuid.UUID       `json:"rootfs_commit_id,omitempty"`
	WorkspaceDiskID    uuid.UUID       `json:"workspace_disk_id,omitempty"`
	WorkspaceBranch    string          `json:"workspace_branch,omitempty"`
	WorkspaceCommitID  uuid.UUID       `json:"workspace_commit_id,omitempty"`
	VMStatePath        string          `json:"vm_state_path,omitempty"`
	MemFilePath        string          `json:"mem_file_path,omitempty"`
	REAPPath           string          `json:"reap_path,omitempty"`
	MemSizeMiB         int             `json:"mem_size_mib,omitempty"`
	VCPUs              int             `json:"vcpus,omitempty"`
	BaseMountMode      string          `json:"base_mount_mode,omitempty"`
	CPUTemplate        string          `json:"cpu_template,omitempty"`
	NetworkMode        NetworkMode     `json:"network_mode,omitempty"`
	SlotIPv4           string          `json:"slot_ipv4,omitempty"`
	SlotIPv6           string          `json:"slot_ipv6,omitempty"`
	TapName            string          `json:"tap_name,omitempty"`
	GuestMAC           string          `json:"guest_mac,omitempty"`
	NetworkGeneration  uint64          `json:"network_generation,omitempty"`
	EgressPolicy       *EgressPolicy   `json:"egress_policy,omitempty"`
	ChildRefCount      int64           `json:"child_ref_count"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
	LastError          string          `json:"last_error,omitempty"`
}

type CreateSnapshotIntentRequest struct {
	SnapshotID         string
	ParentSnapshotID   string
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	Kind               SnapshotKind
	MemMode            SnapshotMemMode
	RootFSDiskID       uuid.UUID
	RootFSBranch       string
	RootFSCommitID     uuid.UUID
	WorkspaceDiskID    uuid.UUID
	WorkspaceBranch    string
	WorkspaceCommitID  uuid.UUID
	VMStatePath        string
	MemFilePath        string
	REAPPath           string
	MemSizeMiB         int
	VCPUs              int
	BaseMountMode      string
	CPUTemplate        string
	NetworkMode        NetworkMode
	SlotIPv4           string
	SlotIPv6           string
	TapName            string
	GuestMAC           string
	NetworkGeneration  uint64
	EgressPolicy       *EgressPolicy
}

type SnapshotReadyUpdate struct {
	RootFSDiskID      uuid.UUID
	RootFSBranch      string
	RootFSCommitID    uuid.UUID
	WorkspaceDiskID   uuid.UUID
	WorkspaceBranch   string
	WorkspaceCommitID uuid.UUID
	VMStatePath       string
	MemFilePath       string
	REAPPath          string
	MemSizeMiB        int
	VCPUs             int
	BaseMountMode     string
	CPUTemplate       string
	NetworkMode       NetworkMode
	SlotIPv4          string
	SlotIPv6          string
	TapName           string
	GuestMAC          string
	NetworkGeneration uint64
	EgressPolicy      *EgressPolicy
}

type SnapshotFilter struct {
	SandboxID        string
	ParentSnapshotID string
	State            SnapshotState
	Kind             SnapshotKind
}

type SnapshotBlockedError struct {
	SnapshotID           string
	ChildSnapshotIDs     []string
	HibernatedSandboxIDs []string
	ActiveLeaseIDs       []string
}

func (e *SnapshotBlockedError) Error() string {
	if e == nil {
		return ""
	}
	parts := make([]string, 0, 3)
	if len(e.ChildSnapshotIDs) > 0 {
		parts = append(parts, fmt.Sprintf("children=%v", e.ChildSnapshotIDs))
	}
	if len(e.HibernatedSandboxIDs) > 0 {
		parts = append(parts, fmt.Sprintf("hibernated_sandboxes=%v", e.HibernatedSandboxIDs))
	}
	if len(e.ActiveLeaseIDs) > 0 {
		parts = append(parts, fmt.Sprintf("active_leases=%v", e.ActiveLeaseIDs))
	}
	if len(parts) == 0 {
		return fmt.Sprintf("computestore: snapshot %s is blocked from deletion", e.SnapshotID)
	}
	return fmt.Sprintf("computestore: snapshot %s is blocked from deletion (%s)", e.SnapshotID, strings.Join(parts, ", "))
}

func (e *SnapshotBlockedError) Unwrap() []error {
	if e == nil {
		return nil
	}
	var errs []error
	if len(e.ChildSnapshotIDs) > 0 {
		errs = append(errs, ErrSnapshotHasChildren)
	}
	if len(e.HibernatedSandboxIDs) > 0 || len(e.ActiveLeaseIDs) > 0 {
		errs = append(errs, ErrSnapshotPinned)
	}
	return errs
}

type SnapshotOrphanCleaner interface {
	CleanOrphanSnapshot(ctx context.Context, rec SnapshotRecord) error
}

type SnapshotOrphanCleanerFunc func(ctx context.Context, rec SnapshotRecord) error

func (f SnapshotOrphanCleanerFunc) CleanOrphanSnapshot(ctx context.Context, rec SnapshotRecord) error {
	return f(ctx, rec)
}

type CompositeOrphanCleaner struct {
	Sandbox  OrphanCleaner
	Snapshot SnapshotOrphanCleaner
}

func (c CompositeOrphanCleaner) CleanOrphan(ctx context.Context, rec SandboxRecord) error {
	if c.Sandbox == nil {
		return nil
	}
	return c.Sandbox.CleanOrphan(ctx, rec)
}

func (c CompositeOrphanCleaner) CleanOrphanSnapshot(ctx context.Context, rec SnapshotRecord) error {
	if c.Snapshot == nil {
		return nil
	}
	return c.Snapshot.CleanOrphanSnapshot(ctx, rec)
}

func (s *Store) PendingOrphanSnapshots() []SnapshotRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingOrphanSnapshotsLocked()
}

func (s *Store) CreateSnapshotIntent(ctx context.Context, req CreateSnapshotIntentRequest) (SnapshotRecord, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotRecord{}, err
	}

	sandboxID := strings.TrimSpace(req.SandboxID)
	if sandboxID == "" {
		return SnapshotRecord{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	if !req.Kind.IsValid() {
		return SnapshotRecord{}, fmt.Errorf("%w: invalid snapshot kind %q", ErrInvalidRequest, req.Kind)
	}
	if !req.MemMode.IsValid() {
		return SnapshotRecord{}, fmt.Errorf("%w: invalid snapshot mem_mode %q", ErrInvalidRequest, req.MemMode)
	}
	if req.MemSizeMiB < 0 {
		return SnapshotRecord{}, fmt.Errorf("%w: mem_size_mib must be non-negative", ErrInvalidRequest)
	}
	if req.VCPUs < 0 {
		return SnapshotRecord{}, fmt.Errorf("%w: vcpus must be non-negative", ErrInvalidRequest)
	}
	netMode, modeErr := normalizeNetworkMode(req.NetworkMode)
	if modeErr != nil {
		return SnapshotRecord{}, modeErr
	}

	snapshotID := strings.TrimSpace(req.SnapshotID)
	if snapshotID == "" {
		uid, err := uuid.NewV7()
		if err != nil {
			return SnapshotRecord{}, fmt.Errorf("generate snapshot id: %w", err)
		}
		snapshotID = uid.String()
	} else {
		validID, err := validateSnapshotID(snapshotID)
		if err != nil {
			return SnapshotRecord{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
		}
		snapshotID = validID
	}

	parentID := strings.TrimSpace(req.ParentSnapshotID)
	if parentID != "" {
		validParentID, err := validateSnapshotID(parentID)
		if err != nil {
			return SnapshotRecord{}, fmt.Errorf("%w: parent_snapshot_id: %w", ErrInvalidRequest, err)
		}
		parentID = validParentID
		if parentID == snapshotID {
			return SnapshotRecord{}, fmt.Errorf("%w: snapshot cannot reference itself as parent", ErrInvalidRequest)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SnapshotRecord{}, ErrStoreClosed
	}
	if s.reconciliationRequired {
		return SnapshotRecord{}, ErrReconciliationRequired
	}
	if _, exists := s.snapshots[snapshotID]; exists {
		return SnapshotRecord{}, fmt.Errorf("%w: %s", ErrSnapshotAlreadyExists, snapshotID)
	}

	var (
		hasParent  bool
		nextParent SnapshotRecord
	)
	if parentID != "" {
		parent, exists := s.snapshots[parentID]
		if !exists {
			return SnapshotRecord{}, fmt.Errorf("%w: %s", ErrSnapshotParentNotFound, parentID)
		}
		if parent.State != SnapshotStateReady {
			return SnapshotRecord{}, fmt.Errorf("%w: parent %s is %s", ErrSnapshotParentNotReady, parentID, parent.State)
		}
		hasParent = true
		nextParent = parent
	}

	now := s.now().UTC()
	rec := SnapshotRecord{
		SnapshotID:         snapshotID,
		ParentSnapshotID:   parentID,
		SandboxID:          sandboxID,
		SandboxInstanceUID: req.SandboxInstanceUID,
		Kind:               req.Kind,
		MemMode:            req.MemMode,
		State:              SnapshotStateCreating,
		RootFSDiskID:       req.RootFSDiskID,
		RootFSBranch:       strings.TrimSpace(req.RootFSBranch),
		RootFSCommitID:     req.RootFSCommitID,
		WorkspaceDiskID:    req.WorkspaceDiskID,
		WorkspaceBranch:    strings.TrimSpace(req.WorkspaceBranch),
		WorkspaceCommitID:  req.WorkspaceCommitID,
		VMStatePath:        strings.TrimSpace(req.VMStatePath),
		MemFilePath:        strings.TrimSpace(req.MemFilePath),
		REAPPath:           strings.TrimSpace(req.REAPPath),
		MemSizeMiB:         req.MemSizeMiB,
		VCPUs:              req.VCPUs,
		BaseMountMode:      strings.TrimSpace(req.BaseMountMode),
		CPUTemplate:        strings.TrimSpace(req.CPUTemplate),
		NetworkMode:        netMode,
		SlotIPv4:           strings.TrimSpace(req.SlotIPv4),
		SlotIPv6:           strings.TrimSpace(req.SlotIPv6),
		TapName:            strings.TrimSpace(req.TapName),
		GuestMAC:           strings.TrimSpace(req.GuestMAC),
		NetworkGeneration:  req.NetworkGeneration,
		EgressPolicy:       req.EgressPolicy.Clone(),
		ChildRefCount:      0,
		CreatedAt:          now,
		UpdatedAt:          now,
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	childPayload, err := json.Marshal(rec)
	if err != nil {
		return SnapshotRecord{}, fmt.Errorf("marshal snapshot record: %w", err)
	}
	if err := batch.Set(snapshotKey(rec.SnapshotID), childPayload, nil); err != nil {
		return SnapshotRecord{}, fmt.Errorf("stage snapshot record: %w", err)
	}

	if hasParent {
		nextParent.ChildRefCount++
		nextParent.UpdatedAt = now
		parentPayload, marshalErr := json.Marshal(nextParent)
		if marshalErr != nil {
			return SnapshotRecord{}, fmt.Errorf("marshal parent snapshot record: %w", marshalErr)
		}
		if setErr := batch.Set(snapshotKey(nextParent.SnapshotID), parentPayload, nil); setErr != nil {
			return SnapshotRecord{}, fmt.Errorf("stage parent snapshot refcount update: %w", setErr)
		}
	}

	if err := batch.Commit(pebble.Sync); err != nil {
		return SnapshotRecord{}, fmt.Errorf("commit snapshot intent batch: %w", err)
	}

	s.snapshots[rec.SnapshotID] = rec
	if hasParent {
		s.snapshots[nextParent.SnapshotID] = nextParent
	}

	return cloneSnapshotRecord(rec), nil
}

func (s *Store) MarkSnapshotReady(ctx context.Context, snapshotID string, update SnapshotReadyUpdate) (SnapshotRecord, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotRecord{}, err
	}

	id := strings.TrimSpace(snapshotID)
	if id == "" {
		return SnapshotRecord{}, fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}
	if update.MemSizeMiB < 0 {
		return SnapshotRecord{}, fmt.Errorf("%w: mem_size_mib must be non-negative", ErrInvalidRequest)
	}
	if update.VCPUs < 0 {
		return SnapshotRecord{}, fmt.Errorf("%w: vcpus must be non-negative", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SnapshotRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphanSnapshots[id]; pending {
		return SnapshotRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.snapshots[id]
	if !ok {
		return SnapshotRecord{}, ErrSnapshotNotFound
	}
	if cur.State != SnapshotStateCreating {
		return SnapshotRecord{}, fmt.Errorf("%w: cannot mark snapshot %s from %s", ErrInvalidStateTransition, SnapshotStateReady, cur.State)
	}

	next := cloneSnapshotRecord(cur)
	next.State = SnapshotStateReady
	next.LastError = ""
	if update.RootFSDiskID != uuid.Nil {
		next.RootFSDiskID = update.RootFSDiskID
	}
	if v := strings.TrimSpace(update.RootFSBranch); v != "" {
		next.RootFSBranch = v
	}
	if update.RootFSCommitID != uuid.Nil {
		next.RootFSCommitID = update.RootFSCommitID
	}
	if update.WorkspaceDiskID != uuid.Nil {
		next.WorkspaceDiskID = update.WorkspaceDiskID
	}
	if v := strings.TrimSpace(update.WorkspaceBranch); v != "" {
		next.WorkspaceBranch = v
	}
	if update.WorkspaceCommitID != uuid.Nil {
		next.WorkspaceCommitID = update.WorkspaceCommitID
	}
	if v := strings.TrimSpace(update.VMStatePath); v != "" {
		next.VMStatePath = v
	}
	if v := strings.TrimSpace(update.MemFilePath); v != "" {
		next.MemFilePath = v
	}
	if v := strings.TrimSpace(update.REAPPath); v != "" {
		next.REAPPath = v
	}
	if update.MemSizeMiB > 0 {
		next.MemSizeMiB = update.MemSizeMiB
	}
	if update.VCPUs > 0 {
		next.VCPUs = update.VCPUs
	}
	if v := strings.TrimSpace(update.BaseMountMode); v != "" {
		next.BaseMountMode = v
	}
	if v := strings.TrimSpace(update.CPUTemplate); v != "" {
		next.CPUTemplate = v
	}
	if strings.TrimSpace(string(update.NetworkMode)) != "" {
		mode, mErr := normalizeNetworkMode(update.NetworkMode)
		if mErr != nil {
			return SnapshotRecord{}, mErr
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
	next.UpdatedAt = s.now().UTC()

	if err := s.putSnapshotSyncLocked(next); err != nil {
		return SnapshotRecord{}, fmt.Errorf("persist ready snapshot: %w", err)
	}

	s.snapshots[id] = next
	return cloneSnapshotRecord(next), nil
}

func (s *Store) MarkSnapshotDeleting(ctx context.Context, snapshotID string) (SnapshotRecord, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotRecord{}, err
	}

	id := strings.TrimSpace(snapshotID)
	if id == "" {
		return SnapshotRecord{}, fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SnapshotRecord{}, ErrStoreClosed
	}
	if _, pending := s.pendingOrphanSnapshots[id]; pending {
		return SnapshotRecord{}, ErrReconciliationRequired
	}

	cur, ok := s.snapshots[id]
	if !ok {
		return SnapshotRecord{}, ErrSnapshotNotFound
	}
	if blockErr := s.snapshotDeletionBlockersLocked(cur); blockErr != nil {
		return SnapshotRecord{}, blockErr
	}
	if cur.State != SnapshotStateCreating && cur.State != SnapshotStateReady {
		return SnapshotRecord{}, fmt.Errorf("%w: cannot mark snapshot %s from %s", ErrInvalidStateTransition, SnapshotStateDeleting, cur.State)
	}

	next := cur
	next.State = SnapshotStateDeleting
	next.UpdatedAt = s.now().UTC()

	if err := s.putSnapshotSyncLocked(next); err != nil {
		return SnapshotRecord{}, fmt.Errorf("persist deleting snapshot: %w", err)
	}

	s.snapshots[id] = next
	return next, nil
}

func (s *Store) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	id := strings.TrimSpace(snapshotID)
	if id == "" {
		return fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}
	if _, pending := s.pendingOrphanSnapshots[id]; pending {
		return ErrReconciliationRequired
	}

	cur, ok := s.snapshots[id]
	if !ok {
		return ErrSnapshotNotFound
	}
	if blockErr := s.snapshotDeletionBlockersLocked(cur); blockErr != nil {
		return blockErr
	}

	return s.deleteSnapshotBatchLocked(cur)
}

func (s *Store) GetSnapshot(ctx context.Context, snapshotID string) (SnapshotRecord, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotRecord{}, err
	}

	id := strings.TrimSpace(snapshotID)
	if id == "" {
		return SnapshotRecord{}, fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return SnapshotRecord{}, ErrStoreClosed
	}
	rec, ok := s.snapshots[id]
	if !ok {
		return SnapshotRecord{}, ErrSnapshotNotFound
	}
	return cloneSnapshotRecord(rec), nil
}

func cloneSnapshotRecord(rec SnapshotRecord) SnapshotRecord {
	rec.EgressPolicy = rec.EgressPolicy.Clone()
	return rec
}

func (s *Store) CheckSnapshotDeletable(ctx context.Context, snapshotID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	id := strings.TrimSpace(snapshotID)
	if id == "" {
		return fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}
	if _, pending := s.pendingOrphanSnapshots[id]; pending {
		return ErrReconciliationRequired
	}

	cur, ok := s.snapshots[id]
	if !ok {
		return ErrSnapshotNotFound
	}
	return s.snapshotDeletionBlockersLocked(cur)
}

func (s *Store) SnapshotLineage(ctx context.Context, snapshotID string) ([]SnapshotRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	id := strings.TrimSpace(snapshotID)
	if id == "" {
		return nil, fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrStoreClosed
	}

	return s.snapshotLineageLocked(id)
}

func (s *Store) DiffChainDepth(ctx context.Context, snapshotID string) (int, error) {
	lineage, err := s.SnapshotLineage(ctx, snapshotID)
	if err != nil {
		return 0, err
	}
	depth := 0
	for i := range lineage {
		if lineage[i].MemMode != SnapshotMemModeDiff {
			break
		}
		depth++
	}
	return depth, nil
}

func (s *Store) snapshotLineageLocked(snapshotID string) ([]SnapshotRecord, error) {
	visited := make(map[string]struct{})
	var chain []SnapshotRecord
	curID := snapshotID
	for curID != "" {
		if _, dup := visited[curID]; dup {
			return nil, fmt.Errorf("%w: cycle detected at snapshot %s", ErrInvalidRequest, curID)
		}
		visited[curID] = struct{}{}
		rec, ok := s.snapshots[curID]
		if !ok {
			if len(chain) == 0 {
				return nil, ErrSnapshotNotFound
			}
			return nil, fmt.Errorf("%w: %s", ErrSnapshotParentNotFound, curID)
		}
		chain = append(chain, cloneSnapshotRecord(rec))
		curID = rec.ParentSnapshotID
	}
	return chain, nil
}

func (s *Store) snapshotContainsAncestorLocked(leafID, targetID string) bool {
	if leafID == "" || targetID == "" {
		return false
	}
	visited := make(map[string]struct{})
	curID := leafID
	for curID != "" {
		if curID == targetID {
			return true
		}
		if _, dup := visited[curID]; dup {
			return false
		}
		visited[curID] = struct{}{}
		rec, ok := s.snapshots[curID]
		if !ok {
			return false
		}
		curID = rec.ParentSnapshotID
	}
	return false
}

func (s *Store) snapshotDeletionBlockersLocked(cur SnapshotRecord) error {
	id := cur.SnapshotID

	var childIDs []string
	for snapID := range s.snapshots {
		snap := s.snapshots[snapID]
		if snap.ParentSnapshotID == id {
			childIDs = append(childIDs, snap.SnapshotID)
		}
	}
	slices.Sort(childIDs)

	hibernatedSet := make(map[string]struct{})
	activeSet := make(map[string]struct{})
	for uid := range s.records {
		rec := s.records[uid]
		if rec.State == StateHibernated {
			if rec.HibernateSnapshotID != "" && s.snapshotContainsAncestorLocked(rec.HibernateSnapshotID, id) {
				hibernatedSet[rec.SandboxID] = struct{}{}
			}
			continue
		}
		if rec.State.IsActive() {
			if (rec.SourceSnapshotID != "" && s.snapshotContainsAncestorLocked(rec.SourceSnapshotID, id)) ||
				(rec.HibernateSnapshotID != "" && s.snapshotContainsAncestorLocked(rec.HibernateSnapshotID, id)) {
				activeSet[rec.SandboxID] = struct{}{}
			}
		}
	}

	hibernatedIDs := make([]string, 0, len(hibernatedSet))
	for sbID := range hibernatedSet {
		hibernatedIDs = append(hibernatedIDs, sbID)
	}
	slices.Sort(hibernatedIDs)

	activeIDs := make([]string, 0, len(activeSet))
	for sbID := range activeSet {
		activeIDs = append(activeIDs, sbID)
	}
	slices.Sort(activeIDs)

	if len(childIDs) == 0 && len(hibernatedIDs) == 0 && len(activeIDs) == 0 {
		if cur.ChildRefCount > 0 {
			return fmt.Errorf("%w: snapshot %s has %d child(ren)", ErrSnapshotHasChildren, id, cur.ChildRefCount)
		}
		return nil
	}

	return &SnapshotBlockedError{
		SnapshotID:           id,
		ChildSnapshotIDs:     childIDs,
		HibernatedSandboxIDs: hibernatedIDs,
		ActiveLeaseIDs:       activeIDs,
	}
}

func (s *Store) ListSnapshots(ctx context.Context, filter SnapshotFilter) ([]SnapshotRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sandboxFilter := strings.TrimSpace(filter.SandboxID)
	parentFilter := strings.TrimSpace(filter.ParentSnapshotID)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrStoreClosed
	}

	out := make([]SnapshotRecord, 0, len(s.snapshots))
	for id := range s.snapshots {
		rec := s.snapshots[id]
		if sandboxFilter != "" && rec.SandboxID != sandboxFilter {
			continue
		}
		if parentFilter != "" && rec.ParentSnapshotID != parentFilter {
			continue
		}
		if filter.State != "" && rec.State != filter.State {
			continue
		}
		if filter.Kind != "" && rec.Kind != filter.Kind {
			continue
		}
		out = append(out, cloneSnapshotRecord(rec))
	}
	slices.SortFunc(out, compareSnapshots)
	return out, nil
}

func (s *Store) loadAllSnapshotsLocked() error {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: snapshotKeyPrefix,
		UpperBound: prefixUpperBound(snapshotKeyPrefix),
	})
	if err != nil {
		return err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		id, keyErr := decodeSnapshotKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return valErr
		}
		var rec SnapshotRecord
		if decErr := json.Unmarshal(val, &rec); decErr != nil {
			_ = iter.Close()
			return fmt.Errorf("decode snapshot record %s: %w", id, decErr)
		}
		if rec.SnapshotID == "" {
			rec.SnapshotID = id
		}
		s.snapshots[rec.SnapshotID] = rec
		if rec.State.IsOrphanable() {
			s.pendingOrphanSnapshots[rec.SnapshotID] = struct{}{}
			s.reconciliationRequired = true
		}
	}
	return iter.Close()
}

func (s *Store) pendingOrphanSnapshotsLocked() []SnapshotRecord {
	if len(s.pendingOrphanSnapshots) == 0 {
		return nil
	}
	out := make([]SnapshotRecord, 0, len(s.pendingOrphanSnapshots))
	for id := range s.pendingOrphanSnapshots {
		if rec, ok := s.snapshots[id]; ok {
			out = append(out, rec)
		}
	}
	slices.SortFunc(out, compareOrphanSnapshots)
	return out
}

func (s *Store) reconcileOrphanSnapshots(
	ctx context.Context,
	pending []SnapshotRecord,
	cleaner SnapshotOrphanCleaner,
	report *ReconcileReport,
) error {
	var joinedErr error
	for i := range pending {
		orphan := pending[i]
		if ctxErr := ctx.Err(); ctxErr != nil {
			joinedErr = errors.Join(joinedErr, ctxErr)
			report.Failed++
			report.SnapshotsFailed++
			continue
		}

		cleanErr := cleaner.CleanOrphanSnapshot(ctx, orphan)

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return errors.Join(joinedErr, ErrStoreClosed)
		}
		cur, ok := s.snapshots[orphan.SnapshotID]
		if !ok {
			delete(s.pendingOrphanSnapshots, orphan.SnapshotID)
			s.mu.Unlock()
			continue
		}

		if cleanErr != nil {
			cur.LastError = cleanErr.Error()
			cur.UpdatedAt = s.now().UTC()
			if persistErr := s.putSnapshotSyncLocked(cur); persistErr != nil {
				joinedErr = errors.Join(joinedErr, fmt.Errorf("persist orphan snapshot failure for %s: %w", cur.SnapshotID, persistErr))
			} else {
				s.snapshots[cur.SnapshotID] = cur
			}
			joinedErr = errors.Join(joinedErr, fmt.Errorf("clean orphan snapshot %s: %w", cur.SnapshotID, cleanErr))
			report.Failed++
			report.SnapshotsFailed++
			s.mu.Unlock()
			continue
		}

		if cur.ChildRefCount > 0 {
			refErr := fmt.Errorf("%w: orphan snapshot %s has %d child(ren)", ErrSnapshotHasChildren, cur.SnapshotID, cur.ChildRefCount)
			cur.LastError = refErr.Error()
			cur.UpdatedAt = s.now().UTC()
			if persistErr := s.putSnapshotSyncLocked(cur); persistErr != nil {
				joinedErr = errors.Join(joinedErr, fmt.Errorf("persist orphan snapshot refcount error for %s: %w", cur.SnapshotID, persistErr))
			} else {
				s.snapshots[cur.SnapshotID] = cur
			}
			joinedErr = errors.Join(joinedErr, refErr)
			report.Failed++
			report.SnapshotsFailed++
			s.mu.Unlock()
			continue
		}

		if delErr := s.deleteSnapshotBatchLocked(cur); delErr != nil {
			joinedErr = errors.Join(joinedErr, fmt.Errorf("delete reconciled orphan snapshot %s: %w", cur.SnapshotID, delErr))
			report.Failed++
			report.SnapshotsFailed++
			s.mu.Unlock()
			continue
		}

		delete(s.pendingOrphanSnapshots, cur.SnapshotID)
		report.Cleaned++
		report.SnapshotsCleaned++
		s.mu.Unlock()
	}
	return joinedErr
}

func (s *Store) deleteSnapshotBatchLocked(cur SnapshotRecord) error {
	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if err := batch.Delete(snapshotKey(cur.SnapshotID), nil); err != nil {
		return fmt.Errorf("stage delete snapshot record %s: %w", cur.SnapshotID, err)
	}

	var (
		hasParent  bool
		nextParent SnapshotRecord
	)
	if cur.ParentSnapshotID != "" {
		if parent, exists := s.snapshots[cur.ParentSnapshotID]; exists {
			hasParent = true
			nextParent = parent
			if nextParent.ChildRefCount > 0 {
				nextParent.ChildRefCount--
			}
			nextParent.UpdatedAt = s.now().UTC()
			parentPayload, marshalErr := json.Marshal(nextParent)
			if marshalErr != nil {
				return fmt.Errorf("marshal parent snapshot %s: %w", nextParent.SnapshotID, marshalErr)
			}
			if setErr := batch.Set(snapshotKey(nextParent.SnapshotID), parentPayload, nil); setErr != nil {
				return fmt.Errorf("stage parent snapshot refcount decrement %s: %w", nextParent.SnapshotID, setErr)
			}
		}
	}

	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("commit delete snapshot batch %s: %w", cur.SnapshotID, err)
	}

	delete(s.snapshots, cur.SnapshotID)
	if hasParent {
		s.snapshots[nextParent.SnapshotID] = nextParent
	}
	return nil
}

func (s *Store) putSnapshotSyncLocked(rec SnapshotRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal snapshot record: %w", err)
	}
	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()
	if setErr := batch.Set(snapshotKey(rec.SnapshotID), payload, nil); setErr != nil {
		return fmt.Errorf("stage snapshot record: %w", setErr)
	}
	return batch.Commit(pebble.Sync)
}

func validateSnapshotID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" {
		return "", errors.New("snapshot_id must not be empty")
	}
	if strings.Contains(id, "\x00") || strings.Contains(id, "/") || strings.Contains(id, "\\") || id == "." || id == ".." {
		return "", fmt.Errorf("invalid snapshot_id %q", id)
	}
	return id, nil
}

func snapshotKey(id string) []byte {
	out := make([]byte, len(snapshotKeyPrefix)+len(id))
	copy(out, snapshotKeyPrefix)
	copy(out[len(snapshotKeyPrefix):], id)
	return out
}

func decodeSnapshotKey(key []byte) (string, error) {
	if len(key) <= len(snapshotKeyPrefix) || !bytes.HasPrefix(key, snapshotKeyPrefix) {
		return "", fmt.Errorf("invalid compute snapshot key %q", string(key))
	}
	raw := string(key[len(snapshotKeyPrefix):])
	id, err := validateSnapshotID(raw)
	if err != nil || id != raw {
		return "", fmt.Errorf("invalid compute snapshot key id %q", raw)
	}
	return id, nil
}

func compareSnapshots(a, b SnapshotRecord) int {
	if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
		return c
	}
	return cmp.Compare(a.SnapshotID, b.SnapshotID)
}

func compareOrphanSnapshots(a, b SnapshotRecord) int {
	if c := cmp.Compare(a.ChildRefCount, b.ChildRefCount); c != 0 {
		return c
	}
	if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
		return c
	}
	return cmp.Compare(a.SnapshotID, b.SnapshotID)
}
