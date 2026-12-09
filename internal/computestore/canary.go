package computestore

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

var canaryKeyPrefix = []byte("canary/")

func (s *Store) PutCanaryIncident(ctx context.Context, rec CanaryIncidentRecord) (CanaryIncidentRecord, error) {
	if err := ctx.Err(); err != nil {
		return CanaryIncidentRecord{}, err
	}

	sandboxID := strings.TrimSpace(rec.SandboxID)
	if sandboxID == "" {
		return CanaryIncidentRecord{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	if rec.SandboxInstanceUID == uuid.Nil {
		return CanaryIncidentRecord{}, fmt.Errorf("%w: sandbox_instance_uid must not be nil", ErrInvalidRequest)
	}
	secretName := strings.TrimSpace(rec.SecretName)
	if secretName == "" {
		return CanaryIncidentRecord{}, fmt.Errorf("%w: secret_name must not be empty", ErrInvalidRequest)
	}

	incidentID := strings.TrimSpace(rec.IncidentID)
	if incidentID == "" {
		uid, err := uuid.NewV7()
		if err != nil {
			return CanaryIncidentRecord{}, fmt.Errorf("generate canary incident id: %w", err)
		}
		incidentID = uid.String()
	} else {
		validID, err := validateRecordKeyID("incident_id", incidentID)
		if err != nil {
			return CanaryIncidentRecord{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
		}
		incidentID = validID
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return CanaryIncidentRecord{}, ErrStoreClosed
	}

	detectedAt := rec.DetectedAt.UTC()
	if rec.DetectedAt.IsZero() {
		detectedAt = s.now().UTC()
	}

	next := CanaryIncidentRecord{
		IncidentID:         incidentID,
		SandboxID:          sandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		SecretName:         secretName,
		TargetHost:         strings.TrimSpace(rec.TargetHost),
		ForensicSnapshotID: strings.TrimSpace(rec.ForensicSnapshotID),
		DetectedAt:         detectedAt,
	}

	if err := s.putCanaryIncidentSyncLocked(next); err != nil {
		return CanaryIncidentRecord{}, fmt.Errorf("persist canary incident: %w", err)
	}

	s.canaryIncidents[next.IncidentID] = next
	return next, nil
}

func (s *Store) UpdateCanaryIncidentSnapshot(ctx context.Context, incidentID, snapshotID string) (CanaryIncidentRecord, error) {
	if err := ctx.Err(); err != nil {
		return CanaryIncidentRecord{}, err
	}

	id := strings.TrimSpace(incidentID)
	if id == "" {
		return CanaryIncidentRecord{}, fmt.Errorf("%w: incident_id must not be empty", ErrInvalidRequest)
	}
	snapID := strings.TrimSpace(snapshotID)
	if snapID == "" {
		return CanaryIncidentRecord{}, fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return CanaryIncidentRecord{}, ErrStoreClosed
	}

	cur, ok := s.canaryIncidents[id]
	if !ok {
		return CanaryIncidentRecord{}, ErrCanaryIncidentNotFound
	}
	cur.ForensicSnapshotID = snapID
	if err := s.putCanaryIncidentSyncLocked(cur); err != nil {
		return CanaryIncidentRecord{}, fmt.Errorf("update canary incident snapshot: %w", err)
	}
	s.canaryIncidents[id] = cur
	return cur, nil
}

func (s *Store) UpdateCanaryIncidentsSnapshot(ctx context.Context, incidentIDs []string, snapshotID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	snapID := strings.TrimSpace(snapshotID)
	if snapID == "" {
		return fmt.Errorf("%w: snapshot_id must not be empty", ErrInvalidRequest)
	}
	if len(incidentIDs) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	updated := make([]CanaryIncidentRecord, 0, len(incidentIDs))
	for _, rawID := range incidentIDs {
		id := strings.TrimSpace(rawID)
		if id == "" {
			continue
		}
		cur, ok := s.canaryIncidents[id]
		if !ok {
			continue
		}
		cur.ForensicSnapshotID = snapID
		payload, err := json.Marshal(cur)
		if err != nil {
			return fmt.Errorf("marshal canary incident %s: %w", id, err)
		}
		if err := batch.Set(canaryKey(id), payload, nil); err != nil {
			return fmt.Errorf("stage canary incident %s: %w", id, err)
		}
		updated = append(updated, cur)
	}
	if len(updated) == 0 {
		return nil
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("commit canary incidents snapshot batch: %w", err)
	}
	for i := range updated {
		s.canaryIncidents[updated[i].IncidentID] = updated[i]
	}
	return nil
}

func (s *Store) ListCanaryIncidents(ctx context.Context, sandboxID string) ([]CanaryIncidentRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	filterID := strings.TrimSpace(sandboxID)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrStoreClosed
	}

	out := make([]CanaryIncidentRecord, 0, len(s.canaryIncidents))
	for incID := range s.canaryIncidents {
		rec := s.canaryIncidents[incID]
		if filterID != "" && rec.SandboxID != filterID {
			continue
		}
		out = append(out, rec)
	}
	slices.SortFunc(out, compareCanaryIncidents)
	return out, nil
}

func (s *Store) loadAllCanaryIncidentsLocked() error {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: canaryKeyPrefix,
		UpperBound: prefixUpperBound(canaryKeyPrefix),
	})
	if err != nil {
		return err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		id, keyErr := decodeCanaryKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return valErr
		}
		var rec CanaryIncidentRecord
		if decErr := json.Unmarshal(val, &rec); decErr != nil {
			_ = iter.Close()
			return fmt.Errorf("decode canary incident %s: %w", id, decErr)
		}
		if rec.IncidentID == "" {
			rec.IncidentID = id
		}
		s.canaryIncidents[rec.IncidentID] = rec
	}
	return iter.Close()
}

func (s *Store) putCanaryIncidentSyncLocked(rec CanaryIncidentRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal canary incident: %w", err)
	}
	return s.db.Set(canaryKey(rec.IncidentID), payload, pebble.Sync)
}

func canaryKey(id string) []byte {
	out := make([]byte, len(canaryKeyPrefix)+len(id))
	copy(out, canaryKeyPrefix)
	copy(out[len(canaryKeyPrefix):], id)
	return out
}

func decodeCanaryKey(key []byte) (string, error) {
	if len(key) <= len(canaryKeyPrefix) || !bytes.HasPrefix(key, canaryKeyPrefix) {
		return "", fmt.Errorf("invalid compute canary key %q", string(key))
	}
	raw := string(key[len(canaryKeyPrefix):])
	id, err := validateRecordKeyID("incident_id", raw)
	if err != nil || id != raw {
		return "", fmt.Errorf("invalid compute canary key id %q", raw)
	}
	return id, nil
}

func compareCanaryIncidents(a, b CanaryIncidentRecord) int {
	if c := a.DetectedAt.Compare(b.DetectedAt); c != 0 {
		return c
	}
	return cmp.Compare(a.IncidentID, b.IncidentID)
}
