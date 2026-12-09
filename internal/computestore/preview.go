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

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

var previewKeyPrefix = []byte("prev/")

func (s *Store) PutPreviewRoute(ctx context.Context, rec PreviewRouteRecord) (PreviewRouteRecord, error) {
	if err := ctx.Err(); err != nil {
		return PreviewRouteRecord{}, err
	}

	sandboxID := strings.TrimSpace(rec.SandboxID)
	if sandboxID == "" {
		return PreviewRouteRecord{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	if rec.SandboxInstanceUID == uuid.Nil {
		return PreviewRouteRecord{}, fmt.Errorf("%w: sandbox_instance_uid must not be nil", ErrInvalidRequest)
	}
	if rec.Port == 0 {
		return PreviewRouteRecord{}, fmt.Errorf("%w: port must be between 1 and 65535", ErrInvalidRequest)
	}

	visibility := strings.ToLower(strings.TrimSpace(rec.Visibility))
	if visibility == "" {
		visibility = PreviewVisibilityPrivate
	}
	switch visibility {
	case PreviewVisibilityPrivate, PreviewVisibilityToken:
	default:
		return PreviewRouteRecord{}, fmt.Errorf("%w: invalid preview visibility %q", ErrInvalidRequest, rec.Visibility)
	}

	token := strings.TrimSpace(rec.Token)
	if visibility == PreviewVisibilityToken && token == "" {
		return PreviewRouteRecord{}, fmt.Errorf("%w: token must not be empty for token visibility", ErrInvalidRequest)
	}

	previewID := strings.TrimSpace(rec.PreviewID)
	if previewID == "" {
		uid, err := uuid.NewV7()
		if err != nil {
			return PreviewRouteRecord{}, fmt.Errorf("generate preview id: %w", err)
		}
		previewID = uid.String()
	} else {
		validID, err := validateRecordKeyID("preview_id", previewID)
		if err != nil {
			return PreviewRouteRecord{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
		}
		previewID = validID
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return PreviewRouteRecord{}, ErrStoreClosed
	}

	createdAt := rec.CreatedAt.UTC()
	if rec.CreatedAt.IsZero() {
		createdAt = s.now().UTC()
	}

	next := PreviewRouteRecord{
		PreviewID:          previewID,
		SandboxID:          sandboxID,
		SandboxInstanceUID: rec.SandboxInstanceUID,
		Port:               rec.Port,
		Visibility:         visibility,
		Token:              token,
		CreatedAt:          createdAt,
	}

	var replacedIDs []string
	for id := range s.previewRoutes {
		existing := s.previewRoutes[id]
		if existing.SandboxID == sandboxID && existing.Port == rec.Port && id != previewID {
			replacedIDs = append(replacedIDs, id)
		}
	}

	if len(replacedIDs) == 0 {
		if err := s.putPreviewRouteSyncLocked(next); err != nil {
			return PreviewRouteRecord{}, fmt.Errorf("persist preview route: %w", err)
		}
	} else {
		payload, err := json.Marshal(next)
		if err != nil {
			return PreviewRouteRecord{}, fmt.Errorf("marshal preview route: %w", err)
		}
		batch := s.db.NewBatch()
		defer func() { _ = batch.Close() }()
		for _, oldID := range replacedIDs {
			if delErr := batch.Delete(previewKey(oldID), nil); delErr != nil {
				return PreviewRouteRecord{}, fmt.Errorf("stage delete superseded preview route %s: %w", oldID, delErr)
			}
		}
		if setErr := batch.Set(previewKey(next.PreviewID), payload, nil); setErr != nil {
			return PreviewRouteRecord{}, fmt.Errorf("stage preview route %s: %w", next.PreviewID, setErr)
		}
		if commitErr := batch.Commit(pebble.Sync); commitErr != nil {
			return PreviewRouteRecord{}, fmt.Errorf("commit preview route batch: %w", commitErr)
		}
		for _, oldID := range replacedIDs {
			delete(s.previewRoutes, oldID)
		}
	}

	s.previewRoutes[next.PreviewID] = next
	return next, nil
}

func (s *Store) GetPreviewRoute(ctx context.Context, sandboxID string, port uint16) (PreviewRouteRecord, error) {
	if err := ctx.Err(); err != nil {
		return PreviewRouteRecord{}, err
	}

	id := strings.TrimSpace(sandboxID)
	if id == "" {
		return PreviewRouteRecord{}, fmt.Errorf("%w: sandbox_id must not be empty", ErrInvalidRequest)
	}
	if port == 0 {
		return PreviewRouteRecord{}, fmt.Errorf("%w: port must be between 1 and 65535", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return PreviewRouteRecord{}, ErrStoreClosed
	}

	var (
		found bool
		best  PreviewRouteRecord
	)
	for prevID := range s.previewRoutes {
		rec := s.previewRoutes[prevID]
		if rec.SandboxID != id || rec.Port != port {
			continue
		}
		if !found || comparePreviewRoutes(rec, best) > 0 {
			best = rec
			found = true
		}
	}
	if !found {
		return PreviewRouteRecord{}, ErrPreviewNotFound
	}
	return best, nil
}

func (s *Store) ListPreviewRoutes(ctx context.Context, sandboxID string) ([]PreviewRouteRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	filterID := strings.TrimSpace(sandboxID)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrStoreClosed
	}

	out := make([]PreviewRouteRecord, 0, len(s.previewRoutes))
	for prevID := range s.previewRoutes {
		rec := s.previewRoutes[prevID]
		if filterID != "" && rec.SandboxID != filterID {
			continue
		}
		out = append(out, rec)
	}
	slices.SortFunc(out, comparePreviewRoutes)
	return out, nil
}

func (s *Store) DeletePreviewRoute(ctx context.Context, previewID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	id := strings.TrimSpace(previewID)
	if id == "" {
		return fmt.Errorf("%w: preview_id must not be empty", ErrInvalidRequest)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}

	if _, ok := s.previewRoutes[id]; !ok {
		return ErrPreviewNotFound
	}
	if err := s.db.Delete(previewKey(id), pebble.Sync); err != nil {
		return fmt.Errorf("delete preview route %s: %w", id, err)
	}
	delete(s.previewRoutes, id)
	return nil
}

func (s *Store) DeletePreviewRoutesBySandbox(ctx context.Context, sandboxID string) (int, error) {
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

	var toDelete []string
	for prevID := range s.previewRoutes {
		if s.previewRoutes[prevID].SandboxID == id {
			toDelete = append(toDelete, prevID)
		}
	}
	if len(toDelete) == 0 {
		return 0, nil
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, prevID := range toDelete {
		if err := batch.Delete(previewKey(prevID), nil); err != nil {
			return 0, fmt.Errorf("stage delete preview route %s: %w", prevID, err)
		}
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		return 0, fmt.Errorf("commit delete preview routes batch: %w", err)
	}

	for _, prevID := range toDelete {
		delete(s.previewRoutes, prevID)
	}
	return len(toDelete), nil
}

func (s *Store) loadAllPreviewRoutesLocked() error {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: previewKeyPrefix,
		UpperBound: prefixUpperBound(previewKeyPrefix),
	})
	if err != nil {
		return err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		id, keyErr := decodePreviewKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return valErr
		}
		var rec PreviewRouteRecord
		if decErr := json.Unmarshal(val, &rec); decErr != nil {
			_ = iter.Close()
			return fmt.Errorf("decode preview route %s: %w", id, decErr)
		}
		if rec.PreviewID == "" {
			rec.PreviewID = id
		}
		s.previewRoutes[rec.PreviewID] = rec
	}
	return iter.Close()
}

func (s *Store) putPreviewRouteSyncLocked(rec PreviewRouteRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal preview route: %w", err)
	}
	return s.db.Set(previewKey(rec.PreviewID), payload, pebble.Sync)
}

func previewKey(id string) []byte {
	out := make([]byte, len(previewKeyPrefix)+len(id))
	copy(out, previewKeyPrefix)
	copy(out[len(previewKeyPrefix):], id)
	return out
}

func decodePreviewKey(key []byte) (string, error) {
	if len(key) <= len(previewKeyPrefix) || !bytes.HasPrefix(key, previewKeyPrefix) {
		return "", fmt.Errorf("invalid compute preview key %q", string(key))
	}
	raw := string(key[len(previewKeyPrefix):])
	id, err := validateRecordKeyID("preview_id", raw)
	if err != nil || id != raw {
		return "", fmt.Errorf("invalid compute preview key id %q", raw)
	}
	return id, nil
}

func validateRecordKeyID(field, raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" {
		return "", errors.New(field + " must not be empty")
	}
	if strings.Contains(id, "\x00") || strings.Contains(id, "/") || strings.Contains(id, "\\") || id == "." || id == ".." {
		return "", fmt.Errorf("invalid %s %q", field, id)
	}
	return id, nil
}

func comparePreviewRoutes(a, b PreviewRouteRecord) int {
	if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Port, b.Port); c != 0 {
		return c
	}
	return cmp.Compare(a.PreviewID, b.PreviewID)
}
