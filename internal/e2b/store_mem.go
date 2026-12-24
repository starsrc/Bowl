package e2b

import (
	"context"
	"sort"
	"sync"
	"time"
)

type MemoryStore struct {
	mu      sync.RWMutex
	records map[string]SandboxRecord
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		records: make(map[string]SandboxRecord),
	}
}

func (s *MemoryStore) Upsert(_ context.Context, rec SandboxRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := rec
	copied.Metadata = cloneStringMap(rec.Metadata)
	s.records[rec.SandboxID] = copied
	return nil
}

func (s *MemoryStore) Get(_ context.Context, sandboxID string) (SandboxRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[sandboxID]
	if !ok {
		return SandboxRecord{}, ErrNotFound
	}
	rec.Metadata = cloneStringMap(rec.Metadata)
	return rec, nil
}

func (s *MemoryStore) List(_ context.Context) ([]SandboxRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]SandboxRecord, 0, len(s.records))
	for _, rec := range s.records {
		copied := rec
		copied.Metadata = cloneStringMap(rec.Metadata)
		out = append(out, copied)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].SandboxID < out[j].SandboxID
	})
	return out, nil
}

func (s *MemoryStore) UpdateExpiry(_ context.Context, sandboxID string, expiresAt time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[sandboxID]
	if !ok {
		return false, nil
	}
	rec.ExpiresAt = expiresAt
	s.records[sandboxID] = rec
	return true, nil
}

func (s *MemoryStore) ListExpired(_ context.Context, now time.Time) ([]SandboxRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	nowNs := now.UnixNano()
	out := make([]SandboxRecord, 0)
	for _, rec := range s.records {
		if rec.ExpiresAt.UnixNano() <= nowNs {
			copied := rec
			copied.Metadata = cloneStringMap(rec.Metadata)
			out = append(out, copied)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].ExpiresAt.Equal(out[j].ExpiresAt) {
			return out[i].ExpiresAt.Before(out[j].ExpiresAt)
		}
		return out[i].SandboxID < out[j].SandboxID
	})
	return out, nil
}

func (s *MemoryStore) Delete(_ context.Context, sandboxID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[sandboxID]; !ok {
		return false, nil
	}
	delete(s.records, sandboxID)
	return true, nil
}
