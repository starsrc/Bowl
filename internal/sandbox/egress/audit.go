package egress

import (
	"context"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	DefaultMaxMemoryAuditEvents = 10_000
	defaultAuditLimit           = 100
)

type AuditEvent struct {
	ID             int64
	SandboxID      string
	PolicyID       PolicyID
	Protocol       string
	Method         string
	Host           string
	Port           int
	ResolvedIP     string
	Path           string
	Decision       Action
	Reason         string
	StatusCode     int
	SecretInjected bool
	SecretIDs      []SecretID
	BytesSent      int64
	BytesReceived  int64
	DurationMs     int64
	CreatedAt      time.Time
}

type AuditFilter struct {
	SandboxID string
	Decision  Action
	Limit     int
	Offset    int
}

type AuditSink interface {
	Record(ctx context.Context, ev AuditEvent) error
}

type MemoryAuditSink struct {
	mu        sync.Mutex
	nextID    int64
	maxEvents int
	events    []AuditEvent
	head      int
}

func NewMemoryAuditSink() *MemoryAuditSink {
	return NewMemoryAuditSinkWithLimit(DefaultMaxMemoryAuditEvents)
}

func NewMemoryAuditSinkWithLimit(maxEvents int) *MemoryAuditSink {
	if maxEvents <= 0 {
		maxEvents = DefaultMaxMemoryAuditEvents
	}
	return &MemoryAuditSink{
		maxEvents: maxEvents,
	}
}

func (m *MemoryAuditSink) Record(_ context.Context, ev AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.maxEvents <= 0 {
		m.maxEvents = DefaultMaxMemoryAuditEvents
	}
	m.nextID++
	ev.ID = m.nextID
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	ev.SecretIDs = slices.Clone(ev.SecretIDs)
	if len(m.events) < m.maxEvents {
		m.events = append(m.events, ev)
		return nil
	}
	m.events[m.head] = ev
	m.head = (m.head + 1) % m.maxEvents
	return nil
}

func (m *MemoryAuditSink) List(filter AuditFilter) []AuditEvent {
	m.mu.Lock()
	defer m.mu.Unlock()

	offset := max(filter.Offset, 0)
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultAuditLimit
	}

	n := len(m.events)
	out := make([]AuditEvent, 0, min(limit, n))
	skipped := 0
	for i := n - 1; i >= 0 && len(out) < limit; i-- {
		ev := m.events[(m.head+i)%n]
		if filter.SandboxID != "" && ev.SandboxID != filter.SandboxID {
			continue
		}
		if filter.Decision != "" && ev.Decision != filter.Decision {
			continue
		}
		if skipped < offset {
			skipped++
			continue
		}
		ev.SecretIDs = slices.Clone(ev.SecretIDs)
		out = append(out, ev)
	}
	return out
}

func RedactAuditEvent(ev AuditEvent, secretValues []string) AuditEvent {
	if ev.Path != "" {
		ev.Path, _, _ = strings.Cut(ev.Path, "?")
		if u, err := url.Parse(ev.Path); err == nil && u.Path != "" {
			ev.Path = u.Path
		}
	}
	for _, val := range secretValues {
		if val == "" {
			continue
		}
		ev.Path = strings.ReplaceAll(ev.Path, val, "[REDACTED]")
		ev.Reason = strings.ReplaceAll(ev.Reason, val, "[REDACTED]")
		ev.Host = strings.ReplaceAll(ev.Host, val, "[REDACTED]")
	}
	return ev
}
