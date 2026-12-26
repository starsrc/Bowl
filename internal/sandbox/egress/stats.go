package egress

import (
	"sync/atomic"

	"github.com/starsrc/bowl/internal/obs"
)

type DurationSnapshot = obs.DurationSnapshot

type Stats struct {
	RequestsAllow int64
	RequestsDeny  int64
	BytesSent     int64
	BytesReceived int64
	AuditErrors   int64
	AuditDuration DurationSnapshot
}

type StatsProvider interface {
	Stats() Stats
}

type managerStats struct {
	requestsAllow atomic.Int64
	requestsDeny  atomic.Int64
	bytesSent     atomic.Int64
	bytesReceived atomic.Int64
	auditErrors   atomic.Int64
	auditDur      obs.DurationHistogram
}

func (s *managerStats) snapshot() Stats {
	if s == nil {
		return Stats{}
	}
	return Stats{
		RequestsAllow: s.requestsAllow.Load(),
		RequestsDeny:  s.requestsDeny.Load(),
		BytesSent:     s.bytesSent.Load(),
		BytesReceived: s.bytesReceived.Load(),
		AuditErrors:   s.auditErrors.Load(),
		AuditDuration: s.auditDur.Snapshot(),
	}
}
