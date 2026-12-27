package egress

import (
	"sync/atomic"
	"time"

	"github.com/starsrc/bowl/internal/obs"
)

type Stats struct {
	RequestsAllow int64
	RequestsDeny  int64
	BytesSent     int64
	BytesReceived int64
	AuditErrors   int64
	AuditDuration obs.DurationSnapshot
}

type managerStats struct {
	requestsAllow atomic.Int64
	requestsDeny  atomic.Int64
	bytesSent     atomic.Int64
	bytesReceived atomic.Int64
	auditErrors   atomic.Int64
	auditDuration obs.DurationHistogram
}

func (s *managerStats) recordRequest(decision Action, bytesSent, bytesReceived int64) {
	if s == nil {
		return
	}
	switch decision {
	case ActionAllow:
		s.requestsAllow.Add(1)
	case ActionDeny:
		s.requestsDeny.Add(1)
	}
	if bytesSent > 0 {
		s.bytesSent.Add(bytesSent)
	}
	if bytesReceived > 0 {
		s.bytesReceived.Add(bytesReceived)
	}
}

func (s *managerStats) recordAudit(elapsed time.Duration, err error) {
	if s == nil {
		return
	}
	s.auditDuration.Observe(elapsed)
	if err != nil {
		s.auditErrors.Add(1)
	}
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
		AuditDuration: s.auditDuration.Snapshot(),
	}
}
