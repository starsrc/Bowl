package objectstore

import (
	"sync/atomic"

	"github.com/starsrc/bowl/internal/obs"
)

type Stats struct {
	PutOps       int64
	PutErrors    int64
	PutBytes     int64
	PutDuration  obs.DurationSnapshot
	ReadAtOps    int64
	ReadAtErrors int64
	ReadAtBytes  int64
	ReadAtDur    obs.DurationSnapshot
	DeleteOps    int64
	DeleteErrors int64
}

type storeStats struct {
	putOps       atomic.Int64
	putErrors    atomic.Int64
	putBytes     atomic.Int64
	putDur       obs.DurationHistogram
	readAtOps    atomic.Int64
	readAtErrors atomic.Int64
	readAtBytes  atomic.Int64
	readAtDur    obs.DurationHistogram
	deleteOps    atomic.Int64
	deleteErrors atomic.Int64
}

func (s *Store) Stats() Stats {
	return Stats{
		PutOps:       s.stats.putOps.Load(),
		PutErrors:    s.stats.putErrors.Load(),
		PutBytes:     s.stats.putBytes.Load(),
		PutDuration:  s.stats.putDur.Snapshot(),
		ReadAtOps:    s.stats.readAtOps.Load(),
		ReadAtErrors: s.stats.readAtErrors.Load(),
		ReadAtBytes:  s.stats.readAtBytes.Load(),
		ReadAtDur:    s.stats.readAtDur.Snapshot(),
		DeleteOps:    s.stats.deleteOps.Load(),
		DeleteErrors: s.stats.deleteErrors.Load(),
	}
}
