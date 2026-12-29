package objectstore

import (
	"sync/atomic"

	"github.com/starsrc/bowl/internal/obs"
)

type DurationSnapshot = obs.DurationSnapshot

type Stats struct {
	PutOps       int64
	PutErrors    int64
	PutBytes     int64
	PutDuration  DurationSnapshot
	ReadAtOps    int64
	ReadAtErrors int64
	ReadAtBytes  int64
	ReadAtDur    DurationSnapshot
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

func (st *storeStats) snapshot() Stats {
	return Stats{
		PutOps:       st.putOps.Load(),
		PutErrors:    st.putErrors.Load(),
		PutBytes:     st.putBytes.Load(),
		PutDuration:  st.putDur.Snapshot(),
		ReadAtOps:    st.readAtOps.Load(),
		ReadAtErrors: st.readAtErrors.Load(),
		ReadAtBytes:  st.readAtBytes.Load(),
		ReadAtDur:    st.readAtDur.Snapshot(),
		DeleteOps:    st.deleteOps.Load(),
		DeleteErrors: st.deleteErrors.Load(),
	}
}
