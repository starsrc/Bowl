package objectstore

import (
	"sync/atomic"

	"github.com/starsrc/bowl/internal/obs"
)

type DurationSnapshot = obs.DurationSnapshot

type Stats struct {
	PutOps        int64
	PutErrors     int64
	PutBytes      int64
	PutDuration   DurationSnapshot
	ReadAtOps     int64
	ReadAtErrors  int64
	ReadAtBytes   int64
	ReadAtDur     DurationSnapshot
	ReadBatchOps  int64
	ReadBatchErrs int64
	ReadBatchByte int64
	ReadBatchDur  DurationSnapshot
	DeleteOps     int64
	DeleteErrors  int64
}

type StatsProvider interface {
	Stats() Stats
}

type storeStats struct {
	putOps        atomic.Int64
	putErrors     atomic.Int64
	putBytes      atomic.Int64
	putDur        obs.DurationHistogram
	readAtOps     atomic.Int64
	readAtErrors  atomic.Int64
	readAtBytes   atomic.Int64
	readAtDur     obs.DurationHistogram
	readBatchOps  atomic.Int64
	readBatchErrs atomic.Int64
	readBatchByte atomic.Int64
	readBatchDur  obs.DurationHistogram
	deleteOps     atomic.Int64
	deleteErrors  atomic.Int64
}

func (st *storeStats) snapshot() Stats {
	return Stats{
		PutOps:        st.putOps.Load(),
		PutErrors:     st.putErrors.Load(),
		PutBytes:      st.putBytes.Load(),
		PutDuration:   st.putDur.Snapshot(),
		ReadAtOps:     st.readAtOps.Load(),
		ReadAtErrors:  st.readAtErrors.Load(),
		ReadAtBytes:   st.readAtBytes.Load(),
		ReadAtDur:     st.readAtDur.Snapshot(),
		ReadBatchOps:  st.readBatchOps.Load(),
		ReadBatchErrs: st.readBatchErrs.Load(),
		ReadBatchByte: st.readBatchByte.Load(),
		ReadBatchDur:  st.readBatchDur.Snapshot(),
		DeleteOps:     st.deleteOps.Load(),
		DeleteErrors:  st.deleteErrors.Load(),
	}
}
