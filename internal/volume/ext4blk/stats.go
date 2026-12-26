package ext4blk

import (
	"sync/atomic"

	"github.com/starsrc/bowl/internal/obs"
)

type DurationSnapshot = obs.DurationSnapshot

type IOStatsSnapshot struct {
	ReadDeltaHitOps        int64
	ReadMetaCacheHitOps    int64
	ReadObjectStoreMissOps int64
	ReadBytes              int64
	ReadErrors             int64
	ReadDuration           DurationSnapshot
	WriteOps               int64
	WriteBytes             int64
	WriteErrors            int64
	CoWFaults              int64
	WriteDuration          DurationSnapshot
}

type IOStats struct {
	readDeltaHitOps        atomic.Int64
	readMetaCacheHitOps    atomic.Int64
	readObjectStoreMissOps atomic.Int64
	readBytes              atomic.Int64
	readErrors             atomic.Int64
	readDur                obs.DurationHistogram
	writeOps               atomic.Int64
	writeBytes             atomic.Int64
	writeErrors            atomic.Int64
	cowFaults              atomic.Int64
	writeDur               obs.DurationHistogram
}

func (s *IOStats) Snapshot() IOStatsSnapshot {
	if s == nil {
		return IOStatsSnapshot{}
	}
	return IOStatsSnapshot{
		ReadDeltaHitOps:        s.readDeltaHitOps.Load(),
		ReadMetaCacheHitOps:    s.readMetaCacheHitOps.Load(),
		ReadObjectStoreMissOps: s.readObjectStoreMissOps.Load(),
		ReadBytes:              s.readBytes.Load(),
		ReadErrors:             s.readErrors.Load(),
		ReadDuration:           s.readDur.Snapshot(),
		WriteOps:               s.writeOps.Load(),
		WriteBytes:             s.writeBytes.Load(),
		WriteErrors:            s.writeErrors.Load(),
		CoWFaults:              s.cowFaults.Load(),
		WriteDuration:          s.writeDur.Snapshot(),
	}
}
