package vhostblk

import (
	"sync/atomic"
	"time"

	"github.com/starsrc/bowl/internal/obs"
)

type Stats struct {
	ReadOps      int64
	ReadErrors   int64
	ReadBytes    int64
	ReadDuration obs.DurationSnapshot

	WriteOps      int64
	WriteErrors   int64
	WriteBytes    int64
	WriteDuration obs.DurationSnapshot

	FlushOps      int64
	FlushErrors   int64
	FlushDuration obs.DurationSnapshot

	DiscardOps    int64
	DiscardErrors int64

	Inflight int64
}

type driverStats struct {
	readOps    atomic.Int64
	readErrors atomic.Int64
	readBytes  atomic.Int64
	readDur    obs.DurationHistogram

	writeOps    atomic.Int64
	writeErrors atomic.Int64
	writeBytes  atomic.Int64
	writeDur    obs.DurationHistogram

	flushOps    atomic.Int64
	flushErrors atomic.Int64
	flushDur    obs.DurationHistogram

	discardOps    atomic.Int64
	discardErrors atomic.Int64

	inflight atomic.Int64
}

func (s *driverStats) incInflight() {
	if s != nil {
		s.inflight.Add(1)
	}
}

func (s *driverStats) decInflight() {
	if s != nil {
		s.inflight.Add(-1)
	}
}

func (s *driverStats) record(reqType uint32, ioBytes int64, isErr bool, elapsed time.Duration) {
	if s == nil {
		return
	}
	switch reqType {
	case virtioBlkTIn:
		s.readOps.Add(1)
		if isErr {
			s.readErrors.Add(1)
		} else if ioBytes > 0 {
			s.readBytes.Add(ioBytes)
		}
		s.readDur.Observe(elapsed)
	case virtioBlkTOut:
		s.writeOps.Add(1)
		if isErr {
			s.writeErrors.Add(1)
		} else if ioBytes > 0 {
			s.writeBytes.Add(ioBytes)
		}
		s.writeDur.Observe(elapsed)
	case virtioBlkTFlush:
		s.flushOps.Add(1)
		if isErr {
			s.flushErrors.Add(1)
		}
		s.flushDur.Observe(elapsed)
	case virtioBlkTDiscard:
		s.discardOps.Add(1)
		if isErr {
			s.discardErrors.Add(1)
		}
	}
}

func (s *driverStats) snapshot() Stats {
	if s == nil {
		return Stats{}
	}
	return Stats{
		ReadOps:       s.readOps.Load(),
		ReadErrors:    s.readErrors.Load(),
		ReadBytes:     s.readBytes.Load(),
		ReadDuration:  s.readDur.Snapshot(),
		WriteOps:      s.writeOps.Load(),
		WriteErrors:   s.writeErrors.Load(),
		WriteBytes:    s.writeBytes.Load(),
		WriteDuration: s.writeDur.Snapshot(),
		FlushOps:      s.flushOps.Load(),
		FlushErrors:   s.flushErrors.Load(),
		FlushDuration: s.flushDur.Snapshot(),
		DiscardOps:    s.discardOps.Load(),
		DiscardErrors: s.discardErrors.Load(),
		Inflight:      s.inflight.Load(),
	}
}
