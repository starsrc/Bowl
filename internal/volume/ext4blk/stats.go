package ext4blk

import (
	"errors"
	"io"
	"sync/atomic"
	"time"

	"github.com/starsrc/bowl/internal/obs"
)

type IOStats struct {
	ReadDeltaHitOps        int64
	ReadMetaCacheHitOps    int64
	ReadObjectStoreMissOps int64
	ReadBytes              int64
	ReadErrors             int64
	ReadDuration           obs.DurationSnapshot
	WriteOps               int64
	WriteBytes             int64
	WriteErrors            int64
	CoWFaults              int64
	WriteDuration          obs.DurationSnapshot
}

type ioStats struct {
	readDeltaHitOps        atomic.Int64
	readMetaCacheHitOps    atomic.Int64
	readObjectStoreMissOps atomic.Int64
	readBytes              atomic.Int64
	readErrors             atomic.Int64
	readDuration           obs.DurationHistogram
	writeOps               atomic.Int64
	writeBytes             atomic.Int64
	writeErrors            atomic.Int64
	cowFaults              atomic.Int64
	writeDuration          obs.DurationHistogram
}

func (s *ioStats) snapshot() IOStats {
	if s == nil {
		return IOStats{}
	}
	return IOStats{
		ReadDeltaHitOps:        s.readDeltaHitOps.Load(),
		ReadMetaCacheHitOps:    s.readMetaCacheHitOps.Load(),
		ReadObjectStoreMissOps: s.readObjectStoreMissOps.Load(),
		ReadBytes:              s.readBytes.Load(),
		ReadErrors:             s.readErrors.Load(),
		ReadDuration:           s.readDuration.Snapshot(),
		WriteOps:               s.writeOps.Load(),
		WriteBytes:             s.writeBytes.Load(),
		WriteErrors:            s.writeErrors.Load(),
		CoWFaults:              s.cowFaults.Load(),
		WriteDuration:          s.writeDuration.Snapshot(),
	}
}

func (s *ioStats) addDeltaHit() {
	if s != nil {
		s.readDeltaHitOps.Add(1)
	}
}

func (s *ioStats) addMetaCacheHit() {
	if s != nil {
		s.readMetaCacheHitOps.Add(1)
	}
}

func (s *ioStats) addObjectStoreMiss(n int64) {
	if s != nil && n > 0 {
		s.readObjectStoreMissOps.Add(n)
	}
}

func (s *ioStats) addCoWFault() {
	if s != nil {
		s.cowFaults.Add(1)
	}
}

func (s *ioStats) addReadError() {
	if s != nil {
		s.readErrors.Add(1)
	}
}

func (s *ioStats) recordRead(n int, err error, elapsed time.Duration) {
	if s == nil {
		return
	}
	if n > 0 {
		s.readBytes.Add(int64(n))
	}
	if err != nil && !errors.Is(err, io.EOF) {
		s.readErrors.Add(1)
		return
	}
	s.readDuration.Observe(elapsed)
}

func (s *ioStats) recordWrite(n int, err error, elapsed time.Duration) {
	if s == nil {
		return
	}
	if n > 0 {
		s.writeBytes.Add(int64(n))
	}
	if err != nil {
		s.writeErrors.Add(1)
		return
	}
	s.writeOps.Add(1)
	s.writeDuration.Observe(elapsed)
}
