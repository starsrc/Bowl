package disk

import (
	"bytes"
	"crypto/rand"
	"sync"
	"time"

	"github.com/google/uuid"
)

type monotonicUUIDv7Generator struct {
	mu      sync.Mutex
	lastMs  uint64
	lastSeq uint16
	nowMs   func() int64
}

var defaultUUIDv7Gen = &monotonicUUIDv7Generator{
	nowMs: func() int64 {
		return time.Now().UnixMilli()
	},
}

func NextMonotonicUUIDv7() (uuid.UUID, error) {
	return defaultUUIDv7Gen.next()
}

func nextMonotonicUUIDv7() (uuid.UUID, error) {
	return defaultUUIDv7Gen.next()
}

func (g *monotonicUUIDv7Generator) next() (uuid.UUID, error) {
	var randBuf [8]byte
	if _, err := rand.Read(randBuf[:]); err != nil {
		return uuid.Nil, err
	}

	g.mu.Lock()
	nowMs := uint64(max(g.nowMs(), 1))
	if nowMs > g.lastMs {
		g.lastMs = nowMs
		g.lastSeq = 0
	} else {
		g.lastSeq++
		if g.lastSeq > 0x0fff {
			g.lastMs++
			g.lastSeq = 0
		}
	}
	curMs := g.lastMs
	curSeq := g.lastSeq
	g.mu.Unlock()

	var u uuid.UUID
	u[0] = byte(curMs >> 40)
	u[1] = byte(curMs >> 32)
	u[2] = byte(curMs >> 24)
	u[3] = byte(curMs >> 16)
	u[4] = byte(curMs >> 8)
	u[5] = byte(curMs)
	u[6] = 0x70 | byte((curSeq>>8)&0x0f)
	u[7] = byte(curSeq & 0xff)
	u[8] = 0x80 | (randBuf[0] & 0x3f)
	copy(u[9:16], randBuf[1:8])
	return u, nil
}

func compareUUID(a, b uuid.UUID) int {
	return bytes.Compare(a[:], b[:])
}
