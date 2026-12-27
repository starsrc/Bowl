package vhostblk

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type slowIOLogRecord struct {
	Level      string `json:"level"`
	Msg        string `json:"msg"`
	Op         string `json:"op"`
	DurationMS *int64 `json:"duration_ms"`
}

func execVirtQueueReq(t testing.TB, q *virtQueue, req parsedBlkReq, wantStatus uint8) {
	t.Helper()
	status := []byte{0xff}
	req.statusByte = status
	q.executeRequest(&req, nil)
	if status[0] != wantStatus {
		t.Fatalf("executeRequest(type=%d) status = %d, want %d", req.header.reqType, status[0], wantStatus)
	}
}

func TestDriverStatsAndVirtQueueMetrics(t *testing.T) {
	t.Parallel()

	t.Run("initial_zero_stats", func(t *testing.T) {
		t.Parallel()
		drv := NewDriver()
		if got, want := drv.Stats(), (Stats{}); got != want {
			t.Errorf("initial drv.Stats() = %+v, want %+v", got, want)
		}
	})

	t.Run("virtqueue_metrics_via_driver_session", func(t *testing.T) {
		t.Parallel()
		drv := NewDriver(WithNumQueues(3), WithMaxQueueSize(64))
		backend := newFakeBlockBackend(64*1024, 512, false, "obs-disk")
		sess := newSession(nil, backend, drv.cfg, drv.ioSem, &drv.stats)
		t.Cleanup(sess.close)
		q := sess.queues[2]

		var discardPayload [virtioBlkDiscardSegSize]byte
		binary.LittleEndian.PutUint64(discardPayload[0:8], 0)
		binary.LittleEndian.PutUint32(discardPayload[8:12], 8)
		binary.LittleEndian.PutUint32(discardPayload[12:16], 0)

		reqs := []struct {
			name       string
			req        parsedBlkReq
			wantStatus uint8
		}{
			{
				name: "write",
				req: parsedBlkReq{
					head:       1,
					header:     virtioBlkReqHeader{reqType: virtioBlkTOut, sector: 0},
					readChunks: [][]byte{bytes.Repeat([]byte{0xab}, 4096)},
				},
				wantStatus: virtioBlkSOK,
			},
			{
				name: "read",
				req: parsedBlkReq{
					head:        2,
					header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: 0},
					writeChunks: [][]byte{make([]byte, 4096)},
				},
				wantStatus: virtioBlkSOK,
			},
			{
				name: "oob_read",
				req: parsedBlkReq{
					head:        3,
					header:      virtioBlkReqHeader{reqType: virtioBlkTIn, sector: 999999},
					writeChunks: [][]byte{make([]byte, 4096)},
				},
				wantStatus: virtioBlkSIOErr,
			},
			{
				name: "flush",
				req: parsedBlkReq{
					head:   4,
					header: virtioBlkReqHeader{reqType: virtioBlkTFlush},
				},
				wantStatus: virtioBlkSOK,
			},
			{
				name: "discard",
				req: parsedBlkReq{
					head:       5,
					header:     virtioBlkReqHeader{reqType: virtioBlkTDiscard},
					readChunks: [][]byte{discardPayload[:]},
				},
				wantStatus: virtioBlkSOK,
			},
		}
		for _, tc := range reqs {
			execVirtQueueReq(t, q, tc.req, tc.wantStatus)
		}

		snap := drv.Stats()
		if snap.WriteOps != 1 || snap.WriteErrors != 0 || snap.WriteBytes != 4096 || snap.WriteDuration.Count != 1 {
			t.Errorf("write stats = (ops=%d, errs=%d, bytes=%d, durCount=%d), want (1, 0, 4096, 1)",
				snap.WriteOps, snap.WriteErrors, snap.WriteBytes, snap.WriteDuration.Count)
		}
		if snap.ReadOps != 2 || snap.ReadErrors != 1 || snap.ReadBytes != 4096 || snap.ReadDuration.Count != 2 {
			t.Errorf("read stats = (ops=%d, errs=%d, bytes=%d, durCount=%d), want (2, 1, 4096, 2)",
				snap.ReadOps, snap.ReadErrors, snap.ReadBytes, snap.ReadDuration.Count)
		}
		if snap.FlushOps != 1 || snap.FlushErrors != 0 || snap.FlushDuration.Count != 1 {
			t.Errorf("flush stats = (ops=%d, errs=%d, durCount=%d), want (1, 0, 1)",
				snap.FlushOps, snap.FlushErrors, snap.FlushDuration.Count)
		}
		if snap.DiscardOps != 1 || snap.DiscardErrors != 0 {
			t.Errorf("discard stats = (ops=%d, errs=%d), want (1, 0)", snap.DiscardOps, snap.DiscardErrors)
		}
		if snap.Inflight != 0 {
			t.Errorf("inflight = %d, want 0", snap.Inflight)
		}
	})

	t.Run("slow_io_warning_log", func(t *testing.T) {
		t.Parallel()
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		drv := NewDriver(WithLogger(logger), WithSlowBlockThreshold(500*time.Microsecond))
		backend := &spyBlockBackend{
			fakeBlockBackend: newFakeBlockBackend(64*1024, 512, false, "slow-disk"),
			onFlush: func() {
				time.Sleep(2 * time.Millisecond)
			},
		}
		sess := newSession(nil, backend, drv.cfg, drv.ioSem, &drv.stats)
		t.Cleanup(sess.close)

		execVirtQueueReq(t, sess.queues[0], parsedBlkReq{
			head:   1,
			header: virtioBlkReqHeader{reqType: virtioBlkTFlush},
		}, virtioBlkSOK)

		dec := json.NewDecoder(&logBuf)
		var count int
		var foundSlow bool
		for {
			var rec slowIOLogRecord
			err := dec.Decode(&rec)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("decode JSON log record %d: %v", count, err)
			}
			count++
			if rec.Msg == "vhostblk.slow_io" && rec.Level == "WARN" {
				foundSlow = true
				if rec.Op != "flush" {
					t.Errorf("slow_io log op = %q, want %q", rec.Op, "flush")
				}
				if rec.DurationMS == nil {
					t.Errorf("slow_io log missing duration_ms field")
				}
			}
		}
		if count == 0 || !foundSlow {
			t.Errorf("decoded %d log records (foundSlow=%v), want at least 1 vhostblk.slow_io WARN record; raw=%q",
				count, foundSlow, logBuf.String())
		}
	})
}
