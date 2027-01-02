package sandbox

import (
	"context"
	"sync"
	"time"

	"github.com/starsrc/bowl/pkg/obs"
)

const (
	defaultMetricsInterval  = 5 * time.Second
	defaultMetricsRetention = 720
	metricsRPCTimeout       = 100 * time.Millisecond
	maxMetricsBatchIDs      = 100
)

type MetricPoint struct {
	TimestampUnix int64   `json:"timestampUnix"`
	Timestamp     string  `json:"timestamp"`
	CPUCount      int32   `json:"cpuCount"`
	CPUUsedPct    float32 `json:"cpuUsedPct"`
	MemUsed       int64   `json:"memUsed"`
	MemTotal      int64   `json:"memTotal"`
	MemCache      int64   `json:"memCache"`
	DiskUsed      int64   `json:"diskUsed"`
	DiskTotal     int64   `json:"diskTotal"`
	HostMemRSS    int64   `json:"hostMemRss,omitempty"`
	CoWDeltaBytes int64   `json:"cowDeltaBytes,omitempty"`
	GuestOOMKills uint64  `json:"guestOomKills,omitempty"`
}

type metricRing struct {
	mu    sync.RWMutex
	buf   []MetricPoint
	head  int
	count int
}

func newMetricRing(capacity int) *metricRing {
	return &metricRing{buf: make([]MetricPoint, capacity)}
}

func (r *metricRing) push(pt MetricPoint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count < len(r.buf) {
		r.buf[(r.head+r.count)%len(r.buf)] = pt
		r.count++
		return
	}
	r.buf[r.head] = pt
	r.head = (r.head + 1) % len(r.buf)
}

func (r *metricRing) queryRange(start, end time.Time) []MetricPoint {
	r.mu.RLock()
	defer r.mu.RUnlock()

	hasStart := !start.IsZero()
	hasEnd := !end.IsZero()
	startUnix := start.Unix()
	endUnix := end.Unix()

	out := make([]MetricPoint, 0, r.count)
	for i := range r.count {
		pt := r.buf[(r.head+i)%len(r.buf)]
		if hasStart && pt.TimestampUnix < startUnix {
			continue
		}
		if hasEnd && pt.TimestampUnix > endUnix {
			continue
		}
		out = append(out, pt)
	}
	return out
}

func (r *metricRing) latest() (MetricPoint, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.count == 0 {
		return MetricPoint{}, false
	}
	return r.buf[(r.head+r.count-1)%len(r.buf)], true
}

func (s *Store) metricsLoop(ctx context.Context) {
	defer s.bgWG.Done()
	ticker := time.NewTicker(s.opts.MetricsInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.RLock()
			handles := make([]*sandboxHandle, 0, len(s.active))
			for id, h := range s.active {
				if _, transitioning := s.transitions[id]; transitioning {
					continue
				}
				handles = append(handles, h)
			}
			s.mu.RUnlock()

			var wg sync.WaitGroup
			for _, h := range handles {
				wg.Add(1)
				go func(h *sandboxHandle) {
					defer wg.Done()
					mCtx, cancel := context.WithTimeout(ctx, metricsRPCTimeout)
					defer cancel()
					gm, err := h.agentClient.Metrics(mCtx)
					if err != nil {
						return
					}
					hostMem, _ := h.cg.memoryCurrent()
					cowDelta, _ := h.cowDisk.DeltaUsageBytes()
					now := time.Now().UTC()
					h.ring.push(MetricPoint{
						TimestampUnix: now.Unix(),
						Timestamp:     now.Format(time.RFC3339),
						CPUCount:      gm.CPUCount,
						CPUUsedPct:    gm.CPUUsedPct,
						MemUsed:       gm.MemUsed,
						MemTotal:      gm.MemTotal,
						MemCache:      gm.MemCache,
						DiskUsed:      gm.DiskUsed,
						DiskTotal:     gm.DiskTotal,
						HostMemRSS:    hostMem,
						CoWDeltaBytes: cowDelta,
						GuestOOMKills: gm.GuestOOMKills,
					})
				}(h)
			}
			wg.Wait()
		}
	}
}

func (s *Store) MetricsRange(id string, start, end time.Time) ([]MetricPoint, error) {
	s.mu.RLock()
	ring, ok := s.rings[id]
	s.mu.RUnlock()
	if !ok {
		return nil, ErrNotFound
	}
	return ring.queryRange(start, end), nil
}

func (s *Store) MetricsLatestBatch(ids []string) map[string]MetricPoint {
	if len(ids) > maxMetricsBatchIDs {
		ids = ids[:maxMetricsBatchIDs]
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]MetricPoint, len(ids))
	for _, id := range ids {
		if ring, ok := s.rings[id]; ok {
			if pt, ok := ring.latest(); ok {
				out[id] = pt
			}
		}
	}
	return out
}

func (s *Store) WriteMetrics(w *obs.TextWriter) {
	s.mu.RLock()
	activeCount := len(s.active)
	var totalCPU float64
	var totalMemUsed, totalHostRSS, totalCoWDelta int64
	for _, h := range s.active {
		if pt, ok := h.ring.latest(); ok {
			totalCPU += float64(pt.CPUUsedPct)
			totalMemUsed += pt.MemUsed
			totalHostRSS += pt.HostMemRSS
			totalCoWDelta += pt.CoWDeltaBytes
		}
	}
	s.mu.RUnlock()

	w.WriteHeader("bowl_sandbox_active", "gauge", "Current number of active running sandboxes.")
	w.WriteSample("bowl_sandbox_active", nil, float64(activeCount))

	w.WriteHeader("bowl_sandbox_cpu_used_pct_total", "gauge", "Aggregate guest CPU utilization percent across active sandboxes.")
	w.WriteSample("bowl_sandbox_cpu_used_pct_total", nil, totalCPU)

	w.WriteHeader("bowl_sandbox_mem_used_bytes_total", "gauge", "Aggregate guest memory used bytes across active sandboxes.")
	w.WriteSample("bowl_sandbox_mem_used_bytes_total", nil, float64(totalMemUsed))

	w.WriteHeader("bowl_sandbox_host_mem_rss_bytes_total", "gauge", "Aggregate host cgroup memory bytes across active sandboxes.")
	w.WriteSample("bowl_sandbox_host_mem_rss_bytes_total", nil, float64(totalHostRSS))

	w.WriteHeader("bowl_sandbox_cow_delta_bytes_total", "gauge", "Aggregate CoW delta disk usage bytes across active sandboxes.")
	w.WriteSample("bowl_sandbox_cow_delta_bytes_total", nil, float64(totalCoWDelta))
}
