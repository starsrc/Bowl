package obs

import (
	"bytes"
	"io"
	"math"
	"net/http"
	"runtime/metrics"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var defaultDurationBucketBoundsNs = [...]int64{
	100_000,
	500_000,
	1_000_000,
	5_000_000,
	10_000_000,
	25_000_000,
	50_000_000,
	100_000_000,
	250_000_000,
	500_000_000,
	1_000_000_000,
	2_500_000_000,
	5_000_000_000,
	10_000_000_000,
}

type DurationSnapshot struct {
	Buckets    [len(defaultDurationBucketBoundsNs) + 1]uint64
	Count      uint64
	SumSeconds float64
}

type DurationHistogram struct {
	buckets [len(defaultDurationBucketBoundsNs) + 1]atomic.Uint64
	count   atomic.Uint64
	sumNs   atomic.Uint64
}

func (h *DurationHistogram) Observe(d time.Duration) {
	ns := max(d.Nanoseconds(), 0)
	idx := len(defaultDurationBucketBoundsNs)
	for i, b := range defaultDurationBucketBoundsNs {
		if ns <= b {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	h.count.Add(1)
	h.sumNs.Add(uint64(ns))
}

func (h *DurationHistogram) Snapshot() DurationSnapshot {
	var out DurationSnapshot
	for i := range h.buckets {
		out.Buckets[i] = h.buckets[i].Load()
	}
	out.Count = h.count.Load()
	out.SumSeconds = float64(h.sumNs.Load()) / float64(time.Second)
	return out
}

type Label struct {
	Name  string
	Value string
}

type TextWriter struct {
	buf     bytes.Buffer
	headers map[string]struct{}
}

func NewTextWriter() *TextWriter {
	return &TextWriter{headers: make(map[string]struct{})}
}

func (w *TextWriter) WriteHeader(name, metricType, help string) {
	if _, exists := w.headers[name]; exists {
		return
	}
	w.headers[name] = struct{}{}
	w.buf.WriteString("# HELP ")
	w.buf.WriteString(name)
	w.buf.WriteByte(' ')
	for i := 0; i < len(help); i++ {
		switch help[i] {
		case '\\':
			w.buf.WriteString(`\\`)
		case '\n':
			w.buf.WriteString(`\n`)
		default:
			w.buf.WriteByte(help[i])
		}
	}
	w.buf.WriteByte('\n')
	w.buf.WriteString("# TYPE ")
	w.buf.WriteString(name)
	w.buf.WriteByte(' ')
	w.buf.WriteString(metricType)
	w.buf.WriteByte('\n')
}

func (w *TextWriter) WriteSample(name string, labels []Label, value float64) {
	w.buf.WriteString(name)
	if len(labels) > 0 {
		w.buf.WriteByte('{')
		for i, l := range labels {
			if i > 0 {
				w.buf.WriteByte(',')
			}
			w.buf.WriteString(l.Name)
			w.buf.WriteString(`="`)
			for j := 0; j < len(l.Value); j++ {
				switch l.Value[j] {
				case '\\':
					w.buf.WriteString(`\\`)
				case '"':
					w.buf.WriteString(`\"`)
				case '\n':
					w.buf.WriteString(`\n`)
				default:
					w.buf.WriteByte(l.Value[j])
				}
			}
			w.buf.WriteByte('"')
		}
		w.buf.WriteByte('}')
	}
	w.buf.WriteByte(' ')
	w.buf.WriteString(strconv.FormatFloat(value, 'g', -1, 64))
	w.buf.WriteByte('\n')
}

func (w *TextWriter) WriteHistogram(name string, labels []Label, snap DurationSnapshot) {
	bucketLabels := make([]Label, len(labels)+1)
	copy(bucketLabels, labels)
	var cumulative uint64
	for i, ns := range defaultDurationBucketBoundsNs {
		cumulative += snap.Buckets[i]
		bucketLabels[len(labels)] = Label{
			Name:  "le",
			Value: strconv.FormatFloat(float64(ns)/float64(time.Second), 'g', -1, 64),
		}
		w.WriteSample(name+"_bucket", bucketLabels, float64(cumulative))
	}
	cumulative += snap.Buckets[len(defaultDurationBucketBoundsNs)]
	bucketLabels[len(labels)] = Label{Name: "le", Value: "+Inf"}
	w.WriteSample(name+"_bucket", bucketLabels, float64(cumulative))
	w.WriteSample(name+"_sum", labels, snap.SumSeconds)
	w.WriteSample(name+"_count", labels, float64(snap.Count))
}

func (w *TextWriter) Bytes() []byte {
	return w.buf.Bytes()
}

type Collector func(*TextWriter)

type Registry struct {
	mu         sync.RWMutex
	collectors []Collector
}

func NewRegistry() *Registry {
	return &Registry{}
}

func (r *Registry) RegisterCollector(fn Collector) {
	r.mu.Lock()
	r.collectors = append(r.collectors, fn)
	r.mu.Unlock()
}

func (r *Registry) RegisterGoRuntimeMetrics() {
	r.RegisterCollector(func(tw *TextWriter) {
		samples := []metrics.Sample{
			{Name: "/sched/goroutines:goroutines"},
			{Name: "/memory/classes/heap/objects:bytes"},
			{Name: "/gc/heap/objects:objects"},
			{Name: "/gc/cycles/total:gc-cycles"},
			{Name: "/gc/pauses:seconds"},
		}
		metrics.Read(samples)

		tw.WriteHeader("bowl_go_goroutines", "gauge", "Current number of live goroutines.")
		tw.WriteSample("bowl_go_goroutines", nil, float64(samples[0].Value.Uint64()))

		tw.WriteHeader("bowl_go_heap_alloc_bytes", "gauge", "Bytes of live heap objects.")
		tw.WriteSample("bowl_go_heap_alloc_bytes", nil, float64(samples[1].Value.Uint64()))

		tw.WriteHeader("bowl_go_heap_objects", "gauge", "Number of live heap objects.")
		tw.WriteSample("bowl_go_heap_objects", nil, float64(samples[2].Value.Uint64()))

		tw.WriteHeader("bowl_go_gc_cycles_total", "counter", "Total completed garbage collection cycles.")
		tw.WriteSample("bowl_go_gc_cycles_total", nil, float64(samples[3].Value.Uint64()))

		h := samples[4].Value.Float64Histogram()
		var sum float64
		var count uint64
		for i, c := range h.Counts {
			count += c
			if c == 0 {
				continue
			}
			low := h.Buckets[i]
			high := h.Buckets[i+1]
			switch {
			case math.IsInf(high, 1):
				sum += float64(c) * low
			case math.IsInf(low, -1):
				sum += float64(c) * high
			default:
				sum += float64(c) * ((low + high) / 2)
			}
		}
		tw.WriteHeader("bowl_go_gc_pause_seconds_total", "counter", "Approximate cumulative GC stop-the-world pause time in seconds.")
		tw.WriteSample("bowl_go_gc_pause_seconds_total", nil, sum)
		tw.WriteHeader("bowl_go_gc_pauses_total", "counter", "Total number of GC pause observations.")
		tw.WriteSample("bowl_go_gc_pauses_total", nil, float64(count))
	})
}

func (r *Registry) WritePrometheus(out io.Writer) error {
	r.mu.RLock()
	collectors := make([]Collector, len(r.collectors))
	copy(collectors, r.collectors)
	r.mu.RUnlock()

	tw := NewTextWriter()
	for _, fn := range collectors {
		fn(tw)
	}
	_, err := out.Write(tw.Bytes())
	return err
}

func (r *Registry) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodGet {
			_ = r.WritePrometheus(w)
		}
	})
}
