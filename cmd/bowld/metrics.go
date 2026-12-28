package main

import (
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ingress"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

type metricsSources struct {
	service      *control.Service
	objStore     *objectstore.Store
	volStore     *volume.Store
	blockServer  *vhostblk.Driver
	pool         *pgxpool.Pool
	egressMgr    *egress.Manager
	ingressProxy *ingress.Proxy
	sandboxMgr   *sandbox.Manager
}

func newMetricsRegistry(app *App) *obs.Registry {
	if app == nil {
		return buildObsRegistry(metricsSources{})
	}
	return buildObsRegistry(metricsSources{
		service:      app.service,
		objStore:     app.objStore,
		volStore:     app.volStore,
		blockServer:  app.blockServer,
		pool:         app.pool,
		egressMgr:    app.egressMgr,
		ingressProxy: app.ingressProxy,
		sandboxMgr:   app.sandboxMgr,
	})
}

func buildObsRegistry(src metricsSources) *obs.Registry {
	reg := obs.NewRegistry()
	reg.RegisterGoRuntimeMetrics()

	if src.service != nil {
		svc := src.service
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			svc.WriteMetrics(tw)
		})
	}

	if src.objStore != nil {
		store := src.objStore
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeObjectStoreMetrics(tw, store.Stats())
		})
	}

	if src.volStore != nil {
		store := src.volStore
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeVolumeMetrics(tw, store)
		})
	}

	if src.blockServer != nil {
		drv := src.blockServer
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeVhostblkMetrics(tw, drv.Stats())
		})
	}

	if src.pool != nil {
		pool := src.pool
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writePGPoolMetrics(tw, pool.Stat())
		})
	}

	if src.egressMgr != nil {
		mgr := src.egressMgr
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeEgressMetrics(tw, mgr.Stats())
		})
	}

	if src.ingressProxy != nil {
		proxy := src.ingressProxy
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeIngressMetrics(tw, proxy.Stats())
		})
	}

	if src.sandboxMgr != nil {
		mgr := src.sandboxMgr
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeSandboxMetrics(tw, mgr)
		})
	}

	return reg
}

func nonNegativeDiff(total, sub int64) int64 {
	if total <= sub {
		return 0
	}
	return total - sub
}

func writeObjectStoreMetrics(tw *obs.TextWriter, st objectstore.Stats) {
	tw.WriteHeader("bowl_objectstore_ops_total", "counter", "Total objectstore operations by operation and result.")
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "put"}, {Name: "result", Value: "ok"}}, float64(st.PutOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "put"}, {Name: "result", Value: "error"}}, float64(st.PutErrors))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_at"}, {Name: "result", Value: "ok"}}, float64(st.ReadAtOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_at"}, {Name: "result", Value: "error"}}, float64(st.ReadAtErrors))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_batch"}, {Name: "result", Value: "ok"}}, float64(st.ReadBatchOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "read_batch"}, {Name: "result", Value: "error"}}, float64(st.ReadBatchErrs))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "ok"}}, float64(st.DeleteOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "error"}}, float64(st.DeleteErrors))

	tw.WriteHeader("bowl_objectstore_bytes_total", "counter", "Total objectstore bytes transferred by operation.")
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "put"}}, float64(st.PutBytes))
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "read_at"}}, float64(st.ReadAtBytes))
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "read_batch"}}, float64(st.ReadBatchByte))

	tw.WriteHeader("bowl_objectstore_op_duration_seconds", "histogram", "Objectstore operation duration in seconds.")
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "put"}}, st.PutDuration.HistogramSnapshot())
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "read_at"}}, st.ReadAtDur.HistogramSnapshot())
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "read_batch"}}, st.ReadBatchDur.HistogramSnapshot())
}

func writeVolumeMetrics(tw *obs.TextWriter, store *volume.Store) {
	st := store.Stats()
	ioSt := st.BlockIO
	cacheTotal, cacheIdle := st.ImageCache.Total, st.ImageCache.Idle

	tw.WriteHeader("bowl_ext4blk_reads_total", "counter", "Total ext4blk block reads by source.")
	tw.WriteCounter("bowl_ext4blk_reads_total", []obs.Label{{Name: "source", Value: "delta_hit"}}, float64(ioSt.ReadDeltaHitOps))
	tw.WriteCounter("bowl_ext4blk_reads_total", []obs.Label{{Name: "source", Value: "meta_cache_hit"}}, float64(ioSt.ReadMetaCacheHitOps))
	tw.WriteCounter("bowl_ext4blk_reads_total", []obs.Label{{Name: "source", Value: "objectstore_miss"}}, float64(ioSt.ReadObjectStoreMissOps))

	tw.WriteHeader("bowl_ext4blk_writes_total", "counter", "Total ext4blk block writes.")
	tw.WriteCounter("bowl_ext4blk_writes_total", nil, float64(ioSt.WriteOps))

	tw.WriteHeader("bowl_ext4blk_cow_faults_total", "counter", "Total ext4blk copy-on-write faults.")
	tw.WriteCounter("bowl_ext4blk_cow_faults_total", nil, float64(ioSt.CoWFaults))

	tw.WriteHeader("bowl_ext4blk_bytes_total", "counter", "Total ext4blk bytes read or written.")
	tw.WriteCounter("bowl_ext4blk_bytes_total", []obs.Label{{Name: "op", Value: "read"}}, float64(ioSt.ReadBytes))
	tw.WriteCounter("bowl_ext4blk_bytes_total", []obs.Label{{Name: "op", Value: "write"}}, float64(ioSt.WriteBytes))

	tw.WriteHeader("bowl_ext4blk_errors_total", "counter", "Total ext4blk block I/O errors by operation.")
	tw.WriteCounter("bowl_ext4blk_errors_total", []obs.Label{{Name: "op", Value: "read"}}, float64(ioSt.ReadErrors))
	tw.WriteCounter("bowl_ext4blk_errors_total", []obs.Label{{Name: "op", Value: "write"}}, float64(ioSt.WriteErrors))

	tw.WriteHeader("bowl_ext4blk_op_duration_seconds", "histogram", "ext4blk block I/O duration in seconds.")
	tw.WriteHistogram("bowl_ext4blk_op_duration_seconds", []obs.Label{{Name: "op", Value: "read"}}, ioSt.ReadDuration.HistogramSnapshot())
	tw.WriteHistogram("bowl_ext4blk_op_duration_seconds", []obs.Label{{Name: "op", Value: "write"}}, ioSt.WriteDuration.HistogramSnapshot())

	tw.WriteHeader("bowl_ext4blk_image_cache_total", "gauge", "Total cached ext4blk base images.")
	tw.WriteGauge("bowl_ext4blk_image_cache_total", nil, float64(cacheTotal))

	tw.WriteHeader("bowl_ext4blk_image_cache_idle", "gauge", "Idle cached ext4blk base images.")
	tw.WriteGauge("bowl_ext4blk_image_cache_idle", nil, float64(cacheIdle))

	tw.WriteHeader("bowl_volume_replay_total", "counter", "Total volume ext4blk diff replays by mode.")
	tw.WriteCounter("bowl_volume_replay_total", []obs.Label{{Name: "mode", Value: ext4blk.ReplayModeIncremental}}, float64(st.Replay.Incremental))
	tw.WriteCounter("bowl_volume_replay_total", []obs.Label{{Name: "mode", Value: ext4blk.ReplayModeFullFallback}}, float64(st.Replay.FullFallback))
	tw.WriteCounter("bowl_volume_replay_total", []obs.Label{{Name: "mode", Value: ext4blk.ReplayModeNoChanges}}, float64(st.Replay.NoChanges))
}

func writeVhostblkMetrics(tw *obs.TextWriter, st vhostblk.Stats) {
	tw.WriteHeader("bowl_vhostblk_ops_total", "counter", "Total vhost-user-blk operations by operation and result.")
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "read"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.ReadOps, st.ReadErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "read"}, {Name: "result", Value: "error"}}, float64(st.ReadErrors))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "write"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.WriteOps, st.WriteErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "write"}, {Name: "result", Value: "error"}}, float64(st.WriteErrors))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "flush"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.FlushOps, st.FlushErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "flush"}, {Name: "result", Value: "error"}}, float64(st.FlushErrors))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "discard"}, {Name: "result", Value: "ok"}}, float64(nonNegativeDiff(st.DiscardOps, st.DiscardErrors)))
	tw.WriteCounter("bowl_vhostblk_ops_total", []obs.Label{{Name: "op", Value: "discard"}, {Name: "result", Value: "error"}}, float64(st.DiscardErrors))

	tw.WriteHeader("bowl_vhostblk_bytes_total", "counter", "Total vhost-user-blk bytes transferred by operation.")
	tw.WriteCounter("bowl_vhostblk_bytes_total", []obs.Label{{Name: "op", Value: "read"}}, float64(st.ReadBytes))
	tw.WriteCounter("bowl_vhostblk_bytes_total", []obs.Label{{Name: "op", Value: "write"}}, float64(st.WriteBytes))

	tw.WriteHeader("bowl_vhostblk_inflight", "gauge", "Current number of in-flight vhost-user-blk requests.")
	tw.WriteGauge("bowl_vhostblk_inflight", nil, float64(st.Inflight))

	tw.WriteHeader("bowl_vhostblk_op_duration_seconds", "histogram", "vhost-user-blk operation duration in seconds.")
	tw.WriteHistogram("bowl_vhostblk_op_duration_seconds", []obs.Label{{Name: "op", Value: "read"}}, st.ReadDuration.HistogramSnapshot())
	tw.WriteHistogram("bowl_vhostblk_op_duration_seconds", []obs.Label{{Name: "op", Value: "write"}}, st.WriteDuration.HistogramSnapshot())
	tw.WriteHistogram("bowl_vhostblk_op_duration_seconds", []obs.Label{{Name: "op", Value: "flush"}}, st.FlushDuration.HistogramSnapshot())
}

func writePGPoolMetrics(tw *obs.TextWriter, stat *pgxpool.Stat) {
	if stat == nil {
		return
	}
	tw.WriteHeader("bowl_pgx_pool_acquired_conns", "gauge", "Number of currently acquired PostgreSQL pool connections.")
	tw.WriteGauge("bowl_pgx_pool_acquired_conns", nil, float64(stat.AcquiredConns()))

	tw.WriteHeader("bowl_pgx_pool_idle_conns", "gauge", "Number of currently idle PostgreSQL pool connections.")
	tw.WriteGauge("bowl_pgx_pool_idle_conns", nil, float64(stat.IdleConns()))

	tw.WriteHeader("bowl_pgx_pool_total_conns", "gauge", "Total number of PostgreSQL pool connections.")
	tw.WriteGauge("bowl_pgx_pool_total_conns", nil, float64(stat.TotalConns()))

	tw.WriteHeader("bowl_pgx_pool_max_conns", "gauge", "Maximum size of the PostgreSQL connection pool.")
	tw.WriteGauge("bowl_pgx_pool_max_conns", nil, float64(stat.MaxConns()))

	tw.WriteHeader("bowl_pgx_pool_empty_acquire_total", "counter", "Cumulative count of pool acquires that waited for a connection.")
	tw.WriteCounter("bowl_pgx_pool_empty_acquire_total", nil, float64(stat.EmptyAcquireCount()))

	tw.WriteHeader("bowl_pgx_pool_empty_acquire_wait_seconds_total", "counter", "Cumulative wait time in seconds for pool acquires that waited for a connection.")
	tw.WriteCounter("bowl_pgx_pool_empty_acquire_wait_seconds_total", nil, stat.EmptyAcquireWaitTime().Seconds())
}

func writeEgressMetrics(tw *obs.TextWriter, st egress.Stats) {
	tw.WriteHeader("bowl_egress_requests_total", "counter", "Total egress proxy requests by policy decision.")
	tw.WriteCounter("bowl_egress_requests_total", []obs.Label{{Name: "decision", Value: "allow"}}, float64(st.RequestsAllow))
	tw.WriteCounter("bowl_egress_requests_total", []obs.Label{{Name: "decision", Value: "deny"}}, float64(st.RequestsDeny))

	tw.WriteHeader("bowl_egress_bytes_total", "counter", "Total egress proxy bytes transferred by direction.")
	tw.WriteCounter("bowl_egress_bytes_total", []obs.Label{{Name: "dir", Value: "sent"}}, float64(st.BytesSent))
	tw.WriteCounter("bowl_egress_bytes_total", []obs.Label{{Name: "dir", Value: "received"}}, float64(st.BytesReceived))

	tw.WriteHeader("bowl_egress_audit_errors_total", "counter", "Total egress audit persistence errors.")
	tw.WriteCounter("bowl_egress_audit_errors_total", nil, float64(st.AuditErrors))

	tw.WriteHeader("bowl_egress_audit_duration_seconds", "histogram", "Egress audit persistence duration in seconds.")
	tw.WriteHistogram("bowl_egress_audit_duration_seconds", nil, st.AuditDuration.HistogramSnapshot())
}

func writeIngressMetrics(tw *obs.TextWriter, st ingress.Stats) {
	tw.WriteHeader("bowl_ingress_requests_total", "counter", "Total ingress proxy requests by HTTP status class.")
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "2xx"}}, float64(st.Requests2xx))
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "3xx"}}, float64(st.Requests3xx))
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "4xx"}}, float64(st.Requests4xx))
	tw.WriteCounter("bowl_ingress_requests_total", []obs.Label{{Name: "status_class", Value: "5xx"}}, float64(st.Requests5xx))

	tw.WriteHeader("bowl_ingress_bytes_total", "counter", "Total ingress proxy bytes transferred by direction.")
	tw.WriteCounter("bowl_ingress_bytes_total", []obs.Label{{Name: "dir", Value: "out"}}, float64(st.BytesOut))

	tw.WriteHeader("bowl_ingress_upstream_errors_total", "counter", "Total ingress proxy upstream dial or transport errors.")
	tw.WriteCounter("bowl_ingress_upstream_errors_total", nil, float64(st.UpstreamErrors))
}

func writeSandboxMetrics(tw *obs.TextWriter, mgr *sandbox.Manager) {
	tw.WriteHeader("bowl_sandboxes_active", "gauge", "Current number of active sandboxes.")
	tw.WriteGauge("bowl_sandboxes_active", nil, float64(mgr.ActiveCount()))

	st := mgr.FlushStats()
	tw.WriteHeader("bowl_sandbox_flushes_total", "counter", "Total sandbox block flushes by kind and result.")
	tw.WriteCounter("bowl_sandbox_flushes_total", []obs.Label{{Name: "kind", Value: "auto"}, {Name: "result", Value: "ok"}}, float64(st.AutoFlushCount))
	tw.WriteCounter("bowl_sandbox_flushes_total", []obs.Label{{Name: "kind", Value: "auto"}, {Name: "result", Value: "error"}}, float64(st.AutoFlushErrors))
	tw.WriteCounter("bowl_sandbox_flushes_total", []obs.Label{{Name: "kind", Value: "shutdown"}, {Name: "result", Value: "ok"}}, float64(st.ShutdownFlushCount))
	tw.WriteCounter("bowl_sandbox_flushes_total", []obs.Label{{Name: "kind", Value: "shutdown"}, {Name: "result", Value: "error"}}, float64(st.ShutdownFlushErrors))
	tw.WriteCounter("bowl_sandbox_flushes_total", []obs.Label{{Name: "kind", Value: "shutdown"}, {Name: "result", Value: "skipped"}}, float64(st.ShutdownFlushSkipped))

	tw.WriteHeader("bowl_sandbox_flush_duration_seconds_total", "counter", "Cumulative sandbox block flush duration in seconds by kind.")
	tw.WriteCounter("bowl_sandbox_flush_duration_seconds_total", []obs.Label{{Name: "kind", Value: "auto"}}, time.Duration(st.AutoFlushTotalDurationNs).Seconds())
	tw.WriteCounter("bowl_sandbox_flush_duration_seconds_total", []obs.Label{{Name: "kind", Value: "shutdown"}}, time.Duration(st.ShutdownFlushTotalDurationNs).Seconds())
}

func newAdminHandler(reg *obs.Registry, fr *obs.FlightRecorder) http.Handler {
	mux := http.NewServeMux()
	if reg != nil {
		mux.Handle("/metrics", reg.HTTPHandler())
	} else {
		mux.Handle("/metrics", obs.NewRegistry().HTTPHandler())
	}
	if fr != nil {
		mux.Handle("/debug/flight-recorder", fr.HTTPHandler())
	} else {
		mux.HandleFunc("/debug/flight-recorder", func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			http.Error(w, obs.ErrFlightRecorderDisabled.Error(), http.StatusServiceUnavailable)
		})
	}
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
