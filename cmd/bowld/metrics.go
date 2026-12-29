package main

import (
	"net/http"
	"net/http/pprof"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
)

type metricsSources struct {
	service  *control.Service
	objStore *objectstore.Store
	volStore *volume.Store
	pool     *pgxpool.Pool
}

func newMetricsRegistry(app *App) *obs.Registry {
	if app == nil {
		return buildObsRegistry(metricsSources{})
	}
	return buildObsRegistry(metricsSources{
		service:  app.service,
		objStore: app.objStore,
		volStore: app.volStore,
		pool:     app.pool,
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

	if src.pool != nil {
		pool := src.pool
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writePGPoolMetrics(tw, pool.Stat())
		})
	}

	return reg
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
