package main

import (
	"net/http"
	"net/http/pprof"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/obs"
)

type metricsSources struct {
	service  *control.Service
	objStore *objectstore.Store
	envStore *env.Store
	pool     *pgxpool.Pool
}

func newMetricsRegistry(app *App) *obs.Registry {
	if app == nil {
		return buildObsRegistry(metricsSources{})
	}
	return buildObsRegistry(metricsSources{
		service:  app.service,
		objStore: app.objStore,
		envStore: app.envStore,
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

	if src.envStore != nil {
		store := src.envStore
		reg.RegisterCollector(func(tw *obs.TextWriter) {
			writeEnvMetrics(tw, store)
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
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "ok"}}, float64(st.DeleteOps))
	tw.WriteCounter("bowl_objectstore_ops_total", []obs.Label{{Name: "op", Value: "delete"}, {Name: "result", Value: "error"}}, float64(st.DeleteErrors))

	tw.WriteHeader("bowl_objectstore_bytes_total", "counter", "Total objectstore bytes transferred by operation.")
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "put"}}, float64(st.PutBytes))
	tw.WriteCounter("bowl_objectstore_bytes_total", []obs.Label{{Name: "op", Value: "read_at"}}, float64(st.ReadAtBytes))

	tw.WriteHeader("bowl_objectstore_op_duration_seconds", "histogram", "Objectstore operation duration in seconds.")
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "put"}}, st.PutDuration.HistogramSnapshot())
	tw.WriteHistogram("bowl_objectstore_op_duration_seconds", []obs.Label{{Name: "op", Value: "read_at"}}, st.ReadAtDur.HistogramSnapshot())
}

func writeEnvMetrics(tw *obs.TextWriter, store *env.Store) {
	cacheTotal, cacheIdle := store.ImageCacheStats()

	tw.WriteHeader("bowl_env_image_cache_total", "gauge", "Total cached read-only env ext4 images.")
	tw.WriteGauge("bowl_env_image_cache_total", nil, float64(cacheTotal))

	tw.WriteHeader("bowl_env_image_cache_idle", "gauge", "Idle cached read-only env ext4 images.")
	tw.WriteGauge("bowl_env_image_cache_idle", nil, float64(cacheIdle))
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
