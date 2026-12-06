package storage

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"

	"connectrpc.com/connect"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/starsrc/pkg/observability"
	"github.com/starsrc/pkg/observability/telemetry"

	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
)

var _ storagev1connect.StorageServiceHandler = (*Server)(nil)

const (
	HTTP2MaxReadFrameSize = 1 << 20

	HTTP2MaxReceiveBufferPerStream = 8 << 20

	HTTP2MaxReceiveBufferPerConnection = 128 << 20
)

type Server struct {
	node        *disk.NodeStore
	syncer      *syncer.Syncer
	objectStore syncer.ObjectStore
	syncSem     chan struct{}
	syncWG      sync.WaitGroup
	metaCfg     config.MetaConfig
	config      config.ServerConfig
	logger      *slog.Logger
	httpMetrics *HTTPMetrics
	httpServer  *http.Server
	adminServer *http.Server
}

func (s *Server) HTTPMetrics() *HTTPMetrics {
	if s == nil {
		return nil
	}
	return s.httpMetrics
}

func (s *Server) Handler() http.Handler {
	if s.httpServer != nil {
		return s.httpServer.Handler
	}
	return nil
}

func (s *Server) HTTPServer() *http.Server {
	return s.httpServer
}

func (s *Server) AdminHandler() http.Handler {
	if s.adminServer != nil {
		return s.adminServer.Handler
	}
	return nil
}

func (s *Server) AdminHTTPServer() *http.Server {
	return s.adminServer
}

func (s *Server) Node() *disk.NodeStore {
	return s.node
}

func (s *Server) Addr() string {
	if s.httpServer != nil {
		return s.httpServer.Addr
	}
	return s.config.Addr()
}

func (s *Server) AdminAddr() string {
	if s.adminServer != nil {
		return s.adminServer.Addr
	}
	if s.config.InternalServerPort > 0 {
		return s.config.InternalAddr()
	}
	return ""
}

func (s *Server) entryTimeoutForMode(mode uint32) float64 {
	if mode&disk.ModeTypeMask == disk.ModeDir {
		return s.metaCfg.DirEntryTimeoutSeconds()
	}
	return s.metaCfg.EntryTimeoutSeconds()
}

func (s *Server) attrTimeoutSeconds() float64 {
	return s.metaCfg.AttrTimeoutSeconds()
}

func (s *Server) leaseTTLSeconds() uint32 {
	if s.node == nil {
		return uint32(disk.DefaultMountLeaseTTL.Seconds())
	}
	secs := int64(s.node.MountLeaseTTL().Seconds())
	if secs <= 0 {
		return uint32(disk.DefaultMountLeaseTTL.Seconds())
	}
	return uint32(secs)
}

type ExtraRoute struct {
	Pattern        string
	Handler        http.Handler
	ExemptMaxBytes bool
}

type Params struct {
	Config             config.ServerConfig
	Auth               config.AuthConfig
	MetaCfg            *config.MetaConfig
	MetaVal            config.MetaConfig
	Node               *disk.NodeStore
	Syncer             *syncer.Syncer
	ObjectStore        syncer.ObjectStore
	MaxConcurrentSyncs int
	BaseContext        func(net.Listener) context.Context
	Observability      ObservabilityConfig
	Telemetry          telemetry.Config
	AdminCfg           observability.AdminRouteConfig
	Gatherer           prometheus.Gatherer
	HTTPMetrics        *HTTPMetrics
	Logger             *slog.Logger
	ExtraRoutes        []ExtraRoute
	SandboxResolver    SandboxWorkspaceResolver
}

func defaultMetaConfig() config.MetaConfig {
	return config.MetaConfig{
		AtimeModeVal:              config.DefaultAtimeMode,
		EntryTimeoutSecondsVal:    config.DefaultEntryTimeoutSeconds,
		AttrTimeoutSecondsVal:     config.DefaultAttrTimeoutSeconds,
		DirEntryTimeoutSecondsVal: config.DefaultDirEntryTimeoutSeconds,
		OpenKeepCacheVal:          config.DefaultOpenKeepCache,
		OpenDirCacheVal:           config.DefaultOpenDirCache,
		DiskIdleTTLVal:            config.DefaultDiskIdleTTL,
	}
}

func wrapMaxBytes(next http.Handler, maxBytes int64) http.Handler {
	if maxBytes <= 0 {
		return next
	}
	return http.MaxBytesHandler(next, maxBytes)
}

func newHTTPServer(addr string, handler http.Handler, cfg config.ServerConfig, enableTLS, applyGlobalMaxBytes bool) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	if enableTLS {
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}

	if applyGlobalMaxBytes {
		handler = wrapMaxBytes(handler, cfg.ReadMaxBytes())
	}

	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		Protocols:         &protocols,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout(),
	}
}

func newAdminServer(
	cfg config.ServerConfig,
	auth config.AuthConfig,
	gatherer prometheus.Gatherer,
	adminCfg observability.AdminRouteConfig,
	opts ...observability.AdminOption,
) *http.Server {
	addr := cfg.InternalServerAddress()
	if addr == "" {
		addr = "127.0.0.1:8090"
	}

	metricsEnabled := true
	if adminCfg != nil {
		metricsEnabled = adminCfg.IsMetricsEnabled()
	}

	mux := http.NewServeMux()
	observability.RegisterAdminRoutes(
		mux,
		nil,
		observability.AdminConfig{MetricsEnabled: false, PprofEnabled: false},
		opts...,
	)

	adminToken := auth.AdminMetricsToken()
	if metricsEnabled && gatherer != nil {
		metricsMux := http.NewServeMux()
		observability.RegisterAdminRoutes(
			metricsMux,
			gatherer,
			observability.AdminConfig{MetricsEnabled: true, PprofEnabled: false},
		)
		mux.Handle("/metrics", wrapAdminAuth(adminToken, metricsMux))
	}

	if auth.AdminEnablePprof() {
		pprofMux := http.NewServeMux()
		observability.RegisterAdminRoutes(
			pprofMux,
			nil,
			observability.AdminConfig{MetricsEnabled: false, PprofEnabled: true},
		)
		mux.Handle("/debug/pprof/", wrapAdminAuth(adminToken, pprofMux))
	}

	return newHTTPServer(addr, mux, cfg, false, true)
}

func New(p Params) (*Server, error) {
	if p.Config.Port() < 0 || p.Config.Port() > 65535 {
		return nil, fmt.Errorf("invalid server port %d: must be between 0 and 65535", p.Config.Port())
	}
	if p.Config.InternalServerPort < 0 || p.Config.InternalServerPort > 65535 {
		return nil, fmt.Errorf("invalid internal server port %d: must be between 0 and 65535", p.Config.InternalServerPort)
	}
	if p.Config.Port() > 0 && p.Config.InternalServerPort > 0 {
		if err := p.Config.ValidateDualPorts(); err != nil {
			return nil, err
		}
	}
	if p.Config.Port() > 0 {
		if err := p.Auth.ValidateForServer(p.Config); err != nil {
			return nil, err
		}
	} else {
		if err := p.Auth.ValidateTLS(); err != nil {
			return nil, err
		}
		if p.Auth.AllowInsecureLoopbackDev() && !config.IsLoopbackHost(p.Config.ServerHost) {
			return nil, fmt.Errorf("BOWL_ALLOW_INSECURE_LOOPBACK_DEV/--allow-insecure-loopback-dev requires loopback SERVER_HOST (127.0.0.1, ::1, or localhost), got %q", p.Config.ServerHost)
		}
		if err := p.Auth.ValidateAdmin(p.Config.InternalServerHost); err != nil {
			return nil, err
		}
	}

	obsCfg := p.Observability
	if obsCfg == nil && p.Telemetry != nil {
		obsCfg = toObservabilityConfig(p.Telemetry)
	}

	interceptors, err := buildInterceptors(obsCfg, p.Logger, p.Auth)
	if err != nil {
		return nil, fmt.Errorf("build interceptors: %w", err)
	}

	logger := p.Logger
	if logger == nil {
		logger = slog.Default()
	}

	httpMetrics := p.HTTPMetrics
	if httpMetrics == nil {
		httpMetrics = NewHTTPMetrics()
	}

	metaCfg := defaultMetaConfig()
	switch {
	case p.MetaCfg != nil:
		metaCfg = *p.MetaCfg
	case p.MetaVal != (config.MetaConfig{}):
		metaCfg = p.MetaVal
	}

	maxConcurrent := p.MaxConcurrentSyncs
	if maxConcurrent <= 0 {
		maxConcurrent = config.DefaultS3MaxConcurrentSyncs
	}

	srv := &Server{
		node:        p.Node,
		syncer:      p.Syncer,
		objectStore: p.ObjectStore,
		syncSem:     make(chan struct{}, maxConcurrent),
		metaCfg:     metaCfg,
		config:      p.Config,
		logger:      logger,
		httpMetrics: httpMetrics,
	}

	mux := http.NewServeMux()
	handlerOpts := []connect.HandlerOption{
		connect.WithInterceptors(interceptors...),
	}
	if p.Config.ReadMaxBytes() > 0 {
		handlerOpts = append(handlerOpts, connect.WithReadMaxBytes(int(p.Config.ReadMaxBytes())))
	}

	maxBytes := p.Config.ReadMaxBytes()
	path, handler := storagev1connect.NewStorageServiceHandler(
		srv,
		handlerOpts...,
	)
	mux.Handle(path, wrapMaxBytes(handler, maxBytes))

	for _, extra := range p.ExtraRoutes {
		if extra.Pattern == "" || extra.Handler == nil {
			continue
		}
		h := extra.Handler
		if !extra.ExemptMaxBytes {
			h = wrapMaxBytes(h, maxBytes)
		}
		mux.Handle(extra.Pattern, h)
	}

	var rootHandler http.Handler = mux
	if p.Node != nil {
		vcHandler := wrapMaxBytes(
			httpauth.WrapHTTP(p.Auth, newVolumeContentHandler(p.Node, p.SandboxResolver)),
			maxBytes,
		)
		rootHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawPath := r.URL.RawPath
			if rawPath == "" {
				rawPath = r.URL.Path
			}
			if rawPath == volumeContentPrefix || strings.HasPrefix(rawPath, volumeContentPrefix+"/") {
				vcHandler.ServeHTTP(w, r)
				return
			}
			mux.ServeHTTP(w, r)
		})
	}

	httpServer := newHTTPServer(p.Config.Addr(), rootHandler, p.Config, p.Auth.HasTLS(), false)
	if p.BaseContext != nil {
		httpServer.BaseContext = p.BaseContext
	}
	httpHandler := httpServer.Handler
	if p.Auth.HasMTLS() {
		httpHandler = wrapMTLSContext(httpHandler)
	}
	httpServer.Handler = WrapHTTPHandler(httpHandler, httpMetrics)
	httpServer.HTTP2 = &http.HTTP2Config{
		MaxReadFrameSize:              HTTP2MaxReadFrameSize,
		MaxReceiveBufferPerStream:     HTTP2MaxReceiveBufferPerStream,
		MaxReceiveBufferPerConnection: HTTP2MaxReceiveBufferPerConnection,
	}
	srv.httpServer = httpServer

	if p.Config.InternalServerPort > 0 {
		var readyOpts []observability.AdminOption
		if p.Node != nil {
			readyOpts = append(readyOpts, observability.WithReadyCheck("storage", p.Node.Ready))
		}
		srv.adminServer = newAdminServer(p.Config, p.Auth, p.Gatherer, p.AdminCfg, readyOpts...)
	}

	return srv, nil
}
