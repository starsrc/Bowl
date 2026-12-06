package compute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	computev1 "github.com/starsrc/bowl/gen/go/compute/v1"
	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/sandbox"
)

var (
	_ computev1connect.ComputeServiceHandler = (*Server)(nil)
	_ Backend                                = (*sandbox.Manager)(nil)
)

const (
	defaultReadMaxBytes int64 = 128 << 10
	computeDisabledMsg        = "compute service is disabled; set BOWL_COMPUTE_ENABLED=true and omit --storage-only to enable sandboxes"
)

type Backend interface {
	CreateSandbox(ctx context.Context, req sandbox.CreateSandboxRequest) (sandbox.Info, error)
	GetSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
	ListSandboxes(ctx context.Context) ([]sandbox.Info, error)
	StopSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
	DeleteSandbox(ctx context.Context, req sandbox.DeleteSandboxRequest) error
	ExecStart(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (guestproto.ExecStartResponse, error)
	ExecStream(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (*sandbox.ExecSession, error)
	ProcList(ctx context.Context, sandboxID string) (guestproto.ProcListResponse, error)
	ProcKill(ctx context.Context, sandboxID string, req guestproto.ProcKillRequest) error
	ProcStdin(ctx context.Context, sandboxID string, req sandbox.ProcStdinRequest) error
	ProcConnect(ctx context.Context, sandboxID, procID string) (*sandbox.ProcStreamSession, error)
	ProcWait(ctx context.Context, sandboxID, procID string) (guestproto.ProcWaitResponse, error)
	PTYSpawn(ctx context.Context, sandboxID string, req sandbox.PTYSpawnRequest) (guestproto.PTYSpawnResponse, error)
	PTYAttach(ctx context.Context, sandboxID string, req guestproto.PTYAttachRequest) (*sandbox.PTYSession, error)
	PTYDetach(ctx context.Context, sandboxID string, req guestproto.PTYDetachRequest) error
	PTYResize(ctx context.Context, sandboxID string, req guestproto.PTYResizeRequest) error
	WatchSubscribe(ctx context.Context, sandboxID string, req guestproto.WatchSubscribeRequest) (*sandbox.WatchSession, error)
	WatchUnsubscribe(ctx context.Context, sandboxID, watchID string) error
}

type Params struct {
	Backend      Backend
	Auth         config.AuthConfig
	ReadMaxBytes int64
	Logger       *slog.Logger
}

type Server struct {
	backend      Backend
	auth         config.AuthConfig
	readMaxBytes int64
	logger       *slog.Logger
	validator    protovalidate.Validator
	ptyTracker   *ptySessionTracker
}

func computeMessageDescriptors() []protoreflect.MessageDescriptor {
	msgs := computev1.File_compute_v1_compute_proto.Messages()
	descriptors := make([]protoreflect.MessageDescriptor, msgs.Len())
	for i := range msgs.Len() {
		descriptors[i] = msgs.Get(i)
	}
	return descriptors
}

func New(p Params) (*Server, error) {
	val, err := protovalidate.New(
		protovalidate.WithMessageDescriptors(computeMessageDescriptors()...),
	)
	if err != nil {
		return nil, fmt.Errorf("create compute validator: %w", err)
	}
	logger := p.Logger
	if logger == nil {
		logger = slog.Default()
	}
	maxBytes := p.ReadMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultReadMaxBytes
	}
	return &Server{
		backend:      p.Backend,
		auth:         p.Auth,
		readMaxBytes: maxBytes,
		logger:       logger,
		validator:    val,
		ptyTracker:   newPTYSessionTracker(),
	}, nil
}

func (s *Server) HTTPHandler() (string, http.Handler) {
	var interceptors []connect.Interceptor
	if s.auth.Token() != "" || s.auth.HasMTLS() {
		interceptors = append(interceptors, httpauth.NewConnectInterceptor(s.auth))
	}
	interceptors = append(interceptors,
		&computeLoggingInterceptor{logger: s.logger},
		&computeValidationInterceptor{validator: s.validator},
	)

	opts := []connect.HandlerOption{
		connect.WithInterceptors(interceptors...),
		connect.WithReadMaxBytes(int(s.readMaxBytes)),
	}
	pattern, connectHandler := computev1connect.NewComputeServiceHandler(s, opts...)

	boundedHandler := http.MaxBytesHandler(connectHandler, s.readMaxBytes)
	perRouteHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isStreamingProcedure(r.URL.Path) {
			connectHandler.ServeHTTP(w, r)
			return
		}
		boundedHandler.ServeHTTP(w, r)
	})
	return pattern, perRouteHandler
}

func isStreamingProcedure(path string) bool {
	switch path {
	case computev1connect.ComputeServicePTYSandboxProcedure,
		computev1connect.ComputeServiceExecSandboxProcedure,
		computev1connect.ComputeServiceConnectSandboxProcessProcedure,
		computev1connect.ComputeServiceWatchSandboxFilesProcedure:
		return true
	default:
		return false
	}
}

func (s *Server) requireBackend() (Backend, error) {
	if s.backend == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(computeDisabledMsg))
	}
	return s.backend, nil
}

func (s *Server) validateMessage(msg proto.Message, env []string, stdin []byte) error {
	if msg == nil {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("request message must not be nil"))
	}
	if err := s.validator.Validate(msg); err != nil {
		return connect.NewError(connect.CodeInvalidArgument, sanitizeErr(err, env, stdin))
	}
	return nil
}

type computeValidationInterceptor struct {
	validator protovalidate.Validator
}

func (v *computeValidationInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if req != nil {
			if msg, ok := req.Any().(proto.Message); ok {
				if err := v.validator.Validate(msg); err != nil {
					env, stdin := extractRequestSecrets(msg)
					return nil, connect.NewError(connect.CodeInvalidArgument, sanitizeErr(err, env, stdin))
				}
			}
		}
		return next(ctx, req)
	}
}

func (v *computeValidationInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		return next(ctx, spec)
	}
}

func (v *computeValidationInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		return next(ctx, conn)
	}
}

type computeLoggingInterceptor struct {
	logger *slog.Logger
}

type sandboxIDGetter interface {
	GetSandboxId() string
}

func extractRequestSecrets(msg any) (env []string, stdin []byte) {
	switch m := msg.(type) {
	case *computev1.ExecSandboxRequest:
		return m.GetEnv(), m.GetStdin()
	case *computev1.WriteSandboxProcessStdinRequest:
		return nil, m.GetData()
	case *computev1.PTYSpawnInit:
		return m.GetEnv(), nil
	case *computev1.PTYSandboxRequest:
		if sp := m.GetSpawn(); sp != nil {
			return sp.GetEnv(), nil
		}
		return nil, m.GetStdin()
	default:
		return nil, nil
	}
}

func (l *computeLoggingInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		start := time.Now()
		res, err := next(ctx, req)
		var procedure, sandboxID string
		var env []string
		var stdin []byte
		if req != nil {
			procedure = req.Spec().Procedure
			if g, ok := req.Any().(sandboxIDGetter); ok {
				sandboxID = g.GetSandboxId()
			}
			env, stdin = extractRequestSecrets(req.Any())
		}
		l.logCall(ctx, procedure, sandboxID, time.Since(start), err, env, stdin)
		return res, err
	}
}

func (l *computeLoggingInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		return next(ctx, spec)
	}
}

func (l *computeLoggingInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		start := time.Now()
		err := next(ctx, conn)
		var procedure string
		if conn != nil {
			procedure = conn.Spec().Procedure
		}
		l.logCall(ctx, procedure, "", time.Since(start), err, nil, nil)
		return err
	}
}

func (l *computeLoggingInterceptor) logCall(
	ctx context.Context,
	procedure, sandboxID string,
	duration time.Duration,
	err error,
	env []string,
	stdin []byte,
) {
	if l.logger == nil {
		return
	}
	code := "ok"
	level := slog.LevelInfo
	if err != nil {
		code = connect.CodeOf(err).String()
		if connect.CodeOf(err) == connect.CodeCanceled {
			level = slog.LevelDebug
		} else {
			level = slog.LevelWarn
		}
	}
	attrs := make([]slog.Attr, 0, 5)
	attrs = append(attrs,
		slog.String("procedure", procedure),
		slog.String("code", code),
		slog.Duration("duration", duration),
	)
	if sandboxID != "" {
		attrs = append(attrs, slog.String("sandbox_id", sandboxID))
	}
	if err != nil {
		attrs = append(attrs, slog.String("error", SanitizeText(err.Error(), env, stdin)))
	}
	l.logger.LogAttrs(ctx, level, "compute rpc completed", attrs...)
}

func toConnectError(err error, env []string, stdin []byte) error {
	if err == nil {
		return nil
	}
	if cErr, ok := errors.AsType[*connect.Error](err); ok {
		clean := SanitizeText(cErr.Message(), env, stdin)
		if clean == cErr.Message() {
			return cErr
		}
		return connect.NewError(cErr.Code(), errors.New(clean))
	}
	cleanMsg := SanitizeText(err.Error(), env, stdin)
	safeErr := errors.New(cleanMsg)

	switch {
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	case errors.Is(err, sandbox.ErrInvalidRequest), errors.Is(err, disk.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, safeErr)
	case errors.Is(err, sandbox.ErrNotFound), errors.Is(err, computestore.ErrNotFound), errors.Is(err, disk.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, safeErr)
	case errors.Is(err, sandbox.ErrAlreadyExists), errors.Is(err, computestore.ErrSandboxAlreadyActive), errors.Is(err, disk.ErrExist):
		return connect.NewError(connect.CodeAlreadyExists, safeErr)
	case errors.Is(err, sandbox.ErrNotRunning), errors.Is(err, disk.ErrDiskKindMismatch), errors.Is(err, computestore.ErrInvalidStateTransition):
		return connect.NewError(connect.CodeFailedPrecondition, safeErr)
	case errors.Is(err, sandbox.ErrProcWaitLimitReached), errors.Is(err, guestproto.ErrProcWaitLimitReached), errors.Is(err, computestore.ErrUIDPoolExhausted):
		return connect.NewError(connect.CodeResourceExhausted, safeErr)
	case errors.Is(err, sandbox.ErrManagerClosed), errors.Is(err, computestore.ErrStoreClosed):
		return connect.NewError(connect.CodeUnavailable, safeErr)
	}

	if rpcErr, ok := errors.AsType[*guestproto.RPCError](err); ok {
		lower := strings.ToLower(rpcErr.Code + " " + rpcErr.Message)
		switch {
		case strings.Contains(lower, "not found"):
			return connect.NewError(connect.CodeNotFound, safeErr)
		case strings.Contains(lower, "invalid argument"), strings.Contains(lower, "invalid_request"):
			return connect.NewError(connect.CodeInvalidArgument, safeErr)
		case strings.Contains(lower, "limit reached"), strings.Contains(lower, "queue full"):
			return connect.NewError(connect.CodeResourceExhausted, safeErr)
		}
	}

	return connect.NewError(connect.CodeInternal, safeErr)
}
