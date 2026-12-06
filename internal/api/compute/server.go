package compute

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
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
	_ SnapshotBackend                        = (*sandbox.Manager)(nil)
	_ SecurityBackend                        = (*sandbox.Manager)(nil)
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

type SnapshotBackend interface {
	Backend
	ExecStartWithResult(ctx context.Context, sandboxID string, req sandbox.ExecRequest) (sandbox.ExecStartResult, error)
	CheckpointSandbox(ctx context.Context, req sandbox.CheckpointRequest) (sandbox.SnapshotInfo, error)
	ListSnapshots(ctx context.Context, filter computestore.SnapshotFilter) ([]sandbox.SnapshotInfo, error)
	DeleteSnapshot(ctx context.Context, snapshotID string) error
	ForkSandbox(ctx context.Context, req sandbox.ForkSandboxRequest) (sandbox.ForkSandboxResult, error)
	RewindSandbox(ctx context.Context, req sandbox.RewindSandboxRequest) (sandbox.RewindSandboxResult, error)
	MergeSandbox(ctx context.Context, req sandbox.MergeSandboxRequest) (sandbox.MergeSandboxResult, error)
	HibernateSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
	WakeSandbox(ctx context.Context, sandboxID string) (sandbox.Info, error)
}

type SecurityBackend interface {
	Backend
	PutSecret(ctx context.Context, req sandbox.PutSecretRequest) (sandbox.SecretInfo, error)
	ListSecrets(ctx context.Context) ([]sandbox.SecretInfo, error)
	DeleteSecret(ctx context.Context, name string) error
	ListCanaryIncidents(ctx context.Context, sandboxID string) ([]sandbox.CanaryIncident, error)
	ListApprovals(ctx context.Context, sandboxID string) ([]sandbox.PendingApproval, error)
	ResolveApproval(ctx context.Context, approvalID string, approved bool, reason string) (sandbox.PendingApproval, error)
	CreatePreview(ctx context.Context, req sandbox.CreatePreviewRequest) (sandbox.PreviewRoute, error)
	ListPreviews(ctx context.Context, sandboxID string) ([]sandbox.PreviewRoute, error)
	DeletePreview(ctx context.Context, previewID string) error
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

func (s *Server) requireSnapshotBackend() (SnapshotBackend, error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	sb, ok := backend.(SnapshotBackend)
	if !ok {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("compute backend does not support snapshot lifecycle operations"))
	}
	return sb, nil
}

func (s *Server) requireSecurityBackend() (SecurityBackend, error) {
	backend, err := s.requireBackend()
	if err != nil {
		return nil, err
	}
	sb, ok := backend.(SecurityBackend)
	if !ok {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("compute backend does not support security and preview operations"))
	}
	return sb, nil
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

func extractLogSandboxID(msg any) string {
	if g, ok := msg.(sandboxIDGetter); ok {
		if id := g.GetSandboxId(); id != "" {
			return id
		}
	}
	switch m := msg.(type) {
	case *computev1.ForkSandboxRequest:
		return m.GetSourceSandboxId()
	case *computev1.MergeSandboxRequest:
		return m.GetTargetSandboxId()
	default:
		return ""
	}
}

func secretValueEnv(val string) []string {
	if val == "" {
		return nil
	}
	return []string{"secret=" + val}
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
	case *computev1.PutSecretRequest:
		return secretValueEnv(m.GetValue()), nil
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
			sandboxID = extractLogSandboxID(req.Any())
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

func formatSnapshotBlockedMessage(blocked *computestore.SnapshotBlockedError) string {
	parts := make([]string, 0, 3)
	if len(blocked.ChildSnapshotIDs) > 0 {
		parts = append(parts, fmt.Sprintf("child_snapshots=%v", blocked.ChildSnapshotIDs))
	}
	if len(blocked.HibernatedSandboxIDs) > 0 {
		parts = append(parts, fmt.Sprintf("hibernated_sandboxes=%v", blocked.HibernatedSandboxIDs))
	}
	if len(blocked.ActiveLeaseIDs) > 0 {
		parts = append(parts, fmt.Sprintf("active_leases=%v", blocked.ActiveLeaseIDs))
	}
	if len(parts) == 0 {
		return fmt.Sprintf("snapshot %s cannot be deleted because it is still referenced", blocked.SnapshotID)
	}
	return fmt.Sprintf("snapshot %s cannot be deleted (%s)", blocked.SnapshotID, strings.Join(parts, ", "))
}

func formatRewindRestartMessage(rw *sandbox.RewindRestartRequiredError) string {
	var b strings.Builder
	fmt.Fprintf(&b, "sandbox %s rewind requires VM restart (%s", rw.SandboxID, rw.Reason)
	if len(rw.ConflictingInos) > 0 {
		inos := make([]string, 0, len(rw.ConflictingInos))
		for _, ino := range rw.ConflictingInos {
			inos = append(inos, strconv.FormatUint(ino, 10))
		}
		fmt.Fprintf(&b, ", conflicting_inodes=[%s]", strings.Join(inos, ","))
	}
	b.WriteString("); pass allow_vm_restart=true or mode=vm")
	return b.String()
}

func formatMergeConflictMessage(conflict *disk.ErrMergeConflict, env []string, stdin []byte) string {
	const maxSamplePaths = 5
	n := min(len(conflict.Report.Conflicts), maxSamplePaths)
	if n == 0 {
		return SanitizeText(conflict.Error(), env, stdin)
	}
	samples := make([]string, 0, n)
	for i := range n {
		c := conflict.Report.Conflicts[i]
		samples = append(samples, fmt.Sprintf("%s(%s)", string(c.Path), c.Kind.String()))
	}
	raw := fmt.Sprintf("merge conflict (%d conflicts): %s", conflict.Report.TotalConflicts, strings.Join(samples, ", "))
	return SanitizeText(raw, env, stdin)
}

func ensureResourcePrefix(msg, resource string, keywords ...string) string {
	lower := strings.ToLower(msg)
	for _, kw := range keywords {
		if strings.Contains(lower, kw) {
			return msg
		}
	}
	return fmt.Sprintf("%s not found: %s", resource, msg)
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

	if blocked, ok := errors.AsType[*computestore.SnapshotBlockedError](err); ok {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New(SanitizeText(formatSnapshotBlockedMessage(blocked), env, stdin)))
	}
	if rewindErr, ok := errors.AsType[*sandbox.RewindRestartRequiredError](err); ok {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New(SanitizeText(formatRewindRestartMessage(rewindErr), env, stdin)))
	}
	if mergeConflict, ok := errors.AsType[*disk.ErrMergeConflict](err); ok {
		return connect.NewError(connect.CodeAborted, errors.New(formatMergeConflictMessage(mergeConflict, env, stdin)))
	}

	switch {
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	case errors.Is(err, sandbox.ErrInvalidRequest),
		errors.Is(err, sandbox.ErrInvalidNetworkMode),
		errors.Is(err, computestore.ErrInvalidRequest),
		errors.Is(err, disk.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, safeErr)
	case errors.Is(err, sandbox.ErrNetworkDisabled):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("sandbox egress network is disabled; set BOWL_COMPUTE_NETWORK_ENABLED=true and verify bowld egress health: %s", cleanMsg))
	case errors.Is(err, sandbox.ErrNetworkUnavailable):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("sandbox egress network is unavailable; verify bowld egress health (BOWL_COMPUTE_NETWORK_ENABLED=true): %s", cleanMsg))
	case errors.Is(err, sandbox.ErrNetworkModeToggleForbidden):
		return connect.NewError(connect.CodeFailedPrecondition, safeErr)
	case errors.Is(err, sandbox.ErrSecretVaultUnavailable):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("sandbox secret vault is not configured; set BOWL_COMPUTE_VAULT_MASTER_KEY or BOWL_COMPUTE_VAULT_MASTER_KEY_FILE: %s", cleanMsg))
	case errors.Is(err, sandbox.ErrPreviewDisabled):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("sandbox preview is disabled; set BOWL_COMPUTE_PREVIEW_ENABLED=true and BOWL_COMPUTE_PREVIEW_DOMAIN: %s", cleanMsg))
	case errors.Is(err, sandbox.ErrAlreadyExists),
		errors.Is(err, computestore.ErrSandboxAlreadyActive),
		errors.Is(err, computestore.ErrSnapshotAlreadyExists),
		errors.Is(err, disk.ErrExist):
		return connect.NewError(connect.CodeAlreadyExists, safeErr)
	case errors.Is(err, sandbox.ErrSecretNotFound):
		return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "secret", "secret")))
	case errors.Is(err, sandbox.ErrApprovalNotFound):
		return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "approval", "approval")))
	case errors.Is(err, sandbox.ErrPreviewNotFound), errors.Is(err, computestore.ErrPreviewNotFound):
		return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "preview", "preview")))
	case errors.Is(err, sandbox.ErrSnapshotNotFound),
		errors.Is(err, computestore.ErrSnapshotNotFound),
		errors.Is(err, computestore.ErrSnapshotParentNotFound):
		return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "snapshot", "snapshot")))
	case errors.Is(err, sandbox.ErrNotFound), errors.Is(err, computestore.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "sandbox", "sandbox")))
	case errors.Is(err, disk.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "disk or branch", "disk", "branch", "commit")))
	case errors.Is(err, sandbox.ErrHibernated), errors.Is(err, computestore.ErrSandboxHibernated):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("sandbox is hibernated and was not woken: %s", cleanMsg))
	case errors.Is(err, sandbox.ErrNotRunning),
		errors.Is(err, sandbox.ErrApprovalAlreadyResolved),
		errors.Is(err, sandbox.ErrInstanceUIDMismatch),
		errors.Is(err, sandbox.ErrSnapshotBlocked),
		errors.Is(err, computestore.ErrSnapshotHasChildren),
		errors.Is(err, computestore.ErrSnapshotPinned),
		errors.Is(err, computestore.ErrSnapshotNotReady),
		errors.Is(err, computestore.ErrSnapshotParentNotReady),
		errors.Is(err, computestore.ErrInvalidStateTransition),
		errors.Is(err, disk.ErrDiskKindMismatch),
		errors.Is(err, disk.ErrDirtyWorkLayer),
		errors.Is(err, disk.ErrAmbiguousLCA),
		errors.Is(err, disk.ErrCommitInUse),
		errors.Is(err, disk.ErrStaleEpoch),
		errors.Is(err, disk.ErrDefaultBranch):
		return connect.NewError(connect.CodeFailedPrecondition, safeErr)
	case errors.Is(err, disk.ErrDiskMounted), errors.Is(err, disk.ErrDiskInGC), errors.Is(err, disk.ErrDiskInSync):
		return connect.NewError(connect.CodeAborted, safeErr)
	case errors.Is(err, sandbox.ErrProcWaitLimitReached), errors.Is(err, guestproto.ErrProcWaitLimitReached), errors.Is(err, computestore.ErrUIDPoolExhausted):
		return connect.NewError(connect.CodeResourceExhausted, safeErr)
	case errors.Is(err, sandbox.ErrManagerClosed), errors.Is(err, computestore.ErrStoreClosed):
		return connect.NewError(connect.CodeUnavailable, safeErr)
	}

	if rpcErr, ok := errors.AsType[*guestproto.RPCError](err); ok {
		lower := strings.ToLower(rpcErr.Code + " " + rpcErr.Message)
		switch {
		case strings.Contains(lower, "not found"):
			return connect.NewError(connect.CodeNotFound, errors.New(ensureResourcePrefix(cleanMsg, "process", "process", "pty", "watch", "sandbox", "snapshot")))
		case strings.Contains(lower, "invalid argument"), strings.Contains(lower, "invalid_request"):
			return connect.NewError(connect.CodeInvalidArgument, safeErr)
		case strings.Contains(lower, "limit reached"), strings.Contains(lower, "queue full"):
			return connect.NewError(connect.CodeResourceExhausted, safeErr)
		}
	}

	return connect.NewError(connect.CodeInternal, safeErr)
}
