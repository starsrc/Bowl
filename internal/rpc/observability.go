package rpc

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	HeaderRequestID = "X-Request-Id"

	DefaultSlowRPCThreshold = time.Second

	defaultLogRateLimitInterval = time.Second

	storageErrorDomain = "bowl.storage"

	staleEpochReason = "EBUSY"

	attrKeyRPCErrorReason = "rpc.error_reason"
)

type requestIDContextKey struct{}

var fallbackRequestIDSeq atomic.Uint64

func init() {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {

		seed := binary.LittleEndian.Uint64(b[:]) & 0x3fffffffffffff00
		if seed == 0 {
			seed = 1 << 20
		}
		fallbackRequestIDSeq.Store(seed)
		return
	}
	fallbackRequestIDSeq.Store(1 << 20)
}

func WithRequestID(ctx context.Context, reqID uint64) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if reqID == 0 {
		return ctx
	}
	return context.WithValue(ctx, requestIDContextKey{}, reqID)
}

func RequestIDFromContext(ctx context.Context) (uint64, bool) {
	if ctx == nil {
		return 0, false
	}
	reqID, ok := ctx.Value(requestIDContextKey{}).(uint64)
	if !ok || reqID == 0 {
		return 0, false
	}
	return reqID, true
}

func nextFallbackRequestID() uint64 {
	for {
		id := fallbackRequestIDSeq.Add(1) & math.MaxInt64
		if id != 0 {
			return id
		}
	}
}

func ensureRequestID(ctx context.Context) (outCtx context.Context, reqID uint64) {
	if existingID, ok := RequestIDFromContext(ctx); ok {
		return ctx, existingID
	}
	reqID = nextFallbackRequestID()
	return WithRequestID(ctx, reqID), reqID
}

func writeRequestIDHeader(header http.Header, reqID uint64) {
	var buf [20]byte
	header.Set(HeaderRequestID, string(strconv.AppendUint(buf[:0], reqID, 10)))
}

var SubMillisecondDurationBuckets = []float64{
	0.000025, 0.00005, 0.0001, 0.00025, 0.0005,
	0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
	0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

type logicalDurationKey struct {
	procedure string
	code      string
}

type Metrics struct {
	mu              sync.Mutex
	retries         map[string]uint64
	retryExhausted  map[string]uint64
	staleEpoch      uint64
	logicalDuration map[logicalDurationKey][]time.Duration
}

func NewMetrics() *Metrics {
	return &Metrics{
		retries:         make(map[string]uint64),
		retryExhausted:  make(map[string]uint64),
		logicalDuration: make(map[logicalDurationKey][]time.Duration),
	}
}

func (m *Metrics) RetryCount(procedure string) uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.retries[procedure]
}

func (m *Metrics) RetryExhaustedCount(procedure string) uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.retryExhausted[procedure]
}

func (m *Metrics) StaleEpochCount() uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.staleEpoch
}

func (m *Metrics) LogicalDurationCount(procedure, code string) uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return uint64(len(m.logicalDuration[logicalDurationKey{procedure: procedure, code: code}]))
}

func (m *Metrics) TotalLogicalDurationCount() uint64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var total uint64
	for _, samples := range m.logicalDuration {
		total += uint64(len(samples))
	}
	return total
}

func (m *Metrics) incRetry(procedure string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.retries[procedure]++
	m.mu.Unlock()
}

func (m *Metrics) incRetryExhausted(procedure string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.retryExhausted[procedure]++
	m.mu.Unlock()
}

func (m *Metrics) incStaleEpoch() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.staleEpoch++
	m.mu.Unlock()
}

func (m *Metrics) observeLogicalDuration(procedure, code string, d time.Duration) {
	if m == nil {
		return
	}
	key := logicalDurationKey{procedure: procedure, code: code}
	m.mu.Lock()
	m.logicalDuration[key] = append(m.logicalDuration[key], d)
	m.mu.Unlock()
}

type logRateLimiter struct {
	intervalNs int64
	lastUnixNs atomic.Int64
}

func newLogRateLimiter(interval time.Duration) *logRateLimiter {
	return &logRateLimiter{intervalNs: interval.Nanoseconds()}
}

func (l *logRateLimiter) allow(now time.Time) bool {
	if l == nil || l.intervalNs <= 0 {
		return true
	}
	nowNs := now.UnixNano()
	for {
		last := l.lastUnixNs.Load()
		if last != 0 && nowNs-last < l.intervalNs {
			return false
		}
		if l.lastUnixNs.CompareAndSwap(last, nowNs) {
			return true
		}
	}
}

func isStaleEpochError(err error) bool {
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		return false
	}
	info := ExtractErrorInfo(err)
	return info != nil && info.GetDomain() == storageErrorDomain && info.GetReason() == staleEpochReason
}

type errorReasonInterceptor struct{}

func newErrorReasonInterceptor() connect.Interceptor {
	return errorReasonInterceptor{}
}

func recordErrorReason(ctx context.Context, err error) {
	if err == nil {
		return
	}
	if cErr, ok := errors.AsType[*connect.Error](err); ok && cErr.Meta().Get("traceparent") == "" {
		otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(cErr.Meta()))
	}
	info := ExtractErrorInfo(err)
	if info == nil || info.GetReason() == "" {
		return
	}
	attr := attribute.String(attrKeyRPCErrorReason, info.GetReason())
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(attr)
	}
	if labeler, ok := otelconnect.LabelerFromContext(ctx); ok {
		labeler.Add(attr)
	}
}

func (errorReasonInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		res, err := next(ctx, req)
		if err != nil {
			recordErrorReason(ctx, err)
		}
		return res, err
	}
}

func (errorReasonInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (errorReasonInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

func extractRequestEpoch(req connect.AnyRequest) uint64 {
	if req == nil {
		return 0
	}
	if eg, ok := req.Any().(interface{ GetEpoch() uint64 }); ok {
		return eg.GetEpoch()
	}
	return 0
}

var w3cTracePropagator = propagation.TraceContext{}

func extractTraceID(ctx context.Context, req connect.AnyRequest, err error) string {
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			return sc.TraceID().String()
		}
	}
	if req != nil {
		extracted := w3cTracePropagator.Extract(context.Background(), propagation.HeaderCarrier(req.Header()))
		if sc := trace.SpanContextFromContext(extracted); sc.IsValid() {
			return sc.TraceID().String()
		}
	}
	if err != nil {
		if connectErr, ok := errors.AsType[*connect.Error](err); ok {
			extracted := w3cTracePropagator.Extract(context.Background(), propagation.HeaderCarrier(connectErr.Meta()))
			if sc := trace.SpanContextFromContext(extracted); sc.IsValid() {
				return sc.TraceID().String()
			}
		}
	}
	return ""
}

func newRequestObservabilityInterceptor(
	logger *slog.Logger,
	metrics *Metrics,
	slowThreshold time.Duration,
	clk rpcClock,
) connect.UnaryInterceptorFunc {
	if clk == nil {
		clk = realClock{}
	}
	if slowThreshold <= 0 {
		slowThreshold = DefaultSlowRPCThreshold
	}
	epochFenceLimiter := newLogRateLimiter(defaultLogRateLimitInterval)

	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			ctx, reqID := ensureRequestID(ctx)
			writeRequestIDHeader(req.Header(), reqID)

			start := clk.Now()
			resp, err := next(ctx, req)
			duration := clk.Since(start)

			if err != nil && isStaleEpochError(err) {
				if localEpoch := extractRequestEpoch(req); localEpoch > 0 {
					metrics.incStaleEpoch()
					if logger != nil && epochFenceLimiter.allow(clk.Now()) {
						traceID := extractTraceID(ctx, req, err)
						logger.LogAttrs(
							context.Background(),
							slog.LevelError,
							"writer_epoch_fenced",
							slog.String("procedure", req.Spec().Procedure),
							slog.Uint64("local_epoch", localEpoch),
							slog.Uint64("req_id", reqID),
							slog.String("trace_id", traceID),
							slog.String("err", err.Error()),
						)
					}
				}
			}

			if logger != nil && duration > slowThreshold {
				traceID := extractTraceID(ctx, req, err)
				code := "ok"
				if err != nil {
					code = connect.CodeOf(err).String()
				}
				attrs := make([]slog.Attr, 0, 6)
				attrs = append(
					attrs,
					slog.String("procedure", req.Spec().Procedure),
					slog.Int64("duration_ms", duration.Milliseconds()),
					slog.String("code", code),
					slog.Uint64("req_id", reqID),
					slog.String("trace_id", traceID),
				)
				if err != nil {
					attrs = append(attrs, slog.String("err", err.Error()))
				}
				logger.LogAttrs(context.Background(), slog.LevelWarn, "slow_rpc", attrs...)
			}

			return resp, err
		}
	}
}
