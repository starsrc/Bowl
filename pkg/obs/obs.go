package obs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/trace"
	"strings"
	"sync"
	"time"
)

const (
	HeaderTraceparent = "traceparent"
	HeaderRequestID   = "X-Request-ID"

	DefaultFlightRecorderCooldown = 30 * time.Second
)

var (
	ErrInvalidInput           = errors.New("obs: invalid input")
	ErrFlightRecorderDisabled = errors.New("obs: flight recorder is disabled")
	ErrFlightRecorderCooldown = errors.New("obs: flight recorder snapshot cooldown active")
)

func ParseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(raw) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("%w: invalid log level %q (expected debug, info, warn, or error)", ErrInvalidInput, raw)
	}
}

func ValidateLogFormat(raw string) (string, error) {
	switch strings.ToLower(raw) {
	case "json":
		return "json", nil
	case "text":
		return "text", nil
	default:
		return "", fmt.Errorf("%w: invalid log format %q (expected json or text)", ErrInvalidInput, raw)
	}
}

func NewLogger(w io.Writer, level, format string) (*slog.Logger, error) {
	lvl, err := ParseLogLevel(level)
	if err != nil {
		return nil, err
	}
	fmtName, err := ValidateLogFormat(format)
	if err != nil {
		return nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var base slog.Handler
	if fmtName == "text" {
		base = slog.NewTextHandler(w, opts)
	} else {
		base = slog.NewJSONHandler(w, opts)
	}
	return slog.New(&traceHandler{base: base}), nil
}

type traceHandler struct {
	base slog.Handler
}

func (h *traceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func (h *traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if id := TraceIDFromContext(ctx); id != "" {
		hasTrace := false
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "trace_id" {
				hasTrace = true
				return false
			}
			return true
		})
		if !hasTrace {
			cloned := r.Clone()
			cloned.AddAttrs(slog.String("trace_id", id))
			return h.base.Handle(ctx, cloned)
		}
	}
	return h.base.Handle(ctx, r)
}

func (h *traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceHandler{base: h.base.WithAttrs(attrs)}
}

func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{base: h.base.WithGroup(name)}
}

type traceIDKey struct{}

func WithTraceID(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

func TraceIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(traceIDKey{}).(string)
	return v
}

func FormatTraceparent(traceID string) string {
	var span [8]byte
	_, _ = rand.Read(span[:])
	return "00-" + traceID + "-" + hex.EncodeToString(span[:]) + "-01"
}

func ExtractOrNewTraceID(h http.Header) string {
	if parts := strings.Split(strings.TrimSpace(h.Get(HeaderTraceparent)), "-"); len(parts) == 4 &&
		parts[0] == "00" &&
		isValidHexID(parts[1], 32) &&
		isValidHexID(parts[2], 16) &&
		len(parts[3]) == 2 && isHexChar(parts[3][0]) && isHexChar(parts[3][1]) {
		return strings.ToLower(parts[1])
	}
	if reqID := strings.TrimSpace(h.Get(HeaderRequestID)); isValidHexID(reqID, 32) {
		return strings.ToLower(reqID)
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func isValidHexID(s string, expectedLen int) bool {
	if len(s) != expectedLen {
		return false
	}
	nonZero := false
	for i := 0; i < len(s); i++ {
		if !isHexChar(s[i]) {
			return false
		}
		if s[i] != '0' {
			nonZero = true
		}
	}
	return nonZero
}

func isHexChar(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

type FlightRecorderOptions struct {
	MinAge   time.Duration
	MaxBytes uint64
	Cooldown time.Duration
}

type FlightRecorder struct {
	fr       *trace.FlightRecorder
	cooldown time.Duration
	mu       sync.Mutex
	lastDump time.Time
}

func NewFlightRecorder(opts FlightRecorderOptions) (*FlightRecorder, error) {
	if opts.MinAge <= 0 || opts.MaxBytes == 0 || opts.Cooldown < 0 {
		return nil, fmt.Errorf("%w: flight recorder requires MinAge > 0, MaxBytes > 0, Cooldown >= 0", ErrInvalidInput)
	}
	cooldown := opts.Cooldown
	if cooldown == 0 {
		cooldown = DefaultFlightRecorderCooldown
	}
	return &FlightRecorder{
		fr: trace.NewFlightRecorder(trace.FlightRecorderConfig{
			MinAge:   opts.MinAge,
			MaxBytes: opts.MaxBytes,
		}),
		cooldown: cooldown,
	}, nil
}

func (f *FlightRecorder) Start() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fr.Start(); err != nil {
		return fmt.Errorf("obs: start flight recorder: %w", err)
	}
	return nil
}

func (f *FlightRecorder) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fr.Stop()
}

func (f *FlightRecorder) Snapshot(w io.Writer) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.fr.Enabled() {
		return 0, ErrFlightRecorderDisabled
	}
	now := time.Now()
	if !f.lastDump.IsZero() && now.Sub(f.lastDump) < f.cooldown {
		return 0, ErrFlightRecorderCooldown
	}
	n, err := f.fr.WriteTo(w)
	if err != nil {
		return n, fmt.Errorf("obs: write flight recorder snapshot: %w", err)
	}
	f.lastDump = now
	return n, nil
}

func (f *FlightRecorder) HTTPHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var buf bytes.Buffer
		if _, err := f.Snapshot(&buf); err != nil {
			switch {
			case errors.Is(err, ErrFlightRecorderDisabled):
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
			case errors.Is(err, ErrFlightRecorderCooldown):
				http.Error(w, err.Error(), http.StatusTooManyRequests)
			default:
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="bowl-flight-trace.out"`)
		_, _ = w.Write(buf.Bytes())
	})
}
