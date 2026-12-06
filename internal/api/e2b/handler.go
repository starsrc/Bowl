package e2b

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/api/httpauth"
	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/sandbox"
)

const (
	defaultTemplateID = "base"
	headerAPIKey      = "X-API-Key"
)

type sandboxRecord struct {
	templateID string
	alias      string
	metadata   map[string]string
	envVars    map[string]string
	startedAt  time.Time
	endAt      time.Time
}

type handler struct {
	backend        Backend
	workspace      WorkspaceStore
	authenticator  *httpauth.Authenticator
	maxFileBytes   int64
	maxExecBytes   int64
	defaultTimeout time.Duration
	now            func() time.Time
	logger         *slog.Logger

	mu      sync.RWMutex
	records map[string]sandboxRecord
}

func NewHandler(opts HandlerOptions) (http.Handler, error) {
	if opts.Backend == nil {
		return nil, errors.New("e2b backend must not be nil")
	}
	maxFileBytes := opts.MaxFileBytes
	if maxFileBytes <= 0 {
		maxFileBytes = DefaultMaxFileBytes
	}
	maxExecBytes := opts.MaxExecBytes
	if maxExecBytes <= 0 {
		maxExecBytes = DefaultMaxExecBytes
	}
	defaultTimeout := opts.DefaultTimeout
	if defaultTimeout <= 0 {
		defaultTimeout = DefaultSandboxTimeout
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &handler{
		backend:        opts.Backend,
		workspace:      opts.Workspace,
		authenticator:  opts.Authenticator,
		maxFileBytes:   maxFileBytes,
		maxExecBytes:   maxExecBytes,
		defaultTimeout: defaultTimeout,
		now:            nowFn,
		logger:         logger,
		records:        make(map[string]sandboxRecord),
	}, nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, err := h.authenticateRequest(r)
	if err != nil {
		w.Header().Set("WWW-Authenticate", `Bearer realm="bowl-e2b"`)
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	r = r.WithContext(ctx)

	segments, ok := splitRoutePath(r)
	if !ok || len(segments) == 0 || segments[0] != "sandboxes" {
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	switch len(segments) {
	case 1:
		switch r.Method {
		case http.MethodPost:
			h.handleCreateSandbox(w, r)
		case http.MethodGet:
			h.handleListSandboxes(w, r)
		default:
			w.Header().Set("Allow", "GET, POST")
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	case 2:
		sandboxID := segments[1]
		switch r.Method {
		case http.MethodGet:
			h.handleGetSandbox(w, r, sandboxID)
		case http.MethodDelete:
			h.handleDeleteSandbox(w, r, sandboxID)
		default:
			w.Header().Set("Allow", "GET, DELETE")
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	case 3:
		sandboxID := segments[1]
		switch segments[2] {
		case "timeout":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", "POST")
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			h.handleSetTimeout(w, r, sandboxID)
		case "pause":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", "POST")
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			h.handlePauseSandbox(w, r, sandboxID)
		case "resume":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", "POST")
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			h.handleResumeSandbox(w, r, sandboxID)
		case "commands":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", "POST")
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			h.handleRunCommand(w, r, sandboxID)
		case "files":
			switch r.Method {
			case http.MethodGet:
				h.handleReadFile(w, r, sandboxID)
			case http.MethodPut, http.MethodPost:
				h.handleWriteFile(w, r, sandboxID)
			default:
				w.Header().Set("Allow", "GET, PUT, POST")
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			}
		default:
			writeError(w, http.StatusNotFound, "not found")
		}
	case 4:
		sandboxID := segments[1]
		if segments[2] == "previews" {
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", "GET")
				writeError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			h.handleGetPreview(w, r, sandboxID, segments[3])
			return
		}
		writeError(w, http.StatusNotFound, "not found")
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

func (h *handler) authenticateRequest(r *http.Request) (context.Context, error) {
	if h.authenticator == nil || !h.authenticator.Enabled() {
		return r.Context(), errors.New("e2b authenticator is not configured")
	}
	ctx := r.Context()
	if r.TLS != nil && len(r.TLS.VerifiedChains) > 0 && !httpauth.IsMTLSVerified(ctx) {
		ctx = httpauth.WithMTLSVerified(ctx, true)
	}

	apiKeys := r.Header.Values(headerAPIKey)
	if len(apiKeys) > 1 {
		return ctx, errors.New("multiple api key headers")
	}
	if len(apiKeys) == 1 {
		key := apiKeys[0]
		if key == "" || strings.TrimSpace(key) != key {
			return ctx, errors.New("invalid api key header")
		}
		authHeaders := http.Header{
			"Authorization": {"Bearer " + key},
		}
		if err := h.authenticator.Authenticate(ctx, authHeaders); err != nil {
			return ctx, err
		}
		if len(r.Header.Values("Authorization")) > 0 {
			if err := h.authenticator.Authenticate(ctx, r.Header); err != nil {
				return ctx, err
			}
		}
		return ctx, nil
	}

	if err := h.authenticator.Authenticate(ctx, r.Header); err != nil {
		return ctx, err
	}
	return ctx, nil
}

func splitRoutePath(r *http.Request) ([]string, bool) {
	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if !strings.HasPrefix(rawPath, "/") {
		return nil, false
	}
	trimmed := strings.TrimPrefix(rawPath, "/")
	if trimmed == "" {
		return nil, false
	}
	rawParts := strings.Split(trimmed, "/")
	parts := make([]string, 0, len(rawParts))
	for _, raw := range rawParts {
		if raw == "" || raw == "." || raw == ".." {
			return nil, false
		}
		lower := strings.ToLower(raw)
		if strings.Contains(lower, "%2f") || strings.Contains(lower, "%5c") || strings.Contains(lower, "%00") {
			return nil, false
		}
		decoded, err := url.PathUnescape(raw)
		if err != nil || decoded == "" || decoded == "." || decoded == ".." {
			return nil, false
		}
		if strings.ContainsAny(decoded, "/\\\x00") {
			return nil, false
		}
		parts = append(parts, decoded)
	}
	return parts, true
}

func (h *handler) handleCreateSandbox(w http.ResponseWriter, r *http.Request) {
	var req CreateSandboxRequest
	if err := decodeJSONBody(w, r, &req, true); err != nil {
		writeDecodeError(w, err)
		return
	}
	if req.Timeout < 0 || req.Timeout > MaxSandboxTimeoutSeconds {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("timeout must be between 1 and %d seconds", MaxSandboxTimeoutSeconds))
		return
	}
	if err := validateEnvMap(req.EnvVars); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	netMode := sandbox.NetworkModeNone
	if req.AllowInternetAccess != nil && *req.AllowInternetAccess {
		netMode = sandbox.NetworkModeEgress
	}

	sandboxID, err := generateSandboxID()
	if err != nil {
		h.logger.Error("e2b generate sandbox id failed", "error", err)
		writeError(w, http.StatusInternalServerError, "failed to generate sandbox id")
		return
	}

	info, err := h.backend.CreateSandbox(r.Context(), sandbox.CreateSandboxRequest{
		SandboxID:   sandboxID,
		NetworkMode: netMode,
	})
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	startedAt := info.CreatedAt.UTC()
	if startedAt.IsZero() {
		startedAt = h.now().UTC()
	}
	ttl := h.defaultTimeout
	if req.Timeout > 0 {
		ttl = time.Duration(req.Timeout) * time.Second
	}
	templateID := strings.TrimSpace(req.TemplateID)
	if templateID == "" {
		templateID = defaultTemplateID
	}
	rec := sandboxRecord{
		templateID: templateID,
		alias:      strings.TrimSpace(req.Alias),
		metadata:   maps.Clone(req.Metadata),
		envVars:    maps.Clone(req.EnvVars),
		startedAt:  startedAt,
		endAt:      startedAt.Add(ttl),
	}
	h.mu.Lock()
	h.records[info.SandboxID] = rec
	h.mu.Unlock()

	writeJSON(w, http.StatusCreated, h.toSandboxResponse(info, rec, true))
}

func (h *handler) handleListSandboxes(w http.ResponseWriter, r *http.Request) {
	infos, err := h.backend.ListSandboxes(r.Context())
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	h.mu.RLock()
	out := make([]SandboxResponse, 0, len(infos))
	for i := range infos {
		rec, ok := h.records[infos[i].SandboxID]
		out = append(out, h.toSandboxResponse(infos[i], rec, ok))
	}
	h.mu.RUnlock()

	writeJSON(w, http.StatusOK, out)
}

func (h *handler) handleGetSandbox(w http.ResponseWriter, r *http.Request, sandboxID string) {
	info, err := h.backend.GetSandbox(r.Context(), sandboxID)
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	h.mu.RLock()
	rec, ok := h.records[info.SandboxID]
	h.mu.RUnlock()

	writeJSON(w, http.StatusOK, h.toSandboxResponse(info, rec, ok))
}

func (h *handler) handleDeleteSandbox(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if err := h.backend.DeleteSandbox(r.Context(), sandbox.DeleteSandboxRequest{SandboxID: sandboxID}); err != nil {
		h.writeBackendError(w, err)
		return
	}
	h.mu.Lock()
	delete(h.records, sandboxID)
	h.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) handleSetTimeout(w http.ResponseWriter, r *http.Request, sandboxID string) {
	var req SetTimeoutRequest
	if err := decodeJSONBody(w, r, &req, false); err != nil {
		writeDecodeError(w, err)
		return
	}
	if req.Timeout <= 0 || req.Timeout > MaxSandboxTimeoutSeconds {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("timeout must be between 1 and %d seconds", MaxSandboxTimeoutSeconds))
		return
	}

	info, err := h.backend.GetSandbox(r.Context(), sandboxID)
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	endAt := h.now().UTC().Add(time.Duration(req.Timeout) * time.Second)
	h.mu.Lock()
	rec, ok := h.records[info.SandboxID]
	if !ok {
		startedAt := info.CreatedAt.UTC()
		if startedAt.IsZero() {
			startedAt = h.now().UTC()
		}
		rec = sandboxRecord{
			templateID: defaultTemplateID,
			startedAt:  startedAt,
		}
	}
	rec.endAt = endAt
	h.records[info.SandboxID] = rec
	h.mu.Unlock()

	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) handlePauseSandbox(w http.ResponseWriter, r *http.Request, sandboxID string) {
	if _, err := h.backend.HibernateSandbox(r.Context(), sandboxID); err != nil {
		h.writeBackendError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) handleResumeSandbox(w http.ResponseWriter, r *http.Request, sandboxID string) {
	var req ResumeSandboxRequest
	if err := decodeJSONBody(w, r, &req, true); err != nil {
		writeDecodeError(w, err)
		return
	}
	if req.Timeout < 0 || req.Timeout > MaxSandboxTimeoutSeconds {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("timeout must be between 1 and %d seconds", MaxSandboxTimeoutSeconds))
		return
	}

	info, err := h.backend.WakeSandbox(r.Context(), sandboxID)
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	h.mu.Lock()
	rec, ok := h.records[info.SandboxID]
	if req.Timeout > 0 {
		if !ok {
			startedAt := info.CreatedAt.UTC()
			if startedAt.IsZero() {
				startedAt = h.now().UTC()
			}
			rec = sandboxRecord{
				templateID: defaultTemplateID,
				startedAt:  startedAt,
			}
			ok = true
		}
		rec.endAt = h.now().UTC().Add(time.Duration(req.Timeout) * time.Second)
		h.records[info.SandboxID] = rec
	}
	h.mu.Unlock()

	writeJSON(w, http.StatusOK, h.toSandboxResponse(info, rec, ok))
}

func (h *handler) handleRunCommand(w http.ResponseWriter, r *http.Request, sandboxID string) {
	var req RunCommandRequest
	if err := decodeJSONBody(w, r, &req, false); err != nil {
		writeDecodeError(w, err)
		return
	}
	if strings.TrimSpace(req.Cmd) == "" {
		writeError(w, http.StatusBadRequest, "cmd must not be empty")
		return
	}
	if err := validateEnvMap(req.Envs); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	h.mu.RLock()
	rec := h.records[sandboxID]
	mergedEnvs := maps.Clone(rec.envVars)
	h.mu.RUnlock()

	if len(req.Envs) > 0 {
		if mergedEnvs == nil {
			mergedEnvs = make(map[string]string, len(req.Envs))
		}
		maps.Copy(mergedEnvs, req.Envs)
	}

	var envSlice []string
	if len(mergedEnvs) > 0 {
		keys := make([]string, 0, len(mergedEnvs))
		for k := range mergedEnvs {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		envSlice = make([]string, 0, len(keys))
		for _, k := range keys {
			envSlice = append(envSlice, k+"="+mergedEnvs[k])
		}
	}

	command := make([]string, 0, 1+len(req.Args))
	command = append(command, req.Cmd)
	command = append(command, req.Args...)

	stdoutBuf := &cappedBuffer{limit: h.maxExecBytes}
	stderrBuf := &cappedBuffer{limit: h.maxExecBytes}

	waitResp, err := h.backend.Exec(r.Context(), sandboxID, sandbox.ExecRequest{
		Command: command,
		Env:     envSlice,
		WorkDir: req.Cwd,
	}, stdoutBuf, stderrBuf)
	if err != nil {
		h.writeBackendError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, RunCommandResponse{
		ExitCode: waitResp.ExitCode,
		Stdout:   stdoutBuf.String(),
		Stderr:   stderrBuf.String(),
	})
}

func (h *handler) handleGetPreview(w http.ResponseWriter, r *http.Request, sandboxID, rawPort string) {
	portNum, err := strconv.Atoi(rawPort)
	if err != nil || portNum < 1 || portNum > 65535 {
		writeError(w, http.StatusBadRequest, "port must be between 1 and 65535")
		return
	}
	port := uint16(portNum)
	visibility := sandbox.PreviewVisibility(strings.ToLower(strings.TrimSpace(r.URL.Query().Get("visibility"))))

	route, err := h.backend.ResolvePreview(r.Context(), sandboxID, port)
	if err != nil {
		if !errors.Is(err, sandbox.ErrPreviewNotFound) {
			h.writeBackendError(w, err)
			return
		}
		route, err = h.backend.CreatePreview(r.Context(), sandbox.CreatePreviewRequest{
			SandboxID:  sandboxID,
			Port:       port,
			Visibility: visibility,
		})
		if err != nil {
			h.writeBackendError(w, err)
			return
		}
	}

	writeJSON(w, http.StatusOK, PreviewResponse{
		URL:        route.URL,
		Port:       route.Port,
		SandboxID:  route.SandboxID,
		Visibility: string(route.Visibility),
		Token:      route.Token,
	})
}

type cappedBuffer struct {
	buf   bytes.Buffer
	limit int64
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.limit > 0 {
		remaining := b.limit - int64(b.buf.Len())
		if remaining <= 0 {
			return len(p), nil
		}
		if int64(len(p)) > remaining {
			_, _ = b.buf.Write(p[:remaining])
			return len(p), nil
		}
	}
	_, _ = b.buf.Write(p)
	return len(p), nil
}

func (b *cappedBuffer) String() string {
	return b.buf.String()
}

func (h *handler) toSandboxResponse(info sandbox.Info, rec sandboxRecord, hasRec bool) SandboxResponse {
	clientID := info.SandboxID
	if info.SandboxInstanceUID != uuid.Nil {
		clientID = info.SandboxInstanceUID.String()
	}
	startedAt := info.CreatedAt.UTC()
	if startedAt.IsZero() {
		startedAt = h.now().UTC()
	}
	templateID := defaultTemplateID
	alias := ""
	var metadata map[string]string
	endAt := startedAt.Add(h.defaultTimeout)
	if hasRec {
		if rec.templateID != "" {
			templateID = rec.templateID
		}
		alias = rec.alias
		metadata = maps.Clone(rec.metadata)
		if !rec.startedAt.IsZero() {
			startedAt = rec.startedAt
		}
		if !rec.endAt.IsZero() {
			endAt = rec.endAt
		}
	}
	return SandboxResponse{
		SandboxID:  info.SandboxID,
		TemplateID: templateID,
		ClientID:   clientID,
		Alias:      alias,
		StartedAt:  startedAt,
		EndAt:      endAt,
		Metadata:   metadata,
		State:      mapSandboxState(info.State),
	}
}

func mapSandboxState(state computestore.SandboxState) string {
	switch state {
	case computestore.StateRunning:
		return "running"
	case computestore.StateHibernated:
		return "paused"
	default:
		return string(state)
	}
}

func generateSandboxID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return "e2b-" + hex.EncodeToString(buf[:]), nil
}

func validateEnvMap(envs map[string]string) error {
	for k, v := range envs {
		if k == "" || strings.ContainsAny(k, "=\x00") {
			return fmt.Errorf("invalid environment variable name %q", k)
		}
		if strings.ContainsRune(v, '\x00') {
			return fmt.Errorf("invalid environment variable value for %q", k)
		}
	}
	return nil
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	limited := http.MaxBytesReader(w, r.Body, DefaultMaxJSONBodyBytes)
	dec := json.NewDecoder(limited)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) && allowEmpty {
			return nil
		}
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != nil && !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON content")
	}
	return nil
}

func writeDecodeError(w http.ResponseWriter, err error) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	writeError(w, http.StatusBadRequest, "invalid JSON request body")
}

func (h *handler) writeBackendError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, sandbox.ErrNotFound), errors.Is(err, sandbox.ErrPreviewNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, sandbox.ErrInvalidRequest), errors.Is(err, sandbox.ErrInvalidNetworkMode):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, sandbox.ErrHibernated),
		errors.Is(err, sandbox.ErrNotRunning),
		errors.Is(err, sandbox.ErrAlreadyExists),
		errors.Is(err, sandbox.ErrInstanceUIDMismatch):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, sandbox.ErrProcWaitLimitReached):
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, sandbox.ErrPreviewDisabled),
		errors.Is(err, sandbox.ErrNetworkDisabled),
		errors.Is(err, sandbox.ErrNetworkUnavailable),
		errors.Is(err, sandbox.ErrManagerClosed):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		h.logger.Error("e2b backend error", "error", err)
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	payload, _ := json.Marshal(ErrorResponse{
		Code:    status,
		Message: msg,
	})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}
