package control

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/websocket"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
)

const maxBatchMetricsIDs = 100

func (s *Service) handleCreateSandbox(w http.ResponseWriter, r *http.Request) {
	var req api.CreateSandboxRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	var ttl time.Duration
	if req.TTL != "" {
		var err error
		if ttl, err = time.ParseDuration(req.TTL); err != nil {
			writeError(w, fmt.Errorf("%w: invalid ttl %q: %v", ErrInvalidInput, req.TTL, err))
			return
		}
	}
	var idleTimeout *time.Duration
	if req.IdleTimeout != nil {
		parsed, err := time.ParseDuration(*req.IdleTimeout)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid idle_timeout %q: %v", ErrInvalidInput, *req.IdleTimeout, err))
			return
		}
		idleTimeout = &parsed
	}
	var lifecycle sandbox.LifecyclePolicy
	if req.Lifecycle != nil {
		lifecycle = sandbox.LifecyclePolicy{
			OnTimeout:  sandbox.TimeoutAction(req.Lifecycle.OnTimeout),
			AutoResume: req.Lifecycle.AutoResume,
		}
	}
	sb, err := s.sandboxes.Create(r.Context(), sandbox.CreateSpec{
		EnvName:         req.EnvName,
		EnvVersion:      req.EnvVersion,
		VCPU:            req.VCPU,
		MemoryMB:        req.MemoryMB,
		RootfsSizeBytes: req.RootfsSizeBytes,
		TTL:             ttl,
		IdleTimeout:     idleTimeout,
		Lifecycle:       lifecycle,
		Env:             req.Env,
		Metadata:        req.Metadata,
		Network:         (*sbnet.Policy)(req.Network),
		IdempotencyKey:  r.Header.Get(api.HeaderIdempotencyKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sandboxToAPI(sb))
}

func (s *Service) handleListSandboxes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := sandbox.ListFilter{EnvName: q.Get("env")}
	for _, raw := range q["state"] {
		for part := range strings.SplitSeq(raw, ",") {
			if part != "" {
				filter.States = append(filter.States, sandbox.State(part))
			}
		}
	}
	for key, vals := range q {
		if k, ok := strings.CutPrefix(key, "metadata."); ok && k != "" {
			if filter.Metadata == nil {
				filter.Metadata = make(map[string]string)
			}
			filter.Metadata[k] = vals[0]
		}
	}
	items, err := s.sandboxes.List(r.Context(), filter)
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.SandboxInfo, len(items))
	for i, sb := range items {
		out[i] = sandboxToAPI(sb)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleGetSandbox(w http.ResponseWriter, r *http.Request) {
	sb, err := s.sandboxes.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sandboxToAPI(sb))
}

func (s *Service) handleDeleteSandbox(w http.ResponseWriter, r *http.Request) {
	if err := s.sandboxes.Kill(r.Context(), r.PathValue("id")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handlePauseSandbox(w http.ResponseWriter, r *http.Request) {
	sb, err := s.sandboxes.Pause(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sandboxToAPI(sb))
}

func (s *Service) handleResumeSandbox(w http.ResponseWriter, r *http.Request) {
	sb, err := s.sandboxes.Resume(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sandboxToAPI(sb))
}

func (s *Service) handleSnapshotSandbox(w http.ResponseWriter, r *http.Request) {
	var req api.SnapshotSandboxRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	ver, err := s.sandboxes.Snapshot(r.Context(), r.PathValue("id"), sandbox.SnapshotSpec(req))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, envVersionToAPI(ver))
}

func (s *Service) handleRollbackSandbox(w http.ResponseWriter, r *http.Request) {
	var req api.RollbackSandboxRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	sb, err := s.sandboxes.Rollback(r.Context(), r.PathValue("id"), sandbox.RollbackSpec(req))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sandboxToAPI(sb))
}

func (s *Service) handleUpdateSandboxNetwork(w http.ResponseWriter, r *http.Request) {
	var req api.UpdateSandboxNetworkRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if req.AllowInternetAccess == nil {
		writeError(w, fmt.Errorf("%w: allow_internet_access is required", ErrInvalidInput))
		return
	}
	sb, err := s.sandboxes.UpdateNetwork(r.Context(), r.PathValue("id"), sbnet.Policy{
		AllowInternetAccess: *req.AllowInternetAccess,
		DenyOut:             req.DenyOut,
		AllowOut:            req.AllowOut,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sandboxToAPI(sb))
}

func (s *Service) handleExecSandbox(w http.ResponseWriter, r *http.Request) {
	var req api.ExecSandboxRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	res, err := s.sandboxes.Exec(r.Context(), r.PathValue("id"), agentproto.ExecRequest(req))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.ExecSandboxResponse(res))
}

func (s *Service) handleCommands(w http.ResponseWriter, r *http.Request) {
	var req api.StartCommandRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	id := r.PathValue("id")
	if req.Background {
		info, err := s.sandboxes.StartCommand(r.Context(), id, agentproto.CommandRequest(req))
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, api.ProcessInfo(info))
		return
	}
	streamCommandEvents(w, r, func(onEvent func(agentproto.CommandEvent) error) error {
		return s.sandboxes.StreamCommand(r.Context(), id, agentproto.CommandRequest(req), onEvent)
	})
}

func (s *Service) handleListCommands(w http.ResponseWriter, r *http.Request) {
	items, err := s.sandboxes.ListCommands(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.ProcessInfo, len(items))
	for i, item := range items {
		out[i] = api.ProcessInfo(item)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleAttachCommand(w http.ResponseWriter, r *http.Request) {
	pid, err := parsePIDParam(r)
	if err != nil {
		writeError(w, err)
		return
	}
	id := r.PathValue("id")
	streamCommandEvents(w, r, func(onEvent func(agentproto.CommandEvent) error) error {
		return s.sandboxes.AttachCommand(r.Context(), id, pid, onEvent)
	})
}

func (s *Service) handleCommandStdin(w http.ResponseWriter, r *http.Request) {
	pid, err := parsePIDParam(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.CommandStdinRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.sandboxes.SendStdin(r.Context(), r.PathValue("id"), pid, agentproto.StdinRequest(req)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleKillCommand(w http.ResponseWriter, r *http.Request) {
	pid, err := parsePIDParam(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.KillCommandRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.sandboxes.KillCommand(r.Context(), r.PathValue("id"), pid, agentproto.KillRequest(req)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleCreatePTY(w http.ResponseWriter, r *http.Request) {
	var req api.CreatePTYRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	info, err := s.sandboxes.CreatePTY(r.Context(), r.PathValue("id"), agentproto.PTYRequest(req))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, api.ProcessInfo(info))
}

func (s *Service) handlePTYWS(w http.ResponseWriter, r *http.Request) {
	pid, err := parsePIDParam(r)
	if err != nil {
		writeError(w, err)
		return
	}
	guestConn, err := s.sandboxes.AttachPTY(r.Context(), r.PathValue("id"), pid)
	if err != nil {
		writeError(w, err)
		return
	}
	defer guestConn.Close()

	wsSrv := websocket.Server{
		Handshake: func(*websocket.Config, *http.Request) error { return nil },
		Handler: func(ws *websocket.Conn) {
			defer ws.Close()
			ws.PayloadType = websocket.BinaryFrame

			outDone := make(chan struct{})
			go func() {
				defer close(outDone)
				_, _ = io.Copy(ws, guestConn)
				_ = ws.Close()
			}()
			_, _ = io.Copy(guestConn, ws)
			_ = guestConn.Close()
			<-outDone
		},
	}
	wsSrv.ServeHTTP(w, r)
}

func (s *Service) handleResizePTY(w http.ResponseWriter, r *http.Request) {
	pid, err := parsePIDParam(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.ResizePTYRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.sandboxes.ResizePTY(r.Context(), r.PathValue("id"), pid, agentproto.PTYResizeRequest(req)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleAddSandboxSSHKey(w http.ResponseWriter, r *http.Request) {
	var req api.AddSandboxSSHKeyRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	key, err := s.sandboxes.AddSSHKey(r.Context(), r.PathValue("id"), req.PublicKey)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, api.SandboxSSHKeyInfo(key))
}

func (s *Service) handleListSandboxSSHKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := s.sandboxes.ListSSHKeys(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.SandboxSSHKeyInfo, len(keys))
	for i, k := range keys {
		out[i] = api.SandboxSSHKeyInfo(k)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleDeleteSandboxSSHKey(w http.ResponseWriter, r *http.Request) {
	if err := s.sandboxes.DeleteSSHKey(r.Context(), r.PathValue("id"), r.PathValue("key_id")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func parsePIDParam(r *http.Request) (int, error) {
	raw := r.PathValue("pid")
	pid, err := strconv.Atoi(raw)
	if err != nil || pid <= 0 {
		return 0, fmt.Errorf("%w: invalid pid %q", ErrInvalidInput, raw)
	}
	return pid, nil
}

func streamCommandEvents(w http.ResponseWriter, r *http.Request, run func(func(agentproto.CommandEvent) error) error) {
	useSSE := strings.Contains(r.Header.Get("Accept"), "text/event-stream")
	rc := http.NewResponseController(w)
	started := false

	err := run(func(ev agentproto.CommandEvent) error {
		if !started {
			started = true
			if useSSE {
				w.Header().Set("Content-Type", "text/event-stream")
			} else {
				w.Header().Set("Content-Type", "application/x-ndjson")
			}
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
		}
		raw, err := json.Marshal(api.CommandEvent(ev))
		if err != nil {
			return err
		}
		if useSSE {
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, raw); err != nil {
				return err
			}
		} else {
			if _, err := w.Write(append(raw, '\n')); err != nil {
				return err
			}
		}
		_ = rc.Flush()
		return nil
	})
	if err != nil && !started {
		writeError(w, err)
	}
}
func (s *Service) handleSandboxMetrics(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var start, end time.Time
	if raw := q.Get("start"); raw != "" {
		sec, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid start timestamp %q", ErrInvalidInput, raw))
			return
		}
		start = time.Unix(sec, 0)
	}
	if raw := q.Get("end"); raw != "" {
		sec, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid end timestamp %q", ErrInvalidInput, raw))
			return
		}
		end = time.Unix(sec, 0)
	}
	points, err := s.sandboxes.MetricsRange(r.PathValue("id"), start, end)
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.SandboxMetricPoint, len(points))
	for i, pt := range points {
		out[i] = api.SandboxMetricPoint(pt)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleBatchSandboxMetrics(w http.ResponseWriter, r *http.Request) {
	var ids []string
	for part := range strings.SplitSeq(r.URL.Query().Get("ids"), ",") {
		if part != "" {
			ids = append(ids, part)
		}
	}
	if len(ids) > maxBatchMetricsIDs {
		writeError(w, fmt.Errorf("%w: at most %d sandbox ids allowed", ErrInvalidInput, maxBatchMetricsIDs))
		return
	}
	batch := s.sandboxes.MetricsLatestBatch(ids)
	out := make(map[string]api.SandboxMetricPoint, len(batch))
	for id, pt := range batch {
		out[id] = api.SandboxMetricPoint(pt)
	}
	writeJSON(w, http.StatusOK, out)
}

func sandboxToAPI(sb sandbox.Sandbox) api.SandboxInfo {
	info := api.SandboxInfo{
		ID:              sb.ID,
		EnvName:         sb.EnvName,
		EnvVersion:      sb.EnvVersion,
		State:           string(sb.State),
		ErrorReason:     string(sb.ErrorReason),
		VCPU:            sb.Spec.VCPU,
		MemoryMB:        sb.Spec.MemoryMB,
		RootfsSizeBytes: sb.Spec.RootfsSizeBytes,
		Lifecycle: api.SandboxLifecyclePolicy{
			OnTimeout:  string(sb.Spec.Lifecycle.OnTimeout),
			AutoResume: sb.Spec.Lifecycle.AutoResume,
		},
		Env:          sb.Spec.Env,
		Metadata:     sb.Spec.Metadata,
		Network:      api.SandboxNetworkPolicy(sb.Network),
		HostIP:       sb.HostIP,
		AccessToken:  sb.AccessToken,
		CreatedAt:    sb.CreatedAt,
		LastActiveAt: sb.LastActiveAt,
		PausedAt:     sb.PausedAt,
		ExpiresAt:    sb.ExpiresAt,
	}
	if sb.Spec.TTL > 0 {
		info.TTL = sb.Spec.TTL.String()
	}
	if sb.Spec.IdleTimeout != nil && *sb.Spec.IdleTimeout > 0 {
		info.IdleTimeout = sb.Spec.IdleTimeout.String()
	}
	return info
}
