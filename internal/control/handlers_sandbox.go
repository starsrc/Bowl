package control

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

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
	sb, err := s.sandboxes.Create(r.Context(), sandbox.CreateSpec{
		EnvName:         req.EnvName,
		EnvVersion:      req.EnvVersion,
		VCPU:            req.VCPU,
		MemoryMB:        req.MemoryMB,
		RootfsSizeBytes: req.RootfsSizeBytes,
		TimeoutSec:      req.TimeoutSec,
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

func (s *Service) handleSetSandboxTimeout(w http.ResponseWriter, r *http.Request) {
	var req api.SetSandboxTimeoutRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	sb, err := s.sandboxes.SetTimeout(r.Context(), r.PathValue("id"), time.Duration(req.TimeoutSec)*time.Second)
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
	return api.SandboxInfo{
		ID:              sb.ID,
		EnvName:         sb.EnvName,
		EnvVersion:      sb.EnvVersion,
		State:           string(sb.State),
		ErrorReason:     string(sb.ErrorReason),
		VCPU:            sb.Spec.VCPU,
		MemoryMB:        sb.Spec.MemoryMB,
		RootfsSizeBytes: sb.Spec.RootfsSizeBytes,
		Env:             sb.Spec.Env,
		Metadata:        sb.Spec.Metadata,
		Network:         api.SandboxNetworkPolicy(sb.Network),
		HostIP:          sb.HostIP,
		CreatedAt:       sb.CreatedAt,
		ExpiresAt:       sb.ExpiresAt,
	}
}
