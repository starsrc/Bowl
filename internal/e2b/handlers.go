package e2b

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const maxJSONBodyBytes = 1 << 20

func NewHTTPHandler(svc *Service) http.Handler {
	mux := http.NewServeMux()
	h := &httpHandler{svc: svc}

	mux.HandleFunc("POST /v2/sandboxes", h.handleCreateSandbox)
	mux.HandleFunc("POST /sandboxes", h.handleCreateSandbox)
	mux.HandleFunc("GET /v2/sandboxes", h.handleListSandboxes)
	mux.HandleFunc("GET /sandboxes", h.handleListSandboxes)
	mux.HandleFunc("GET /sandboxes/{sandboxID}", h.handleGetSandbox)
	mux.HandleFunc("DELETE /sandboxes/{sandboxID}", h.handleDeleteSandbox)
	mux.HandleFunc("POST /sandboxes/{sandboxID}/timeout", h.handleSetTimeout)
	mux.HandleFunc("POST /sandboxes/{sandboxID}/pause", h.handlePauseSandbox)
	mux.HandleFunc("POST /v2/sandboxes/{sandboxID}/connect", h.handleConnectSandbox)
	mux.HandleFunc("POST /sandboxes/{sandboxID}/connect", h.handleConnectSandbox)
	mux.HandleFunc("GET /templates", h.handleListTemplates)

	return AuthMiddleware(svc.cfg.APIKeys, mux)
}

type httpHandler struct {
	svc *Service
}

func (h *httpHandler) handleCreateSandbox(w http.ResponseWriter, r *http.Request) {
	var req CreateSandboxRequest
	if err := decodeJSONBody(w, r, &req, true); err != nil {
		WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := h.svc.Create(r.Context(), req)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (h *httpHandler) handleListSandboxes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := ListFilter{
		Template:  strings.TrimSpace(q.Get("template")),
		Order:     strings.TrimSpace(q.Get("order")),
		NextToken: strings.TrimSpace(q.Get("nextToken")),
	}

	if rawMeta := q.Get("metadata"); rawMeta != "" {
		parsed, err := url.ParseQuery(rawMeta)
		if err != nil {
			WriteError(w, http.StatusBadRequest, "invalid metadata filter")
			return
		}
		meta := make(map[string]string, len(parsed))
		for k, vals := range parsed {
			if len(vals) > 0 {
				meta[k] = vals[0]
			}
		}
		filter.Metadata = meta
	}

	for _, rawState := range q["state"] {
		for _, part := range strings.Split(rawState, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				filter.States = append(filter.States, trimmed)
			}
		}
	}

	if rawAfter := strings.TrimSpace(q.Get("startedAfter")); rawAfter != "" {
		t, err := time.Parse(time.RFC3339, rawAfter)
		if err != nil {
			WriteError(w, http.StatusBadRequest, "invalid startedAfter timestamp")
			return
		}
		filter.StartedAfter = &t
	}

	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n <= 0 {
			WriteError(w, http.StatusBadRequest, "invalid limit")
			return
		}
		filter.Limit = n
	}

	res, err := h.svc.List(r.Context(), filter)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	w.Header().Set("X-Total-Running", strconv.Itoa(res.TotalRunning))
	if res.NextToken != "" {
		w.Header().Set("X-Next-Token", res.NextToken)
	}
	writeJSON(w, http.StatusOK, res.Sandboxes)
}

func (h *httpHandler) handleGetSandbox(w http.ResponseWriter, r *http.Request) {
	sandboxID := r.PathValue("sandboxID")
	detail, err := h.svc.Get(r.Context(), sandboxID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (h *httpHandler) handleDeleteSandbox(w http.ResponseWriter, r *http.Request) {
	sandboxID := r.PathValue("sandboxID")
	if err := h.svc.Delete(r.Context(), sandboxID); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpHandler) handleSetTimeout(w http.ResponseWriter, r *http.Request) {
	sandboxID := r.PathValue("sandboxID")
	var req TimeoutRequest
	if err := decodeJSONBody(w, r, &req, false); err != nil {
		WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Timeout == nil {
		WriteError(w, http.StatusBadRequest, "timeout is required")
		return
	}
	if err := h.svc.SetTimeout(r.Context(), sandboxID, *req.Timeout); err != nil {
		writeServiceError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpHandler) handlePauseSandbox(w http.ResponseWriter, _ *http.Request) {
	WriteError(w, http.StatusNotImplemented, "sandbox pause/resume is not supported")
}

func (h *httpHandler) handleConnectSandbox(w http.ResponseWriter, r *http.Request) {
	sandboxID := r.PathValue("sandboxID")
	var req ConnectRequest
	if err := decodeJSONBody(w, r, &req, true); err != nil {
		WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := h.svc.Connect(r.Context(), sandboxID, req.Timeout)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *httpHandler) handleListTemplates(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.svc.ListTemplates())
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	limited := http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	dec := json.NewDecoder(limited)
	err := dec.Decode(dst)
	if err != nil {
		if errors.Is(err, io.EOF) && allowEmpty {
			return nil
		}
		return errors.New("invalid json body")
	}
	return nil
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		WriteError(w, http.StatusNotFound, "sandbox not found")
	case errors.Is(err, ErrInvalidInput):
		WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrNotSupported):
		WriteError(w, http.StatusNotImplemented, err.Error())
	default:
		WriteError(w, http.StatusInternalServerError, err.Error())
	}
}
