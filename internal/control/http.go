package control

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
)

const maxJSONBodyBytes = 16 << 20

type httpServer struct {
	svc *Service
}

func NewHTTPHandler(svc *Service) http.Handler {
	h := &httpServer{svc: svc}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /v1/health", h.handleHealth)

	mux.HandleFunc("POST /v1/volumes", h.handleCreateVolume)
	mux.HandleFunc("GET /v1/volumes", h.handleListVolumes)
	mux.HandleFunc("GET /v1/volumes/{id}", h.handleGetVolume)
	mux.HandleFunc("PATCH /v1/volumes/{id}/quota", h.handleUpdateVolumeQuota)
	mux.HandleFunc("DELETE /v1/volumes/{id}", h.handleDeleteVolume)

	mux.HandleFunc("POST /v1/volumes/{id}/branches", h.handleCreateBranch)
	mux.HandleFunc("GET /v1/volumes/{id}/branches", h.handleListBranches)
	mux.HandleFunc("GET /v1/volumes/{id}/branch", h.handleGetBranch)
	mux.HandleFunc("DELETE /v1/volumes/{id}/branch", h.handleDeleteBranch)
	mux.HandleFunc("POST /v1/volumes/{id}/branch/reset", h.handleResetBranch)
	mux.HandleFunc("POST /v1/volumes/{id}/commit", h.handleCommitVolume)

	mux.HandleFunc("GET /v1/volumes/{id}/commits/{commit_id}", h.handleGetCommit)
	mux.HandleFunc("GET /v1/volumes/{id}/log", h.handleLogCommits)
	mux.HandleFunc("GET /v1/volumes/{id}/resolve", h.handleResolveRef)

	mux.HandleFunc("GET /v1/volumes/{id}/diff", h.handleDiffVolume)
	mux.HandleFunc("POST /v1/volumes/{id}/merge", h.handleMergeVolume)

	mux.HandleFunc("GET /v1/volumes/{id}/fs/stat", h.handleStatPath)
	mux.HandleFunc("GET /v1/volumes/{id}/fs/ls", h.handleReadDir)
	mux.HandleFunc("GET /v1/volumes/{id}/fs/file", h.handleReadFile)
	mux.HandleFunc("PUT /v1/volumes/{id}/fs/file", h.handleWriteFile)
	mux.HandleFunc("DELETE /v1/volumes/{id}/fs/path", h.handleDeletePath)
	mux.HandleFunc("POST /v1/volumes/{id}/fs/mkdir", h.handleMkdir)
	mux.HandleFunc("POST /v1/volumes/{id}/fs/symlink", h.handleSymlink)
	mux.HandleFunc("POST /v1/volumes/{id}/fs/rename", h.handleRename)
	mux.HandleFunc("PATCH /v1/volumes/{id}/fs/attr", h.handleSetAttr)

	mux.HandleFunc("POST /v1/volumes/{id}/mounts", h.handleAcquireMount)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts", h.handleListMounts)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat", h.handleHeartbeatMount)
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", h.handleReleaseMount)

	mux.HandleFunc("POST /v1/layers/pull", h.handlePullLayer)
	mux.HandleFunc("POST /v1/layers/push", h.handlePushLayer)
	mux.HandleFunc("POST /v1/layers/pack", h.handlePackLayer)
	mux.HandleFunc("POST /v1/layers/export", h.handleExportLayer)
	mux.HandleFunc("POST /v1/layers/prune", h.handlePruneLayers)
	mux.HandleFunc("GET /v1/layers", h.handleListLayers)
	mux.HandleFunc("GET /v1/layers/{ref}", h.handleGetLayer)
	mux.HandleFunc("DELETE /v1/layers/{ref}", h.handleDeleteLayer)

	mux.HandleFunc("POST /v1/envs/prune", h.handlePruneEnvs)
	mux.HandleFunc("POST /v1/envs", h.handleCreateEnv)
	mux.HandleFunc("GET /v1/envs", h.handleListEnvs)
	mux.HandleFunc("GET /v1/envs/{id}", h.handleGetEnv)
	mux.HandleFunc("DELETE /v1/envs/{id}", h.handleDeleteEnv)
	mux.HandleFunc("POST /v1/envs/{id}/versions", h.handlePublishEnvVersion)
	mux.HandleFunc("GET /v1/envs/{id}/versions", h.handleListEnvVersions)
	mux.HandleFunc("GET /v1/envs/{id}/versions/{version}", h.handleGetEnvVersion)
	mux.HandleFunc("POST /v1/envs/{id}/activate", h.handleActivateEnvVersion)
	mux.HandleFunc("POST /v1/envs/{id}/prepare", h.handlePrepareEnv)

	return wrapObservability(svc, mux)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		if rec, ok := w.(errorRecorder); ok {
			rec.recordError(err, api.CodeInternal)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"internal","message":"failed to encode response"}}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func writeError(w http.ResponseWriter, err error) {
	status, body := mapError(err)
	if rec, ok := w.(errorRecorder); ok {
		rec.recordError(err, body.Code)
	}
	writeJSON(w, status, api.ErrorResponse{Error: body})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any, optional bool) error {
	if r.Body == nil || r.Body == http.NoBody {
		if optional {
			return nil
		}
		return fmt.Errorf("%w: request body is required", errInvalidInput)
	}
	limited := http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	dec := json.NewDecoder(limited)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) && optional {
			return nil
		}
		return fmt.Errorf("%w: invalid json body: %v", errInvalidInput, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: request body must contain a single JSON object", errInvalidInput)
	}
	return nil
}

func parseIntQuery(r *http.Request, name string) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid %s query parameter %q", errInvalidInput, name, raw)
	}
	return v, nil
}
