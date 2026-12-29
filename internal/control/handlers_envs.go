package control

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/env"
)

func (h *httpServer) requireEnvs() error {
	if h.svc.envs == nil {
		return fmt.Errorf("%w: env store is not configured", errUnsupported)
	}
	return nil
}

func (h *httpServer) handleCreateEnv(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateEnvRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	resp, err := h.svc.CreateEnv(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (h *httpServer) handleListEnvs(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	recipes, err := h.svc.envs.ListRecipes(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.EnvInfo, len(recipes))
	for i, rec := range recipes {
		out[i] = envToAPI(rec)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetEnv(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	rec, err := h.svc.envs.GetRecipe(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, envToAPI(rec))
}

func (h *httpServer) handleDeleteEnv(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.envs.DeleteRecipe(r.Context(), r.PathValue("id")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handlePublishEnvVersion(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PublishEnvVersionRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	ver, err := h.svc.envs.PublishVersion(r.Context(), r.PathValue("id"), env.PublishVersionOptions{
		Spec:     composeSpecFromAPI(req.Rootfs, req.Layers, req.OS, req.Arch, req.EnvOverrides),
		Activate: req.Activate,
		Message:  req.Message,
		Author:   req.Author,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, envVersionToAPI(ver))
}

func (h *httpServer) handleListEnvVersions(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	versions, err := h.svc.envs.ListVersions(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.EnvVersionInfo, len(versions))
	for i, v := range versions {
		out[i] = envVersionToAPI(v)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetEnvVersion(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	rawVer := strings.TrimSpace(r.PathValue("version"))
	parsed, err := strconv.ParseInt(rawVer, 10, 32)
	if err != nil || parsed < 0 {
		writeError(w, fmt.Errorf("%w: invalid version %q", errInvalidInput, rawVer))
		return
	}
	ver, err := h.svc.envs.GetVersion(r.Context(), r.PathValue("id"), int32(parsed))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, envVersionToAPI(ver))
}

func (h *httpServer) handleActivateEnvVersion(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ActivateEnvVersionRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	rec, err := h.svc.envs.SetActiveVersion(r.Context(), r.PathValue("id"), req.Version)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, envToAPI(rec))
}

func (h *httpServer) handlePrepareEnv(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PrepareEnvRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	img, err := h.svc.envs.PrepareImage(r.Context(), r.PathValue("id"), req.Version)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, preparedImageToAPI(img))
}

func (h *httpServer) handlePruneEnvs(w http.ResponseWriter, r *http.Request) {
	if err := h.requireEnvs(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PruneEnvsRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	res, err := h.svc.PruneEnvs(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}
