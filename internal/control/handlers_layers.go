package control

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume"
)

func (h *httpServer) requireLayers() error {
	if h.svc.layers == nil {
		return fmt.Errorf("%w: layer store is not configured", errUnsupported)
	}
	return nil
}

func layerRefFromRequest(r *http.Request) string {
	if q := strings.TrimSpace(r.URL.Query().Get("ref")); q != "" {
		return q
	}
	return strings.TrimSpace(r.PathValue("ref"))
}

func (h *httpServer) handlePullLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PullLayerRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	rec, err := h.svc.layers.Pull(r.Context(), req.Ref, layer.PullOptions{
		OS:        req.OS,
		Arch:      req.Arch,
		PlainHTTP: req.PlainHTTP,
		Username:  req.Username,
		Password:  req.Password,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, layerToAPI(rec))
}

func (h *httpServer) handlePushLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PushLayerRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	dgst, err := h.svc.layers.Push(r.Context(), req.LocalRef, req.TargetRef, layer.PushOptions{
		PlainHTTP: req.PlainHTTP,
		Username:  req.Username,
		Password:  req.Password,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.PushLayerResponse{
		Digest:    dgst,
		TargetRef: req.TargetRef,
	})
}

func (h *httpServer) handlePackLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PackLayerRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	rec, err := h.svc.layers.Pack(r.Context(), layer.PackOptions{
		Dir:          req.Dir,
		ManifestPath: req.ManifestPath,
		Ref:          req.Ref,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, layerToAPI(rec))
}

func (h *httpServer) handleExtractLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ExtractLayerRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	var rt *layer.RuntimeConfig
	if req.Runtime != nil {
		rt = &layer.RuntimeConfig{
			Path:    req.Runtime.Path,
			Env:     req.Runtime.Env,
			Workdir: req.Runtime.Workdir,
			User:    req.Runtime.User,
		}
	}
	rec, err := h.svc.layers.Extract(r.Context(), layer.ExtractOptions{
		VolumeID: volume.VolumeID(req.VolumeID),
		Ref:      req.Ref,
		BaseRef:  req.BaseRef,
		Mode:     layer.ExtractMode(req.Mode),
		Subpath:  req.Subpath,
		Kind:     layer.Kind(req.Kind),
		Name:     req.Name,
		Version:  req.Version,
		Prefix:   req.Prefix,
		Compat: layer.Compat{
			OS:   req.Compat.OS,
			Arch: req.Compat.Arch,
			ABI:  layer.ABI(req.Compat.ABI),
		},
		Runtime:     rt,
		Compression: req.Compression,
		TargetRef:   req.TargetRef,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, layerToAPI(rec))
}

func (h *httpServer) handleExportLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ExportLayerRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.layers.ExportOCILayout(r.Context(), req.Ref, req.DestPath); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.ExportLayerResponse{
		Ref:      req.Ref,
		DestPath: req.DestPath,
	})
}

func (h *httpServer) handleListLayers(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	kind := layer.Kind(strings.TrimSpace(r.URL.Query().Get("kind")))
	recs, err := h.svc.layers.List(r.Context(), layer.ListFilter{Kind: kind})
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.LayerInfo, len(recs))
	for i, rec := range recs {
		out[i] = layerToAPI(rec)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	rec, err := h.svc.layers.Get(r.Context(), layerRefFromRequest(r))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, layerToAPI(rec))
}

func (h *httpServer) handleDeleteLayer(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.layers.Delete(r.Context(), layerRefFromRequest(r)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handlePruneLayers(w http.ResponseWriter, r *http.Request) {
	if err := h.requireLayers(); err != nil {
		writeError(w, err)
		return
	}
	var req api.PruneLayersRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	res, err := h.svc.layers.Prune(r.Context(), layer.PruneOptions{
		EvictComposeCache:  req.EvictComposeCache,
		KeepComposeEntries: req.KeepComposeEntries,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.PruneLayersResponse{
		DeletedArtifacts:      res.DeletedArtifacts,
		DeletedBlobs:          res.DeletedBlobs,
		ReclaimedBytes:        res.ReclaimedBytes,
		EvictedComposeEntries: res.EvictedComposeEntries,
	})
}
