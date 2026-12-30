package control

import (
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/layer"
)

func (s *Service) handlePullLayer(w http.ResponseWriter, r *http.Request) {
	var req api.PullLayerRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	rec, err := s.layers.Pull(r.Context(), req.Ref, layer.PullOptions{
		Platform:  layer.Platform{OS: req.OS, Arch: req.Arch},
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

func (s *Service) handlePushLayer(w http.ResponseWriter, r *http.Request) {
	var req api.PushLayerRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	dgst, err := s.layers.Push(r.Context(), req.LocalRef, req.TargetRef, layer.PushOptions{
		PlainHTTP: req.PlainHTTP,
		Username:  req.Username,
		Password:  req.Password,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.PushLayerResponse{
		Digest:    dgst.String(),
		TargetRef: req.TargetRef,
	})
}

func (s *Service) handlePackLayer(w http.ResponseWriter, r *http.Request) {
	var req api.PackLayerRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	rec, err := s.layers.Pack(r.Context(), layer.PackOptions{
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

func (s *Service) handleExportLayer(w http.ResponseWriter, r *http.Request) {
	var req api.ExportLayerRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.layers.ExportOCILayout(r.Context(), req.Ref, req.DestPath); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleListLayers(w http.ResponseWriter, r *http.Request) {
	recs, err := s.layers.List(r.Context(), layer.Kind(r.URL.Query().Get("kind")))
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

func (s *Service) handleGetLayer(w http.ResponseWriter, r *http.Request) {
	rec, err := s.layers.Get(r.Context(), r.URL.Query().Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, layerToAPI(rec))
}

func (s *Service) handleDeleteLayer(w http.ResponseWriter, r *http.Request) {
	if err := s.layers.Delete(r.Context(), r.URL.Query().Get("ref")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handlePruneLayers(w http.ResponseWriter, r *http.Request) {
	res, err := s.layers.Prune(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.PruneLayersResponse{
		DeletedArtifacts: res.DeletedArtifacts,
		DeletedBlobs:     res.DeletedBlobs,
		ReclaimedBytes:   res.ReclaimedBytes,
	})
}

func layerToAPI(rec layer.ArtifactRecord) api.LayerInfo {
	digests := make([]string, len(rec.LayerDigests))
	for i, d := range rec.LayerDigests {
		digests[i] = d.String()
	}
	var rt *api.LayerRuntimeInfo
	if r := rec.Config.Runtime; r != nil && (len(r.Path) > 0 || len(r.Env) > 0 || r.Workdir != "" || r.User != "") {
		rt = &api.LayerRuntimeInfo{Path: r.Path, Env: r.Env, Workdir: r.Workdir, User: r.User}
	}
	return api.LayerInfo{
		Digest:       rec.Digest.String(),
		MediaType:    rec.MediaType,
		ArtifactType: rec.ArtifactType,
		ConfigDigest: rec.ConfigDigest.String(),
		Kind:         string(rec.Config.Kind),
		Name:         rec.Config.Name,
		Version:      rec.Config.Version,
		Prefix:       rec.Config.Prefix,
		Compat: api.LayerCompatInfo{
			OS:   rec.Config.Compat.OS,
			Arch: rec.Config.Compat.Arch,
			ABI:  string(rec.Config.Compat.ABI),
		},
		Runtime:      rt,
		DetectedABI:  string(rec.DetectedABI),
		LayerDigests: digests,
		TotalSize:    rec.TotalSize,
		Refs:         rec.Refs,
		CreatedAt:    rec.CreatedAt,
	}
}
