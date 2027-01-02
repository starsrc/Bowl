package control

import (
	"net/http"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
)

func (s *Service) handleApplyEnv(w http.ResponseWriter, r *http.Request) {
	var req api.ApplyEnvRequest
	ctxDir, cleanup, err := decodeMultipartOrJSON(w, r, &req)
	if err != nil {
		writeError(w, err)
		return
	}
	defer cleanup()

	ver, err := s.envs.Apply(r.Context(), r.PathValue("name"), r.PathValue("version"), req.Envfile, env.ApplyOptions{
		ContextDir:    ctxDir,
		Platform:      layer.Platform{OS: req.OS, Arch: req.Arch},
		NoCache:       req.NoCache,
		VCPU:          req.VCPU,
		MemoryMB:      req.MemoryMB,
		DiskSizeBytes: req.DiskSizeBytes,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, envVersionToAPI(ver))
}

func (s *Service) handleListEnvs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	versions, err := s.envs.List(r.Context(), q.Get("name"), layer.Platform{OS: q.Get("os"), Arch: q.Get("arch")})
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

func (s *Service) handleGetEnv(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ver, err := s.envs.Get(r.Context(), r.PathValue("name"), r.PathValue("version"), layer.Platform{OS: q.Get("os"), Arch: q.Get("arch")})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, envVersionToAPI(ver))
}

func (s *Service) handleDeleteEnv(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if err := s.envs.Delete(r.Context(), r.PathValue("name"), r.PathValue("version"), layer.Platform{OS: q.Get("os"), Arch: q.Get("arch")}); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handlePruneEnvs(w http.ResponseWriter, r *http.Request) {
	res, err := s.envs.Prune(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.PruneEnvsResponse{
		DeletedBlobs: res.DeletedBlobs,
		FreedObjects: res.FreedObjects,
	})
}

func envVersionToAPI(v env.Version) api.EnvVersionInfo {
	artifacts := make([]string, len(v.ArtifactDigests))
	for i, d := range v.ArtifactDigests {
		artifacts[i] = d.String()
	}
	blobs := make([]string, len(v.BlobDigests))
	for i, d := range v.BlobDigests {
		blobs[i] = d.String()
	}
	var rt *api.LayerRuntimeInfo
	if r := v.Runtime; len(r.Path) > 0 || len(r.Env) > 0 || r.Workdir != "" || r.User != "" {
		rt = &api.LayerRuntimeInfo{Path: r.Path, Env: r.Env, Workdir: r.Workdir, User: r.User}
	}
	var golden *api.GoldenSnapshotInfo
	if g := v.GoldenSnapshot; g.KernelID != "" {
		golden = &api.GoldenSnapshotInfo{
			KernelID:       g.KernelID,
			VMStateBytes:   g.VMStateBytes,
			MemSizeBytes:   g.MemSizeBytes,
			MemStoredBytes: g.MemStoredBytes,
			DiskDeltaBytes: g.DiskDeltaBytes,
		}
	}
	return api.EnvVersionInfo{
		EnvName:         v.EnvName,
		Version:         v.Version,
		OS:              v.Platform.OS,
		Arch:            v.Platform.Arch,
		Envfile:         v.Envfile,
		EnvfileHash:     v.EnvfileHash,
		ArtifactDigests: artifacts,
		BlobDigests:     blobs,
		Runtime:         rt,
		DetectedABI:     string(v.DetectedABI),
		VCPU:            v.VCPU,
		MemoryMB:        v.MemoryMB,
		DiskSizeBytes:   v.DiskSizeBytes,
		InodeCount:      v.InodeCount,
		GoldenSnapshot:  golden,
		CreatedAt:       v.CreatedAt,
	}
}
