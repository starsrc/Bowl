package control

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/volume"
)

func (h *httpServer) requireVolumes() error {
	if h.svc.volumes == nil {
		return fmt.Errorf("%w: volume store is not configured", errUnsupported)
	}
	return nil
}

func parseBoolQuery(r *http.Request, name string, def bool) (bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%w: invalid %s query parameter %q", errInvalidInput, name, raw)
	}
	return v, nil
}

func (h *httpServer) handleCreateVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateVolumeRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	resp, err := h.svc.CreateVolume(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (h *httpServer) handleListVolumes(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	vols, err := h.svc.volumes.ListVolumes(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.VolumeInfo, len(vols))
	for i, v := range vols {
		out[i] = volumeToAPI(v)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	vol, err := h.svc.volumes.GetVolume(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, volumeToAPI(vol))
}

func (h *httpServer) handleUpdateVolumeQuota(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.UpdateQuotaRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	vol, err := h.svc.volumes.UpdateQuota(r.Context(), volume.VolumeID(r.PathValue("id")), volume.Quota{
		MaxBytes: req.MaxBytes,
		MaxFiles: req.MaxFiles,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, volumeToAPI(vol))
}

func (h *httpServer) handleDeleteVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.DeleteVolume(r.Context(), volume.VolumeID(r.PathValue("id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleCreateBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.CreateBranchRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	fromRef, err := h.svc.resolveBranchOrDefault(r.Context(), volID, req.FromRef)
	if err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.CreateBranch(r.Context(), volID, req.Name, fromRef)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, branchToAPI(br))
}

func (h *httpServer) handleListBranches(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	branches, err := h.svc.volumes.ListBranches(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.BranchInfo, len(branches))
	for i, b := range branches {
		out[i] = branchToAPI(b)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleGetBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.GetBranch(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleDeleteBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.DeleteBranch(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleResetBranch(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.ResetBranchRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.ResetBranch(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name, req.TargetRef, volume.ResetBranchOptions{
		Prune: req.Prune,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleCommitVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.VolumeCommitRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	commit, err := h.svc.CommitVolume(r.Context(), volume.VolumeID(r.PathValue("id")), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, commit)
}

func (h *httpServer) handleGetCommit(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	c, err := h.svc.volumes.GetCommit(r.Context(), volume.VolumeID(r.PathValue("id")), volume.CommitID(r.PathValue("commit_id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (h *httpServer) handleLogCommits(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	limit, err := parseIntQuery(r, "limit")
	if err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	ref, err := h.svc.resolveBranchOrDefault(r.Context(), volID, r.URL.Query().Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	commits, err := h.svc.volumes.Log(r.Context(), volID, ref, volume.LogOptions{
		Limit: limit,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.CommitInfo, len(commits))
	for i, c := range commits {
		out[i] = commitToAPI(c)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleResolveRef(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	ref, err := h.svc.resolveBranchOrDefault(r.Context(), volID, r.URL.Query().Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	c, err := h.svc.volumes.ResolveRef(r.Context(), volID, ref)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (h *httpServer) handleDiffVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	entries, err := h.svc.volumes.Diff(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("base"), q.Get("target"), q.Get("subpath"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.DiffEntryInfo, len(entries))
	for i, e := range entries {
		out[i] = diffEntryToAPI(e)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleMergeVolume(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.MergeRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	resp, err := h.svc.MergeVolume(r.Context(), volume.VolumeID(r.PathValue("id")), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *httpServer) handleStatPath(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	volID := volume.VolumeID(r.PathValue("id"))
	ref, err := h.svc.resolveBranchOrDefault(r.Context(), volID, q.Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := h.svc.volumes.StatPath(r.Context(), volID, ref, q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (h *httpServer) handleReadDir(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	volID := volume.VolumeID(r.PathValue("id"))
	ref, err := h.svc.resolveBranchOrDefault(r.Context(), volID, q.Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	path := q.Get("path")
	if path == "" {
		path = "/"
	}
	entries, err := h.svc.volumes.ReadDir(r.Context(), volID, ref, path)
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.DirEntryInfo, len(entries))
	for i, e := range entries {
		out[i] = dirEntryToAPI(e)
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *httpServer) handleReadFile(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	volID := volume.VolumeID(r.PathValue("id"))
	ref, err := h.svc.resolveBranchOrDefault(r.Context(), volID, q.Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}

	if rawRange := strings.TrimSpace(r.Header.Get("Range")); rawRange != "" {
		spec, ok := strings.CutPrefix(rawRange, "bytes=")
		if !ok || strings.Contains(spec, ",") {
			writeError(w, fmt.Errorf("%w: unsupported Range header %q", errInvalidInput, rawRange))
			return
		}
		startStr, endStr, ok := strings.Cut(spec, "-")
		if !ok || startStr == "" {
			writeError(w, fmt.Errorf("%w: invalid Range header %q", errInvalidInput, rawRange))
			return
		}
		start, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil || start < 0 {
			writeError(w, fmt.Errorf("%w: invalid Range start %q", errInvalidInput, rawRange))
			return
		}
		var length int64 = math.MaxInt64
		if endStr != "" {
			end, err := strconv.ParseInt(endStr, 10, 64)
			if err != nil || end < start {
				writeError(w, fmt.Errorf("%w: invalid Range end %q", errInvalidInput, rawRange))
				return
			}
			length = end - start + 1
		}

		data, total, err := h.svc.volumes.ReadFileRange(r.Context(), volID, ref, q.Get("path"), start, length)
		if err != nil {
			writeError(w, err)
			return
		}
		if start >= total {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+int64(len(data))-1, total))
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data)
		return
	}

	data, err := h.svc.volumes.ReadFile(r.Context(), volID, ref, q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (h *httpServer) handleWriteFile(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	var mode uint32
	if rawMode := strings.TrimSpace(q.Get("mode")); rawMode != "" {
		parsed, err := strconv.ParseUint(rawMode, 0, 32)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid mode %q", errInvalidInput, rawMode))
			return
		}
		mode = uint32(parsed)
	}
	mkdirParents, err := parseBoolQuery(r, "mkdir_parents", true)
	if err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	branch, err := h.svc.resolveBranchOrDefault(r.Context(), volID, q.Get("branch"))
	if err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.WriteFileStream(r.Context(), volID, branch, q.Get("path"), r.Body, volume.WritePathOptions{
		Mode:         mode,
		MountID:      volume.MountID(strings.TrimSpace(r.Header.Get(api.HeaderMountID))),
		MkdirParents: mkdirParents,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleDeletePath(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	q := r.URL.Query()
	recursive, err := parseBoolQuery(r, "recursive", true)
	if err != nil {
		writeError(w, err)
		return
	}
	onlyDir, err := parseBoolQuery(r, "only_dir", false)
	if err != nil {
		writeError(w, err)
		return
	}
	onlyFile, err := parseBoolQuery(r, "only_file", false)
	if err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	branch, err := h.svc.resolveBranchOrDefault(r.Context(), volID, q.Get("branch"))
	if err != nil {
		writeError(w, err)
		return
	}
	br, err := h.svc.volumes.DeletePath(r.Context(), volID, branch, q.Get("path"), volume.DeletePathOptions{
		MountID:   volume.MountID(strings.TrimSpace(r.Header.Get(api.HeaderMountID))),
		Recursive: recursive,
		OnlyDir:   onlyDir,
		OnlyFile:  onlyFile,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (h *httpServer) handleMkdir(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.MkdirRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	branch, err := h.svc.resolveBranchOrDefault(r.Context(), volID, req.Branch)
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := h.svc.volumes.Mkdir(r.Context(), volID, branch, req.Path, req.Mode, volume.MountID(strings.TrimSpace(r.Header.Get(api.HeaderMountID))))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleSymlink(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.SymlinkRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	branch, err := h.svc.resolveBranchOrDefault(r.Context(), volID, req.Branch)
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := h.svc.volumes.Symlink(r.Context(), volID, branch, req.Path, req.Target, volume.MountID(strings.TrimSpace(r.Header.Get(api.HeaderMountID))))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (h *httpServer) handleRename(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.RenameRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	branch, err := h.svc.resolveBranchOrDefault(r.Context(), volID, req.Branch)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.Rename(r.Context(), volID, branch, req.OldPath, req.NewPath, volume.MountID(strings.TrimSpace(r.Header.Get(api.HeaderMountID)))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleSetAttr(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.SetAttrRequest
	if err := decodeJSON(w, r, &req, false); err != nil {
		writeError(w, err)
		return
	}
	volID := volume.VolumeID(r.PathValue("id"))
	branch, err := h.svc.resolveBranchOrDefault(r.Context(), volID, req.Branch)
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := h.svc.volumes.SetAttr(r.Context(), volID, branch, req.Path, volume.SetAttrOptions{
		MountID: volume.MountID(strings.TrimSpace(r.Header.Get(api.HeaderMountID))),
		Mode:    req.Mode,
		UID:     req.UID,
		GID:     req.GID,
		Mtime:   req.Mtime,
		Size:    req.Size,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (h *httpServer) handleAcquireMount(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.AcquireMountRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	var ttl time.Duration
	if raw := strings.TrimSpace(req.TTL); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid ttl %q: %v", errInvalidInput, raw, err))
			return
		}
		ttl = parsed
	}
	m, err := h.svc.volumes.AcquireMount(r.Context(), volume.AcquireMountOptions{
		VolumeID:   volume.VolumeID(r.PathValue("id")),
		Branch:     req.Branch,
		CommitID:   volume.CommitID(req.CommitID),
		Mode:       volume.MountMode(req.Mode),
		Mountpoint: req.Mountpoint,
		TTL:        ttl,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, mountToAPI(m))
}

func (h *httpServer) handleHeartbeatMount(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	var req api.HeartbeatMountRequest
	if err := decodeJSON(w, r, &req, true); err != nil {
		writeError(w, err)
		return
	}
	var ttl time.Duration
	if raw := strings.TrimSpace(req.TTL); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid ttl %q: %v", errInvalidInput, raw, err))
			return
		}
		ttl = parsed
	}
	m, err := h.svc.volumes.HeartbeatMount(r.Context(), volume.VolumeID(r.PathValue("id")), volume.MountID(r.PathValue("mount_id")), ttl)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mountToAPI(m))
}

func (h *httpServer) handleReleaseMount(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	if err := h.svc.volumes.ReleaseMount(r.Context(), volume.VolumeID(r.PathValue("id")), volume.MountID(r.PathValue("mount_id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *httpServer) handleListMounts(w http.ResponseWriter, r *http.Request) {
	if err := h.requireVolumes(); err != nil {
		writeError(w, err)
		return
	}
	mounts, err := h.svc.volumes.ListMounts(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.MountInfo, len(mounts))
	for i, m := range mounts {
		out[i] = mountToAPI(m)
	}
	writeJSON(w, http.StatusOK, out)
}
