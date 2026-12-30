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

func parseBoolQuery(r *http.Request, name string, def bool) (bool, error) {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%w: invalid %s query parameter %q", ErrInvalidInput, name, raw)
	}
	return v, nil
}

func (s *Service) handleCreateVolume(w http.ResponseWriter, r *http.Request) {
	var req api.CreateVolumeRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	vol, commit, err := s.volumes.CreateVolume(r.Context(), volume.CreateOptions{
		Name:  req.Name,
		Quota: volume.Quota{MaxBytes: req.Quota.MaxBytes, MaxFiles: req.Quota.MaxFiles},
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, api.CreateVolumeResponse{
		Volume: volumeToAPI(vol),
		Commit: commitToAPI(commit),
	})
}

func (s *Service) handleListVolumes(w http.ResponseWriter, r *http.Request) {
	vols, err := s.volumes.ListVolumes(r.Context())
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

func (s *Service) handleGetVolume(w http.ResponseWriter, r *http.Request) {
	vol, err := s.volumes.GetVolume(r.Context(), volume.VolumeID(r.PathValue("id")))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, volumeToAPI(vol))
}

func (s *Service) handleUpdateVolumeQuota(w http.ResponseWriter, r *http.Request) {
	var req api.UpdateQuotaRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	vol, err := s.volumes.UpdateQuota(r.Context(), volume.VolumeID(r.PathValue("id")), volume.Quota{
		MaxBytes: req.MaxBytes,
		MaxFiles: req.MaxFiles,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, volumeToAPI(vol))
}

func (s *Service) handleDeleteVolume(w http.ResponseWriter, r *http.Request) {
	if err := s.volumes.DeleteVolume(r.Context(), volume.VolumeID(r.PathValue("id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleCreateBranch(w http.ResponseWriter, r *http.Request) {
	var req api.CreateBranchRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	br, err := s.volumes.CreateBranch(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name, req.FromRef)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, branchToAPI(br))
}

func (s *Service) handleListBranches(w http.ResponseWriter, r *http.Request) {
	branches, err := s.volumes.ListBranches(r.Context(), volume.VolumeID(r.PathValue("id")))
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

func (s *Service) handleGetBranch(w http.ResponseWriter, r *http.Request) {
	br, err := s.volumes.GetBranch(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (s *Service) handleDeleteBranch(w http.ResponseWriter, r *http.Request) {
	if err := s.volumes.DeleteBranch(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("name")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleResetBranch(w http.ResponseWriter, r *http.Request) {
	var req api.ResetBranchRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	br, err := s.volumes.ResetBranch(r.Context(), volume.VolumeID(r.PathValue("id")), req.Name, req.TargetRef, volume.ResetBranchOptions{
		Prune: req.Prune,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (s *Service) handleCommitVolume(w http.ResponseWriter, r *http.Request) {
	var req api.VolumeCommitRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	commit, err := s.volumes.CommitBranch(r.Context(), volume.VolumeID(r.PathValue("id")), req.Branch, volume.CommitOptions{
		Message:        req.Message,
		Author:         req.Author,
		ExpectedParent: volume.CommitID(req.ExpectedParent),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, commitToAPI(commit))
}

func (s *Service) handleLogCommits(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var limit int
	if raw := q.Get("limit"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid limit %q", ErrInvalidInput, raw))
			return
		}
		limit = v
	}
	commits, err := s.volumes.Log(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("ref"), volume.LogOptions{Limit: limit})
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

func (s *Service) handleResolveRef(w http.ResponseWriter, r *http.Request) {
	c, err := s.volumes.ResolveRef(r.Context(), volume.VolumeID(r.PathValue("id")), r.URL.Query().Get("ref"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, commitToAPI(c))
}

func (s *Service) handleDiffVolume(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	entries, err := s.volumes.Diff(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("base"), q.Get("target"), q.Get("subpath"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.DiffEntryInfo, len(entries))
	for i, e := range entries {
		out[i] = api.DiffEntryInfo{
			Path:    e.Path,
			Kind:    string(e.Kind),
			OldKind: kindString(e.OldKind),
			NewKind: kindString(e.NewKind),
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleMergeVolume(w http.ResponseWriter, r *http.Request) {
	var req api.MergeRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	res, err := s.volumes.Merge(r.Context(), volume.VolumeID(r.PathValue("id")), req.TargetBranch, req.SourceRef, volume.MergeOptions{
		Strategy:      volume.ConflictStrategy(req.Strategy),
		NoFastForward: req.NoFastForward,
		Message:       req.Message,
		Author:        req.Author,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.MergeResponse{
		Commit:          commitToAPI(res.Commit),
		FastForward:     res.FastForward,
		AlreadyUpToDate: res.AlreadyUpToDate,
	})
}

func (s *Service) handleStatPath(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	attr, err := s.volumes.StatPath(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("ref"), q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, fileAttrToAPI(attr))
}

func (s *Service) handleReadDir(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	entries, err := s.volumes.ReadDir(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("ref"), q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.DirEntryInfo, len(entries))
	for i, e := range entries {
		out[i] = api.DirEntryInfo{
			Name:          e.Name,
			Kind:          kindString(e.Kind),
			Mode:          e.Mode,
			UID:           e.UID,
			GID:           e.GID,
			Size:          e.Size,
			Mtime:         e.Mtime,
			Ctime:         e.Ctime,
			SymlinkTarget: e.SymlinkTarget,
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleReadFile(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	volID := volume.VolumeID(r.PathValue("id"))
	ref := q.Get("ref")

	if rawRange := strings.TrimSpace(r.Header.Get("Range")); rawRange != "" {
		spec, ok := strings.CutPrefix(rawRange, "bytes=")
		if !ok || strings.Contains(spec, ",") {
			writeError(w, fmt.Errorf("%w: unsupported Range header %q", ErrInvalidInput, rawRange))
			return
		}
		startStr, endStr, ok := strings.Cut(spec, "-")
		if !ok || startStr == "" {
			writeError(w, fmt.Errorf("%w: invalid Range header %q", ErrInvalidInput, rawRange))
			return
		}
		start, err := strconv.ParseInt(startStr, 10, 64)
		if err != nil || start < 0 {
			writeError(w, fmt.Errorf("%w: invalid Range start %q", ErrInvalidInput, rawRange))
			return
		}
		var length int64 = math.MaxInt64
		if endStr != "" {
			end, err := strconv.ParseInt(endStr, 10, 64)
			if err != nil || end < start {
				writeError(w, fmt.Errorf("%w: invalid Range end %q", ErrInvalidInput, rawRange))
				return
			}
			length = end - start + 1
		}

		data, total, err := s.volumes.ReadFileRange(r.Context(), volID, ref, q.Get("path"), start, length)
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

	data, err := s.volumes.ReadFile(r.Context(), volID, ref, q.Get("path"))
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Service) handleWriteFile(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var mode uint32
	if rawMode := q.Get("mode"); rawMode != "" {
		parsed, err := strconv.ParseUint(rawMode, 0, 32)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid mode %q", ErrInvalidInput, rawMode))
			return
		}
		mode = uint32(parsed)
	}
	mkdirParents, err := parseBoolQuery(r, "mkdir_parents", true)
	if err != nil {
		writeError(w, err)
		return
	}
	br, err := s.volumes.WriteFileStream(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("branch"), q.Get("path"), r.Body, volume.WritePathOptions{
		Mode:         mode,
		MountID:      volume.MountID(r.Header.Get(api.HeaderMountID)),
		MkdirParents: mkdirParents,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (s *Service) handleWriteFileAt(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	offset, err := parseInt64Query(r, "offset")
	if err != nil {
		writeError(w, err)
		return
	}
	var mode uint32
	if rawMode := q.Get("mode"); rawMode != "" {
		parsed, err := strconv.ParseUint(rawMode, 0, 32)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid mode %q", ErrInvalidInput, rawMode))
			return
		}
		mode = uint32(parsed)
	}
	mkdirParents, err := parseBoolQuery(r, "mkdir_parents", true)
	if err != nil {
		writeError(w, err)
		return
	}
	br, err := s.volumes.WriteFileAt(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("branch"), q.Get("path"), offset, r.Body, volume.WritePathOptions{
		Mode:         mode,
		MountID:      volume.MountID(r.Header.Get(api.HeaderMountID)),
		MkdirParents: mkdirParents,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, branchToAPI(br))
}

func (s *Service) handleDeletePath(w http.ResponseWriter, r *http.Request) {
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
	br, err := s.volumes.DeletePath(r.Context(), volume.VolumeID(r.PathValue("id")), q.Get("branch"), q.Get("path"), volume.DeletePathOptions{
		MountID:   volume.MountID(r.Header.Get(api.HeaderMountID)),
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

func (s *Service) handleMkdir(w http.ResponseWriter, r *http.Request) {
	var req api.MkdirRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.volumes.Mkdir(r.Context(), volume.VolumeID(r.PathValue("id")), req.Branch, req.Path, req.Mode, volume.MountID(r.Header.Get(api.HeaderMountID)))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (s *Service) handleSymlink(w http.ResponseWriter, r *http.Request) {
	var req api.SymlinkRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.volumes.Symlink(r.Context(), volume.VolumeID(r.PathValue("id")), req.Branch, req.Path, req.Target, volume.MountID(r.Header.Get(api.HeaderMountID)))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, fileAttrToAPI(attr))
}

func (s *Service) handleRename(w http.ResponseWriter, r *http.Request) {
	var req api.RenameRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.volumes.Rename(r.Context(), volume.VolumeID(r.PathValue("id")), req.Branch, req.OldPath, req.NewPath, volume.MountID(r.Header.Get(api.HeaderMountID))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleSetAttr(w http.ResponseWriter, r *http.Request) {
	var req api.SetAttrRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.volumes.SetAttr(r.Context(), volume.VolumeID(r.PathValue("id")), req.Branch, req.Path, volume.SetAttrOptions{
		MountID: volume.MountID(r.Header.Get(api.HeaderMountID)),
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

func (s *Service) handleAcquireMount(w http.ResponseWriter, r *http.Request) {
	var req api.AcquireMountRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	var ttl time.Duration
	if req.TTL != "" {
		parsed, err := time.ParseDuration(req.TTL)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid ttl %q: %v", ErrInvalidInput, req.TTL, err))
			return
		}
		ttl = parsed
	}
	m, err := s.volumes.AcquireMount(r.Context(), volume.AcquireMountOptions{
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

func (s *Service) handleHeartbeatMount(w http.ResponseWriter, r *http.Request) {
	var req api.HeartbeatMountRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	var ttl time.Duration
	if req.TTL != "" {
		parsed, err := time.ParseDuration(req.TTL)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid ttl %q: %v", ErrInvalidInput, req.TTL, err))
			return
		}
		ttl = parsed
	}
	m, err := s.volumes.HeartbeatMount(r.Context(), volume.VolumeID(r.PathValue("id")), volume.MountID(r.PathValue("mount_id")), ttl)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mountToAPI(m))
}

func (s *Service) handleReleaseMount(w http.ResponseWriter, r *http.Request) {
	if err := s.volumes.ReleaseMount(r.Context(), volume.VolumeID(r.PathValue("id")), volume.MountID(r.PathValue("mount_id"))); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleListMounts(w http.ResponseWriter, r *http.Request) {
	mounts, err := s.volumes.ListMounts(r.Context(), volume.VolumeID(r.PathValue("id")))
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

func volumeToAPI(v volume.Volume) api.VolumeInfo {
	return api.VolumeInfo{
		ID:            string(v.ID),
		Name:          v.Name,
		DefaultBranch: v.DefaultBranch,
		Quota:         api.QuotaInfo{MaxBytes: v.Quota.MaxBytes, MaxFiles: v.Quota.MaxFiles},
		CreatedAt:     v.CreatedAt,
		UpdatedAt:     v.UpdatedAt,
	}
}

func branchToAPI(b volume.Branch) api.BranchInfo {
	return api.BranchInfo{
		VolumeID:  string(b.VolumeID),
		Name:      b.Name,
		CommitID:  string(b.CommitID),
		Dirty:     b.Dirty,
		Usage:     api.UsageInfo{Bytes: b.Usage.Bytes, Files: b.Usage.Files},
		CreatedAt: b.CreatedAt,
		UpdatedAt: b.UpdatedAt,
	}
}

func commitToAPI(c volume.Commit) api.CommitInfo {
	parents := make([]string, len(c.ParentIDs))
	for i, p := range c.ParentIDs {
		parents[i] = string(p)
	}
	return api.CommitInfo{
		ID:        string(c.ID),
		VolumeID:  string(c.VolumeID),
		ParentIDs: parents,
		Message:   c.Message,
		Author:    c.Author,
		Usage:     api.UsageInfo{Bytes: c.Usage.Bytes, Files: c.Usage.Files},
		CreatedAt: c.CreatedAt,
	}
}

func mountToAPI(m volume.Mount) api.MountInfo {
	return api.MountInfo{
		ID:          string(m.ID),
		VolumeID:    string(m.VolumeID),
		Branch:      m.Branch,
		CommitID:    string(m.CommitID),
		Mode:        string(m.Mode),
		Mountpoint:  m.Mountpoint,
		CreatedAt:   m.CreatedAt,
		HeartbeatAt: m.HeartbeatAt,
		ExpiresAt:   m.ExpiresAt,
	}
}

func kindString(k volume.Kind) string {
	if k == 0 {
		return ""
	}
	return k.String()
}

func fileAttrToAPI(a volume.Attr) api.FileAttrInfo {
	return api.FileAttrInfo{
		Kind:          kindString(a.Kind),
		Mode:          a.Mode,
		UID:           a.UID,
		GID:           a.GID,
		Size:          a.Size,
		Mtime:         a.Mtime,
		Ctime:         a.Ctime,
		SymlinkTarget: a.SymlinkTarget,
		ContentHash:   a.ContentHash,
	}
}
