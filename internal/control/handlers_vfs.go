package control

import (
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume"
)

const maxXattrBodyBytes = 64 << 10

func (s *Service) resolveVFS(r *http.Request, requireWrite bool) (volume.MountVFSBinding, error) {
	mountID := volume.MountID(r.Header.Get(api.HeaderMountID))
	if mountID == "" {
		return volume.MountVFSBinding{}, fmt.Errorf("%w: missing %s header", ErrInvalidInput, api.HeaderMountID)
	}
	b, err := s.volumes.ResolveMountVFS(r.Context(), volume.VolumeID(r.PathValue("id")), mountID)
	if err != nil {
		return volume.MountVFSBinding{}, err
	}
	if requireWrite && b.ReadOnly {
		return volume.MountVFSBinding{}, errReadOnlyMount
	}
	return b, nil
}

func parseInoQuery(r *http.Request, name string) (vfs.Ino, error) {
	raw := r.URL.Query().Get(name)
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || v == 0 {
		return 0, fmt.Errorf("%w: invalid %s query parameter %q", ErrInvalidInput, name, raw)
	}
	return vfs.Ino(v), nil
}

func parseInt64Query(r *http.Request, name string) (int64, error) {
	raw := r.URL.Query().Get(name)
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid %s query parameter %q", ErrInvalidInput, name, raw)
	}
	return v, nil
}

func (s *Service) handleVFSLookup(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	parent, err := parseInoQuery(r, "parent")
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.Lookup(r.Context(), b.WorkspaceID, parent, r.URL.Query().Get("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSGetAttr(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.GetAttr(r.Context(), b.WorkspaceID, ino)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSSetAttr(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSSetAttrRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.SetAttr(r.Context(), b.WorkspaceID, ino, vfs.SetAttrOptions{
		Mode:    req.Mode,
		UID:     req.UID,
		GID:     req.GID,
		MtimeNs: req.MtimeNs,
		Size:    req.Size,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSReadDir(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	plus, err := parseBoolQuery(r, "plus", false)
	if err != nil {
		writeError(w, err)
		return
	}
	entries, err := s.vfs.ReadDir(r.Context(), b.WorkspaceID, ino, plus)
	if err != nil {
		writeError(w, err)
		return
	}
	out := make([]api.VFSDirEntry, len(entries))
	for i, e := range entries {
		de := api.VFSDirEntry{
			Name: e.Name,
			Ino:  uint64(e.Ino),
			Kind: vfsKindString(e.Kind),
		}
		if e.Attr != nil {
			a := vfsAttrToAPI(*e.Attr)
			de.Attr = &a
		}
		out[i] = de
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Service) handleVFSCreate(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSCreateRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.Create(r.Context(), b.WorkspaceID, vfs.Ino(req.Parent), req.Name, req.Mode, req.UID, req.GID, req.Excl)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSMkdir(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSMkdirRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.Mkdir(r.Context(), b.WorkspaceID, vfs.Ino(req.Parent), req.Name, req.Mode, req.UID, req.GID)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSSymlink(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSSymlinkRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.Symlink(r.Context(), b.WorkspaceID, vfs.Ino(req.Parent), req.Name, req.Target, req.UID, req.GID)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSLink(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSLinkRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.Link(r.Context(), b.WorkspaceID, vfs.Ino(req.Ino), vfs.Ino(req.NewParent), req.NewName)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSRename(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSRenameRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.Rename(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.OldParent), req.OldName, vfs.Ino(req.NewParent), req.NewName, vfs.RenameFlags(req.Flags)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSUnlink(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSEntryRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.Unlink(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.Parent), req.Name); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSRmdir(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSEntryRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.Rmdir(r.Context(), b.WorkspaceID, vfs.Ino(req.Parent), req.Name); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSReadLink(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	target, err := s.vfs.ReadLink(r.Context(), b.WorkspaceID, ino)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.VFSReadLinkResponse{Target: target})
}

func (s *Service) handleVFSGetXattr(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	val, err := s.vfs.GetXattr(r.Context(), b.WorkspaceID, ino, r.URL.Query().Get("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(val)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(val)
}

func (s *Service) handleVFSSetXattr(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	var flags vfs.XattrFlags
	if raw := r.URL.Query().Get("flags"); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			writeError(w, fmt.Errorf("%w: invalid flags %q", ErrInvalidInput, raw))
			return
		}
		flags = vfs.XattrFlags(v)
	}
	val, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxXattrBodyBytes))
	if err != nil {
		writeError(w, fmt.Errorf("%w: read xattr value: %v", ErrInvalidInput, err))
		return
	}
	if err := s.vfs.SetXattr(r.Context(), b.WorkspaceID, ino, r.URL.Query().Get("name"), val, flags); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSRemoveXattr(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.RemoveXattr(r.Context(), b.WorkspaceID, ino, r.URL.Query().Get("name")); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSListXattr(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	names, err := s.vfs.ListXattr(r.Context(), b.WorkspaceID, ino)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, names)
}

func (s *Service) handleVFSFlock(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSFlockRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.Flock(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.Ino), req.Owner, vfs.LockType(req.Type), req.Block); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSGetlk(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSGetlkRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	lk, err := s.vfs.Getlk(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.Ino), vfs.Plock{
		Owner: req.Lock.Owner,
		PID:   req.Lock.PID,
		Type:  vfs.LockType(req.Lock.Type),
		Start: req.Lock.Start,
		End:   req.Lock.End,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, api.VFSPlock{
		Owner: lk.Owner,
		PID:   lk.PID,
		Type:  uint8(lk.Type),
		Start: lk.Start,
		End:   lk.End,
	})
}

func (s *Service) handleVFSSetlk(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSSetlkRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.Setlk(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.Ino), vfs.Plock{
		Owner: req.Lock.Owner,
		PID:   req.Lock.PID,
		Type:  vfs.LockType(req.Lock.Type),
		Start: req.Lock.Start,
		End:   req.Lock.End,
	}, req.Block); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Service) handleVFSOpen(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSInoRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.Open(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.Ino))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSRelease(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	var req api.VFSInoRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, err)
		return
	}
	if err := s.vfs.Release(r.Context(), b.WorkspaceID, b.SessionID, vfs.Ino(req.Ino)); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type binaryStreamWriter struct {
	w       http.ResponseWriter
	started bool
}

func (sw *binaryStreamWriter) Write(p []byte) (int, error) {
	if !sw.started {
		sw.started = true
		sw.w.Header().Set("Content-Type", "application/octet-stream")
		sw.w.WriteHeader(http.StatusOK)
	}
	return sw.w.Write(p)
}

func (s *Service) handleVFSReadData(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	offset, err := parseInt64Query(r, "offset")
	if err != nil {
		writeError(w, err)
		return
	}
	length, err := parseInt64Query(r, "length")
	if err != nil {
		writeError(w, err)
		return
	}
	sw := &binaryStreamWriter{w: w}
	if _, err := s.vfs.Read(r.Context(), b.WorkspaceID, ino, offset, length, sw); err != nil {
		if !sw.started {
			writeError(w, err)
		}
		return
	}
	if !sw.started {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
	}
}

func (s *Service) handleVFSWriteData(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	offset, err := parseInt64Query(r, "offset")
	if err != nil {
		writeError(w, err)
		return
	}
	attr, err := s.vfs.WriteAt(r.Context(), b.WorkspaceID, ino, offset, r.Body)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, vfsAttrToAPI(attr))
}

func (s *Service) handleVFSWriteRanges(w http.ResponseWriter, r *http.Request) {
	b, err := s.resolveVFS(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	ino, err := parseInoQuery(r, "ino")
	if err != nil {
		writeError(w, err)
		return
	}
	var ranges []vfs.WriteRange
	var hdr [16]byte
	for {
		_, err := io.ReadFull(r.Body, hdr[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			writeError(w, fmt.Errorf("%w: malformed write range header: %v", ErrInvalidInput, err))
			return
		}
		off := int64(binary.LittleEndian.Uint64(hdr[0:8]))
		length := int64(binary.LittleEndian.Uint64(hdr[8:16]))
		if length <= 0 {
			writeError(w, fmt.Errorf("%w: invalid range length %d", ErrInvalidInput, length))
			return
		}
		data := make([]byte, length)
		if _, err := io.ReadFull(r.Body, data); err != nil {
			writeError(w, fmt.Errorf("%w: truncated write range body: %v", ErrInvalidInput, err))
			return
		}
		ranges = append(ranges, vfs.WriteRange{Offset: off, Data: data})
	}
	attr, err := s.vfs.WriteRanges(r.Context(), b.WorkspaceID, ino, ranges)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, vfsAttrToAPI(attr))
}

func vfsKindString(k vfs.Kind) string {
	switch k {
	case vfs.KindDir:
		return "dir"
	case vfs.KindRegular:
		return "regular"
	case vfs.KindSymlink:
		return "symlink"
	default:
		return ""
	}
}

func vfsAttrToAPI(a vfs.Attr) api.VFSAttr {
	return api.VFSAttr{
		Ino:     uint64(a.Ino),
		Kind:    vfsKindString(a.Kind),
		Mode:    a.Mode,
		UID:     a.UID,
		GID:     a.GID,
		Nlink:   a.Nlink,
		Size:    a.Size,
		MtimeNs: a.MtimeNs,
		CtimeNs: a.CtimeNs,
	}
}
