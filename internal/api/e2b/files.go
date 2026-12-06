package e2b

import (
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

const fileReadChunkBytes = 1 << 20

var (
	errFilePathInvalid     = errors.New("invalid path: traversal or forbidden characters")
	errSymlinkBlocked      = errors.New("symlink traversal is forbidden (NOFOLLOW)")
	errCycleBlocked        = errors.New("directory cycle detected")
	errUnsupportedFileType = errors.New("unsupported file type")
)

func parseWorkspaceFilePath(raw string) (segments []string, normalized string, err error) {
	if raw == "" {
		return nil, "", errFilePathInvalid
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return nil, "", errFilePathInvalid
	}
	trimmed := strings.TrimPrefix(raw, "/")
	if trimmed == "" || strings.HasSuffix(trimmed, "/") {
		return nil, "", errFilePathInvalid
	}
	parts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" || seg == "." || seg == ".." {
			return nil, "", errFilePathInvalid
		}
		if len(seg) > disk.MaxFileNameBytes {
			return nil, "", disk.ErrNameTooLong
		}
		out = append(out, seg)
	}
	return out, "/" + strings.Join(out, "/"), nil
}

func (h *handler) resolveWorkspaceOrWriteError(w http.ResponseWriter, r *http.Request, sandboxID string) (diskID uuid.UUID, branch string, ok bool) {
	if h.workspace == nil {
		writeError(w, http.StatusServiceUnavailable, "workspace store unavailable")
		return uuid.Nil, "", false
	}
	info, err := h.backend.GetSandbox(r.Context(), sandboxID)
	if err != nil {
		h.writeBackendError(w, err)
		return uuid.Nil, "", false
	}
	if info.WorkspaceDiskID == uuid.Nil {
		writeError(w, http.StatusNotFound, "sandbox has no workspace disk")
		return uuid.Nil, "", false
	}
	br := info.WorkspaceBranch
	if br == "" {
		br = disk.DefaultBranchName
	}
	return info.WorkspaceDiskID, br, true
}

func (h *handler) handleReadFile(w http.ResponseWriter, r *http.Request, sandboxID string) {
	segments, _, err := parseWorkspaceFilePath(r.URL.Query().Get("path"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	diskID, branch, ok := h.resolveWorkspaceOrWriteError(w, r, sandboxID)
	if !ok {
		return
	}

	ctx := r.Context()
	var target disk.Inode
	err = h.workspace.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		curInode, gErr := ds.GetAttr(ctx, branch, disk.RootIno)
		if gErr != nil {
			return gErr
		}
		curIno := disk.RootIno
		visited := map[uint64]struct{}{disk.RootIno: {}}
		for _, seg := range segments {
			switch curInode.Mode & disk.ModeTypeMask {
			case disk.ModeSymlink:
				return errSymlinkBlocked
			case disk.ModeDir:
			default:
				return disk.ErrNotDir
			}
			_, nextInode, lErr := ds.Lookup(ctx, branch, curIno, seg)
			if lErr != nil {
				return lErr
			}
			if nextInode.Mode&disk.ModeTypeMask == disk.ModeSymlink {
				return errSymlinkBlocked
			}
			if _, seen := visited[nextInode.Ino]; seen {
				return errCycleBlocked
			}
			visited[nextInode.Ino] = struct{}{}
			curIno = nextInode.Ino
			curInode = nextInode
		}
		switch curInode.Mode & disk.ModeTypeMask {
		case disk.ModeSymlink:
			return errSymlinkBlocked
		case disk.ModeDir:
			return disk.ErrIsDir
		case disk.ModeRegular:
			target = curInode
			return nil
		default:
			return errUnsupportedFileType
		}
	})
	if err != nil {
		h.writeFileError(w, err)
		return
	}

	fileSize := int64(target.Size)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.FormatInt(fileSize, 10))
	w.WriteHeader(http.StatusOK)
	if fileSize == 0 {
		return
	}

	offset := int64(0)
	remaining := fileSize
	for remaining > 0 {
		chunkSize := int(min(remaining, int64(fileReadChunkBytes)))
		var res disk.CommitNodeResult
		readErr := h.workspace.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
			var rErr error
			res, rErr = ds.ReadBranchNode(ctx, branch, target.Ino, offset, chunkSize)
			return rErr
		})
		if readErr != nil || len(res.Data) == 0 {
			return
		}
		toWrite := res.Data
		if int64(len(toWrite)) > remaining {
			toWrite = toWrite[:remaining]
		}
		if _, wErr := w.Write(toWrite); wErr != nil {
			return
		}
		offset += int64(len(toWrite))
		remaining -= int64(len(toWrite))
		if res.EOF {
			break
		}
	}
}

func (h *handler) handleWriteFile(w http.ResponseWriter, r *http.Request, sandboxID string) {
	segments, normalized, err := parseWorkspaceFilePath(r.URL.Query().Get("path"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	diskID, branch, ok := h.resolveWorkspaceOrWriteError(w, r, sandboxID)
	if !ok {
		return
	}

	payload, err := readBoundedFileUpload(w, r, h.maxFileBytes)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeError(w, http.StatusRequestEntityTooLarge, "file exceeds maximum allowed size")
			return
		}
		writeError(w, http.StatusBadRequest, "failed to read file payload")
		return
	}

	ctx := r.Context()
	err = h.workspace.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		curInode, gErr := ds.GetAttr(ctx, branch, disk.RootIno)
		if gErr != nil {
			return gErr
		}
		curIno := disk.RootIno
		visited := map[uint64]struct{}{disk.RootIno: {}}

		for _, dirName := range segments[:len(segments)-1] {
			switch curInode.Mode & disk.ModeTypeMask {
			case disk.ModeSymlink:
				return errSymlinkBlocked
			case disk.ModeDir:
			default:
				return disk.ErrNotDir
			}
			_, nextInode, lErr := ds.Lookup(ctx, branch, curIno, dirName)
			if errors.Is(lErr, disk.ErrNotFound) {
				nextInode, lErr = ds.Mkdir(ctx, branch, curIno, dirName, disk.ModeDir|0o755, 0, 0)
			}
			if lErr != nil {
				return lErr
			}
			switch nextInode.Mode & disk.ModeTypeMask {
			case disk.ModeSymlink:
				return errSymlinkBlocked
			case disk.ModeDir:
			default:
				return disk.ErrNotDir
			}
			if _, seen := visited[nextInode.Ino]; seen {
				return errCycleBlocked
			}
			visited[nextInode.Ino] = struct{}{}
			curIno = nextInode.Ino
			curInode = nextInode
		}

		fileName := segments[len(segments)-1]
		var fileInode disk.Inode
		_, existing, lErr := ds.Lookup(ctx, branch, curIno, fileName)
		switch {
		case errors.Is(lErr, disk.ErrNotFound):
			var cErr error
			fileInode, cErr = ds.Create(ctx, branch, curIno, fileName, disk.ModeRegular|0o644, 0, 0)
			if cErr != nil {
				return cErr
			}
		case lErr != nil:
			return lErr
		default:
			switch existing.Mode & disk.ModeTypeMask {
			case disk.ModeSymlink:
				return errSymlinkBlocked
			case disk.ModeDir:
				return disk.ErrIsDir
			case disk.ModeRegular:
			default:
				return errUnsupportedFileType
			}
			zeroSize := uint64(0)
			var sErr error
			fileInode, sErr = ds.SetAttr(ctx, branch, existing.Ino, disk.SetAttrReq{Size: &zeroSize})
			if sErr != nil {
				return sErr
			}
		}

		if len(payload) > 0 {
			offset := int64(0)
			for offset < int64(len(payload)) {
				n, wErr := ds.Write(ctx, branch, fileInode.Ino, offset, payload[offset:])
				if wErr != nil {
					return wErr
				}
				if n <= 0 {
					return io.ErrShortWrite
				}
				offset += int64(n)
			}
		}
		return nil
	})
	if err != nil {
		h.writeFileError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, WriteFileResponse{
		Path: normalized,
		Size: len(payload),
	})
}

func readBoundedFileUpload(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	limited := http.MaxBytesReader(w, r.Body, maxBytes)
	defer func() { _ = limited.Close() }()

	if ct := strings.TrimSpace(r.Header.Get("Content-Type")); ct != "" {
		mediaType, params, err := mime.ParseMediaType(ct)
		if err == nil && mediaType == "multipart/form-data" {
			boundary := params["boundary"]
			if boundary == "" {
				return nil, errors.New("missing multipart boundary")
			}
			mr := multipart.NewReader(limited, boundary)
			part, err := mr.NextPart()
			if err != nil {
				return nil, err
			}
			defer func() { _ = part.Close() }()
			return io.ReadAll(part)
		}
	}
	return io.ReadAll(limited)
}

func (h *handler) writeFileError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errSymlinkBlocked), errors.Is(err, errCycleBlocked), errors.Is(err, errUnsupportedFileType):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, errFilePathInvalid),
		errors.Is(err, disk.ErrNotDir),
		errors.Is(err, disk.ErrIsDir),
		errors.Is(err, disk.ErrInvalid),
		errors.Is(err, disk.ErrNameTooLong),
		errors.Is(err, disk.ErrDiskKindMismatch):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, disk.ErrNotFound):
		writeError(w, http.StatusNotFound, "file not found")
	case errors.Is(err, disk.ErrNoSpace):
		writeError(w, http.StatusInsufficientStorage, "workspace disk quota exceeded")
	default:
		h.logger.Error("e2b workspace file error", "error", err)
		writeError(w, http.StatusInternalServerError, "workspace storage error")
	}
}
