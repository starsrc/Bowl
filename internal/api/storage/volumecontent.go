package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

const (
	volumeContentPrefix          = "/volumecontent"
	volumeContentChunkBytes      = 1 << 20
	defaultVolumeContentDirLimit = 100
	maxVolumeContentDirLimit     = 1000
)

var (
	ErrSandboxNotFound      = errors.New("sandbox not found")
	ErrComputeDisabled      = errors.New("compute is disabled; set BOWL_COMPUTE_ENABLED=true")
	errVolumePathTraversal  = errors.New("invalid path: traversal or forbidden characters")
	errVolumeSymlinkBlocked = errors.New("symlink traversal is forbidden (NOFOLLOW)")
	errVolumeCycleBlocked   = errors.New("directory cycle detected")
)

type SandboxWorkspace struct {
	DiskID uuid.UUID
	Branch string
}

type SandboxWorkspaceResolver interface {
	ResolveSandboxWorkspace(ctx context.Context, sandboxID string) (SandboxWorkspace, error)
}

type SandboxWorkspaceResolverFunc func(ctx context.Context, sandboxID string) (SandboxWorkspace, error)

func (f SandboxWorkspaceResolverFunc) ResolveSandboxWorkspace(ctx context.Context, sandboxID string) (SandboxWorkspace, error) {
	return f(ctx, sandboxID)
}

type VolumeContentDirEntry struct {
	Name  string    `json:"name"`
	Type  string    `json:"type"`
	Ino   uint64    `json:"ino"`
	Mode  uint32    `json:"mode"`
	Size  uint64    `json:"size"`
	Mtime time.Time `json:"mtime"`
}

type VolumeContentDirPage struct {
	Entries    []VolumeContentDirEntry `json:"entries"`
	NextCursor string                  `json:"next_cursor"`
	Truncated  bool                    `json:"truncated"`
}

type volumeContentHandler struct {
	node     *disk.NodeStore
	resolver SandboxWorkspaceResolver
}

func newVolumeContentHandler(node *disk.NodeStore, resolver SandboxWorkspaceResolver) http.Handler {
	return &volumeContentHandler{
		node:     node,
		resolver: resolver,
	}
}

type parsedVolumeTarget struct {
	isSandbox     bool
	sandboxID     string
	diskID        uuid.UUID
	branch        string
	commitID      uuid.UUID
	segments      []string
	trailingSlash bool
}

func (h *volumeContentHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeVolumeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if h.node == nil {
		writeVolumeError(w, http.StatusServiceUnavailable, "storage node unavailable")
		return
	}

	target, status, errMsg := parseVolumeRequest(r)
	if status != 0 {
		writeVolumeError(w, status, errMsg)
		return
	}

	ctx := r.Context()
	diskID := target.diskID
	branch := target.branch

	if target.isSandbox {
		if h.resolver == nil {
			writeVolumeError(w, http.StatusServiceUnavailable, ErrComputeDisabled.Error())
			return
		}
		ws, err := h.resolver.ResolveSandboxWorkspace(ctx, target.sandboxID)
		if err != nil {
			switch {
			case errors.Is(err, ErrComputeDisabled):
				writeVolumeError(w, http.StatusServiceUnavailable, err.Error())
			case errors.Is(err, ErrSandboxNotFound):
				writeVolumeError(w, http.StatusNotFound, "sandbox not found")
			default:
				writeVolumeError(w, http.StatusInternalServerError, "failed to resolve sandbox workspace")
			}
			return
		}
		if ws.DiskID == uuid.Nil {
			writeVolumeError(w, http.StatusNotFound, "sandbox has no workspace disk")
			return
		}
		diskID = ws.DiskID
		branch = ws.Branch
		if branch == "" {
			branch = disk.DefaultBranchName
		}
	}

	inode, err := h.resolvePathNoFollow(ctx, diskID, branch, target.commitID, target.segments, target.trailingSlash)
	if err != nil {
		h.writeResolveError(w, err)
		return
	}

	switch inode.Mode & disk.ModeTypeMask {
	case disk.ModeDir:
		h.serveDirectory(w, r, diskID, branch, target.commitID, inode.Ino)
	case disk.ModeRegular:
		filename := "download"
		if len(target.segments) > 0 {
			filename = target.segments[len(target.segments)-1]
		}
		h.serveFile(w, r, diskID, branch, target.commitID, inode, filename)
	case disk.ModeSymlink:
		writeVolumeError(w, http.StatusForbidden, errVolumeSymlinkBlocked.Error())
	default:
		writeVolumeError(w, http.StatusForbidden, "unsupported file type")
	}
}

func parseVolumeRequest(r *http.Request) (target parsedVolumeTarget, statusCode int, errMsg string) {
	rawPath := r.URL.RawPath
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if !strings.HasPrefix(rawPath, volumeContentPrefix) {
		return parsedVolumeTarget{}, http.StatusNotFound, "not found"
	}
	rest := strings.TrimPrefix(rawPath, volumeContentPrefix)
	if rest == "" || rest == "/" {
		return parsedVolumeTarget{}, http.StatusNotFound, "not found"
	}
	if !strings.HasPrefix(rest, "/") {
		return parsedVolumeTarget{}, http.StatusNotFound, "not found"
	}
	rest = strings.TrimPrefix(rest, "/")

	trailingSlash := strings.HasSuffix(rest, "/")
	if trailingSlash {
		rest = strings.TrimSuffix(rest, "/")
	}
	rawParts := strings.Split(rest, "/")

	target.trailingSlash = trailingSlash

	if r.URL.Query().Has("commit") {
		commitID, err := parseRequiredUUID(r.URL.Query().Get("commit"))
		if err != nil {
			return parsedVolumeTarget{}, http.StatusBadRequest, "invalid commit query parameter"
		}
		target.commitID = commitID
	}

	var relRaw []string
	switch rawParts[0] {
	case "disks":
		if len(rawParts) < 4 || rawParts[2] != "branches" {
			return parsedVolumeTarget{}, http.StatusNotFound, "not found"
		}
		diskStr, err := decodeStrictSegment(rawParts[1])
		if err != nil {
			return parsedVolumeTarget{}, http.StatusBadRequest, "invalid disk_id"
		}
		diskID, err := parseRequiredUUID(diskStr)
		if err != nil {
			return parsedVolumeTarget{}, http.StatusBadRequest, "invalid disk_id"
		}
		branch, err := decodeStrictSegment(rawParts[3])
		if err != nil || branch == "" {
			return parsedVolumeTarget{}, http.StatusBadRequest, "invalid branch"
		}
		target.diskID = diskID
		target.branch = branch
		relRaw = rawParts[4:]
	case "sandboxes":
		if len(rawParts) < 2 {
			return parsedVolumeTarget{}, http.StatusNotFound, "not found"
		}
		sandboxID, err := decodeStrictSegment(rawParts[1])
		if err != nil || sandboxID == "" {
			return parsedVolumeTarget{}, http.StatusBadRequest, "invalid sandbox_id"
		}
		target.isSandbox = true
		target.sandboxID = sandboxID
		relRaw = rawParts[2:]
	default:
		return parsedVolumeTarget{}, http.StatusNotFound, "not found"
	}

	if len(relRaw) > 0 {
		segments := make([]string, 0, len(relRaw))
		for _, rawSeg := range relRaw {
			seg, err := decodeStrictSegment(rawSeg)
			if err != nil {
				return parsedVolumeTarget{}, http.StatusBadRequest, errVolumePathTraversal.Error()
			}
			segments = append(segments, seg)
		}
		target.segments = segments
	}
	return target, 0, ""
}

func decodeStrictSegment(raw string) (string, error) {
	if raw == "" || raw == "." || raw == ".." {
		return "", errVolumePathTraversal
	}
	lower := strings.ToLower(raw)
	if strings.Contains(lower, "%2f") || strings.Contains(lower, "%00") || strings.Contains(lower, "%5c") {
		return "", errVolumePathTraversal
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		return "", errVolumePathTraversal
	}
	if decoded == "" || decoded == "." || decoded == ".." {
		return "", errVolumePathTraversal
	}
	if strings.ContainsRune(decoded, '/') || strings.ContainsRune(decoded, '\x00') || len(decoded) > disk.MaxFileNameBytes {
		return "", errVolumePathTraversal
	}
	return decoded, nil
}

func (h *volumeContentHandler) resolvePathNoFollow(
	ctx context.Context,
	diskID uuid.UUID,
	branch string,
	commitID uuid.UUID,
	segments []string,
	trailingSlash bool,
) (disk.Inode, error) {
	var target disk.Inode
	err := h.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		var (
			curInode disk.Inode
			gErr     error
		)
		if commitID != uuid.Nil {
			curInode, gErr = ds.GetAttrAtCommit(ctx, commitID, disk.RootIno)
		} else {
			curInode, gErr = ds.GetAttr(ctx, branch, disk.RootIno)
		}
		if gErr != nil {
			return gErr
		}

		curIno := disk.RootIno
		visited := map[uint64]struct{}{disk.RootIno: {}}

		for _, seg := range segments {
			switch curInode.Mode & disk.ModeTypeMask {
			case disk.ModeSymlink:
				return errVolumeSymlinkBlocked
			case disk.ModeDir:
			default:
				return disk.ErrNotDir
			}

			var (
				nextInode disk.Inode
				lErr      error
			)
			if commitID != uuid.Nil {
				_, nextInode, lErr = ds.LookupAtCommit(ctx, commitID, curIno, seg)
			} else {
				_, nextInode, lErr = ds.Lookup(ctx, branch, curIno, seg)
			}
			if lErr != nil {
				return lErr
			}
			if nextInode.Mode&disk.ModeTypeMask == disk.ModeSymlink {
				return errVolumeSymlinkBlocked
			}
			if _, seen := visited[nextInode.Ino]; seen {
				return errVolumeCycleBlocked
			}
			visited[nextInode.Ino] = struct{}{}
			curIno = nextInode.Ino
			curInode = nextInode
		}

		if curInode.Mode&disk.ModeTypeMask == disk.ModeSymlink {
			return errVolumeSymlinkBlocked
		}
		if trailingSlash && curInode.Mode&disk.ModeTypeMask != disk.ModeDir {
			return disk.ErrNotDir
		}
		target = curInode
		return nil
	})
	return target, err
}

func (h *volumeContentHandler) writeResolveError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errVolumeSymlinkBlocked), errors.Is(err, errVolumeCycleBlocked):
		writeVolumeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, errVolumePathTraversal), errors.Is(err, disk.ErrNotDir), errors.Is(err, disk.ErrInvalid), errors.Is(err, disk.ErrNameTooLong):
		writeVolumeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, disk.ErrNotFound):
		writeVolumeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, disk.ErrDiskKindMismatch):
		writeVolumeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, context.Canceled):
		writeVolumeError(w, http.StatusRequestTimeout, "request canceled")
	default:
		writeVolumeError(w, http.StatusInternalServerError, "storage read error")
	}
}

func (h *volumeContentHandler) serveDirectory(
	w http.ResponseWriter,
	r *http.Request,
	diskID uuid.UUID,
	branch string,
	commitID uuid.UUID,
	dirIno uint64,
) {
	cursor := r.URL.Query().Get("cursor")
	limit := defaultVolumeContentDirLimit
	if r.URL.Query().Has("limit") {
		parsed, err := strconv.Atoi(r.URL.Query().Get("limit"))
		if err != nil || parsed <= 0 {
			writeVolumeError(w, http.StatusBadRequest, "invalid limit query parameter")
			return
		}
		if parsed > maxVolumeContentDirLimit {
			parsed = maxVolumeContentDirLimit
		}
		limit = parsed
	}

	page := VolumeContentDirPage{
		Entries: make([]VolumeContentDirEntry, 0),
	}

	ctx := r.Context()
	err := h.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
		if commitID != uuid.Nil {
			rawEntries, rdErr := ds.ReadDirAtCommit(ctx, commitID, dirIno)
			if rdErr != nil {
				return rdErr
			}
			for _, ent := range rawEntries {
				if cursor != "" && ent.Name <= cursor {
					continue
				}
				if len(page.Entries) >= limit {
					page.Truncated = true
					break
				}
				inoMeta, attrErr := ds.GetAttrAtCommit(ctx, commitID, ent.Ino)
				if attrErr != nil {
					return attrErr
				}
				page.Entries = append(page.Entries, toVolumeDirEntry(ent.Name, ent.Ino, inoMeta))
			}
			if page.Truncated && len(page.Entries) > 0 {
				page.NextCursor = page.Entries[len(page.Entries)-1].Name
			}
			return nil
		}

		rows, rdErr := ds.ReadDirPlusAfter(ctx, branch, dirIno, cursor, uint32(limit+1))
		if rdErr != nil {
			return rdErr
		}
		if len(rows) > limit {
			page.Truncated = true
			rows = rows[:limit]
		}
		for i := range rows {
			page.Entries = append(page.Entries, toVolumeDirEntry(rows[i].Name, rows[i].Ino, rows[i].Inode))
		}
		if page.Truncated && len(page.Entries) > 0 {
			page.NextCursor = page.Entries[len(page.Entries)-1].Name
		}
		return nil
	})
	if err != nil {
		h.writeResolveError(w, err)
		return
	}

	payload, err := json.Marshal(page)
	if err != nil {
		writeVolumeError(w, http.StatusInternalServerError, "encode directory listing")
		return
	}

	setVolumeSecurityHeaders(w, "directory.json")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(payload)
}

func (h *volumeContentHandler) serveFile(
	w http.ResponseWriter,
	r *http.Request,
	diskID uuid.UUID,
	branch string,
	commitID uuid.UUID,
	inode disk.Inode,
	filename string,
) {
	fileSize := int64(inode.Size)
	start := int64(0)
	end := fileSize - 1
	statusCode := http.StatusOK

	rangeHeader := strings.TrimSpace(r.Header.Get("Range"))
	if rangeHeader != "" {
		rStart, rEnd, ok := parseSingleByteRange(rangeHeader, fileSize)
		if !ok {
			setVolumeSecurityHeaders(w, filename)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", fileSize))
			writeVolumeError(w, http.StatusRequestedRangeNotSatisfiable, "range not satisfiable")
			return
		}
		start = rStart
		end = rEnd
		statusCode = http.StatusPartialContent
	}

	var length int64
	if fileSize > 0 {
		length = end - start + 1
	}

	setVolumeSecurityHeaders(w, filename)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if statusCode == http.StatusPartialContent {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, fileSize))
	}
	w.WriteHeader(statusCode)
	if r.Method == http.MethodHead || length == 0 {
		return
	}

	ctx := r.Context()
	offset := start
	remaining := length
	for remaining > 0 {
		chunkSize := int(min(remaining, int64(volumeContentChunkBytes)))
		var res disk.CommitNodeResult
		readErr := h.node.WithDisk(ctx, diskID, func(ds *disk.DiskStore) error {
			var rErr error
			if commitID != uuid.Nil {
				res, rErr = ds.ReadCommitNode(ctx, commitID, inode.Ino, offset, chunkSize)
			} else {
				res, rErr = ds.ReadBranchNode(ctx, branch, inode.Ino, offset, chunkSize)
			}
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

func parseSingleByteRange(header string, fileSize int64) (start, end int64, ok bool) {
	if fileSize <= 0 {
		return 0, 0, false
	}
	spec, found := strings.CutPrefix(header, "bytes=")
	if !found || spec == "" || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	startStr, endStr, hasDash := strings.Cut(strings.TrimSpace(spec), "-")
	if !hasDash {
		return 0, 0, false
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)

	if startStr == "" {
		suffix, err := strconv.ParseInt(endStr, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= fileSize {
			return 0, fileSize - 1, true
		}
		return fileSize - suffix, fileSize - 1, true
	}

	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= fileSize {
		return 0, 0, false
	}
	if endStr == "" {
		return s, fileSize - 1, true
	}
	e, err := strconv.ParseInt(endStr, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	if e >= fileSize {
		e = fileSize - 1
	}
	return s, e, true
}

func toVolumeDirEntry(name string, ino uint64, meta disk.Inode) VolumeContentDirEntry {
	return VolumeContentDirEntry{
		Name:  name,
		Type:  volumeEntryType(meta.Mode),
		Ino:   ino,
		Mode:  meta.Mode,
		Size:  meta.Size,
		Mtime: time.Unix(0, meta.Mtime).UTC(),
	}
}

func volumeEntryType(mode uint32) string {
	switch mode & disk.ModeTypeMask {
	case disk.ModeDir:
		return "dir"
	case disk.ModeRegular:
		return "file"
	case disk.ModeSymlink:
		return "symlink"
	default:
		return "other"
	}
}

func setVolumeSecurityHeaders(w http.ResponseWriter, filename string) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", sanitizeDispositionFilename(filename)))
}

func sanitizeDispositionFilename(raw string) string {
	var b strings.Builder
	for i := range len(raw) {
		c := raw[i]
		if c >= 0x20 && c < 0x7f && c != '"' && c != '\\' && c != '/' && c != ';' {
			b.WriteByte(c)
		}
	}
	out := strings.TrimSpace(b.String())
	if out == "" {
		return "download"
	}
	if len(out) > 128 {
		return out[:128]
	}
	return out
}

func writeVolumeError(w http.ResponseWriter, statusCode int, msg string) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
