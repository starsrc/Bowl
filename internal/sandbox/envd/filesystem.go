package envd

import (
	"context"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	fileTypeUnspecified = "FILE_TYPE_UNSPECIFIED"
	fileTypeFile        = "FILE_TYPE_FILE"
	fileTypeDirectory   = "FILE_TYPE_DIRECTORY"
	fileTypeSymlink     = "FILE_TYPE_SYMLINK"

	eventTypeUnspecified = "EVENT_TYPE_UNSPECIFIED"
	eventTypeCreate      = "EVENT_TYPE_CREATE"
	eventTypeWrite       = "EVENT_TYPE_WRITE"
	eventTypeRemove      = "EVENT_TYPE_REMOVE"
	eventTypeRename      = "EVENT_TYPE_RENAME"
	eventTypeChmod       = "EVENT_TYPE_CHMOD"
)

type EntryInfo struct {
	Name          string            `json:"name"`
	Type          string            `json:"type"`
	Path          string            `json:"path"`
	Size          int64             `json:"size"`
	Mode          uint32            `json:"mode"`
	Permissions   string            `json:"permissions"`
	Owner         string            `json:"owner"`
	Group         string            `json:"group"`
	ModifiedTime  string            `json:"modifiedTime,omitempty"`
	SymlinkTarget *string           `json:"symlinkTarget,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	IsSymlink     bool              `json:"isSymlink,omitempty"`
}

type statRequest struct {
	Path string `json:"path"`
}

type statResponse struct {
	Entry EntryInfo `json:"entry"`
}

type listDirRequest struct {
	Path  string `json:"path"`
	Depth uint32 `json:"depth"`
}

type listDirResponse struct {
	Entries []EntryInfo `json:"entries"`
}

type makeDirRequest struct {
	Path string `json:"path"`
}

type makeDirResponse struct {
	Entry EntryInfo `json:"entry"`
}

type moveRequest struct {
	Source      string `json:"source"`
	Destination string `json:"destination"`
}

type moveResponse struct {
	Entry EntryInfo `json:"entry"`
}

type removeRequest struct {
	Path string `json:"path"`
}

type removeResponse struct{}

type watchDirRequest struct {
	Path               string `json:"path"`
	Recursive          bool   `json:"recursive"`
	IncludeEntry       bool   `json:"includeEntry"`
	IncludeEntrySnake  bool   `json:"include_entry"`
	AllowNetworkMounts bool   `json:"allowNetworkMounts"`
}

type watchStartEvent struct{}

type keepAliveEvent struct{}

type watchFilesystemEvent struct {
	Name  string     `json:"name"`
	Type  string     `json:"type"`
	Entry *EntryInfo `json:"entry,omitempty"`
}

type watchDirResponse struct {
	Start      *watchStartEvent      `json:"start,omitempty"`
	Filesystem *watchFilesystemEvent `json:"filesystem,omitempty"`
	Keepalive  *keepAliveEvent       `json:"keepalive,omitempty"`
}

func buildEntryInfo(path string) (EntryInfo, error) {
	linfo, err := os.Lstat(path)
	if err != nil {
		return EntryInfo{}, err
	}

	info := linfo
	isSymlink := linfo.Mode()&os.ModeSymlink != 0
	var symlinkTarget *string
	entryType := fileTypeFile

	if isSymlink {
		if target, readErr := os.Readlink(path); readErr == nil {
			symlinkTarget = &target
		}
		if sinfo, statErr := os.Stat(path); statErr == nil {
			info = sinfo
			if sinfo.IsDir() {
				entryType = fileTypeDirectory
			} else {
				entryType = fileTypeFile
			}
		} else {
			entryType = fileTypeSymlink
		}
	} else if info.IsDir() {
		entryType = fileTypeDirectory
	}

	owner, group := lookupOwnerGroup(info)
	permStr := strings.TrimPrefix(info.Mode().Perm().String(), "-")

	return EntryInfo{
		Name:          linfo.Name(),
		Type:          entryType,
		Path:          path,
		Size:          info.Size(),
		Mode:          uint32(info.Mode().Perm()),
		Permissions:   permStr,
		Owner:         owner,
		Group:         group,
		ModifiedTime:  info.ModTime().UTC().Format(time.RFC3339Nano),
		SymlinkTarget: symlinkTarget,
		IsSymlink:     isSymlink,
	}, nil
}

func lookupOwnerGroup(info os.FileInfo) (string, string) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "", ""
	}
	uidStr := strconv.FormatUint(uint64(st.Uid), 10)
	gidStr := strconv.FormatUint(uint64(st.Gid), 10)
	owner := uidStr
	group := gidStr
	if u, err := user.LookupId(uidStr); err == nil && u.Username != "" {
		owner = u.Username
	}
	if g, err := user.LookupGroupId(gidStr); err == nil && g.Name != "" {
		group = g.Name
	}
	return owner, group
}

func (s *Server) handleFSStat(w http.ResponseWriter, r *http.Request) {
	var req statRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if req.Path == "" {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "path is required"))
		return
	}
	resolved := s.resolvePath(req.Path, s.requestUser(r))
	entry, err := buildEntryInfo(resolved)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, statResponse{Entry: entry})
}

func (s *Server) handleFSListDir(w http.ResponseWriter, r *http.Request) {
	var req listDirRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if req.Path == "" {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "path is required"))
		return
	}
	depth := req.Depth
	if depth == 0 {
		depth = 1
	}
	resolved := s.resolvePath(req.Path, s.requestUser(r))
	info, err := os.Stat(resolved)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if !info.IsDir() {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "path is not a directory"))
		return
	}

	entries := make([]EntryInfo, 0)
	if err := walkListDir(resolved, 1, depth, &entries); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Path < entries[j].Path
	})
	writeConnectUnaryResponse(w, listDirResponse{Entries: entries})
}

func walkListDir(dir string, currentDepth, maxDepth uint32, out *[]EntryInfo) error {
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, de := range dirEntries {
		full := filepath.Join(dir, de.Name())
		entry, err := buildEntryInfo(full)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		*out = append(*out, entry)
		if currentDepth < maxDepth && !entry.IsSymlink && entry.Type == fileTypeDirectory {
			if err := walkListDir(full, currentDepth+1, maxDepth, out); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) handleFSMakeDir(w http.ResponseWriter, r *http.Request) {
	var req makeDirRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if req.Path == "" {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "path is required"))
		return
	}
	username := s.requestUser(r)
	resolved := s.resolvePath(req.Path, username)
	if _, err := os.Lstat(resolved); err == nil {
		writeConnectUnaryError(w, newConnectError(CodeAlreadyExists, "directory already exists: "+resolved))
		return
	} else if !os.IsNotExist(err) {
		writeConnectUnaryError(w, err)
		return
	}
	if err := os.MkdirAll(resolved, 0o755); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	chownPathBestEffort(resolved, username)
	entry, err := buildEntryInfo(resolved)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, makeDirResponse{Entry: entry})
}

func (s *Server) handleFSMove(w http.ResponseWriter, r *http.Request) {
	var req moveRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if req.Source == "" || req.Destination == "" {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "source and destination are required"))
		return
	}
	username := s.requestUser(r)
	src := s.resolvePath(req.Source, username)
	dst := s.resolvePath(req.Destination, username)
	if _, err := os.Lstat(src); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if err := os.Rename(src, dst); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	entry, err := buildEntryInfo(dst)
	if err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, moveResponse{Entry: entry})
}

func (s *Server) handleFSRemove(w http.ResponseWriter, r *http.Request) {
	var req removeRequest
	if err := decodeConnectUnaryRequest(r, &req); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	if req.Path == "" {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "path is required"))
		return
	}
	resolved := s.resolvePath(req.Path, s.requestUser(r))
	if err := os.RemoveAll(resolved); err != nil {
		writeConnectUnaryError(w, err)
		return
	}
	writeConnectUnaryResponse(w, removeResponse{})
}

func (s *Server) handleFSWatchDir(w http.ResponseWriter, r *http.Request) {
	sw := newConnectStreamWriter(w)
	var req watchDirRequest
	if err := decodeConnectStreamRequest(r, &req); err != nil {
		_ = sw.End(err)
		return
	}
	if req.Path == "" {
		_ = sw.End(newConnectError(CodeInvalidArgument, "path is required"))
		return
	}
	resolved := s.resolvePath(req.Path, s.requestUser(r))
	info, err := os.Stat(resolved)
	if err != nil {
		_ = sw.End(err)
		return
	}
	if !info.IsDir() {
		_ = sw.End(newConnectError(CodeInvalidArgument, "path is not a directory"))
		return
	}

	includeEntry := req.IncludeEntry || req.IncludeEntrySnake
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	events, errCh, err := startDirWatcher(ctx, resolved, req.Recursive, includeEntry)
	if err != nil {
		_ = sw.End(err)
		return
	}

	if err := sw.Send(watchDirResponse{Start: &watchStartEvent{}}); err != nil {
		return
	}

	ticker := time.NewTicker(s.parseKeepaliveInterval(r))
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			_ = sw.End(nil)
			return
		case watchErr, ok := <-errCh:
			if !ok {
				errCh = nil
				continue
			}
			if watchErr != nil {
				_ = sw.End(watchErr)
				return
			}
		case ev, ok := <-events:
			if !ok {
				_ = sw.End(nil)
				return
			}
			if err := sw.Send(watchDirResponse{Filesystem: &ev}); err != nil {
				return
			}
		case <-ticker.C:
			if err := sw.Send(watchDirResponse{Keepalive: &keepAliveEvent{}}); err != nil {
				return
			}
		}
	}
}
