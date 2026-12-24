package envd

import (
	"compress/gzip"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultKeepaliveInterval = 50 * time.Second
)

type Options struct {
	DefaultUser       string
	DefaultWorkDir    string
	BaseEnv           []string
	KeepaliveInterval time.Duration
}

type Server struct {
	defaultUser       string
	defaultWorkDir    string
	keepaliveInterval time.Duration

	envMu   sync.RWMutex
	baseEnv []string

	procs *processManager
}

func NewServer(opts Options) *Server {
	ka := opts.KeepaliveInterval
	if ka <= 0 {
		ka = defaultKeepaliveInterval
	}
	s := &Server{
		defaultUser:       opts.DefaultUser,
		defaultWorkDir:    opts.DefaultWorkDir,
		keepaliveInterval: ka,
		procs:             newProcessManager(),
	}
	if len(opts.BaseEnv) > 0 {
		s.SetBaseEnv(opts.BaseEnv)
	}
	return s
}

func (s *Server) SetBaseEnv(env []string) {
	cp := make([]string, len(env))
	copy(cp, env)
	s.envMu.Lock()
	s.baseEnv = cp
	s.envMu.Unlock()
}

func (s *Server) getBaseEnv() []string {
	s.envMu.RLock()
	defer s.envMu.RUnlock()
	if len(s.baseEnv) == 0 {
		return nil
	}
	cp := make([]string, len(s.baseEnv))
	copy(cp, s.baseEnv)
	return cp
}

func (s *Server) mergedEnvMap(overrides map[string]string) map[string]string {
	merged := make(map[string]string)
	for _, entry := range os.Environ() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			merged[k] = v
		}
	}
	for _, entry := range s.getBaseEnv() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			merged[k] = v
		}
	}
	for k, v := range overrides {
		merged[k] = v
	}
	return merged
}

func (s *Server) mergedEnvSlice(overrides map[string]string) []string {
	merged := s.mergedEnvMap(overrides)
	out := make([]string, 0, len(merged))
	for k, v := range merged {
		out = append(out, k+"="+v)
	}
	return out
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/health":
		if r.Method != http.MethodGet {
			writeRESTError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "/envs":
		if r.Method != http.MethodGet {
			writeRESTError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		s.handleGetEnvs(w)
	case "/files":
		switch r.Method {
		case http.MethodGet:
			s.handleGetFile(w, r)
		case http.MethodPost:
			s.handlePostFiles(w, r)
		default:
			writeRESTError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	case "/filesystem.Filesystem/Stat":
		s.handleUnaryPost(w, r, s.handleFSStat)
	case "/filesystem.Filesystem/ListDir":
		s.handleUnaryPost(w, r, s.handleFSListDir)
	case "/filesystem.Filesystem/MakeDir":
		s.handleUnaryPost(w, r, s.handleFSMakeDir)
	case "/filesystem.Filesystem/Move":
		s.handleUnaryPost(w, r, s.handleFSMove)
	case "/filesystem.Filesystem/Remove":
		s.handleUnaryPost(w, r, s.handleFSRemove)
	case "/filesystem.Filesystem/WatchDir":
		s.handleStreamPost(w, r, s.handleFSWatchDir)
	case "/process.Process/List":
		s.handleUnaryPost(w, r, s.handleProcessList)
	case "/process.Process/Start":
		s.handleStreamPost(w, r, s.handleProcessStart)
	case "/process.Process/Connect":
		s.handleStreamPost(w, r, s.handleProcessConnect)
	case "/process.Process/Update":
		s.handleUnaryPost(w, r, s.handleProcessUpdate)
	case "/process.Process/SendInput":
		s.handleUnaryPost(w, r, s.handleProcessSendInput)
	case "/process.Process/StreamInput":
		s.handleStreamPost(w, r, s.handleProcessStreamInput)
	case "/process.Process/SendSignal":
		s.handleUnaryPost(w, r, s.handleProcessSendSignal)
	case "/process.Process/CloseStdin":
		s.handleUnaryPost(w, r, s.handleProcessCloseStdin)
	default:
		if strings.HasPrefix(r.URL.Path, "/filesystem.Filesystem/") || strings.HasPrefix(r.URL.Path, "/process.Process/") {
			writeConnectUnaryError(w, newConnectError(CodeUnimplemented, "method not implemented: "+r.URL.Path))
			return
		}
		writeRESTError(w, http.StatusNotFound, "not found")
	}
}

func (s *Server) handleUnaryPost(w http.ResponseWriter, r *http.Request, fn func(http.ResponseWriter, *http.Request)) {
	if r.Method != http.MethodPost {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "method must be POST"))
		return
	}
	fn(w, r)
}

func (s *Server) handleStreamPost(w http.ResponseWriter, r *http.Request, fn func(http.ResponseWriter, *http.Request)) {
	if r.Method != http.MethodPost {
		writeConnectUnaryError(w, newConnectError(CodeInvalidArgument, "method must be POST"))
		return
	}
	fn(w, r)
}

type restErrorBody struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func writeRESTError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(restErrorBody{Code: code, Message: msg})
}

func writeRESTJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleGetEnvs(w http.ResponseWriter) {
	writeRESTJSON(w, http.StatusOK, s.mergedEnvMap(nil))
}

type uploadedFileEntry struct {
	Path string `json:"path"`
	Name string `json:"name"`
	Type string `json:"type"`
}

func (s *Server) handleGetFile(w http.ResponseWriter, r *http.Request) {
	rawPath := r.URL.Query().Get("path")
	if rawPath == "" {
		writeRESTError(w, http.StatusBadRequest, "missing path query parameter")
		return
	}
	username := r.URL.Query().Get("username")
	if username == "" {
		username = s.requestUser(r)
	}
	resolved := s.resolvePath(rawPath, username)
	info, err := os.Stat(resolved)
	if err != nil {
		writeRESTError(w, osErrorHTTPStatus(err), err.Error())
		return
	}
	if info.IsDir() {
		writeRESTError(w, http.StatusBadRequest, "path is a directory")
		return
	}
	f, err := os.Open(resolved)
	if err != nil {
		writeRESTError(w, osErrorHTTPStatus(err), err.Error())
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", "application/octet-stream")
	if acceptsGzip(r.Header.Get("Accept-Encoding")) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Vary", "Accept-Encoding")
		w.WriteHeader(http.StatusOK)
		gw := gzip.NewWriter(w)
		_, _ = io.Copy(gw, f)
		_ = gw.Close()
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, f)
}

func (s *Server) handlePostFiles(w http.ResponseWriter, r *http.Request) {
	queryPath := r.URL.Query().Get("path")
	username := r.URL.Query().Get("username")
	if username == "" {
		username = s.requestUser(r)
	}
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))

	if mediaType == "multipart/form-data" {
		mr, err := r.MultipartReader()
		if err != nil {
			writeRESTError(w, http.StatusBadRequest, "invalid multipart request: "+err.Error())
			return
		}
		entries := make([]uploadedFileEntry, 0, 1)
		partIndex := 0
		for {
			part, err := mr.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				writeRESTError(w, http.StatusBadRequest, "failed reading multipart part: "+err.Error())
				return
			}
			target := multipartRawFileName(part)
			if queryPath != "" && partIndex == 0 {
				target = queryPath
			}
			partIndex++
			if target == "" {
				_ = part.Close()
				writeRESTError(w, http.StatusBadRequest, "missing file path")
				return
			}
			resolved := s.resolvePath(target, username)
			if err := writeUploadedStream(resolved, part, username); err != nil {
				_ = part.Close()
				writeRESTError(w, osErrorHTTPStatus(err), err.Error())
				return
			}
			_ = part.Close()
			entries = append(entries, uploadedFileEntry{
				Path: resolved,
				Name: filepath.Base(resolved),
				Type: "file",
			})
		}
		if len(entries) == 0 {
			writeRESTError(w, http.StatusBadRequest, "no files uploaded")
			return
		}
		writeRESTJSON(w, http.StatusOK, entries)
		return
	}

	if queryPath == "" {
		writeRESTError(w, http.StatusBadRequest, "missing path query parameter")
		return
	}
	var reader io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gr, err := gzip.NewReader(r.Body)
		if err != nil {
			writeRESTError(w, http.StatusBadRequest, "invalid gzip body: "+err.Error())
			return
		}
		defer gr.Close()
		reader = gr
	}
	resolved := s.resolvePath(queryPath, username)
	if err := writeUploadedStream(resolved, reader, username); err != nil {
		writeRESTError(w, osErrorHTTPStatus(err), err.Error())
		return
	}
	writeRESTJSON(w, http.StatusOK, []uploadedFileEntry{
		{
			Path: resolved,
			Name: filepath.Base(resolved),
			Type: "file",
		},
	})
}

func multipartRawFileName(part *multipart.Part) string {
	_, params, err := mime.ParseMediaType(part.Header.Get("Content-Disposition"))
	if err == nil {
		if fn := params["filename"]; fn != "" {
			return fn
		}
	}
	return part.FileName()
}

func writeUploadedStream(dstPath string, src io.Reader, username string) error {
	parent := filepath.Dir(dstPath)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(f, src)
	closeErr := f.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	chownPathBestEffort(dstPath, username)
	return nil
}

func osErrorHTTPStatus(err error) int {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return http.StatusNotFound
	case errors.Is(err, os.ErrPermission):
		return http.StatusForbidden
	default:
		return http.StatusInternalServerError
	}
}

func acceptsGzip(header string) bool {
	for _, part := range strings.Split(header, ",") {
		encoding := strings.TrimSpace(strings.Split(part, ";")[0])
		if strings.EqualFold(encoding, "gzip") {
			return true
		}
	}
	return false
}

func parseBasicAuthUser(r *http.Request) string {
	username, _, ok := r.BasicAuth()
	if !ok {
		return ""
	}
	return username
}

func (s *Server) requestUser(r *http.Request) string {
	if u := parseBasicAuthUser(r); u != "" {
		return u
	}
	return s.defaultUser
}

func (s *Server) parseKeepaliveInterval(r *http.Request) time.Duration {
	raw := strings.TrimSpace(r.Header.Get("Keepalive-Ping-Interval"))
	if raw == "" {
		return s.keepaliveInterval
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return s.keepaliveInterval
	}
	return time.Duration(sec) * time.Second
}

func (s *Server) resolveBaseDir(username string) string {
	if username != "" {
		if u, err := user.Lookup(username); err == nil && u.HomeDir != "" {
			return u.HomeDir
		}
	}
	if s.defaultWorkDir != "" {
		return s.defaultWorkDir
	}
	return "/"
}

func (s *Server) resolvePath(rawPath, username string) string {
	if rawPath == "" {
		return s.resolveBaseDir(username)
	}
	if filepath.IsAbs(rawPath) {
		return filepath.Clean(rawPath)
	}
	return filepath.Clean(filepath.Join(s.resolveBaseDir(username), rawPath))
}

func VerifyFileSignature(token, path, operation, username, sig, expStr string, now time.Time) bool {
	if token == "" || path == "" || sig == "" {
		return false
	}
	if operation != "read" && operation != "write" {
		return false
	}
	var raw string
	if expStr != "" {
		exp, err := strconv.ParseInt(expStr, 10, 64)
		if err != nil {
			return false
		}
		if now.Unix() > exp {
			return false
		}
		raw = fmt.Sprintf("%s:%s:%s:%s:%s", path, operation, username, token, expStr)
	} else {
		raw = fmt.Sprintf("%s:%s:%s:%s", path, operation, username, token)
	}
	sum := sha256.Sum256([]byte(raw))
	expected := "v1_" + base64.RawStdEncoding.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(sig), []byte(expected)) == 1
}
