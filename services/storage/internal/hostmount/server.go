package hostmount

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/vfs"
	wire "github.com/starsrc/bowl/pkg/hostmount"
)

const (
	maxRequestBodyBytes      = 64 << 10
	defaultReadHeaderTimeout = 10 * time.Second
	staleProbeTimeout        = 200 * time.Millisecond
)

type peerCred struct {
	UID uint32
	GID uint32
	PID int32
}

type peerCredResult struct {
	cred peerCred
	err  error
}

type peerCredCtxKey struct{}

type Manager interface {
	Mount(ctx context.Context, req vfs.MountRequest) (vfs.MountInfo, error)
	List() []vfs.MountInfo
	Unmount(ctx context.Context, mountPoint string, mountID uuid.UUID, force bool) (vfs.MountInfo, error)
}

type vfsManagerAdapter struct {
	mgr *vfs.Manager
}

func NewVFSManagerAdapter(mgr *vfs.Manager) Manager {
	if mgr == nil {
		return nil
	}
	return &vfsManagerAdapter{mgr: mgr}
}

func (a *vfsManagerAdapter) Mount(ctx context.Context, req vfs.MountRequest) (vfs.MountInfo, error) {
	mnt, err := a.mgr.Mount(ctx, req)
	if err != nil {
		return vfs.MountInfo{}, err
	}
	return mnt.Info(), nil
}

func (a *vfsManagerAdapter) List() []vfs.MountInfo {
	return a.mgr.List()
}

func (a *vfsManagerAdapter) Unmount(ctx context.Context, mountPoint string, mountID uuid.UUID, force bool) (vfs.MountInfo, error) {
	var (
		mnt *vfs.Mount
		ok  bool
	)
	if mountID != uuid.Nil {
		mnt, ok = a.mgr.GetByID(mountID)
		if !ok {
			return vfs.MountInfo{}, vfs.ErrMountNotFound
		}
		if mountPoint != "" && filepath.Clean(mountPoint) != mnt.Info().MountPoint {
			return vfs.MountInfo{}, disk.ErrInvalid
		}
	} else {
		mnt, ok = a.mgr.Get(mountPoint)
		if !ok {
			return vfs.MountInfo{}, vfs.ErrMountNotFound
		}
	}
	info := mnt.Info()
	if err := mnt.UnmountWithForce(ctx, force); err != nil {
		return vfs.MountInfo{}, err
	}
	return info, nil
}

type Options struct {
	Manager           Manager
	MountRoot         string
	ReadHeaderTimeout time.Duration
	Logger            *slog.Logger
	PeerAuth          func(uid uint32) bool
}

func ListenUnix(sockPath string) (net.Listener, error) {
	cleaned := strings.TrimSpace(sockPath)
	if cleaned == "" || !filepath.IsAbs(cleaned) || strings.Contains(cleaned, "\x00") {
		return nil, fmt.Errorf("invalid unix socket path %q", sockPath)
	}
	cleaned = filepath.Clean(cleaned)

	if err := os.MkdirAll(filepath.Dir(cleaned), 0o700); err != nil {
		return nil, fmt.Errorf("create host socket directory %q: %w", filepath.Dir(cleaned), err)
	}

	fi, statErr := os.Lstat(cleaned)
	if statErr == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("refusing to remove non-socket file at %q", cleaned)
		}
		conn, dialErr := net.DialTimeout("unix", cleaned, staleProbeTimeout)
		if dialErr == nil {
			_ = conn.Close()
			return nil, fmt.Errorf("host socket %q is already in use", cleaned)
		}
		if rmErr := os.Remove(cleaned); rmErr != nil {
			return nil, fmt.Errorf("remove stale host socket %q: %w", cleaned, rmErr)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("stat host socket %q: %w", cleaned, statErr)
	}

	ln, err := net.Listen("unix", cleaned)
	if err != nil {
		return nil, fmt.Errorf("listen unix %q: %w", cleaned, err)
	}
	if chmodErr := os.Chmod(cleaned, 0o600); chmodErr != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("chmod 0600 host socket %q: %w", cleaned, chmodErr)
	}
	return ln, nil
}

func isAuthorizedPeerUID(peerUID, daemonUID uint32) bool {
	return peerUID == daemonUID || peerUID == 0
}

type serverHandler struct {
	mgr       Manager
	mountRoot string
	logger    *slog.Logger
	peerAuth  func(uid uint32) bool
}

func NewServer(opts Options) (*http.Server, error) {
	if opts.Manager == nil {
		return nil, errors.New("hostmount manager is required")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	readHeaderTimeout := opts.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = defaultReadHeaderTimeout
	}
	daemonUID := uint32(os.Geteuid())
	peerAuth := opts.PeerAuth
	if peerAuth == nil {
		peerAuth = func(uid uint32) bool {
			return isAuthorizedPeerUID(uid, daemonUID)
		}
	}

	h := &serverHandler{
		mgr:       opts.Manager,
		mountRoot: strings.TrimSpace(opts.MountRoot),
		logger:    logger,
		peerAuth:  peerAuth,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+wire.PathMounts, h.handleMount)
	mux.HandleFunc("GET "+wire.PathMounts, h.handleListMounts)
	mux.HandleFunc("POST "+wire.PathUnmount, h.handleUnmount)

	return &http.Server{
		Handler:           h.requirePeerCred(mux),
		ReadHeaderTimeout: readHeaderTimeout,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			unixConn, ok := c.(*net.UnixConn)
			if !ok {
				return context.WithValue(ctx, peerCredCtxKey{}, peerCredResult{
					err: errors.New("non-unix connection rejected"),
				})
			}
			cred, err := readUnixPeerCred(unixConn)
			return context.WithValue(ctx, peerCredCtxKey{}, peerCredResult{
				cred: cred,
				err:  err,
			})
		},
	}, nil
}

func (h *serverHandler) requirePeerCred(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		res, ok := r.Context().Value(peerCredCtxKey{}).(peerCredResult)
		if !ok || res.err != nil {
			writeAPIError(w, &wire.APIError{
				StatusCode: http.StatusForbidden,
				Code:       wire.CodePermissionDenied,
				Message:    "failed to verify unix peer credentials",
			})
			return
		}
		if !h.peerAuth(res.cred.UID) {
			h.logger.Warn("hostmount peer credential rejected",
				"peer_uid", res.cred.UID,
				"peer_pid", res.cred.PID,
				"path", r.URL.Path,
			)
			writeAPIError(w, &wire.APIError{
				StatusCode: http.StatusForbidden,
				Code:       wire.CodePermissionDenied,
				Message:    fmt.Sprintf("peer uid %d is not authorized", res.cred.UID),
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *serverHandler) handleMount(w http.ResponseWriter, r *http.Request) {
	var req wire.MountRequest
	if apiErr := decodeJSONBody(r, &req); apiErr != nil {
		writeAPIError(w, apiErr)
		return
	}

	diskID, err := uuid.Parse(strings.TrimSpace(req.DiskID))
	if err != nil || diskID == uuid.Nil {
		writeAPIError(w, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    fmt.Sprintf("invalid disk_id %q: must be a non-nil UUID", req.DiskID),
		})
		return
	}
	if req.ReadOnly && req.Force {
		writeAPIError(w, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "force cannot be set for read-only mounts",
		})
		return
	}

	cleanMP, apiErr := validateMountPoint(req.MountPoint, h.mountRoot)
	if apiErr != nil {
		writeAPIError(w, apiErr)
		return
	}

	info, mountErr := h.mgr.Mount(r.Context(), vfs.MountRequest{
		DiskID:          diskID,
		Branch:          req.Branch,
		MountPoint:      cleanMP,
		ReadOnly:        req.ReadOnly,
		DirectIO:        req.DirectIO,
		AllowOther:      req.AllowOther,
		Force:           req.Force,
		EnableStatsFile: req.EnableStatsFile,
		Debug:           req.Debug,
	})
	if mountErr != nil {
		writeAPIError(w, mapManagerError(mountErr))
		return
	}

	writeJSON(w, http.StatusOK, wire.MountResponse{
		Mount: toWireMountInfo(info),
	})
}

func (h *serverHandler) handleListMounts(w http.ResponseWriter, _ *http.Request) {
	items := h.mgr.List()
	mounts := make([]wire.MountInfo, 0, len(items))
	for _, item := range items {
		mounts = append(mounts, toWireMountInfo(item))
	}
	writeJSON(w, http.StatusOK, wire.ListMountsResponse{
		Mounts: mounts,
	})
}

func (h *serverHandler) handleUnmount(w http.ResponseWriter, r *http.Request) {
	var req wire.UnmountRequest
	if apiErr := decodeJSONBody(r, &req); apiErr != nil {
		writeAPIError(w, apiErr)
		return
	}

	rawPoint := strings.TrimSpace(req.MountPoint)
	rawID := strings.TrimSpace(req.MountID)
	if rawPoint == "" && rawID == "" {
		writeAPIError(w, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "either mount_point or mount_id is required",
		})
		return
	}

	var mountID uuid.UUID
	if rawID != "" {
		parsed, err := uuid.Parse(rawID)
		if err != nil || parsed == uuid.Nil {
			writeAPIError(w, &wire.APIError{
				StatusCode: http.StatusBadRequest,
				Code:       wire.CodeInvalidArgument,
				Message:    fmt.Sprintf("invalid mount_id %q: must be a non-nil UUID", rawID),
			})
			return
		}
		mountID = parsed
	}

	cleanPoint := ""
	if rawPoint != "" {
		if !filepath.IsAbs(rawPoint) || strings.Contains(rawPoint, "\x00") {
			writeAPIError(w, &wire.APIError{
				StatusCode: http.StatusBadRequest,
				Code:       wire.CodeInvalidArgument,
				Message:    fmt.Sprintf("invalid mount_point %q: must be an absolute path", rawPoint),
			})
			return
		}
		cleanPoint = filepath.Clean(rawPoint)
	}

	info, err := h.mgr.Unmount(r.Context(), cleanPoint, mountID, req.Force)
	if err != nil {
		writeAPIError(w, mapManagerError(err))
		return
	}

	writeJSON(w, http.StatusOK, wire.UnmountResponse{
		Unmounted:  true,
		MountPoint: info.MountPoint,
		MountID:    info.MountID.String(),
	})
}

func toWireMountInfo(info vfs.MountInfo) wire.MountInfo {
	return wire.MountInfo{
		MountID:    info.MountID.String(),
		DiskID:     info.DiskID.String(),
		Branch:     info.Branch,
		MountPoint: info.MountPoint,
		ReadOnly:   info.ReadOnly,
		DirectIO:   info.DirectIO,
		Epoch:      info.Epoch,
		MountedAt:  info.MountedAt,
		Fenced:     info.Fenced,
	}
}

func decodeJSONBody(r *http.Request, dst any) *wire.APIError {
	dec := json.NewDecoder(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err := dec.Decode(dst); err != nil {
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    fmt.Sprintf("invalid JSON request body: %v", err),
		}
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "request body must contain a single JSON object",
		}
	}
	return nil
}

func mapManagerError(err error) *wire.APIError {
	switch {
	case errors.Is(err, vfs.ErrAlreadyMounted),
		errors.Is(err, disk.ErrDiskMounted),
		errors.Is(err, disk.ErrDiskInGC),
		errors.Is(err, disk.ErrDiskInSync),
		errors.Is(err, syscall.EBUSY),
		strings.Contains(strings.ToLower(err.Error()), "resource busy"):
		return &wire.APIError{
			StatusCode: http.StatusConflict,
			Code:       wire.CodeBusy,
			Message:    err.Error(),
		}
	case errors.Is(err, disk.ErrNotFound),
		errors.Is(err, vfs.ErrMountNotFound):
		return &wire.APIError{
			StatusCode: http.StatusNotFound,
			Code:       wire.CodeNotFound,
			Message:    err.Error(),
		}
	case errors.Is(err, disk.ErrPerm),
		errors.Is(err, syscall.EACCES),
		errors.Is(err, syscall.EPERM):
		return &wire.APIError{
			StatusCode: http.StatusForbidden,
			Code:       wire.CodePermissionDenied,
			Message:    err.Error(),
		}
	case errors.Is(err, disk.ErrDiskKindMismatch),
		errors.Is(err, disk.ErrNotSupported),
		errors.Is(err, disk.ErrInvalid),
		errors.Is(err, syscall.EINVAL):
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    err.Error(),
		}
	default:
		return &wire.APIError{
			StatusCode: http.StatusInternalServerError,
			Code:       wire.CodeInternal,
			Message:    err.Error(),
		}
	}
}

func writeAPIError(w http.ResponseWriter, apiErr *wire.APIError) {
	status := apiErr.StatusCode
	if status == 0 {
		status = http.StatusInternalServerError
	}
	writeJSON(w, status, apiErr)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
