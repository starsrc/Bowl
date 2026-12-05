package hostuds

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

	"github.com/starsrc/bowl/internal/blk"
	"github.com/starsrc/bowl/internal/disk"
	wire "github.com/starsrc/bowl/internal/hostuds"
	"github.com/starsrc/bowl/internal/vfs"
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

type BlkManager interface {
	Attach(ctx context.Context, req blk.AttachRequest) (blk.DeviceInfo, error)
	List() []blk.DeviceInfo
	Detach(ctx context.Context, devicePath string, mountID uuid.UUID, force bool) (blk.DeviceInfo, error)
}

type blkManagerAdapter struct {
	mgr *blk.Manager
}

func NewBlkManagerAdapter(mgr *blk.Manager) BlkManager {
	if mgr == nil {
		return nil
	}
	return &blkManagerAdapter{mgr: mgr}
}

func (a *blkManagerAdapter) Attach(ctx context.Context, req blk.AttachRequest) (blk.DeviceInfo, error) {
	dev, err := a.mgr.Attach(ctx, req)
	if err != nil {
		return blk.DeviceInfo{}, err
	}
	return dev.Info(), nil
}

func (a *blkManagerAdapter) List() []blk.DeviceInfo {
	return a.mgr.List()
}

func (a *blkManagerAdapter) Detach(ctx context.Context, devicePath string, mountID uuid.UUID, force bool) (blk.DeviceInfo, error) {
	var (
		dev *blk.Device
		ok  bool
	)
	if mountID != uuid.Nil {
		dev, ok = a.mgr.GetByID(mountID)
		if !ok {
			return blk.DeviceInfo{}, blk.ErrDeviceNotFound
		}
		if devicePath != "" && filepath.Clean(devicePath) != dev.Info().DevicePath {
			return blk.DeviceInfo{}, disk.ErrInvalid
		}
	} else {
		dev, ok = a.mgr.Get(devicePath)
		if !ok {
			return blk.DeviceInfo{}, blk.ErrDeviceNotFound
		}
	}
	info := dev.Info()
	if err := dev.Detach(ctx, force); err != nil {
		return blk.DeviceInfo{}, err
	}
	return info, nil
}

type Options struct {
	Manager           Manager
	BlkManager        BlkManager
	MountRoot         string
	AllowOther        bool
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
	mgr        Manager
	blkMgr     BlkManager
	mountRoot  string
	allowOther bool
	logger     *slog.Logger
	peerAuth   func(uid uint32) bool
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
		mgr:        opts.Manager,
		blkMgr:     opts.BlkManager,
		mountRoot:  strings.TrimSpace(opts.MountRoot),
		allowOther: opts.AllowOther,
		logger:     logger,
		peerAuth:   peerAuth,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST "+wire.PathMounts, h.handleMount)
	mux.HandleFunc("GET "+wire.PathMounts, h.handleListMounts)
	mux.HandleFunc("POST "+wire.PathUnmount, h.handleUnmount)
	mux.HandleFunc("POST "+wire.PathBlkAttach, h.handleBlkAttach)
	mux.HandleFunc("POST "+wire.PathBlkDetach, h.handleBlkDetach)
	mux.HandleFunc("GET "+wire.PathBlkDevices, h.handleBlkList)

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
	if req.AllowOther && !h.allowOther {
		writeAPIError(w, &wire.APIError{
			StatusCode: http.StatusForbidden,
			Code:       wire.CodePermissionDenied,
			Message:    "allow_other is disabled by host daemon policy",
		})
		return
	}

	cleanMP, pinnedDir, apiErr := openMountPointPinned(req.MountPoint, h.mountRoot)
	if apiErr != nil {
		writeAPIError(w, apiErr)
		return
	}
	defer func() {
		_ = pinnedDir.Close()
	}()

	info, mountErr := h.mgr.Mount(r.Context(), vfs.MountRequest{
		DiskID:          diskID,
		Branch:          req.Branch,
		MountPoint:      cleanMP,
		PinnedDir:       pinnedDir,
		ReadOnly:        req.ReadOnly,
		DirectIO:        req.DirectIO,
		AllowOther:      req.AllowOther,
		Force:           req.Force,
		EnableStatsFile: req.EnableStatsFile,
		Debug:           req.Debug,
		NoSUIDNoDev:     true,
		NoExec:          true,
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

func (h *serverHandler) handleBlkAttach(w http.ResponseWriter, r *http.Request) {
	if h.blkMgr == nil {
		writeAPIError(w, blkUnavailableAPIError("ublk block manager is not configured on this host"))
		return
	}

	var req wire.BlkAttachRequest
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
			Message:    "force cannot be set for read-only block attaches",
		})
		return
	}

	info, attachErr := h.blkMgr.Attach(r.Context(), blk.AttachRequest{
		DiskID:   diskID,
		Branch:   strings.TrimSpace(req.Branch),
		ReadOnly: req.ReadOnly,
		Force:    req.Force,
	})
	if attachErr != nil {
		writeAPIError(w, mapBlkError(attachErr))
		return
	}

	writeJSON(w, http.StatusOK, wire.BlkAttachResponse{
		Device: toWireBlkDeviceInfo(info),
	})
}

func (h *serverHandler) handleBlkList(w http.ResponseWriter, _ *http.Request) {
	if h.blkMgr == nil {
		writeAPIError(w, blkUnavailableAPIError("ublk block manager is not configured on this host"))
		return
	}

	items := h.blkMgr.List()
	devices := make([]wire.BlkDeviceInfo, 0, len(items))
	for i := range items {
		devices = append(devices, toWireBlkDeviceInfo(items[i]))
	}
	writeJSON(w, http.StatusOK, wire.BlkListDevicesResponse{
		Devices: devices,
	})
}

func (h *serverHandler) handleBlkDetach(w http.ResponseWriter, r *http.Request) {
	if h.blkMgr == nil {
		writeAPIError(w, blkUnavailableAPIError("ublk block manager is not configured on this host"))
		return
	}

	var req wire.BlkDetachRequest
	if apiErr := decodeJSONBody(r, &req); apiErr != nil {
		writeAPIError(w, apiErr)
		return
	}

	rawPath := strings.TrimSpace(req.DevicePath)
	rawID := strings.TrimSpace(req.MountID)
	if rawPath == "" && rawID == "" {
		writeAPIError(w, &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    "either device_path or mount_id is required",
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

	cleanPath := ""
	if rawPath != "" {
		if !filepath.IsAbs(rawPath) || strings.Contains(rawPath, "\x00") {
			writeAPIError(w, &wire.APIError{
				StatusCode: http.StatusBadRequest,
				Code:       wire.CodeInvalidArgument,
				Message:    fmt.Sprintf("invalid device_path %q: must be an absolute path", rawPath),
			})
			return
		}
		cleanPath = filepath.Clean(rawPath)
	}

	info, err := h.blkMgr.Detach(r.Context(), cleanPath, mountID, req.Force)
	if err != nil {
		writeAPIError(w, mapBlkError(err))
		return
	}

	writeJSON(w, http.StatusOK, wire.BlkDetachResponse{
		Detached:   true,
		DevicePath: info.DevicePath,
		MountID:    info.MountID.String(),
	})
}

func toWireBlkDeviceInfo(info blk.DeviceInfo) wire.BlkDeviceInfo {
	return wire.BlkDeviceInfo{
		MountID:          info.MountID.String(),
		DiskID:           info.DiskID.String(),
		Branch:           info.Branch,
		DeviceID:         info.DeviceID,
		DevicePath:       info.DevicePath,
		VirtualSizeBytes: info.VirtualSizeBytes,
		ReadOnly:         info.ReadOnly,
		Epoch:            info.Epoch,
		AttachedAt:       info.AttachedAt,
		Fenced:           info.Fenced,
	}
}

func blkUnavailableAPIError(detail string) *wire.APIError {
	return &wire.APIError{
		StatusCode: http.StatusServiceUnavailable,
		Code:       wire.CodeNoDevice,
		Message:    detail + "; ensure Linux 6.5+ ublk kernel support is enabled and run `modprobe ublk_drv`",
	}
}

func mapBlkError(err error) *wire.APIError {
	switch {
	case errors.Is(err, blk.ErrUblkUnavailable),
		errors.Is(err, blk.ErrUnsupportedPlatform):
		return blkUnavailableAPIError(err.Error())
	case errors.Is(err, disk.ErrDiskKindMismatch):
		return &wire.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       wire.CodeInvalidArgument,
			Message:    err.Error() + "; workspace disks must be mounted via `bowl mount` instead of `bowl blk attach`",
		}
	case errors.Is(err, disk.ErrDiskMounted),
		errors.Is(err, disk.ErrDiskInGC),
		errors.Is(err, disk.ErrDiskInSync),
		errors.Is(err, syscall.EBUSY),
		strings.Contains(strings.ToLower(err.Error()), "resource busy"):
		return &wire.APIError{
			StatusCode: http.StatusConflict,
			Code:       wire.CodeBusy,
			Message:    err.Error() + "; stop any VM using this branch or retry with `--force`",
		}
	case errors.Is(err, blk.ErrDeviceNotFound),
		errors.Is(err, disk.ErrNotFound):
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
	case errors.Is(err, disk.ErrNotSupported),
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
