package control

import (
	"archive/tar"
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"mime"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/starsrc/bowl/internal/control/api"
	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/volume"
	"github.com/starsrc/bowl/pkg/obs"
	"github.com/starsrc/bowl/pkg/version"
)

const (
	healthPingTimeout = 3 * time.Second
	maxJSONBodyBytes  = 16 << 20
)

var (
	ErrInvalidInput  = errors.New("control: invalid input")
	errReadOnlyMount = errors.New("control: read-only mount")
)

type Options struct {
	DB        *pgxpool.Pool
	VFS       *vfs.Store
	Volumes   *volume.Store
	Layers    *layer.Store
	Envs      *env.Store
	Sandboxes *sandbox.Store
	Logger    *slog.Logger
}

type Service struct {
	db          *pgxpool.Pool
	vfs         *vfs.Store
	volumes     *volume.Store
	layers      *layer.Store
	envs        *env.Store
	sandboxes   *sandbox.Store
	logger      *slog.Logger
	httpMetrics *httpMetrics
}

func New(opts Options) (*Service, error) {
	if opts.DB == nil || opts.VFS == nil || opts.Volumes == nil || opts.Layers == nil || opts.Envs == nil || opts.Logger == nil {
		return nil, fmt.Errorf("%w: DB, VFS, Volumes, Layers, Envs, and Logger are required", ErrInvalidInput)
	}
	return &Service{
		db:        opts.DB,
		vfs:       opts.VFS,
		volumes:   opts.Volumes,
		layers:    opts.Layers,
		envs:      opts.Envs,
		sandboxes: opts.Sandboxes,
		logger:    opts.Logger,
		httpMetrics: &httpMetrics{
			requests:  make(map[httpReqKey]*atomic.Int64),
			durations: make(map[string]*obs.DurationHistogram),
		},
	}, nil
}

func (s *Service) WriteMetrics(tw *obs.TextWriter) {
	s.httpMetrics.writePrometheus(tw)
	if s.sandboxes != nil {
		s.sandboxes.WriteMetrics(tw)
	}

	ioStats := s.volumes.Stats()
	tw.WriteHeader("bowl_volume_write_bytes_total", "counter", "Total logical file bytes written to volumes.")
	tw.WriteSample("bowl_volume_write_bytes_total", nil, float64(ioStats.WriteBytes))

	tw.WriteHeader("bowl_volume_read_extents_total", "counter", "Total extents crossed across volume file reads.")
	tw.WriteSample("bowl_volume_read_extents_total", nil, float64(ioStats.ReadExtents))

	tw.WriteHeader("bowl_volume_read_ops_total", "counter", "Total completed volume file read operations.")
	tw.WriteSample("bowl_volume_read_ops_total", nil, float64(ioStats.ReadOps))

	ctx, cancel := context.WithTimeout(context.Background(), healthPingTimeout)
	defer cancel()
	storageStats, err := s.volumes.StorageStats(ctx)
	if err != nil {
		s.logger.Error("metrics.storage_stats", slog.String("error", err.Error()))
		return
	}

	tw.WriteHeader("bowl_volume_fragmented_files", "gauge", "Number of regular files whose extent count exceeds the fragmentation threshold.")
	tw.WriteSample("bowl_volume_fragmented_files", nil, float64(storageStats.FragmentedFiles))

	tw.WriteHeader("bowl_volume_file_extents_max", "gauge", "Maximum extent count across regular files.")
	tw.WriteSample("bowl_volume_file_extents_max", nil, float64(storageStats.MaxFileExtents))

	tw.WriteHeader("bowl_volume_physical_bytes", "gauge", "Total physical bytes of referenced volume objects.")
	tw.WriteSample("bowl_volume_physical_bytes", nil, float64(storageStats.PhysicalBytes))

	tw.WriteHeader("bowl_volume_dead_bytes", "gauge", "Unreferenced dead bytes retained inside referenced volume objects.")
	tw.WriteSample("bowl_volume_dead_bytes", nil, float64(storageStats.DeadBytes))
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /v1/health", s.handleHealth)

	mux.HandleFunc("POST /v1/volumes", s.handleCreateVolume)
	mux.HandleFunc("GET /v1/volumes", s.handleListVolumes)
	mux.HandleFunc("GET /v1/volumes/{id}", s.handleGetVolume)
	mux.HandleFunc("PATCH /v1/volumes/{id}/quota", s.handleUpdateVolumeQuota)
	mux.HandleFunc("DELETE /v1/volumes/{id}", s.handleDeleteVolume)

	mux.HandleFunc("POST /v1/volumes/{id}/branches", s.handleCreateBranch)
	mux.HandleFunc("GET /v1/volumes/{id}/branches", s.handleListBranches)
	mux.HandleFunc("GET /v1/volumes/{id}/branch", s.handleGetBranch)
	mux.HandleFunc("DELETE /v1/volumes/{id}/branch", s.handleDeleteBranch)
	mux.HandleFunc("POST /v1/volumes/{id}/branch/reset", s.handleResetBranch)
	mux.HandleFunc("POST /v1/volumes/{id}/commit", s.handleCommitVolume)

	mux.HandleFunc("GET /v1/volumes/{id}/log", s.handleLogCommits)
	mux.HandleFunc("GET /v1/volumes/{id}/resolve", s.handleResolveRef)
	mux.HandleFunc("GET /v1/volumes/{id}/diff", s.handleDiffVolume)
	mux.HandleFunc("POST /v1/volumes/{id}/merge", s.handleMergeVolume)

	mux.HandleFunc("GET /v1/volumes/{id}/fs/stat", s.handleStatPath)
	mux.HandleFunc("GET /v1/volumes/{id}/fs/ls", s.handleReadDir)
	mux.HandleFunc("GET /v1/volumes/{id}/fs/file", s.handleReadFile)
	mux.HandleFunc("PUT /v1/volumes/{id}/fs/file", s.handleWriteFile)
	mux.HandleFunc("PATCH /v1/volumes/{id}/fs/file", s.handleWriteFileAt)
	mux.HandleFunc("DELETE /v1/volumes/{id}/fs/path", s.handleDeletePath)
	mux.HandleFunc("POST /v1/volumes/{id}/fs/mkdir", s.handleMkdir)
	mux.HandleFunc("POST /v1/volumes/{id}/fs/symlink", s.handleSymlink)
	mux.HandleFunc("POST /v1/volumes/{id}/fs/rename", s.handleRename)
	mux.HandleFunc("PATCH /v1/volumes/{id}/fs/attr", s.handleSetAttr)

	mux.HandleFunc("POST /v1/volumes/{id}/mounts", s.handleAcquireMount)
	mux.HandleFunc("GET /v1/volumes/{id}/mounts", s.handleListMounts)
	mux.HandleFunc("POST /v1/volumes/{id}/mounts/{mount_id}/heartbeat", s.handleHeartbeatMount)
	mux.HandleFunc("DELETE /v1/volumes/{id}/mounts/{mount_id}", s.handleReleaseMount)

	mux.HandleFunc("GET /v1/volumes/{id}/vfs/lookup", s.handleVFSLookup)
	mux.HandleFunc("GET /v1/volumes/{id}/vfs/attr", s.handleVFSGetAttr)
	mux.HandleFunc("PATCH /v1/volumes/{id}/vfs/attr", s.handleVFSSetAttr)
	mux.HandleFunc("GET /v1/volumes/{id}/vfs/readdir", s.handleVFSReadDir)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/create", s.handleVFSCreate)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/mkdir", s.handleVFSMkdir)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/symlink", s.handleVFSSymlink)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/link", s.handleVFSLink)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/rename", s.handleVFSRename)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/unlink", s.handleVFSUnlink)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/rmdir", s.handleVFSRmdir)
	mux.HandleFunc("GET /v1/volumes/{id}/vfs/readlink", s.handleVFSReadLink)
	mux.HandleFunc("GET /v1/volumes/{id}/vfs/xattr", s.handleVFSGetXattr)
	mux.HandleFunc("PUT /v1/volumes/{id}/vfs/xattr", s.handleVFSSetXattr)
	mux.HandleFunc("DELETE /v1/volumes/{id}/vfs/xattr", s.handleVFSRemoveXattr)
	mux.HandleFunc("GET /v1/volumes/{id}/vfs/xattrs", s.handleVFSListXattr)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/flock", s.handleVFSFlock)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/getlk", s.handleVFSGetlk)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/setlk", s.handleVFSSetlk)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/open", s.handleVFSOpen)
	mux.HandleFunc("POST /v1/volumes/{id}/vfs/release", s.handleVFSRelease)
	mux.HandleFunc("GET /v1/volumes/{id}/vfs/data", s.handleVFSReadData)
	mux.HandleFunc("PUT /v1/volumes/{id}/vfs/data", s.handleVFSWriteData)
	mux.HandleFunc("PATCH /v1/volumes/{id}/vfs/data", s.handleVFSWriteRanges)

	mux.HandleFunc("POST /v1/layers/pull", s.handlePullLayer)
	mux.HandleFunc("POST /v1/layers/push", s.handlePushLayer)
	mux.HandleFunc("POST /v1/layers/build", s.handleBuildLayers)
	mux.HandleFunc("POST /v1/layers/export", s.handleExportLayer)
	mux.HandleFunc("POST /v1/layers/prune", s.handlePruneLayers)
	mux.HandleFunc("GET /v1/layers", s.handleListLayers)
	mux.HandleFunc("GET /v1/layers/ref", s.handleGetLayer)
	mux.HandleFunc("DELETE /v1/layers/ref", s.handleDeleteLayer)

	mux.HandleFunc("POST /v1/envs/prune", s.handlePruneEnvs)
	mux.HandleFunc("GET /v1/envs", s.handleListEnvs)
	mux.HandleFunc("PUT /v1/envs/{name}/{version}", s.handleApplyEnv)
	mux.HandleFunc("GET /v1/envs/{name}/{version}", s.handleGetEnv)
	mux.HandleFunc("DELETE /v1/envs/{name}", s.handleDeleteEnv)
	mux.HandleFunc("DELETE /v1/envs/{name}/{version}", s.handleDeleteEnv)

	if s.sandboxes != nil {
		mux.HandleFunc("POST /v1/sandboxes", s.handleCreateSandbox)
		mux.HandleFunc("GET /v1/sandboxes", s.handleListSandboxes)
		mux.HandleFunc("GET /v1/sandboxes/metrics", s.handleBatchSandboxMetrics)
		mux.HandleFunc("GET /v1/sandboxes/{id}", s.handleGetSandbox)
		mux.HandleFunc("DELETE /v1/sandboxes/{id}", s.handleDeleteSandbox)
		mux.HandleFunc("POST /v1/sandboxes/{id}/pause", s.handlePauseSandbox)
		mux.HandleFunc("POST /v1/sandboxes/{id}/resume", s.handleResumeSandbox)
		mux.HandleFunc("POST /v1/sandboxes/{id}/snapshot", s.handleSnapshotSandbox)
		mux.HandleFunc("POST /v1/sandboxes/{id}/rollback", s.handleRollbackSandbox)
		mux.HandleFunc("PUT /v1/sandboxes/{id}/network", s.handleUpdateSandboxNetwork)
		mux.HandleFunc("POST /v1/sandboxes/{id}/exec", s.handleExecSandbox)
		mux.HandleFunc("POST /v1/sandboxes/{id}/commands", s.handleCommands)
		mux.HandleFunc("GET /v1/sandboxes/{id}/commands", s.handleListCommands)
		mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/attach", s.handleAttachCommand)
		mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/stdin", s.handleCommandStdin)
		mux.HandleFunc("POST /v1/sandboxes/{id}/commands/{pid}/kill", s.handleKillCommand)
		mux.HandleFunc("POST /v1/sandboxes/{id}/pty", s.handleCreatePTY)
		mux.HandleFunc("GET /v1/sandboxes/{id}/pty/{pid}/ws", s.handlePTYWS)
		mux.HandleFunc("POST /v1/sandboxes/{id}/pty/{pid}/resize", s.handleResizePTY)
		mux.HandleFunc("POST /v1/sandboxes/{id}/ssh-keys", s.handleAddSandboxSSHKey)
		mux.HandleFunc("GET /v1/sandboxes/{id}/ssh-keys", s.handleListSandboxSSHKeys)
		mux.HandleFunc("DELETE /v1/sandboxes/{id}/ssh-keys/{key_id}", s.handleDeleteSandboxSSHKey)
		mux.HandleFunc("GET /v1/sandboxes/{id}/metrics", s.handleSandboxMetrics)
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		traceID := obs.ExtractOrNewTraceID(r.Header)
		ctx := obs.WithTraceID(r.Context(), traceID)
		r = r.WithContext(ctx)

		w.Header().Set(obs.HeaderTraceparent, obs.FormatTraceparent(traceID))
		w.Header().Set(obs.HeaderRequestID, traceID)

		ow := &obsResponseWriter{ResponseWriter: w, status: http.StatusOK}
		mux.ServeHTTP(ow, r)

		dur := time.Since(start)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}

		statusClass, errorClass := "2xx", "ok"
		switch {
		case ow.status >= 500:
			statusClass, errorClass = "5xx", "server_fault"
		case ow.status >= 400:
			statusClass, errorClass = "4xx", "client_err"
		case ow.status >= 300:
			statusClass = "3xx"
		}

		s.httpMetrics.observe(route, statusClass, ow.status, dur)

		attrs := []any{
			slog.String("event", "http.request"),
			slog.String("method", r.Method),
			slog.String("route", route),
			slog.Int("status", ow.status),
			slog.String("error_class", errorClass),
			slog.Int64("duration_ms", dur.Milliseconds()),
			slog.Int64("bytes", ow.bytes),
			slog.String("trace_id", traceID),
		}
		if ow.errCode != "" {
			attrs = append(attrs, slog.String("error_code", ow.errCode))
		}
		if ow.status >= 500 {
			if ow.err != nil {
				attrs = append(attrs, slog.String("error", ow.err.Error()))
			}
			s.logger.ErrorContext(ctx, "http.request", attrs...)
		} else {
			s.logger.InfoContext(ctx, "http.request", attrs...)
		}
	})
}

func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	pingCtx, cancel := context.WithTimeout(r.Context(), healthPingTimeout)
	defer cancel()
	if err := s.db.Ping(pingCtx); err != nil {
		if ow, ok := w.(*obsResponseWriter); ok {
			ow.err = err
			ow.errCode = api.CodeInternal
		}
		writeJSON(w, http.StatusServiceUnavailable, api.ErrorResponse{
			Error: api.ErrorBody{Code: api.CodeInternal, Message: err.Error()},
		})
		return
	}
	stat := s.db.Stat()
	writeJSON(w, http.StatusOK, api.HealthResponse{
		Status:   "ok",
		Version:  version.Get().Version,
		Database: "ok",
		DBPool: &api.HealthDBPoolInfo{
			AcquiredConns: stat.AcquiredConns(),
			IdleConns:     stat.IdleConns(),
			TotalConns:    stat.TotalConns(),
			MaxConns:      stat.MaxConns(),
			EmptyAcquire:  stat.EmptyAcquireCount(),
		},
	})
}

func mapError(err error) (int, api.ErrorBody) {
	if conflictErr, ok := errors.AsType[*volume.ConflictError](err); ok {
		conflicts := make([]api.MergeConflict, len(conflictErr.Conflicts))
		for i, c := range conflictErr.Conflicts {
			conflicts[i] = api.MergeConflict{Path: c.Path, Reason: string(c.Reason)}
		}
		return http.StatusConflict, api.ErrorBody{
			Code:      api.CodeConflict,
			Message:   err.Error(),
			Conflicts: conflicts,
		}
	}

	switch {
	case errors.Is(err, errReadOnlyMount):
		return http.StatusForbidden, api.ErrorBody{Code: api.CodeReadOnly, Message: err.Error()}
	case errors.Is(err, vfs.ErrNotDir):
		return http.StatusBadRequest, api.ErrorBody{Code: api.CodeNotDir, Message: err.Error()}
	case errors.Is(err, vfs.ErrIsDir):
		return http.StatusBadRequest, api.ErrorBody{Code: api.CodeIsDir, Message: err.Error()}
	case errors.Is(err, vfs.ErrNotEmpty):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeNotEmpty, Message: err.Error()}
	case errors.Is(err, vfs.ErrWouldBlock):
		return http.StatusLocked, api.ErrorBody{Code: api.CodeWouldBlock, Message: err.Error()}
	case errors.Is(err, vfs.ErrSessionClosed):
		return http.StatusGone, api.ErrorBody{Code: api.CodeSessionClosed, Message: err.Error()}
	case errors.Is(err, volume.ErrMountActive):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeMountActive, Message: err.Error()}
	case errors.Is(err, volume.ErrQuotaExceeded),
		errors.Is(err, vfs.ErrQuotaExceeded):
		return http.StatusRequestEntityTooLarge, api.ErrorBody{Code: api.CodeQuotaExceeded, Message: err.Error()}
	case errors.Is(err, volume.ErrAlreadyExists),
		errors.Is(err, vfs.ErrAlreadyExists),
		errors.Is(err, env.ErrAlreadyExists):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeAlreadyExists, Message: err.Error()}
	case errors.Is(err, volume.ErrIntegrityMismatch),
		errors.Is(err, layer.ErrIntegrityMismatch),
		errors.Is(err, env.ErrIntegrityMismatch),
		errors.Is(err, objectstore.ErrIntegrityMismatch):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodeIntegrityMismatch, Message: err.Error()}
	case errors.Is(err, layer.ErrPolicyViolation),
		errors.Is(err, env.ErrPolicyViolation):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodePolicyViolation, Message: err.Error()}
	case errors.Is(err, layer.ErrIncompatible),
		errors.Is(err, env.ErrIncompatible):
		return http.StatusUnprocessableEntity, api.ErrorBody{Code: api.CodeIncompatible, Message: err.Error()}
	case errors.Is(err, volume.ErrProtectedBranch):
		return http.StatusForbidden, api.ErrorBody{Code: api.CodeForbidden, Message: err.Error()}
	case errors.Is(err, volume.ErrNotFound),
		errors.Is(err, vfs.ErrNotFound),
		errors.Is(err, layer.ErrNotFound),
		errors.Is(err, env.ErrNotFound),
		errors.Is(err, sandbox.ErrNotFound),
		errors.Is(err, objectstore.ErrNotFound):
		return http.StatusNotFound, api.ErrorBody{Code: api.CodeNotFound, Message: err.Error()}
	case errors.Is(err, sandbox.ErrTransitioning):
		return http.StatusServiceUnavailable, api.ErrorBody{Code: api.CodeTransitioning, Message: err.Error()}
	case errors.Is(err, sandbox.ErrNotRunning):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeNotRunning, Message: err.Error()}
	case errors.Is(err, volume.ErrConflict),
		errors.Is(err, volume.ErrDirtyWorkingTree),
		errors.Is(err, layer.ErrConflict),
		errors.Is(err, env.ErrConflict):
		return http.StatusConflict, api.ErrorBody{Code: api.CodeConflict, Message: err.Error()}
	case errors.Is(err, ErrInvalidInput),
		errors.Is(err, vfs.ErrInvalidInput),
		errors.Is(err, volume.ErrInvalidInput),
		errors.Is(err, layer.ErrInvalidInput),
		errors.Is(err, env.ErrInvalidInput),
		errors.Is(err, sandbox.ErrInvalidInput),
		errors.Is(err, objectstore.ErrInvalidInput):
		return http.StatusBadRequest, api.ErrorBody{Code: api.CodeInvalidInput, Message: err.Error()}
	default:
		return http.StatusInternalServerError, api.ErrorBody{Code: api.CodeInternal, Message: err.Error()}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, err error) {
	status, body := mapError(err)
	if errors.Is(err, sandbox.ErrTransitioning) {
		w.Header().Set("Retry-After", strconv.Itoa(sandbox.RetryAfterSeconds))
	}
	if ow, ok := w.(*obsResponseWriter); ok {
		ow.err = err
		ow.errCode = body.Code
	}
	writeJSON(w, status, api.ErrorResponse{Error: body})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)).Decode(dst)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: invalid json body: %v", ErrInvalidInput, err)
	}
	return nil
}

func decodeMultipartOrJSON(w http.ResponseWriter, r *http.Request, dst any) (string, func(), error) {
	noop := func() {}
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		return "", noop, decodeJSON(w, r, dst)
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return "", noop, fmt.Errorf("%w: invalid content-type: %v", ErrInvalidInput, err)
	}
	if mediaType != "multipart/form-data" {
		return "", noop, decodeJSON(w, r, dst)
	}

	mr, err := r.MultipartReader()
	if err != nil {
		return "", noop, fmt.Errorf("%w: invalid multipart request: %v", ErrInvalidInput, err)
	}
	var (
		hasMeta bool
		ctxDir  string
	)
	fail := func(err error) (string, func(), error) {
		if ctxDir != "" {
			_ = os.RemoveAll(ctxDir)
		}
		return "", noop, err
	}

	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fail(fmt.Errorf("%w: read multipart: %v", ErrInvalidInput, err))
		}
		partErr := func() error {
			defer part.Close()
			switch part.FormName() {
			case "metadata":
				if err := json.NewDecoder(io.LimitReader(part, maxJSONBodyBytes)).Decode(dst); err != nil {
					return fmt.Errorf("%w: invalid metadata json: %v", ErrInvalidInput, err)
				}
				hasMeta = true
				return nil
			case "context":
				if ctxDir != "" {
					return fmt.Errorf("%w: duplicate context part", ErrInvalidInput)
				}
				var err error
				ctxDir, err = os.MkdirTemp("", "bowl-build-ctx-*")
				if err != nil {
					return err
				}
				root, err := os.OpenRoot(ctxDir)
				if err != nil {
					return err
				}
				defer root.Close()

				tr := tar.NewReader(part)
				for {
					hdr, err := tr.Next()
					if errors.Is(err, io.EOF) {
						return nil
					}
					if err != nil {
						return fmt.Errorf("%w: invalid context tar: %v", ErrInvalidInput, err)
					}
					if strings.HasPrefix(hdr.Name, "/") || slices.Contains(strings.Split(hdr.Name, "/"), "..") {
						return fmt.Errorf("%w: invalid path in context tar: %q", ErrInvalidInput, hdr.Name)
					}
					rel := strings.TrimPrefix(path.Clean("/"+hdr.Name), "/")
					if rel == "" {
						continue
					}
					relOS := filepath.FromSlash(rel)
					parentOS := filepath.FromSlash(path.Dir(rel))
					switch hdr.Typeflag {
					case tar.TypeDir:
						if err := root.MkdirAll(relOS, fs.FileMode(hdr.Mode).Perm()|0o700); err != nil {
							return fmt.Errorf("%w: mkdir %q: %v", ErrInvalidInput, hdr.Name, err)
						}
					case tar.TypeReg, tar.TypeRegA:
						if parentOS != "." {
							if err := root.MkdirAll(parentOS, 0o755); err != nil {
								return fmt.Errorf("%w: mkdir parent %q: %v", ErrInvalidInput, hdr.Name, err)
							}
						}
						f, err := root.OpenFile(relOS, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, fs.FileMode(hdr.Mode).Perm())
						if err != nil {
							return fmt.Errorf("%w: create %q: %v", ErrInvalidInput, hdr.Name, err)
						}
						_, copyErr := io.Copy(f, tr)
						closeErr := f.Close()
						if copyErr != nil {
							return fmt.Errorf("%w: extract %q: %v", ErrInvalidInput, hdr.Name, copyErr)
						}
						if closeErr != nil {
							return fmt.Errorf("%w: close %q: %v", ErrInvalidInput, hdr.Name, closeErr)
						}
					case tar.TypeSymlink:
						if parentOS != "." {
							if err := root.MkdirAll(parentOS, 0o755); err != nil {
								return fmt.Errorf("%w: mkdir parent %q: %v", ErrInvalidInput, hdr.Name, err)
							}
						}
						if err := root.Symlink(hdr.Linkname, relOS); err != nil {
							return fmt.Errorf("%w: symlink %q: %v", ErrInvalidInput, hdr.Name, err)
						}
					default:
						return fmt.Errorf("%w: unsupported tar entry type %d on %q", ErrInvalidInput, hdr.Typeflag, hdr.Name)
					}
				}
			default:
				return fmt.Errorf("%w: unexpected multipart field %q", ErrInvalidInput, part.FormName())
			}
		}()
		if partErr != nil {
			return fail(partErr)
		}
	}

	if !hasMeta {
		return fail(fmt.Errorf("%w: missing metadata part", ErrInvalidInput))
	}
	return ctxDir, func() {
		if ctxDir != "" {
			_ = os.RemoveAll(ctxDir)
		}
	}, nil
}

type obsResponseWriter struct {
	http.ResponseWriter
	status  int
	bytes   int64
	err     error
	errCode string
}

func (w *obsResponseWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *obsResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes += int64(n)
	return n, err
}

func (w *obsResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *obsResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.status = http.StatusSwitchingProtocols
	}
	return conn, rw, err
}

type httpReqKey struct {
	route       string
	statusClass string
}

type httpMetrics struct {
	mu        sync.RWMutex
	requests  map[httpReqKey]*atomic.Int64
	durations map[string]*obs.DurationHistogram
}

func (m *httpMetrics) observe(route, statusClass string, status int, dur time.Duration) {
	key := httpReqKey{route: route, statusClass: statusClass}
	m.mu.RLock()
	c := m.requests[key]
	h := m.durations[route]
	m.mu.RUnlock()

	if c == nil || (status >= 200 && status < 400 && h == nil) {
		m.mu.Lock()
		if c = m.requests[key]; c == nil {
			c = &atomic.Int64{}
			m.requests[key] = c
		}
		if status >= 200 && status < 400 {
			if h = m.durations[route]; h == nil {
				h = &obs.DurationHistogram{}
				m.durations[route] = h
			}
		}
		m.mu.Unlock()
	}

	c.Add(1)
	if status >= 200 && status < 400 {
		h.Observe(dur)
	}
}

func (m *httpMetrics) writePrometheus(tw *obs.TextWriter) {
	m.mu.RLock()
	reqKeys := slices.Collect(maps.Keys(m.requests))
	durRoutes := slices.Collect(maps.Keys(m.durations))
	reqs := make(map[httpReqKey]int64, len(reqKeys))
	for _, k := range reqKeys {
		reqs[k] = m.requests[k].Load()
	}
	durs := make(map[string]obs.DurationSnapshot, len(durRoutes))
	for _, route := range durRoutes {
		durs[route] = m.durations[route].Snapshot()
	}
	m.mu.RUnlock()

	slices.SortFunc(reqKeys, func(a, b httpReqKey) int {
		if c := cmp.Compare(a.route, b.route); c != 0 {
			return c
		}
		return cmp.Compare(a.statusClass, b.statusClass)
	})
	slices.Sort(durRoutes)

	tw.WriteHeader("bowl_http_requests_total", "counter", "Total HTTP requests handled by the control plane.")
	for _, k := range reqKeys {
		tw.WriteSample("bowl_http_requests_total", []obs.Label{
			{Name: "route", Value: k.route},
			{Name: "status_class", Value: k.statusClass},
		}, float64(reqs[k]))
	}

	tw.WriteHeader("bowl_http_request_duration_seconds", "histogram", "Duration in seconds of successful HTTP requests handled by the control plane.")
	for _, route := range durRoutes {
		tw.WriteHistogram("bowl_http_request_duration_seconds", []obs.Label{
			{Name: "route", Value: route},
		}, durs[route])
	}
}
