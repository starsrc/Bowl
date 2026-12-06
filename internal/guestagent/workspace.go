package guestagent

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/guestfs"
	"github.com/starsrc/bowl/internal/guestproto"
)

type WorkspaceRunner func(ctx context.Context, cfg guestfs.Config, stderr io.Writer) error

const (
	defaultWorkspaceDialTimeout      = 5 * time.Second
	defaultWorkspaceDialRetry        = 5
	defaultWorkspaceReconnectTimeout = guestfs.DefaultReconnectTimeout
)

type ramGrant struct {
	endpoint   string
	token      string
	diskID     uuid.UUID
	branch     string
	mountPoint string
}

type WorkspaceManager struct {
	runner                  WorkspaceRunner
	stderr                  io.Writer
	defaultReconnectTimeout time.Duration

	mu         sync.Mutex
	mounted    bool
	grant      ramGrant
	controller guestfs.SessionController
	cancel     context.CancelFunc
	done       chan struct{}
	lastRunErr error
}

func NewWorkspaceManager(runner WorkspaceRunner, stderr io.Writer) *WorkspaceManager {
	if runner == nil {
		runner = guestfs.Run
	}
	if stderr == nil {
		stderr = io.Discard
	}
	return &WorkspaceManager{
		runner:                  runner,
		stderr:                  stderr,
		defaultReconnectTimeout: defaultWorkspaceReconnectTimeout,
	}
}

func (m *WorkspaceManager) IsMounted() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mounted
}

func (m *WorkspaceManager) MountPoint() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.grant.mountPoint
}

func (m *WorkspaceManager) sessionController() guestfs.SessionController {
	m.mu.Lock()
	ctrl := m.controller
	m.mu.Unlock()
	return ctrl
}

func (m *WorkspaceManager) Mount(ctx context.Context, req guestproto.MountWorkspaceRequest) (guestproto.MountWorkspaceResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	endpoint := strings.TrimSpace(req.Endpoint)
	if endpoint == "" {
		return guestproto.MountWorkspaceResponse{}, fmt.Errorf("%w: workspace endpoint is required", ErrInvalidArgument)
	}
	mountPoint := strings.TrimSpace(req.MountPoint)
	if mountPoint == "" {
		mountPoint = "/workspace"
	}
	var diskID uuid.UUID
	if rawID := strings.TrimSpace(req.DiskID); rawID != "" {
		parsed, err := uuid.Parse(rawID)
		if err != nil || parsed == uuid.Nil {
			return guestproto.MountWorkspaceResponse{}, fmt.Errorf("%w: invalid disk_id %q", ErrInvalidArgument, rawID)
		}
		diskID = parsed
	}
	branch := strings.TrimSpace(req.Branch)
	reconnectTimeout := m.defaultReconnectTimeout
	if req.ReconnectTimeoutMillis > 0 {
		reconnectTimeout = time.Duration(req.ReconnectTimeoutMillis) * time.Millisecond
	}

	m.mu.Lock()
	if m.mounted || m.done != nil {
		m.mu.Unlock()
		return guestproto.MountWorkspaceResponse{}, ErrAlreadyMounted
	}
	mountCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	m.cancel = cancel
	m.done = done
	m.controller = nil
	m.grant = ramGrant{
		endpoint:   endpoint,
		token:      req.Token,
		diskID:     diskID,
		branch:     branch,
		mountPoint: mountPoint,
	}
	m.mu.Unlock()

	readyCh := make(chan struct{})
	var readyOnce sync.Once
	cfg := guestfs.Config{
		Endpoint:         endpoint,
		DiskID:           diskID,
		Branch:           branch,
		MountPoint:       mountPoint,
		ReadOnly:         req.ReadOnly,
		Token:            req.Token,
		DirectIO:         req.DirectIO,
		AllowOther:       req.AllowOther,
		Force:            req.Force,
		StatsFile:        true,
		ReadyFD:          -1,
		DialTimeout:      defaultWorkspaceDialTimeout,
		DialRetry:        defaultWorkspaceDialRetry,
		ReconnectTimeout: reconnectTimeout,
		OnSessionReady: func(ctrl guestfs.SessionController) {
			m.mu.Lock()
			if m.done == done {
				m.controller = ctrl
			}
			m.mu.Unlock()
		},
		OnReady: func() {
			readyOnce.Do(func() {
				m.mu.Lock()
				if m.done == done {
					m.mounted = true
					m.grant.token = ""
				}
				m.mu.Unlock()
				close(readyCh)
			})
		},
	}

	errCh := make(chan error, 1)
	go func() {
		defer close(done)
		runErr := m.runner(mountCtx, cfg, m.stderr)
		m.mu.Lock()
		m.mounted = false
		m.lastRunErr = runErr
		m.grant = ramGrant{}
		m.controller = nil
		m.cancel = nil
		m.done = nil
		m.mu.Unlock()
		errCh <- runErr
	}()

	select {
	case <-readyCh:
		m.mu.Lock()
		m.grant.token = ""
		active := m.done == done && m.mounted
		m.mu.Unlock()
		if !active {
			<-done
			m.mu.Lock()
			runErr := m.lastRunErr
			m.mu.Unlock()
			if runErr != nil {
				return guestproto.MountWorkspaceResponse{}, runErr
			}
			return guestproto.MountWorkspaceResponse{
				MountPoint: mountPoint,
				Mounted:    false,
			}, nil
		}
		return guestproto.MountWorkspaceResponse{
			MountPoint: mountPoint,
			Mounted:    true,
		}, nil
	case runErr := <-errCh:
		cancel()
		m.mu.Lock()
		m.grant.token = ""
		m.mu.Unlock()
		if runErr == nil {
			return guestproto.MountWorkspaceResponse{}, fmt.Errorf("workspace runner exited before ready")
		}
		return guestproto.MountWorkspaceResponse{}, runErr
	case <-ctx.Done():
		cancel()
		<-done
		m.mu.Lock()
		m.grant.token = ""
		m.mu.Unlock()
		return guestproto.MountWorkspaceResponse{}, ctx.Err()
	}
}

func (m *WorkspaceManager) Quiesce(ctx context.Context) ([]uint64, error) {
	ctrl := m.sessionController()
	if ctrl == nil {
		return nil, nil
	}
	if err := ctrl.Quiesce(ctx); err != nil {
		return nil, err
	}
	return ctrl.OpenInodes(), nil
}

func (m *WorkspaceManager) Resume(ctx context.Context) error {
	ctrl := m.sessionController()
	if ctrl == nil {
		return nil
	}
	return ctrl.Resume(ctx)
}

func (m *WorkspaceManager) InvalidateCache() bool {
	ctrl := m.sessionController()
	if ctrl == nil {
		return false
	}
	ctrl.InvalidateCache()
	return true
}

func (m *WorkspaceManager) Rebind(ctx context.Context, req guestfs.RebindRequest) (guestfs.RebindResult, error) {
	ctrl := m.sessionController()
	if ctrl == nil {
		return guestfs.RebindResult{}, ErrWorkspaceNotMounted
	}
	res, err := ctrl.Rebind(ctx, req)
	if err != nil {
		return guestfs.RebindResult{}, err
	}
	m.mu.Lock()
	m.grant.token = ""
	if req.Endpoint != "" {
		m.grant.endpoint = req.Endpoint
	}
	if res.Branch != "" {
		m.grant.branch = res.Branch
	}
	m.mu.Unlock()
	return res, nil
}

func (m *WorkspaceManager) OpenInodes() []uint64 {
	ctrl := m.sessionController()
	if ctrl == nil {
		return nil
	}
	return ctrl.OpenInodes()
}

func (m *WorkspaceManager) Unmount(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	cancel := m.cancel
	done := m.done
	m.grant.token = ""
	m.mu.Unlock()

	if cancel == nil || done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		m.mu.Lock()
		err := m.lastRunErr
		m.mu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
