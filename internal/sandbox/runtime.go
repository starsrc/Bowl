package sandbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/computestore"
	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
	"github.com/starsrc/bowl/internal/uffd"
)

type vmHandle interface {
	PID() int
	Layout() firecracker.ChrootLayout
	VsockUDSPath() string
	Done() <-chan struct{}
	ExitErr() error
	GracefulShutdown(ctx context.Context) error
	Stop(ctx context.Context) error
	CreateSnapshot(ctx context.Context, spec firecracker.SnapshotSpec) error
	ResolvedCPUTemplate() string
	BaseMountMode() string
}

type vmLauncher interface {
	Start(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error)
}

type vmLauncherFunc func(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error)

func (f vmLauncherFunc) Start(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
	return f(ctx, spec)
}

type vmRestorer interface {
	Restore(ctx context.Context, spec firecracker.RestoreSpec) (vmHandle, error)
}

type vmRestorerFunc func(ctx context.Context, spec firecracker.RestoreSpec) (vmHandle, error)

func (f vmRestorerFunc) Restore(ctx context.Context, spec firecracker.RestoreSpec) (vmHandle, error) {
	return f(ctx, spec)
}

type pagerHandle interface {
	REAPRecorder() *uffd.REAPRecorder
	Stats() uffd.Stats
	Close() error
}

type pagerStartRequest struct {
	SocketPath        string
	PeerUID           uint32
	PeerGID           uint32
	Lineage           []computestore.SnapshotRecord
	REAPPath          string
	PerVMREAPMaxBytes uint64
	GlobalBudget      *uffd.GlobalBudget
	Logger            *slog.Logger
	SocketChown       func(path string, uid, gid int) error
}

type pagerStarter interface {
	Start(ctx context.Context, req pagerStartRequest) (pagerHandle, error)
}

type pagerStarterFunc func(ctx context.Context, req pagerStartRequest) (pagerHandle, error)

func (f pagerStarterFunc) Start(ctx context.Context, req pagerStartRequest) (pagerHandle, error) {
	return f(ctx, req)
}

type guestDialer interface {
	Dial(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error)
}

type guestDialerFunc func(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error)

func (f guestDialerFunc) Dial(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error) {
	return f(ctx, vm, opts)
}

type sandboxRuntime struct {
	launcher     vmLauncher
	restorer     vmRestorer
	pagerStarter pagerStarter
	dialer       guestDialer
	socketChown  func(path string, uid, gid int) error
}

type firecrackerVMLauncher struct {
	driver *firecracker.Driver
}

func (l firecrackerVMLauncher) Start(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
	return l.driver.Start(ctx, spec)
}

func (l firecrackerVMLauncher) Restore(ctx context.Context, spec firecracker.RestoreSpec) (vmHandle, error) {
	return l.driver.Restore(ctx, spec)
}

type defaultUFFDPagerStarter struct {
	listenerFactory func(socketPath string) (uffd.Listener, error)
}

type defaultPagerHandle struct {
	pager     *uffd.Pager
	layers    *uffd.LayerChain
	recorder  *uffd.REAPRecorder
	closeOnce sync.Once
	closeErr  error
}

func (h *defaultPagerHandle) REAPRecorder() *uffd.REAPRecorder {
	if h == nil {
		return nil
	}
	return h.recorder
}

func (h *defaultPagerHandle) Stats() uffd.Stats {
	if h == nil || h.pager == nil {
		return uffd.Stats{}
	}
	return h.pager.Stats()
}

func (h *defaultPagerHandle) Close() error {
	if h == nil {
		return nil
	}
	h.closeOnce.Do(func() {
		var errs error
		if h.pager != nil {
			errs = errors.Join(errs, h.pager.Close())
		}
		if h.layers != nil {
			errs = errors.Join(errs, h.layers.Close())
		}
		h.closeErr = errs
	})
	return h.closeErr
}

func (s defaultUFFDPagerStarter) Start(ctx context.Context, req pagerStartRequest) (pagerHandle, error) {
	if len(req.Lineage) == 0 {
		return nil, fmt.Errorf("%w: snapshot lineage is empty", ErrInvalidRequest)
	}
	policy := uffd.FileSecurityPolicy{RequireMode0600: true}
	if os.Geteuid() == 0 {
		policy = uffd.StrictHostSnapshotPolicy()
	}

	layers := make([]uffd.Layer, 0, len(req.Lineage))
	closeLayers := func() {
		for _, l := range layers {
			_ = l.Close()
		}
	}
	for i := range req.Lineage {
		snap := req.Lineage[i]
		kind := uffd.LayerKindFull
		if snap.MemMode == computestore.SnapshotMemModeDiff {
			kind = uffd.LayerKindDiff
		}
		fl, err := uffd.OpenFileLayer(snap.MemFilePath, kind, policy)
		if err != nil {
			closeLayers()
			return nil, fmt.Errorf("open snapshot layer %s: %w", snap.SnapshotID, err)
		}
		layers = append(layers, fl)
	}

	chain, err := uffd.NewLayerChain(layers...)
	if err != nil {
		closeLayers()
		return nil, err
	}

	perVMMax := req.PerVMREAPMaxBytes
	if perVMMax == 0 {
		perVMMax = uffd.DefaultPerVMREAPMaxBytes
	}
	recorder, err := uffd.NewREAPRecorder(uffd.DefaultPageSize, perVMMax)
	if err != nil {
		_ = chain.Close()
		return nil, err
	}

	var parentOffsets []uint64
	if reapPath := strings.TrimSpace(req.REAPPath); reapPath != "" {
		if _, statErr := os.Stat(reapPath); statErr == nil {
			_, loaded, loadErr := uffd.LoadREAPFile(reapPath, perVMMax)
			if loadErr != nil {
				_ = chain.Close()
				return nil, fmt.Errorf("load parent reap profile %q: %w", reapPath, loadErr)
			}
			parentOffsets = loaded
		}
	}

	listenFn := s.listenerFactory
	if listenFn == nil {
		listenFn = uffd.ListenUDS
	}
	ln, err := listenFn(req.SocketPath)
	if err != nil {
		_ = chain.Close()
		return nil, err
	}
	if req.SocketChown != nil {
		if chownErr := req.SocketChown(req.SocketPath, 0, int(req.PeerGID)); chownErr != nil {
			_ = ln.Close()
			_ = chain.Close()
			return nil, fmt.Errorf("chown uffd socket %q: %w", req.SocketPath, chownErr)
		}
		if chmodErr := os.Chmod(req.SocketPath, 0o660); chmodErr != nil {
			_ = ln.Close()
			_ = chain.Close()
			return nil, fmt.Errorf("chmod uffd socket %q: %w", req.SocketPath, chmodErr)
		}
	} else if os.Geteuid() == 0 {
		if chownErr := os.Chown(req.SocketPath, 0, int(req.PeerGID)); chownErr != nil {
			_ = ln.Close()
			_ = chain.Close()
			return nil, fmt.Errorf("chown uffd socket %q: %w", req.SocketPath, chownErr)
		}
		if chmodErr := os.Chmod(req.SocketPath, 0o660); chmodErr != nil {
			_ = ln.Close()
			_ = chain.Close()
			return nil, fmt.Errorf("chmod uffd socket %q: %w", req.SocketPath, chmodErr)
		}
	}

	pager, err := uffd.NewPager(uffd.Config{
		Listener:           ln,
		PeerPolicy:         uffd.PeerPolicy{UID: req.PeerUID, GID: req.PeerGID},
		Layers:             chain,
		REAPRecorder:       recorder,
		REAPOffsets:        parentOffsets,
		SeedREAPOffsets:    parentOffsets,
		InheritREAPOffsets: true,
		PerVMREAPMaxBytes:  perVMMax,
		GlobalBudget:       req.GlobalBudget,
		Logger:             req.Logger,
	})
	if err != nil {
		_ = ln.Close()
		_ = chain.Close()
		return nil, err
	}

	if startErr := pager.Start(ctx); startErr != nil {
		_ = pager.Close()
		_ = chain.Close()
		return nil, startErr
	}

	return &defaultPagerHandle{
		pager:    pager,
		layers:   chain,
		recorder: recorder,
	}, nil
}

type hybridVsockGuestDialer struct {
	pollInterval time.Duration
}

func (d hybridVsockGuestDialer) Dial(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error) {
	poll := d.pollInterval
	if poll <= 0 {
		poll = 25 * time.Millisecond
	}
	udsPath := vm.VsockUDSPath()
	var lastErr error
	for {
		select {
		case <-vm.Done():
			if exitErr := vm.ExitErr(); exitErr != nil {
				return nil, fmt.Errorf("vm exited before guest ready: %w", exitErr)
			}
			return nil, errors.New("vm exited before guest ready")
		case <-ctx.Done():
			if lastErr != nil {
				return nil, fmt.Errorf("dial guest vsock: %w (%w)", ctx.Err(), lastErr)
			}
			return nil, ctx.Err()
		default:
		}

		ctrlConn, err := guestproto.DialHybridVsock(ctx, udsPath, guestproto.DefaultControlPort)
		if err != nil {
			lastErr = err
		} else {
			dataConn, dataErr := guestproto.DialHybridVsock(ctx, udsPath, guestproto.DefaultDataPort)
			if dataErr != nil {
				_ = ctrlConn.Close()
				lastErr = dataErr
			} else {
				cli := guestproto.NewClient(ctrlConn, dataConn, opts)
				pong, pingErr := cli.Ping(ctx)
				if pingErr == nil && pong.Ready {
					return cli, nil
				}
				_ = cli.Close()
				if pingErr != nil {
					lastErr = pingErr
				} else {
					lastErr = errors.New("guest ping returned ready=false")
				}
			}
		}

		timer := time.NewTimer(poll)
		select {
		case <-vm.Done():
			timer.Stop()
			if exitErr := vm.ExitErr(); exitErr != nil {
				return nil, fmt.Errorf("vm exited before guest ready: %w", exitErr)
			}
			return nil, errors.New("vm exited before guest ready")
		case <-ctx.Done():
			timer.Stop()
			if lastErr != nil {
				return nil, fmt.Errorf("dial guest vsock: %w (%w)", ctx.Err(), lastErr)
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
