package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/starsrc/bowl/internal/firecracker"
	"github.com/starsrc/bowl/internal/guestproto"
)

type vmHandle interface {
	PID() int
	Layout() firecracker.ChrootLayout
	VsockUDSPath() string
	Done() <-chan struct{}
	ExitErr() error
	GracefulShutdown(ctx context.Context) error
	Stop(ctx context.Context) error
}

type vmLauncher interface {
	Start(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error)
}

type vmLauncherFunc func(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error)

func (f vmLauncherFunc) Start(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
	return f(ctx, spec)
}

type guestDialer interface {
	Dial(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error)
}

type guestDialerFunc func(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error)

func (f guestDialerFunc) Dial(ctx context.Context, vm vmHandle, opts guestproto.ClientOptions) (*guestproto.Client, error) {
	return f(ctx, vm, opts)
}

type sandboxRuntime struct {
	launcher    vmLauncher
	dialer      guestDialer
	socketChown func(path string, uid, gid int) error
}

type firecrackerVMLauncher struct {
	driver *firecracker.Driver
}

func (l firecrackerVMLauncher) Start(ctx context.Context, spec firecracker.VMSpec) (vmHandle, error) {
	return l.driver.Start(ctx, spec)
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
