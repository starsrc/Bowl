package guestfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

const (
	minGuestRenewInterval = 25 * time.Millisecond
	cleanupRPCTimeout     = 5 * time.Second
)

type fuseServer interface {
	Serve()
	WaitMount() error
	Unmount() error
}

type guestRuntime struct {
	serverFactory    func(fs fuse.RawFileSystem, mountPoint string, opts *fuse.MountOptions) (fuseServer, error)
	detachMount      func(mountPoint string) error
	isMounted        func(mountPoint string) (bool, error)
	signalReadyFD    func(fd int) error
	stderr           io.Writer
	dialRetryBase    time.Duration
	dialRetryMax     time.Duration
	mountWatchPeriod time.Duration
	renewInterval    time.Duration
	unmountTimeout   time.Duration
}

func defaultGuestRuntime(stderr io.Writer) guestRuntime {
	if stderr == nil {
		stderr = os.Stderr
	}
	return guestRuntime{
		serverFactory:    defaultMountServerFactory,
		detachMount:      lazyDetachMount,
		isMounted:        isMountPointActive,
		signalReadyFD:    writeAndCloseReadyFD,
		stderr:           stderr,
		dialRetryBase:    50 * time.Millisecond,
		dialRetryMax:     500 * time.Millisecond,
		mountWatchPeriod: 150 * time.Millisecond,
		unmountTimeout:   5 * time.Second,
	}
}

func writeAndCloseReadyFD(fd int) error {
	if fd < 0 {
		return nil
	}
	f := os.NewFile(uintptr(fd), "ready-fd")
	if f == nil {
		return fmt.Errorf("invalid ready-fd %d", fd)
	}
	_, writeErr := f.WriteString("READY\n")
	closeErr := f.Close()
	return errors.Join(writeErr, closeErr)
}

func Run(ctx context.Context, cfg Config, stderr io.Writer) error {
	return runGuestSession(ctx, cfg, defaultGuestRuntime(stderr))
}

func isNonRetryableDialError(err error) bool {
	return errors.Is(err, wschan.ErrInvalidAddr) ||
		errors.Is(err, wschan.ErrVsockUnsupported) ||
		errors.Is(err, wschan.ErrTokenReplayed) ||
		errors.Is(err, wschan.ErrAuthFailed) ||
		errors.Is(err, wschan.ErrAuthExpired) ||
		errors.Is(err, wschan.ErrAuthDenied) ||
		errors.Is(err, wschan.ErrForceDenied) ||
		errors.Is(err, wschan.ErrPeerMismatch)
}

func dialWithRetry(ctx context.Context, cfg Config, opts wschan.ClientOptions, rt guestRuntime) (*wschan.Client, wschan.Endpoint, error) {
	backoff := rt.dialRetryBase
	if backoff <= 0 {
		backoff = 50 * time.Millisecond
	}
	maxBackoff := max(rt.dialRetryMax, backoff)

	var lastErr error
	for attempt := 0; attempt <= cfg.DialRetry; attempt++ {
		if ctx.Err() != nil {
			return nil, wschan.Endpoint{}, ctx.Err()
		}
		attemptCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
		client, ep, err := wschan.Dial(attemptCtx, cfg.Endpoint, opts)
		cancel()
		if err == nil {
			return client, ep, nil
		}
		lastErr = err
		if isNonRetryableDialError(err) {
			return nil, wschan.Endpoint{}, err
		}
		if attempt == cfg.DialRetry {
			break
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, wschan.Endpoint{}, ctx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
	return nil, wschan.Endpoint{}, fmt.Errorf("dial %s failed after %d attempt(s): %w", cfg.Endpoint, cfg.DialRetry+1, lastErr)
}

func isFatalRenewError(err error) bool {
	return errors.Is(err, fsmodel.ErrStaleEpoch) ||
		errors.Is(err, fsmodel.ErrNotFound) ||
		errors.Is(err, fsmodel.ErrClosed) ||
		errors.Is(err, wschan.ErrSessionClosed) ||
		errors.Is(err, wschan.ErrServerClosed) ||
		errors.Is(err, wschan.ErrNotMounted) ||
		errors.Is(err, wschan.ErrTokenReplayed) ||
		errors.Is(err, wschan.ErrAuthFailed) ||
		errors.Is(err, wschan.ErrAuthExpired) ||
		errors.Is(err, wschan.ErrAuthDenied) ||
		errors.Is(err, wschan.ErrPeerMismatch)
}

func isFatalReconnectError(err error) bool {
	return errors.Is(err, fsmodel.ErrStaleEpoch) ||
		errors.Is(err, wschan.ErrTokenReplayed) ||
		errors.Is(err, wschan.ErrAuthFailed) ||
		errors.Is(err, wschan.ErrAuthExpired) ||
		errors.Is(err, wschan.ErrAuthDenied) ||
		errors.Is(err, wschan.ErrPeerMismatch)
}

func effectiveReconnectTimeout(cfg Config) time.Duration {
	if cfg.ReconnectTimeout > 0 {
		return cfg.ReconnectTimeout
	}
	if cfg.ReconnectFunc != nil {
		return DefaultReconnectTimeout
	}
	return 0
}

func runGuestSession(ctx context.Context, cfg Config, rt guestRuntime) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if rt.stderr == nil {
		rt.stderr = io.Discard
	}
	if rt.serverFactory == nil {
		rt.serverFactory = defaultMountServerFactory
	}
	if rt.detachMount == nil {
		rt.detachMount = lazyDetachMount
	}
	if rt.signalReadyFD == nil {
		rt.signalReadyFD = writeAndCloseReadyFD
	}
	if rt.unmountTimeout <= 0 {
		rt.unmountTimeout = 5 * time.Second
	}

	ep, err := wschan.ParseAddr(cfg.Endpoint)
	if err != nil {
		return err
	}
	tlsCfg, err := buildTLSConfig(cfg, ep)
	if err != nil {
		return err
	}

	reconnectTimeout := effectiveReconnectTimeout(cfg)
	sessionState := vfs.NewSessionStateOwner(cfg.Branch, 0, uuid.Nil)
	reconnectCtx, reconnectCancel := context.WithCancel(ctx)
	var reconnectWG sync.WaitGroup
	var reconnectMu sync.Mutex

	var (
		fenceMu         sync.Mutex
		stderrMu        sync.Mutex
		rawFSRef        *vfs.RawFS
		clientRef       *wschan.Client
		pendingFenceErr error
		fenceLogOnce    sync.Once
	)
	writeStderr := func(format string, args ...any) {
		stderrMu.Lock()
		_, _ = fmt.Fprintf(rt.stderr, format, args...)
		stderrMu.Unlock()
	}
	logFence := func(cause error) {
		fenceLogOnce.Do(func() {
			if cause == nil {
				cause = vfs.ErrFenced
			}
			writeStderr("bowl-guest: fenced mount %s (epoch=%d): %v\n", cfg.MountPoint, sessionState.Load().Epoch, cause)
		})
	}
	onClientFence := func(cause error) {
		fenceMu.Lock()
		target := rawFSRef
		if target == nil && pendingFenceErr == nil {
			pendingFenceErr = cause
		}
		fenceMu.Unlock()
		if target != nil {
			target.Fence(cause)
			return
		}
		logFence(cause)
	}
	onClientReconnect := func(res fsmodel.MountBranchResult) {
		newMountID, parseErr := uuid.Parse(res.Mount.ID)
		if parseErr != nil {
			return
		}
		fenceMu.Lock()
		target := rawFSRef
		fenceMu.Unlock()
		if target != nil {
			target.RebindBranch(res.Mount.BranchName, res.Mount.WriterEpoch, newMountID)
		} else {
			sessionState.Update(res.Mount.BranchName, res.Mount.WriterEpoch, newMountID)
		}
	}
	var onClientDisconnect func(error)
	if reconnectTimeout > 0 && cfg.ReconnectFunc != nil {
		onClientDisconnect = func(cause error) {
			reconnectWG.Go(func() {
				reconnectMu.Lock()
				defer reconnectMu.Unlock()

				fenceMu.Lock()
				target := rawFSRef
				cli := clientRef
				fenceMu.Unlock()
				if target == nil || cli == nil || target.IsFenced() || !cli.IsReconnecting() {
					return
				}

				graceCtx, graceCancel := context.WithTimeout(reconnectCtx, reconnectTimeout)
				defer graceCancel()

				if qErr := target.Quiesce(graceCtx); qErr != nil {
					return
				}
				defer target.Resume()

				st := sessionState.Load()
				params, pErr := cfg.ReconnectFunc(graceCtx, ReconnectRequest{
					Cause:          cause,
					DiskID:         cfg.DiskID,
					Branch:         st.Branch,
					MountID:        st.MountID,
					WriterEpoch:    st.Epoch,
					PinnedOpenInos: target.OpenInodes(),
				})
				if pErr != nil {
					if isFatalReconnectError(pErr) {
						writeStderr("bowl-guest: hot-reconnect rejected for %s: %v\n", cfg.MountPoint, pErr)
						target.Fence(pErr)
					}
					return
				}
				if _, rErr := cli.Reconnect(graceCtx, params); rErr != nil {
					if isFatalReconnectError(rErr) {
						writeStderr("bowl-guest: hot-reconnect failed for %s: %v\n", cfg.MountPoint, rErr)
						target.Fence(rErr)
					}
				}
			})
		}
	}

	clientOpts := wschan.ClientOptions{
		Token:            cfg.Token,
		ReconnectTimeout: reconnectTimeout,
		SessionState:     sessionState,
		OnFence:          onClientFence,
		OnDisconnect:     onClientDisconnect,
		OnReconnect:      onClientReconnect,
		DialConfig: wschan.DialConfig{
			TLSConfig: tlsCfg,
		},
	}

	client, dialedEp, err := dialWithRetry(ctx, cfg, clientOpts, rt)
	if err != nil {
		reconnectCancel()
		return err
	}
	fenceMu.Lock()
	clientRef = client
	fenceMu.Unlock()
	defer func() {
		reconnectCancel()
		reconnectWG.Wait()
		_ = client.Close()
	}()

	mountCtx, mountCancel := context.WithTimeout(ctx, cfg.DialTimeout)
	mntRes, err := client.Mount(mountCtx, wschan.MountRequest{
		DiskID:   cfg.DiskID,
		Branch:   cfg.Branch,
		ReadOnly: cfg.ReadOnly,
		Force:    cfg.Force,
		Token:    cfg.Token,
	})
	mountCancel()
	cfg.Token = ""
	clientOpts.Token = ""
	if err != nil {
		if errors.Is(err, wschan.ErrTokenReplayed) {
			writeStderr("bowl-guest: mount handshake rejected: single-use capability token already consumed (%v); halting without retry, issue a fresh token\n", err)
			return fmt.Errorf("mount handshake halted: single-use capability token already consumed (issue a fresh token): %w", err)
		}
		return fmt.Errorf("mount handshake failed: %w", err)
	}

	mountID, err := uuid.Parse(mntRes.Mount.ID)
	if err != nil {
		return fmt.Errorf("invalid mount_id %q: %w", mntRes.Mount.ID, err)
	}
	sessionState.Update(mntRes.Mount.BranchName, mntRes.Mount.WriterEpoch, mountID)

	releaseLease := func() {
		if client.IsFenced() || client.IsReconnecting() {
			return
		}
		relCtx, cancel := context.WithTimeout(context.Background(), cleanupRPCTimeout)
		defer cancel()
		_ = client.Unmount(relCtx)
	}

	fsCfg := buildGuestFSConfigWithSession(cfg, dialedEp, mountID, mntRes.Mount.BranchName, mntRes.Mount.WriterEpoch, sessionState, logFence)
	rawFS := vfs.NewRawFSWithBackend(client, fsCfg)

	fenceMu.Lock()
	rawFSRef = rawFS
	earlyFence := pendingFenceErr
	fenceMu.Unlock()
	if earlyFence != nil {
		rawFS.Fence(earlyFence)
	} else if client.IsFenced() {
		rawFS.Fence(wschan.ErrSessionClosed)
	}

	opts := vfs.BuildMountOptions(fsCfg)
	srv, err := rt.serverFactory(rawFS, cfg.MountPoint, opts)
	if err != nil {
		releaseLease()
		return fmt.Errorf("create FUSE server at %q: %w", cfg.MountPoint, err)
	}

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		srv.Serve()
	}()

	if waitErr := srv.WaitMount(); waitErr != nil {
		_ = srv.Unmount()
		<-serveDone
		releaseLease()
		return fmt.Errorf("wait for FUSE mount at %q: %w", cfg.MountPoint, waitErr)
	}

	seenMounted := false
	if rt.isMounted != nil {
		if active, checkErr := rt.isMounted(cfg.MountPoint); checkErr == nil && active {
			seenMounted = true
		}
	}

	if cfg.ReadyFD >= 0 {
		if readyErr := rt.signalReadyFD(cfg.ReadyFD); readyErr != nil {
			_ = srv.Unmount()
			releaseLease()
			return fmt.Errorf("signal ready-fd %d: %w", cfg.ReadyFD, readyErr)
		}
	}
	renewCtrl := &renewGate{}
	ctrl := newSessionController(rawFS, client, sessionState, renewCtrl, cfg.Endpoint, cfg.DiskID)
	if cfg.OnSessionReady != nil {
		cfg.OnSessionReady(ctrl)
	}
	if cfg.OnReady != nil {
		cfg.OnReady()
	}

	renewInterval := rt.renewInterval
	if renewInterval <= 0 {
		renewInterval = max(client.MountLeaseTTL()/3, minGuestRenewInterval)
	}
	renewCtx, renewCancel := context.WithCancel(context.Background())
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		ticker := time.NewTicker(renewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				if rawFS.IsFenced() || client.IsFenced() {
					return
				}
				if reconnectTimeout > 0 && client.IsReconnecting() {
					continue
				}
				callCtx, cancel, ok := renewCtrl.begin(renewCtx, cfg.DialTimeout)
				if !ok {
					continue
				}
				_, rErr := client.Renew(callCtx)
				cancel()
				renewCtrl.end()
				if rErr == nil {
					continue
				}
				if renewCtrl.isPaused() {
					continue
				}
				if reconnectTimeout > 0 && client.IsReconnecting() && !isFatalReconnectError(rErr) {
					continue
				}
				if isFatalRenewError(rErr) {
					rawFS.Fence(rErr)
					return
				}
				if renewCtx.Err() != nil {
					return
				}
				writeStderr("bowl-guest: lease renewal warning for %s: %v\n", cfg.MountPoint, rErr)
			}
		}
	}()

	detachedCh := make(chan struct{})
	watchStop := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		if rt.isMounted == nil {
			return
		}
		period := rt.mountWatchPeriod
		if period <= 0 {
			period = 150 * time.Millisecond
		}
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-watchStop:
				return
			case <-serveDone:
				return
			case <-ticker.C:
				active, checkErr := rt.isMounted(cfg.MountPoint)
				if checkErr != nil {
					continue
				}
				if active {
					seenMounted = true
					continue
				}
				if seenMounted {
					close(detachedCh)
					return
				}
			}
		}
	}()

	var (
		fromSignal bool
		lazy       bool
	)
	select {
	case <-serveDone:
	case <-detachedCh:
		lazy = true
	case <-ctx.Done():
		fromSignal = true
	}

	close(watchStop)
	<-watchDone

	if fromSignal {
		unmountErr := srv.Unmount()
		if unmountErr != nil {
			if detachErr := rt.detachMount(cfg.MountPoint); detachErr == nil {
				lazy = true
				unmountErr = nil
			}
		}
		select {
		case <-serveDone:
			unmountErr = nil
		default:
		}
		if unmountErr != nil {
			writeStderr("bowl-guest: unmount %s failed: %v\n", cfg.MountPoint, unmountErr)
		}
		if !lazy {
			timer := time.NewTimer(rt.unmountTimeout)
			select {
			case <-serveDone:
				timer.Stop()
			case <-timer.C:
				if detachErr := rt.detachMount(cfg.MountPoint); detachErr == nil {
					lazy = true
				}
			}
		}
	}

	if !cfg.ReadOnly && !rawFS.IsFenced() && !client.IsFenced() && !client.IsReconnecting() {
		syncCtx, syncCancel := context.WithTimeout(context.Background(), cleanupRPCTimeout)
		_ = client.Sync(syncCtx)
		syncCancel()
	}
	if lazy {
		rawFS.Fence(vfs.ErrUnmounted)
	}

	reconnectCancel()
	reconnectWG.Wait()

	renewCancel()
	<-renewDone

	releaseLease()
	_ = client.Close()
	return nil
}
