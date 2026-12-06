package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
)

type ChildConfig struct {
	TCPv4FD     int
	TCPv6FD     int
	UDPv4DNSFD  int
	UDPv6DNSFD  int
	IPCFD       int
	EventFD     int
	Resolver    Resolver
	ConnHandler ConnHandler
	SandboxFn   func() error
	Logger      *slog.Logger
}

func DefaultChildConfig() ChildConfig {
	return ChildConfig{
		TCPv4FD:    ChildFDTCPv4,
		TCPv6FD:    ChildFDTCPv6,
		UDPv4DNSFD: ChildFDUDPv4DNS,
		UDPv6DNSFD: ChildFDUDPv6DNS,
		IPCFD:      ChildFDIPC,
		EventFD:    ChildFDEvent,
	}
}

func RunChild(ctx context.Context, cfg ChildConfig) error {
	sandboxFn := cfg.SandboxFn
	if sandboxFn == nil {
		sandboxFn = ApplyChildSandbox
	}
	if err := sandboxFn(); err != nil {
		return fmt.Errorf("apply child sandbox: %w", err)
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	tcp4Ln, err := fileListenerFromFD(cfg.TCPv4FD, "egress-tcp4")
	if err != nil {
		return fmt.Errorf("adopt tcp4 fd %d: %w", cfg.TCPv4FD, err)
	}
	defer func() { _ = tcp4Ln.Close() }()

	tcp6Ln, err := fileListenerFromFD(cfg.TCPv6FD, "egress-tcp6")
	if err != nil {
		return fmt.Errorf("adopt tcp6 fd %d: %w", cfg.TCPv6FD, err)
	}
	defer func() { _ = tcp6Ln.Close() }()

	udp4Conn, err := fileUDPConnFromFD(cfg.UDPv4DNSFD, "egress-udp4-dns")
	if err != nil {
		return fmt.Errorf("adopt udp4 dns fd %d: %w", cfg.UDPv4DNSFD, err)
	}
	defer func() { _ = udp4Conn.Close() }()

	udp6Conn, err := fileUDPConnFromFD(cfg.UDPv6DNSFD, "egress-udp6-dns")
	if err != nil {
		return fmt.Errorf("adopt udp6 dns fd %d: %w", cfg.UDPv6DNSFD, err)
	}
	defer func() { _ = udp6Conn.Close() }()

	ipcConn, err := fileConnFromFD(cfg.IPCFD, "egress-ipc")
	if err != nil {
		return fmt.Errorf("adopt ipc fd %d: %w", cfg.IPCFD, err)
	}
	defer func() { _ = ipcConn.Close() }()

	var eventDispatcher EventDispatcher
	if cfg.EventFD > 0 {
		eventConn, evErr := fileConnFromFD(cfg.EventFD, "egress-events")
		if evErr != nil {
			return fmt.Errorf("adopt event fd %d: %w", cfg.EventFD, evErr)
		}
		evClient := NewEventClient(eventConn)
		defer func() {
			_ = evClient.Close()
		}()
		eventDispatcher = evClient
	}

	table := NewSlotTable(SlotTableOptions{})
	defer table.CloseAllFlows()

	dialer := NewSmokescreenDialer(SmokescreenDialerOptions{
		Resolver: cfg.Resolver,
	})
	connHandler := cfg.ConnHandler
	if connHandler == nil {
		connHandler = NewMITMConnHandler(MITMHandlerOptions{
			CASource: table.CA,
			Events:   eventDispatcher,
			Logger:   logger,
		})
	}
	tcpProxy := NewTCPProxy(TCPProxyOptions{
		Slots:       table,
		Dialer:      dialer,
		ConnHandler: connHandler,
		Logger:      logger,
	})
	dnsSrv := NewDNSServer(DNSServerOptions{
		Slots:    table,
		Resolver: cfg.Resolver,
		Logger:   logger,
	})
	ipcSrv := NewIPCServer(table)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg    sync.WaitGroup
		errMu sync.Mutex
		errs  []error
	)
	recordErr := func(e error) {
		if e == nil {
			return
		}
		errMu.Lock()
		errs = append(errs, e)
		errMu.Unlock()
	}

	wg.Go(func() {
		defer cancel()
		if sErr := ipcSrv.ServeConn(runCtx, ipcConn); sErr != nil {
			recordErr(fmt.Errorf("ipc serve: %w", sErr))
		}
	})
	wg.Go(func() {
		defer cancel()
		if sErr := tcpProxy.Serve(runCtx, tcp4Ln); sErr != nil {
			recordErr(fmt.Errorf("tcp4 serve: %w", sErr))
		}
	})
	wg.Go(func() {
		defer cancel()
		if sErr := tcpProxy.Serve(runCtx, tcp6Ln); sErr != nil {
			recordErr(fmt.Errorf("tcp6 serve: %w", sErr))
		}
	})
	wg.Go(func() {
		defer cancel()
		if sErr := dnsSrv.ServeUDP(runCtx, udp4Conn); sErr != nil {
			recordErr(fmt.Errorf("udp4 dns serve: %w", sErr))
		}
	})
	wg.Go(func() {
		defer cancel()
		if sErr := dnsSrv.ServeUDP(runCtx, udp6Conn); sErr != nil {
			recordErr(fmt.Errorf("udp6 dns serve: %w", sErr))
		}
	})

	wg.Wait()
	return errors.Join(errs...)
}

func fileListenerFromFD(fd int, name string) (net.Listener, error) {
	if fd < 0 {
		return nil, fmt.Errorf("%w: invalid fd %d", ErrInvalidConfig, fd)
	}
	f := os.NewFile(uintptr(fd), name)
	if f == nil {
		return nil, fmt.Errorf("%w: nil file for fd %d", ErrInvalidConfig, fd)
	}
	defer func() { _ = f.Close() }()
	return net.FileListener(f)
}

func fileUDPConnFromFD(fd int, name string) (*net.UDPConn, error) {
	if fd < 0 {
		return nil, fmt.Errorf("%w: invalid fd %d", ErrInvalidConfig, fd)
	}
	f := os.NewFile(uintptr(fd), name)
	if f == nil {
		return nil, fmt.Errorf("%w: nil file for fd %d", ErrInvalidConfig, fd)
	}
	defer func() { _ = f.Close() }()
	pc, err := net.FilePacketConn(f)
	if err != nil {
		return nil, err
	}
	udpConn, ok := pc.(*net.UDPConn)
	if !ok {
		_ = pc.Close()
		return nil, fmt.Errorf("%w: fd %d is not a udp socket", ErrInvalidConfig, fd)
	}
	return udpConn, nil
}

func fileConnFromFD(fd int, name string) (net.Conn, error) {
	if fd < 0 {
		return nil, fmt.Errorf("%w: invalid fd %d", ErrInvalidConfig, fd)
	}
	f := os.NewFile(uintptr(fd), name)
	if f == nil {
		return nil, fmt.Errorf("%w: nil file for fd %d", ErrInvalidConfig, fd)
	}
	defer func() { _ = f.Close() }()
	return net.FileConn(f)
}
