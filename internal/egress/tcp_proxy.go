package egress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"
)

const DefaultSniffTimeout = 100 * time.Millisecond

type ConnMeta struct {
	SlotIP             netip.Addr
	SandboxInstanceUID string
	Generation         uint64
	OriginalDst        netip.AddrPort
	ResolvedDomain     string
	Policy             Policy
	Slot               *SlotSnapshot
	RecordDenial       func(reason DenialReason, target string)
}

type ConnHandler interface {
	HandleTCP(ctx context.Context, meta ConnMeta, clientConn net.Conn, upstreamDialer UpstreamDialer) error
}

type ConnHandlerFunc func(ctx context.Context, meta ConnMeta, clientConn net.Conn, upstreamDialer UpstreamDialer) error

func (f ConnHandlerFunc) HandleTCP(ctx context.Context, meta ConnMeta, clientConn net.Conn, upstreamDialer UpstreamDialer) error {
	return f(ctx, meta, clientConn, upstreamDialer)
}

type TCPProxyOptions struct {
	Slots        *SlotTable
	Dialer       UpstreamDialer
	ConnHandler  ConnHandler
	PeerAddrFunc func(net.Conn) (netip.AddrPort, error)
	OrigDstFunc  func(net.Conn) (netip.AddrPort, error)
	SniffTimeout time.Duration
	Logger       *slog.Logger
}

type TCPProxy struct {
	slots        *SlotTable
	dialer       UpstreamDialer
	handler      ConnHandler
	peerAddrFunc func(net.Conn) (netip.AddrPort, error)
	origDstFunc  func(net.Conn) (netip.AddrPort, error)
	sniffTimeout time.Duration
	logger       *slog.Logger
}

func NewTCPProxy(opts TCPProxyOptions) *TCPProxy {
	slots := opts.Slots
	if slots == nil {
		slots = NewSlotTable(SlotTableOptions{})
	}
	dialer := opts.Dialer
	if dialer == nil {
		dialer = NewSmokescreenDialer(SmokescreenDialerOptions{})
	}
	handler := opts.ConnHandler
	if handler == nil {
		handler = ConnHandlerFunc(defaultHandleTCP)
	}
	peerFn := opts.PeerAddrFunc
	if peerFn == nil {
		peerFn = defaultPeerAddr
	}
	origFn := opts.OrigDstFunc
	if origFn == nil {
		origFn = defaultOrigDst
	}
	sniffTimeout := opts.SniffTimeout
	if sniffTimeout <= 0 {
		sniffTimeout = DefaultSniffTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &TCPProxy{
		slots:        slots,
		dialer:       dialer,
		handler:      handler,
		peerAddrFunc: peerFn,
		origDstFunc:  origFn,
		sniffTimeout: sniffTimeout,
		logger:       logger,
	}
}

func (p *TCPProxy) Serve(ctx context.Context, ln net.Listener) error {
	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = ln.Close()
		case <-stopDone:
		}
	}()
	defer close(stopDone)

	var wg sync.WaitGroup
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				wg.Wait()
				return nil
			}
			wg.Wait()
			return err
		}
		wg.Go(func() {
			p.handleConn(ctx, conn)
		})
	}
}

func (p *TCPProxy) handleConn(parentCtx context.Context, conn net.Conn) {
	defer func() {
		_ = conn.Close()
	}()

	peerAP, err := p.peerAddrFunc(conn)
	if err != nil || !peerAP.IsValid() {
		return
	}
	dstAP, err := p.origDstFunc(conn)
	if err != nil || !dstAP.IsValid() {
		return
	}

	slotIP := peerAP.Addr().Unmap()
	slot, ok := p.slots.Lookup(slotIP)
	if !ok {
		p.slots.RecordDenial("_unknown", 0, DenialUnknownSlot, dstAP.String())
		return
	}

	if IsSSRFBlocked(dstAP.Addr()) {
		p.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialSSRF, dstAP.String())
		return
	}

	resolvedDomain := p.slots.LookupResolvedDomain(slotIP, slot.Generation, dstAP.Addr())
	if policyErr := slot.Compiled.AllowTCP(dstAP, resolvedDomain); policyErr != nil {
		p.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialPolicyDenied, dstAP.String())
		return
	}

	flowCtx, flowCancel := context.WithCancel(parentCtx)
	defer flowCancel()

	release, err := p.slots.AcquireConn(slotIP, slot.Generation, flowCancel, conn)
	if err != nil {
		if errors.Is(err, ErrRateLimited) {
			p.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialRateLimited, dstAP.String())
		}
		return
	}
	defer release()

	peek, readErr := sniffInitialPayload(conn, p.sniffTimeout)
	if readErr != nil {
		return
	}
	if _, mining := DetectStratumMining(peek); mining {
		p.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialStratumMining, dstAP.String())
		return
	}

	var clientConn net.Conn
	if len(peek) > 0 {
		clientConn = newPeekedConn(conn, peek)
	} else {
		clientConn = &lateStratumInspectConn{
			Conn:       conn,
			slots:      p.slots,
			sandboxUID: slot.SandboxInstanceUID,
			generation: slot.Generation,
			target:     dstAP.String(),
		}
	}

	slotCopy := slot
	meta := ConnMeta{
		SlotIP:             slotIP,
		SandboxInstanceUID: slot.SandboxInstanceUID,
		Generation:         slot.Generation,
		OriginalDst:        dstAP,
		ResolvedDomain:     resolvedDomain,
		Policy:             slot.Policy,
		Slot:               &slotCopy,
		RecordDenial: func(reason DenialReason, target string) {
			p.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, reason, target)
		},
	}
	if err := p.handler.HandleTCP(flowCtx, meta, clientConn, p.dialer); err != nil {
		if errors.Is(err, ErrSSRFBlocked) {
			p.slots.RecordDenial(slot.SandboxInstanceUID, slot.Generation, DenialSSRF, dstAP.String())
		}
		p.logger.Debug("egress tcp flow ended with error", "sandbox_uid", slot.SandboxInstanceUID, "dst", dstAP.String(), "error", err)
	}
}

func sniffInitialPayload(conn net.Conn, timeout time.Duration) ([]byte, error) {
	if timeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(timeout))
		defer func() {
			_ = conn.SetReadDeadline(time.Time{})
		}()
	}
	buf := make([]byte, MaxStratumSniffBytes)
	n, err := conn.Read(buf)
	if n > 0 {
		return buf[:n], nil
	}
	if err == nil {
		return nil, nil
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return nil, nil
	}
	return nil, err
}

type lateStratumInspectConn struct {
	net.Conn
	slots      *SlotTable
	sandboxUID string
	generation uint64
	target     string
	inspected  bool
}

func (c *lateStratumInspectConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && !c.inspected {
		c.inspected = true
		if _, mining := DetectStratumMining(p[:n]); mining {
			c.slots.RecordDenial(c.sandboxUID, c.generation, DenialStratumMining, c.target)
			_ = c.Close()
			return 0, ErrStratumMining
		}
	}
	return n, err
}

func defaultHandleTCP(ctx context.Context, meta ConnMeta, clientConn net.Conn, upstreamDialer UpstreamDialer) error {
	upstream, err := upstreamDialer.DialContext(ctx, "tcp", meta.OriginalDst.String())
	if err != nil {
		return err
	}
	defer func() {
		_ = upstream.Close()
	}()

	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = upstream.Close()
			_ = clientConn.Close()
		case <-stopDone:
		}
	}()
	defer close(stopDone)

	errCh := make(chan error, 2)
	go func() {
		_, cErr := io.Copy(upstream, clientConn)
		closeWrite(upstream)
		errCh <- cErr
	}()
	go func() {
		_, cErr := io.Copy(clientConn, upstream)
		closeWrite(clientConn)
		errCh <- cErr
	}()

	err1 := <-errCh
	err2 := <-errCh
	return errors.Join(err1, err2)
}

func closeWrite(conn net.Conn) {
	type halfCloser interface {
		CloseWrite() error
	}
	if hc, ok := conn.(halfCloser); ok {
		_ = hc.CloseWrite()
		return
	}
	if pc, ok := conn.(*peekedConn); ok {
		closeWrite(pc.Conn)
		return
	}
	if lc, ok := conn.(*lateStratumInspectConn); ok {
		closeWrite(lc.Conn)
	}
}

func defaultPeerAddr(conn net.Conn) (netip.AddrPort, error) {
	return addrToAddrPort(conn.RemoteAddr())
}

func defaultOrigDst(conn net.Conn) (netip.AddrPort, error) {
	return addrToAddrPort(conn.LocalAddr())
}

func addrToAddrPort(addr net.Addr) (netip.AddrPort, error) {
	if addr == nil {
		return netip.AddrPort{}, fmt.Errorf("%w: nil net.Addr", ErrInvalidConfig)
	}
	if tcpAddr, ok := addr.(*net.TCPAddr); ok {
		return tcpAddr.AddrPort(), nil
	}
	return netip.ParseAddrPort(addr.String())
}
