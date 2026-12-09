//go:build linux

package e2e_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/bowlvs"
	"github.com/starsrc/bowl/internal/egress"
)

const probeNetNSRunDir = "/run/netns"

type probeTunIfReq struct {
	name  [16]byte
	flags uint16
	pad   [22]byte
}

func openTAPInNetNS(netnsName, tapName string) (*os.File, error) {
	type res struct {
		f   *os.File
		err error
	}
	ch := make(chan res, 1)
	go func() {
		runtime.LockOSThread()
		nsPath := filepath.Join(probeNetNSRunDir, netnsName)
		nsFD, err := unix.Open(nsPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			ch <- res{err: fmt.Errorf("open netns %s: %w", nsPath, err)}
			return
		}
		if err = unix.Setns(nsFD, unix.CLONE_NEWNET); err != nil {
			_ = unix.Close(nsFD)
			ch <- res{err: fmt.Errorf("setns %s: %w", nsPath, err)}
			return
		}
		_ = unix.Close(nsFD)

		fd, err := unix.Open("/dev/net/tun", unix.O_RDWR|unix.O_CLOEXEC, 0)
		if err != nil {
			ch <- res{err: fmt.Errorf("open /dev/net/tun: %w", err)}
			return
		}
		var req probeTunIfReq
		copy(req.name[:], tapName)
		req.flags = unix.IFF_TAP | unix.IFF_NO_PI
		_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), uintptr(unix.TUNSETIFF), uintptr(unsafe.Pointer(&req)))
		if errno != 0 {
			_ = unix.Close(fd)
			ch <- res{err: fmt.Errorf("ioctl TUNSETIFF %s: %w", tapName, errno)}
			return
		}
		if err := unix.SetNonblock(fd, true); err != nil {
			_ = unix.Close(fd)
			ch <- res{err: fmt.Errorf("set nonblock tap: %w", err)}
			return
		}
		ch <- res{f: os.NewFile(uintptr(fd), tapName)}
	}()
	r := <-ch
	return r.f, r.err
}

func hostNetlinkAddrOp(msgType uint16, ifIndex uint32, prefix netip.Prefix) error {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(fd) }()
	if bindErr := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); bindErr != nil {
		return bindErr
	}
	msg := bowlvs.BuildAddAddrMessage(ifIndex, prefix, 1)
	if msgType != bowlvs.RTMNewAddr {
		binary.LittleEndian.PutUint16(msg[4:6], msgType)
		binary.LittleEndian.PutUint16(msg[6:8], bowlvs.NLMFRequest|bowlvs.NLMFAck)
	}
	if sendErr := unix.Sendto(fd, msg, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); sendErr != nil {
		return sendErr
	}
	buf := make([]byte, 4096)
	n, _, err := unix.Recvfrom(fd, buf, 0)
	if err != nil {
		return err
	}
	code, err := bowlvs.ParseNetlinkAck(buf[:n])
	if err != nil {
		return err
	}
	if code == 0 {
		return nil
	}
	errno := unix.Errno(-code)
	if errors.Is(errno, unix.EEXIST) || errors.Is(errno, unix.EADDRNOTAVAIL) {
		return nil
	}
	return errno
}

func foldIPv4Checksum(sum uint32) uint16 {
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func accumulateIPv4ChecksumBytes(sum uint32, b []byte) uint32 {
	n := len(b)
	for i := 0; i+1 < n; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	if n%2 == 1 {
		sum += uint32(b[n-1]) << 8
	}
	return sum
}

func ipv4HeaderChecksum(hdr []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(hdr); i += 2 {
		if i == 10 {
			continue
		}
		sum += uint32(binary.BigEndian.Uint16(hdr[i : i+2]))
	}
	return foldIPv4Checksum(sum)
}

func ipv4TransportChecksum(src, dst [4]byte, proto uint8, payload []byte) uint16 {
	var sum uint32
	sum = accumulateIPv4ChecksumBytes(sum, src[:])
	sum = accumulateIPv4ChecksumBytes(sum, dst[:])
	sum += uint32(proto)
	sum += uint32(len(payload))
	sum = accumulateIPv4ChecksumBytes(sum, payload)
	return foldIPv4Checksum(sum)
}

func buildGuestIPv4TCPFrame(srcMAC, dstMAC [6]byte, srcIP, dstIP netip.Addr, srcPort, dstPort uint16, seq, ack uint32, flags byte, payload []byte) []byte {
	tcpLen := 20 + len(payload)
	ipLen := 20 + tcpLen
	frame := make([]byte, 14+ipLen)

	copy(frame[0:6], dstMAC[:])
	copy(frame[6:12], srcMAC[:])
	binary.BigEndian.PutUint16(frame[12:14], 0x0800)

	ip := frame[14 : 14+20]
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], uint16(ipLen))
	ip[8] = 64
	ip[9] = 6
	s4 := srcIP.As4()
	d4 := dstIP.As4()
	copy(ip[12:16], s4[:])
	copy(ip[16:20], d4[:])
	binary.BigEndian.PutUint16(ip[10:12], ipv4HeaderChecksum(ip))

	tcp := frame[34:]
	binary.BigEndian.PutUint16(tcp[0:2], srcPort)
	binary.BigEndian.PutUint16(tcp[2:4], dstPort)
	binary.BigEndian.PutUint32(tcp[4:8], seq)
	binary.BigEndian.PutUint32(tcp[8:12], ack)
	tcp[12] = 0x50
	tcp[13] = flags
	binary.BigEndian.PutUint16(tcp[14:16], 65535)
	copy(tcp[20:], payload)
	binary.BigEndian.PutUint16(tcp[16:18], ipv4TransportChecksum(s4, d4, 6, tcp))
	return frame
}

func buildGuestIPv4UDPFrame(srcMAC, dstMAC [6]byte, srcIP, dstIP netip.Addr, srcPort, dstPort uint16, payload []byte) []byte {
	udpLen := 8 + len(payload)
	ipLen := 20 + udpLen
	frame := make([]byte, 14+ipLen)

	copy(frame[0:6], dstMAC[:])
	copy(frame[6:12], srcMAC[:])
	binary.BigEndian.PutUint16(frame[12:14], 0x0800)

	ip := frame[14 : 14+20]
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], uint16(ipLen))
	ip[8] = 64
	ip[9] = 17
	s4 := srcIP.As4()
	d4 := dstIP.As4()
	copy(ip[12:16], s4[:])
	copy(ip[16:20], d4[:])
	binary.BigEndian.PutUint16(ip[10:12], ipv4HeaderChecksum(ip))

	udp := frame[34:]
	binary.BigEndian.PutUint16(udp[0:2], srcPort)
	binary.BigEndian.PutUint16(udp[2:4], dstPort)
	binary.BigEndian.PutUint16(udp[4:6], uint16(udpLen))
	copy(udp[8:], payload)
	csum := ipv4TransportChecksum(s4, d4, 17, udp)
	if csum == 0 {
		csum = 0xFFFF
	}
	binary.BigEndian.PutUint16(udp[6:8], csum)
	return frame
}

type parsedTCPFrame struct {
	srcIP   netip.Addr
	dstIP   netip.Addr
	srcPort uint16
	dstPort uint16
	seq     uint32
	ack     uint32
	flags   byte
	payload []byte
}

func parseTCPFrame(frame []byte) (parsedTCPFrame, bool) {
	if len(frame) < 54 || binary.BigEndian.Uint16(frame[12:14]) != 0x0800 {
		return parsedTCPFrame{}, false
	}
	ihl := int(frame[14]&0x0F) * 4
	if ihl < 20 || len(frame) < 14+ihl+20 || frame[23] != 6 {
		return parsedTCPFrame{}, false
	}
	totalLen := int(binary.BigEndian.Uint16(frame[16:18]))
	if totalLen < ihl+20 || 14+totalLen > len(frame) {
		return parsedTCPFrame{}, false
	}
	var s4, d4 [4]byte
	copy(s4[:], frame[26:30])
	copy(d4[:], frame[30:34])
	tcp := frame[14+ihl : 14+totalLen]
	doff := int(tcp[12]>>4) * 4
	if doff < 20 || doff > len(tcp) {
		return parsedTCPFrame{}, false
	}
	payload := make([]byte, len(tcp)-doff)
	copy(payload, tcp[doff:])
	return parsedTCPFrame{
		srcIP:   netip.AddrFrom4(s4),
		dstIP:   netip.AddrFrom4(d4),
		srcPort: binary.BigEndian.Uint16(tcp[0:2]),
		dstPort: binary.BigEndian.Uint16(tcp[2:4]),
		seq:     binary.BigEndian.Uint32(tcp[4:8]),
		ack:     binary.BigEndian.Uint32(tcp[8:12]),
		flags:   tcp[13],
		payload: payload,
	}, true
}

type parsedUDPFrame struct {
	srcIP   netip.Addr
	dstIP   netip.Addr
	srcPort uint16
	dstPort uint16
	payload []byte
}

func parseUDPFrame(frame []byte) (parsedUDPFrame, bool) {
	if len(frame) < 42 || binary.BigEndian.Uint16(frame[12:14]) != 0x0800 {
		return parsedUDPFrame{}, false
	}
	ihl := int(frame[14]&0x0F) * 4
	if ihl < 20 || len(frame) < 14+ihl+8 || frame[23] != 17 {
		return parsedUDPFrame{}, false
	}
	var s4, d4 [4]byte
	copy(s4[:], frame[26:30])
	copy(d4[:], frame[30:34])
	udp := frame[14+ihl:]
	uLen := int(binary.BigEndian.Uint16(udp[4:6]))
	if uLen < 8 || uLen > len(udp) {
		return parsedUDPFrame{}, false
	}
	payload := make([]byte, uLen-8)
	copy(payload, udp[8:uLen])
	return parsedUDPFrame{
		srcIP:   netip.AddrFrom4(s4),
		dstIP:   netip.AddrFrom4(d4),
		srcPort: binary.BigEndian.Uint16(udp[0:2]),
		dstPort: binary.BigEndian.Uint16(udp[2:4]),
		payload: payload,
	}, true
}

func readMatchingTCPFrame(tap *os.File, timeout time.Duration, match func(parsedTCPFrame) bool) (parsedTCPFrame, error) {
	deadline := time.Now().Add(timeout)
	buf := make([]byte, 2048)
	for {
		_ = tap.SetReadDeadline(deadline)
		n, err := tap.Read(buf)
		if err != nil {
			return parsedTCPFrame{}, err
		}
		if pkt, ok := parseTCPFrame(buf[:n]); ok && match(pkt) {
			return pkt, nil
		}
	}
}

func readMatchingUDPFrame(tap *os.File, timeout time.Duration, match func(parsedUDPFrame) bool) (parsedUDPFrame, error) {
	deadline := time.Now().Add(timeout)
	buf := make([]byte, 2048)
	for {
		_ = tap.SetReadDeadline(deadline)
		n, err := tap.Read(buf)
		if err != nil {
			return parsedUDPFrame{}, err
		}
		if pkt, ok := parseUDPFrame(buf[:n]); ok && match(pkt) {
			return pkt, nil
		}
	}
}

func TestC8Step61HelperChild(t *testing.T) {
	if os.Getenv("BOWL_C8_PROBE_HELPER_CHILD") != "1" {
		t.Skip("helper child only")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	cfg := egress.DefaultChildConfig()
	cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cfg.SandboxFn = func() error {
		if err := egress.ApplyNoNewPrivs(); err != nil {
			return err
		}
		if err := egress.ApplySeccompTSYNC(); err != nil {
			return err
		}
		return egress.VerifyAllThreadsProcStatus("/proc/self/task")
	}
	err := egress.RunChild(ctx, cfg)
	stop()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "helper child failed: %v\n", err)
		os.Exit(1)
	}
}

func copyExecutableForUnprivChild(t *testing.T, src string) string {
	t.Helper()
	dst := filepath.Join(os.TempDir(), fmt.Sprintf("bowl-c8-probe-helper-%d", os.Getpid()))
	in, err := os.Open(src)
	require.NoError(t, err)
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	require.NoError(t, err)
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	require.NoError(t, copyErr)
	require.NoError(t, closeErr)
	require.NoError(t, os.Chmod(dst, 0o755))
	t.Cleanup(func() { _ = os.Remove(dst) })
	return dst
}

func TestC8Step61_Linux66CrossNetNS_IPTransparentTCXCapEffZeroZeroSelfLoopProbe(t *testing.T) {
	if os.Getenv("BOWL_E2E_NETWORK_PROBE") != "1" {
		t.Skip("skipping Linux 6.6+ C8 network hardware probe: set BOWL_E2E_NETWORK_PROBE=1")
	}
	if os.Geteuid() != 0 {
		t.Skip("skipping Linux 6.6+ C8 network hardware probe: requires root")
	}
	if _, err := os.Stat("/dev/net/tun"); err != nil {
		t.Skipf("skipping Linux 6.6+ C8 network hardware probe: /dev/net/tun unavailable (%v)", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	bowldBin := strings.TrimSpace(os.Getenv("BOWLD_BIN"))
	if bowldBin == "" {
		bowldBin = filepath.Join(t.TempDir(), "bowld")
		buildCmd := exec.CommandContext(ctx, "go", "build", "-o", bowldBin, "../../cmd/bowld")
		buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOWORK=off")
		out, buildErr := buildCmd.CombinedOutput()
		require.NoError(t, buildErr, "build bowld failed: %s", string(out))
		require.NoError(t, os.Chmod(bowldBin, 0o755))
	}

	echoIP := netip.MustParseAddr("198.51.100.10")
	const echoPort = uint16(18080)
	lo, err := net.InterfaceByName("lo")
	require.NoError(t, err)
	require.NoError(t, hostNetlinkAddrOp(bowlvs.RTMNewAddr, uint32(lo.Index), netip.PrefixFrom(echoIP, 32)))
	t.Cleanup(func() {
		_ = hostNetlinkAddrOp(21, uint32(lo.Index), netip.PrefixFrom(echoIP, 32))
	})

	echoLn, err := net.Listen("tcp4", netip.AddrPortFrom(echoIP, echoPort).String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = echoLn.Close() })
	go func() {
		for {
			c, aErr := echoLn.Accept()
			if aErr != nil {
				return
			}
			go func(conn net.Conn) {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	hostNSBeforeCtrl, err := os.Readlink("/proc/self/ns/net")
	require.NoError(t, err)

	netnsName := fmt.Sprintf("bowl-probe-%d", os.Getpid())
	ctrl, err := bowlvs.NewController(ctx, bowlvs.ControllerConfig{
		NetNSName:    netnsName,
		IPv4CIDR:     "100.64.0.0/16",
		IPv6CIDR:     "fd00:b001:64::/64",
		TCPProxyPort: bowlvs.DefaultTCPProxyPort,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = ctrl.Close()
		nsFile := filepath.Join(probeNetNSRunDir, netnsName)
		_ = unix.Unmount(nsFile, unix.MNT_DETACH)
		_ = os.Remove(nsFile)
	})

	tapName := fmt.Sprintf("bprb%d", os.Getpid()%100000)
	alloc, err := ctrl.ProvisionTAP(ctx, bowlvs.ProvisionTAPRequest{
		TapName:   tapName,
		JailerUID: 65532,
		JailerGID: 65532,
	})
	require.NoError(t, err)

	var childStderr bytes.Buffer
	childBin := bowldBin
	childArgs := []string{"egress"}
	var childEnv []string

	if _, llErr := egress.LandlockABIVersion(); llErr != nil {
		var failClosedStderr bytes.Buffer
		failClosedSup, fErr := egress.NewSupervisor(egress.SupervisorConfig{
			BinaryPath:      bowldBin,
			Args:            []string{"egress"},
			EgressUID:       65532,
			EgressGID:       65532,
			PreBoundSockets: ctrl.PreBoundSockets(),
			ShutdownTimeout: 2 * time.Second,
			Stderr:          &failClosedStderr,
		})
		require.NoError(t, fErr)
		startErr := failClosedSup.Start(ctx)
		require.Error(t, startErr)
		require.Contains(t, failClosedStderr.String(), "landlock unavailable")
		_ = failClosedSup.Close(ctx)

		childBin = copyExecutableForUnprivChild(t, os.Args[0])
		childArgs = []string{"-test.run=^TestC8Step61HelperChild$"}
		childEnv = append(os.Environ(), "BOWL_C8_PROBE_HELPER_CHILD=1")
	}

	sup, err := egress.NewSupervisor(egress.SupervisorConfig{
		BinaryPath:      childBin,
		Args:            childArgs,
		Env:             childEnv,
		EgressUID:       65532,
		EgressGID:       65532,
		PreBoundSockets: ctrl.PreBoundSockets(),
		InitialBackoff:  50 * time.Millisecond,
		MaxBackoff:      200 * time.Millisecond,
		ShutdownTimeout: 3 * time.Second,
		Stderr:          &childStderr,
	})
	require.NoError(t, err)
	require.NoError(t, sup.Start(ctx), "child stderr: %s", childStderr.String())
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = sup.Close(closeCtx)
	})

	verifyChildHardening := func(pid int) {
		t.Helper()
		require.Positive(t, pid)
		childNS, cErr := os.Readlink(fmt.Sprintf("/proc/%d/ns/net", pid))
		require.NoError(t, cErr)
		require.Equal(t, hostNSBeforeCtrl, childNS, "bowld egress must run in host netns")

		require.NoError(t, egress.VerifyAllThreadsProcStatus(fmt.Sprintf("/proc/%d/task", pid)))
		statusBytes, rErr := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		require.NoError(t, rErr)
		require.Contains(t, string(statusBytes), "Uid:\t65532\t65532\t65532\t65532")
		require.Contains(t, string(statusBytes), "Gid:\t65532\t65532\t65532\t65532")
	}

	firstPID := sup.ChildPID()
	verifyChildHardening(firstPID)

	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           alloc.Slot.NATIPv4.String(),
		SlotIPv6:           alloc.Slot.NATIPv6.String(),
		SandboxInstanceUID: "sb-probe-1",
		Generation:         1,
		Policy: egress.Policy{
			DeniedPorts: []uint16{18081},
			MaxConns:    16,
			MaxDNSQPS:   50,
		},
	}))

	tapFile, err := openTAPInNetNS(netnsName, tapName)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tapFile.Close() })

	runGuestTCPEcho := func(srcPort uint16, payload string) string {
		t.Helper()
		const initSeq = uint32(1000)
		syn := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq, 0, 0x02, nil)
		_, wErr := tapFile.Write(syn)
		require.NoError(t, wErr)

		synAck, rErr := readMatchingTCPFrame(tapFile, 5*time.Second, func(p parsedTCPFrame) bool {
			return p.srcIP == echoIP && p.srcPort == echoPort && p.dstIP == alloc.GuestIPv4 && p.dstPort == srcPort && (p.flags&0x12) == 0x12
		})
		require.NoError(t, rErr, "expected SYN-ACK for guest tcp echo (stderr=%s)", childStderr.String())

		ack := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq+1, synAck.seq+1, 0x10, nil)
		_, wErr = tapFile.Write(ack)
		require.NoError(t, wErr)

		psh := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq+1, synAck.seq+1, 0x18, []byte(payload))
		_, wErr = tapFile.Write(psh)
		require.NoError(t, wErr)

		dataPkt, rErr := readMatchingTCPFrame(tapFile, 5*time.Second, func(p parsedTCPFrame) bool {
			return p.srcIP == echoIP && p.srcPort == echoPort && p.dstIP == alloc.GuestIPv4 && p.dstPort == srcPort && len(p.payload) > 0
		})
		require.NoError(t, rErr, "expected echoed payload (stderr=%s)", childStderr.String())

		fin := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq+1+uint32(len(payload)), dataPkt.seq+uint32(len(dataPkt.payload)), 0x11, nil)
		_, _ = tapFile.Write(fin)
		return string(dataPkt.payload)
	}

	gotEcho := runGuestTCPEcho(41001, "hello-bowl-c8-kernel-probe")
	require.Equal(t, "hello-bowl-c8-kernel-probe", gotEcho)

	{
		const srcPort = uint16(41002)
		const initSeq = uint32(2000)
		syn := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq, 0, 0x02, nil)
		_, err = tapFile.Write(syn)
		require.NoError(t, err)

		synAck, rErr := readMatchingTCPFrame(tapFile, 5*time.Second, func(p parsedTCPFrame) bool {
			return p.srcIP == echoIP && p.srcPort == echoPort && p.dstPort == srcPort && (p.flags&0x12) == 0x12
		})
		require.NoError(t, rErr)

		ack := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq+1, synAck.seq+1, 0x10, nil)
		_, err = tapFile.Write(ack)
		require.NoError(t, err)

		stratum := []byte(`{"id":1,"method":"mining.subscribe","params":["cpuminer"]}` + "\n")
		psh := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, echoIP, srcPort, echoPort, initSeq+1, synAck.seq+1, 0x18, stratum)
		_, err = tapFile.Write(psh)
		require.NoError(t, err)

		closePkt, rErr := readMatchingTCPFrame(tapFile, 5*time.Second, func(p parsedTCPFrame) bool {
			return p.srcIP == echoIP && p.srcPort == echoPort && p.dstPort == srcPort && (p.flags&0x05) != 0
		})
		require.NoError(t, rErr, "expected FIN or RST on Stratum mining handshake")
		require.Empty(t, closePkt.payload)
	}

	{
		ssrfIP := netip.MustParseAddr("169.254.169.254")
		syn := buildGuestIPv4TCPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, ssrfIP, 41003, 80, 3000, 0, 0x02, nil)
		_, err = tapFile.Write(syn)
		require.NoError(t, err)
		_, rErr := readMatchingTCPFrame(tapFile, 300*time.Millisecond, func(p parsedTCPFrame) bool {
			return p.srcIP == ssrfIP && p.dstPort == 41003
		})
		require.Error(t, rErr, "SSRF SYN to 169.254.169.254:80 must be dropped")
	}

	{
		tunnelWire, qErr := egress.BuildDNSQuery(7001, "a8f9k2m7p4x1q6w3z9b5c8v2n0d4e7r1.tunnel.example.com", egress.DNSTypeA)
		require.NoError(t, qErr)
		udpFrame := buildGuestIPv4UDPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, alloc.GatewayIPv4, 53001, 53, tunnelWire)
		_, err = tapFile.Write(udpFrame)
		require.NoError(t, err)

		udpResp, rErr := readMatchingUDPFrame(tapFile, 5*time.Second, func(p parsedUDPFrame) bool {
			return p.srcIP == alloc.GatewayIPv4 && p.srcPort == 53 && p.dstIP == alloc.GuestIPv4 && p.dstPort == 53001
		})
		require.NoError(t, rErr, "expected BowlDNS REFUSED reply for tunnel query (stderr=%s)", childStderr.String())
		dnsMsg, decErr := egress.ParseDNSMessage(udpResp.payload)
		require.NoError(t, decErr)
		require.Equal(t, uint16(7001), dnsMsg.ID)
		require.Equal(t, egress.DNSRcodeRefused, dnsMsg.Rcode)
	}

	{
		ssrfDNSWire, qErr := egress.BuildDNSQuery(7002, "localhost", egress.DNSTypeA)
		require.NoError(t, qErr)
		udpFrame := buildGuestIPv4UDPFrame(alloc.Slot.GuestMAC, alloc.GatewayMAC, alloc.GuestIPv4, alloc.GatewayIPv4, 53002, 53, ssrfDNSWire)
		_, err = tapFile.Write(udpFrame)
		require.NoError(t, err)

		udpResp, rErr := readMatchingUDPFrame(tapFile, 5*time.Second, func(p parsedUDPFrame) bool {
			return p.srcIP == alloc.GatewayIPv4 && p.srcPort == 53 && p.dstIP == alloc.GuestIPv4 && p.dstPort == 53002
		})
		require.NoError(t, rErr, "expected BowlDNS SSRF-scrubbed REFUSED reply for localhost")
		dnsMsg, decErr := egress.ParseDNSMessage(udpResp.payload)
		require.NoError(t, decErr)
		require.Equal(t, uint16(7002), dnsMsg.ID)
		require.Equal(t, egress.DNSRcodeRefused, dnsMsg.Rcode)
	}

	require.Eventually(t, func() bool {
		stats, sErr := sup.GetDenialStats(ctx, "sb-probe-1")
		if sErr != nil || len(stats) != 1 {
			return false
		}
		return stats[0].Counts[egress.DenialStratumMining] >= 1 &&
			stats[0].Counts[egress.DenialBowlDNSTunnel] >= 1 &&
			stats[0].Counts[egress.DenialSSRF] >= 1
	}, 5*time.Second, 25*time.Millisecond)

	require.NoError(t, syscall.Kill(firstPID, syscall.SIGKILL))
	require.Eventually(t, func() bool {
		return sup.RestartCount() >= 1 && sup.ChildPID() != firstPID && sup.ChildPID() > 0
	}, 10*time.Second, 50*time.Millisecond)

	secondPID := sup.ChildPID()
	verifyChildHardening(secondPID)

	gotAfterRestart := runGuestTCPEcho(41005, "echo-after-supervisor-restart")
	require.Equal(t, "echo-after-supervisor-restart", gotAfterRestart)
}
