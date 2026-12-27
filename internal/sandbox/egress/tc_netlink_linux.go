//go:build linux

package egress

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/starsrc/bowl/internal/sandbox/egress/bpf"
	"golang.org/x/sys/unix"
)

const (
	tcHClsact        uint32 = 0xFFFFFFF1
	tcHClsactHandle  uint32 = 0xFFFF0000
	tcHMinIngress    uint32 = 0xFFF2
	tcHClsactIngress uint32 = tcHClsactHandle | tcHMinIngress

	tcaBPFFD        uint16 = 6
	tcaBPFName      uint16 = 7
	tcaBPFFlags     uint16 = 8
	tcaBPFActDirect uint32 = 1 << 0
	ethPAll         uint16 = 0x0003
	clsactBPFHandle uint32 = 1
	clsactBPFPrio   uint32 = 1

	tcMsgLen = 20
)

type tcNetlinkRequest struct {
	msgType uint16
	flags   uint16
	seq     uint32
	ifindex int
	handle  uint32
	parent  uint32
	info    uint32
	attrs   []byte
}

func attachClsactBPF(ifindex, progFD int) error {
	nlFD, err := openNetlinkRouteSocket()
	if err != nil {
		return err
	}
	defer unix.Close(nlFD)

	qdiscMsg := buildTCNetlinkMsg(tcNetlinkRequest{
		msgType: unix.RTM_NEWQDISC,
		flags:   unix.NLM_F_REQUEST | unix.NLM_F_ACK | unix.NLM_F_EXCL | unix.NLM_F_CREATE,
		seq:     1,
		ifindex: ifindex,
		handle:  tcHClsactHandle,
		parent:  tcHClsact,
		attrs:   encodeNLAttrString(unix.TCA_KIND, "clsact"),
	})
	if err := sendNetlinkAndWaitAck(nlFD, qdiscMsg); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("add clsact qdisc: %w", err)
	}

	var opts []byte
	opts = append(opts, encodeNLAttrU32(tcaBPFFD, uint32(progFD))...)
	opts = append(opts, encodeNLAttrString(tcaBPFName, bpf.ProgramName)...)
	opts = append(opts, encodeNLAttrU32(tcaBPFFlags, tcaBPFActDirect)...)

	var attrs []byte
	attrs = append(attrs, encodeNLAttrString(unix.TCA_KIND, "bpf")...)
	attrs = append(attrs, encodeNLAttr(unix.TCA_OPTIONS|unix.NLA_F_NESTED, opts)...)

	info := (clsactBPFPrio << 16) | uint32(htons(ethPAll))
	filterMsg := buildTCNetlinkMsg(tcNetlinkRequest{
		msgType: unix.RTM_NEWTFILTER,
		flags:   unix.NLM_F_REQUEST | unix.NLM_F_ACK | unix.NLM_F_CREATE | unix.NLM_F_REPLACE,
		seq:     2,
		ifindex: ifindex,
		handle:  clsactBPFHandle,
		parent:  tcHClsactIngress,
		info:    info,
		attrs:   attrs,
	})
	if err := sendNetlinkAndWaitAck(nlFD, filterMsg); err != nil {
		return fmt.Errorf("add clsact bpf filter: %w", err)
	}
	return nil
}

func detachClsact(ifindex int) error {
	nlFD, err := openNetlinkRouteSocket()
	if err != nil {
		return err
	}
	defer unix.Close(nlFD)

	msg := buildTCNetlinkMsg(tcNetlinkRequest{
		msgType: unix.RTM_DELQDISC,
		flags:   unix.NLM_F_REQUEST | unix.NLM_F_ACK,
		seq:     1,
		ifindex: ifindex,
		handle:  tcHClsactHandle,
		parent:  tcHClsact,
		attrs:   encodeNLAttrString(unix.TCA_KIND, "clsact"),
	})
	if err := sendNetlinkAndWaitAck(nlFD, msg); err != nil &&
		!errors.Is(err, unix.ENOENT) &&
		!errors.Is(err, unix.ENODEV) &&
		!errors.Is(err, unix.EINVAL) {
		return fmt.Errorf("delete clsact qdisc: %w", err)
	}
	return nil
}

func openNetlinkRouteSocket() (int, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.NETLINK_ROUTE)
	if err != nil {
		return -1, fmt.Errorf("open netlink route socket: %w", err)
	}
	if err := unix.Bind(fd, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("bind netlink route socket: %w", err)
	}
	return fd, nil
}

func buildTCNetlinkMsg(req tcNetlinkRequest) []byte {
	const hdrLen = unix.SizeofNlMsghdr + tcMsgLen
	totalLen := hdrLen + len(req.attrs)
	buf := make([]byte, totalLen)
	bo := binary.NativeEndian

	bo.PutUint32(buf[0:4], uint32(totalLen))
	bo.PutUint16(buf[4:6], req.msgType)
	bo.PutUint16(buf[6:8], req.flags)
	bo.PutUint32(buf[8:12], req.seq)
	bo.PutUint32(buf[12:16], 0)

	buf[unix.SizeofNlMsghdr] = unix.AF_UNSPEC
	bo.PutUint32(buf[20:24], uint32(int32(req.ifindex)))
	bo.PutUint32(buf[24:28], req.handle)
	bo.PutUint32(buf[28:32], req.parent)
	bo.PutUint32(buf[32:36], req.info)

	copy(buf[hdrLen:], req.attrs)
	return buf
}

func encodeNLAttr(attrType uint16, payload []byte) []byte {
	rawLen := unix.SizeofNlAttr + len(payload)
	paddedLen := (rawLen + 3) &^ 3
	buf := make([]byte, paddedLen)
	bo := binary.NativeEndian
	bo.PutUint16(buf[0:2], uint16(rawLen))
	bo.PutUint16(buf[2:4], attrType)
	copy(buf[unix.SizeofNlAttr:], payload)
	return buf
}

func encodeNLAttrString(attrType uint16, s string) []byte {
	payload := append([]byte(s), 0)
	return encodeNLAttr(attrType, payload)
}

func encodeNLAttrU32(attrType uint16, v uint32) []byte {
	var b [4]byte
	binary.NativeEndian.PutUint32(b[:], v)
	return encodeNLAttr(attrType, b[:])
}

func htons(v uint16) uint16 {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	return binary.NativeEndian.Uint16(b[:])
}

func sendNetlinkAndWaitAck(fd int, msg []byte) error {
	return sendNetlinkAndWaitAckOps(
		fd,
		msg,
		func(fd int, p []byte) error {
			return unix.Sendto(fd, p, 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK})
		},
		func(fd int, p []byte) (int, error) {
			n, _, err := unix.Recvfrom(fd, p, 0)
			return n, err
		},
	)
}

func sendNetlinkAndWaitAckOps(
	fd int,
	msg []byte,
	sendFn func(int, []byte) error,
	recvFn func(int, []byte) (int, error),
) error {
	for {
		err := sendFn(fd, msg)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	var resp [4096]byte
	var n int
	for {
		var err error
		n, err = recvFn(fd, resp[:])
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		break
	}
	if n < unix.SizeofNlMsgerr {
		return fmt.Errorf("short netlink response (%d bytes)", n)
	}
	bo := binary.NativeEndian
	msgType := bo.Uint16(resp[4:6])
	if msgType != unix.NLMSG_ERROR {
		return fmt.Errorf("unexpected netlink response type %d", msgType)
	}
	errCode := int32(bo.Uint32(resp[unix.SizeofNlMsghdr:unix.SizeofNlMsgerr]))
	if errCode == 0 {
		return nil
	}
	if errCode < 0 {
		return unix.Errno(-errCode)
	}
	return unix.Errno(errCode)
}
