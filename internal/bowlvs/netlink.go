package bowlvs

import (
	"encoding/binary"
	"errors"
	"net/netip"
)

const (
	AFUnspec = uint8(0)
	AFInet   = uint8(2)
	AFInet6  = uint8(10)

	NLMsgError = uint16(0x2)

	NLMFRequest = uint16(0x1)
	NLMFAck     = uint16(0x4)
	NLMFExcl    = uint16(0x200)
	NLMFCreate  = uint16(0x400)
	NLMFReplace = uint16(0x100)

	RTMNewLink  = uint16(16)
	RTMDelLink  = uint16(17)
	RTMNewAddr  = uint16(20)
	RTMNewRoute = uint16(24)
	RTMDelRoute = uint16(25)
	RTMNewNeigh = uint16(28)
	RTMNewRule  = uint16(32)
	RTMNewQdisc = uint16(36)

	PolicyRouteTableID = uint32(100)
	PolicyRulePriority = uint32(32768)

	IFFUp = uint32(0x1)

	IFLAAddress = uint16(1)
	IFLAIfName  = uint16(3)
	IFALocal    = uint16(2)
	IFAAddress  = uint16(1)

	NDADst       = uint16(1)
	NDALLAddr    = uint16(2)
	NUDPermanent = uint16(0x80)

	TCAKind = uint16(1)
	TCHRoot = uint32(0xffffffff)

	RTNUnicast    = uint8(1)
	RTNLocal      = uint8(2)
	RTProtBoot    = uint8(3)
	RTScopeLink   = uint8(253)
	RTScopeHost   = uint8(254)
	RTTableUnspec = uint8(0)
	RTTableMain   = uint8(254)

	RTADst   = uint16(1)
	RTAOif   = uint16(4)
	RTATable = uint16(15)

	FRAPriority    = uint16(6)
	FRATable       = uint16(15)
	FRAActionToTbl = uint8(1)
)

func nlAlign4(n int) int {
	return (n + 3) &^ 3
}

func appendNLA(buf []byte, attrType uint16, payload []byte) []byte {
	attrLen := 4 + len(payload)
	alignedLen := nlAlign4(attrLen)
	start := len(buf)
	buf = append(buf, make([]byte, alignedLen)...)
	binary.LittleEndian.PutUint16(buf[start:start+2], uint16(attrLen))
	binary.LittleEndian.PutUint16(buf[start+2:start+4], attrType)
	copy(buf[start+4:start+4+len(payload)], payload)
	return buf
}

func finalizeNLMsg(msgType, flags uint16, seq uint32, body []byte) []byte {
	totalLen := nlAlign4(16 + len(body))
	msg := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(msg[0:4], uint32(totalLen))
	binary.LittleEndian.PutUint16(msg[4:6], msgType)
	binary.LittleEndian.PutUint16(msg[6:8], flags)
	binary.LittleEndian.PutUint32(msg[8:12], seq)
	binary.LittleEndian.PutUint32(msg[12:16], 0)
	copy(msg[16:16+len(body)], body)
	return msg
}

func BuildLinkUpMessage(ifIndex int32, seq uint32) []byte {
	body := make([]byte, 16)
	body[0] = AFUnspec
	binary.LittleEndian.PutUint32(body[4:8], uint32(ifIndex))
	binary.LittleEndian.PutUint32(body[8:12], IFFUp)
	binary.LittleEndian.PutUint32(body[12:16], IFFUp)
	return finalizeNLMsg(RTMNewLink, NLMFRequest|NLMFAck, seq, body)
}

func BuildSetLinkMACMessage(ifIndex int32, mac [6]byte, seq uint32) []byte {
	body := make([]byte, 16)
	body[0] = AFUnspec
	binary.LittleEndian.PutUint32(body[4:8], uint32(ifIndex))
	body = appendNLA(body, IFLAAddress, mac[:])
	return finalizeNLMsg(RTMNewLink, NLMFRequest|NLMFAck, seq, body)
}

func BuildPermanentNeighborMessage(ifIndex int32, dst netip.Addr, mac [6]byte, seq uint32) []byte {
	body := make([]byte, 12)
	var raw []byte
	if dst.Is4() {
		body[0] = AFInet
		a4 := dst.As4()
		raw = a4[:]
	} else {
		body[0] = AFInet6
		a16 := dst.As16()
		raw = a16[:]
	}
	binary.LittleEndian.PutUint32(body[4:8], uint32(ifIndex))
	binary.LittleEndian.PutUint16(body[8:10], NUDPermanent)
	body = appendNLA(body, NDADst, raw)
	body = appendNLA(body, NDALLAddr, mac[:])
	return finalizeNLMsg(RTMNewNeigh, NLMFRequest|NLMFAck|NLMFCreate|NLMFReplace, seq, body)
}

func BuildDelLinkByNameMessage(ifName string, seq uint32) []byte {
	body := make([]byte, 16)
	body[0] = AFUnspec
	nameBytes := append([]byte(ifName), 0)
	body = appendNLA(body, IFLAIfName, nameBytes)
	return finalizeNLMsg(RTMDelLink, NLMFRequest|NLMFAck, seq, body)
}

func BuildFQRootQdiscMessage(ifIndex int32, seq uint32) []byte {
	body := make([]byte, 20)
	body[0] = AFUnspec
	binary.LittleEndian.PutUint32(body[4:8], uint32(ifIndex))
	binary.LittleEndian.PutUint32(body[8:12], 0)
	binary.LittleEndian.PutUint32(body[12:16], TCHRoot)
	binary.LittleEndian.PutUint32(body[16:20], 0)
	body = appendNLA(body, TCAKind, []byte("fq\x00"))
	return finalizeNLMsg(RTMNewQdisc, NLMFRequest|NLMFAck|NLMFCreate|NLMFReplace, seq, body)
}

func BuildAddAddrMessage(ifIndex uint32, prefix netip.Prefix, seq uint32) []byte {
	body := make([]byte, 8)
	var raw []byte
	if prefix.Addr().Is4() {
		body[0] = AFInet
		a4 := prefix.Addr().As4()
		raw = a4[:]
	} else {
		body[0] = AFInet6
		a16 := prefix.Addr().As16()
		raw = a16[:]
	}
	body[1] = uint8(prefix.Bits())
	body[2] = 0
	body[3] = RTScopeHost
	binary.LittleEndian.PutUint32(body[4:8], ifIndex)
	body = appendNLA(body, IFALocal, raw)
	body = appendNLA(body, IFAAddress, raw)
	return finalizeNLMsg(RTMNewAddr, NLMFRequest|NLMFAck|NLMFCreate|NLMFReplace, seq, body)
}

func BuildLocalDefaultRouteMessage(family uint8, oifIndex, tableID, seq uint32) []byte {
	body := make([]byte, 12)
	body[0] = family
	body[1] = 0
	body[2] = 0
	body[3] = 0
	body[4] = RTTableUnspec
	body[5] = RTProtBoot
	body[6] = RTScopeHost
	body[7] = RTNLocal

	var u32Buf [4]byte
	binary.LittleEndian.PutUint32(u32Buf[:], tableID)
	body = appendNLA(body, RTATable, u32Buf[:])
	binary.LittleEndian.PutUint32(u32Buf[:], oifIndex)
	body = appendNLA(body, RTAOif, u32Buf[:])

	return finalizeNLMsg(RTMNewRoute, NLMFRequest|NLMFAck|NLMFCreate|NLMFReplace, seq, body)
}

func buildHostRouteMessage(msgType, flags uint16, dst netip.Addr, oifIndex, seq uint32) []byte {
	body := make([]byte, 12)
	var raw []byte
	if dst.Is4() {
		body[0] = AFInet
		body[1] = 32
		a4 := dst.As4()
		raw = a4[:]
	} else {
		body[0] = AFInet6
		body[1] = 128
		a16 := dst.As16()
		raw = a16[:]
	}
	body[4] = RTTableMain
	body[5] = RTProtBoot
	body[6] = RTScopeLink
	body[7] = RTNUnicast

	body = appendNLA(body, RTADst, raw)
	var u32Buf [4]byte
	binary.LittleEndian.PutUint32(u32Buf[:], oifIndex)
	body = appendNLA(body, RTAOif, u32Buf[:])

	return finalizeNLMsg(msgType, flags, seq, body)
}

func BuildHostRouteMessage(dst netip.Addr, oifIndex, seq uint32) []byte {
	return buildHostRouteMessage(RTMNewRoute, NLMFRequest|NLMFAck|NLMFCreate|NLMFReplace, dst, oifIndex, seq)
}

func BuildDelHostRouteMessage(dst netip.Addr, oifIndex, seq uint32) []byte {
	return buildHostRouteMessage(RTMDelRoute, NLMFRequest|NLMFAck, dst, oifIndex, seq)
}

func BuildPolicyRuleMessage(family uint8, priority, tableID, seq uint32) []byte {
	body := make([]byte, 12)
	body[0] = family
	body[1] = 0
	body[2] = 0
	body[3] = 0
	body[4] = RTTableUnspec
	body[5] = 0
	body[6] = 0
	body[7] = FRAActionToTbl

	var u32Buf [4]byte
	binary.LittleEndian.PutUint32(u32Buf[:], priority)
	body = appendNLA(body, FRAPriority, u32Buf[:])
	binary.LittleEndian.PutUint32(u32Buf[:], tableID)
	body = appendNLA(body, FRATable, u32Buf[:])

	return finalizeNLMsg(RTMNewRule, NLMFRequest|NLMFAck|NLMFCreate|NLMFExcl, seq, body)
}

func ParseNetlinkAck(resp []byte) (int32, error) {
	if len(resp) < 20 {
		return 0, errors.New("bowlvs: short netlink response")
	}
	msgLen := binary.LittleEndian.Uint32(resp[0:4])
	if int(msgLen) > len(resp) || msgLen < 20 {
		return 0, errors.New("bowlvs: truncated netlink message")
	}
	msgType := binary.LittleEndian.Uint16(resp[4:6])
	if msgType != NLMsgError {
		return 0, errors.New("bowlvs: expected NLMSG_ERROR ack")
	}
	code := int32(binary.LittleEndian.Uint32(resp[16:20]))
	return code, nil
}
