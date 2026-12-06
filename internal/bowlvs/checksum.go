package bowlvs

import (
	"bytes"
	"encoding/binary"
)

func foldChecksum(sum uint32) uint16 {
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func accumulateBytes(sum uint32, b []byte) uint32 {
	n := len(b)
	for i := 0; i+1 < n; i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	if n%2 == 1 {
		sum += uint32(b[n-1]) << 8
	}
	return sum
}

func IPv4HeaderChecksum(hdr []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(hdr); i += 2 {
		if i == 10 {
			continue
		}
		sum += uint32(binary.BigEndian.Uint16(hdr[i : i+2]))
	}
	return foldChecksum(sum)
}

func TransportChecksumV4(src, dst [4]byte, proto uint8, payload []byte) uint16 {
	var sum uint32
	sum = accumulateBytes(sum, src[:])
	sum = accumulateBytes(sum, dst[:])
	sum += uint32(proto)
	sum += uint32(len(payload))
	sum = accumulateBytes(sum, payload)
	return foldChecksum(sum)
}

func TransportChecksumV6(src, dst [16]byte, nextHdr uint8, payload []byte) uint16 {
	var sum uint32
	sum = accumulateBytes(sum, src[:])
	sum = accumulateBytes(sum, dst[:])
	sum += uint32(len(payload))
	sum += uint32(nextHdr)
	sum = accumulateBytes(sum, payload)
	return foldChecksum(sum)
}

func UpdateChecksum16(oldSum, oldVal, newVal uint16) uint16 {
	sum := uint32(^oldSum) + uint32(^oldVal) + uint32(newVal)
	return foldChecksum(sum)
}

func UpdateChecksum32(oldSum uint16, oldVal, newVal uint32) uint16 {
	s := UpdateChecksum16(oldSum, uint16(oldVal>>16), uint16(newVal>>16))
	return UpdateChecksum16(s, uint16(oldVal&0xffff), uint16(newVal&0xffff))
}

func UpdateChecksum128(oldSum uint16, oldAddr, newAddr [16]byte) uint16 {
	s := oldSum
	for i := 0; i < 16; i += 4 {
		ov := binary.BigEndian.Uint32(oldAddr[i : i+4])
		nv := binary.BigEndian.Uint32(newAddr[i : i+4])
		s = UpdateChecksum32(s, ov, nv)
	}
	return s
}

func SynthesizeARPReply(req []byte, tap TapConfig, proxy ProxyConfig) ([]byte, bool) {
	if len(req) < 42 {
		return nil, false
	}
	if binary.BigEndian.Uint16(req[12:14]) != 0x0806 {
		return nil, false
	}
	if !bytes.Equal(req[6:12], tap.GuestMAC[:]) {
		return nil, false
	}
	if binary.BigEndian.Uint16(req[14:16]) != 1 ||
		binary.BigEndian.Uint16(req[16:18]) != 0x0800 ||
		req[18] != 6 || req[19] != 4 ||
		binary.BigEndian.Uint16(req[20:22]) != 1 {
		return nil, false
	}
	if !bytes.Equal(req[22:28], tap.GuestMAC[:]) ||
		!bytes.Equal(req[28:32], tap.GuestIPv4[:]) ||
		!bytes.Equal(req[38:42], proxy.GatewayIPv4[:]) {
		return nil, false
	}

	reply := make([]byte, 42)
	copy(reply[0:6], tap.GuestMAC[:])
	copy(reply[6:12], proxy.GatewayMAC[:])
	binary.BigEndian.PutUint16(reply[12:14], 0x0806)
	binary.BigEndian.PutUint16(reply[14:16], 1)
	binary.BigEndian.PutUint16(reply[16:18], 0x0800)
	reply[18] = 6
	reply[19] = 4
	binary.BigEndian.PutUint16(reply[20:22], 2)
	copy(reply[22:28], proxy.GatewayMAC[:])
	copy(reply[28:32], proxy.GatewayIPv4[:])
	copy(reply[32:38], tap.GuestMAC[:])
	copy(reply[38:42], tap.GuestIPv4[:])
	return reply, true
}

func SynthesizeNDPNA(req []byte, tap TapConfig, proxy ProxyConfig) ([]byte, bool) {
	if len(req) < 78 {
		return nil, false
	}
	if binary.BigEndian.Uint16(req[12:14]) != 0x86DD {
		return nil, false
	}
	if !bytes.Equal(req[6:12], tap.GuestMAC[:]) {
		return nil, false
	}
	if req[14]>>4 != 6 || req[20] != 58 {
		return nil, false
	}
	if req[54] != 135 || req[55] != 0 {
		return nil, false
	}

	var target [16]byte
	copy(target[:], req[62:78])
	if target != proxy.GatewayIPv6LL && target != proxy.GatewayIPv6ULA {
		return nil, false
	}

	var guestSrc [16]byte
	copy(guestSrc[:], req[22:38])
	if guestSrc != tap.GuestIPv6 {
		return nil, false
	}

	reply := make([]byte, 86)
	copy(reply[0:6], tap.GuestMAC[:])
	copy(reply[6:12], proxy.GatewayMAC[:])
	binary.BigEndian.PutUint16(reply[12:14], 0x86DD)
	reply[14] = 0x60
	binary.BigEndian.PutUint16(reply[18:20], 32)
	reply[20] = 58
	reply[21] = 255
	copy(reply[22:38], target[:])
	copy(reply[38:54], guestSrc[:])
	reply[54] = 136
	reply[55] = 0
	binary.BigEndian.PutUint32(reply[58:62], 0xE0000000)
	copy(reply[62:78], target[:])
	reply[78] = 2
	reply[79] = 1
	copy(reply[80:86], proxy.GatewayMAC[:])
	csum := TransportChecksumV6(target, guestSrc, 58, reply[54:86])
	binary.BigEndian.PutUint16(reply[56:58], csum)
	return reply, true
}

func TokenBucketAllow(state RateState, nowNS, pktLen, rateBPS uint64) (RateState, bool) {
	if rateBPS == 0 {
		return state, true
	}
	burst := max(rateBPS, uint64(131072))
	if state.LastNS == 0 {
		state.LastNS = nowNS
		state.Tokens = burst
	} else if nowNS > state.LastNS {
		elapsed := nowNS - state.LastNS
		added := (elapsed * rateBPS) / 1_000_000_000
		if added > 0 {
			state.Tokens = min(state.Tokens+added, burst)
			state.LastNS = nowNS
		}
	}
	if state.Tokens < pktLen {
		return state, false
	}
	state.Tokens -= pktLen
	return state, true
}

func ComputeEDTTimestamp(state RateState, nowNS, pktLen, rateBPS, maxHorizonNS uint64) (RateState, uint64, bool) {
	if rateBPS == 0 {
		return state, nowNS, true
	}
	delayNS := (pktLen * 1_000_000_000) / rateBPS
	if delayNS == 0 && pktLen > 0 {
		delayNS = 1
	}
	base := max(nowNS, state.LastEDTNsec)
	nextTS := base + delayNS
	if maxHorizonNS > 0 && nextTS > nowNS+maxHorizonNS {
		return state, 0, false
	}
	state.LastEDTNsec = nextTS
	return state, nextTS, true
}
