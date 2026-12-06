package guestagent

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net/netip"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

type fakeNetBootstrapOps struct {
	ifIndex        int
	lookupErr      error
	lookedUpNames  []string
	sentMessages   [][]byte
	onSend         func(req []byte) error
	resolvPath     string
	resolvContent  []byte
	writeResolvErr error
}

func (f *fakeNetBootstrapOps) LookupInterfaceIndex(name string) (int, error) {
	f.lookedUpNames = append(f.lookedUpNames, name)
	if f.lookupErr != nil {
		return 0, f.lookupErr
	}
	return f.ifIndex, nil
}

func (f *fakeNetBootstrapOps) SendNetlink(req []byte) error {
	cp := append([]byte(nil), req...)
	f.sentMessages = append(f.sentMessages, cp)
	if f.onSend != nil {
		return f.onSend(cp)
	}
	return nil
}

func (f *fakeNetBootstrapOps) WriteResolvConf(path string, content []byte) error {
	if f.writeResolvErr != nil {
		return f.writeResolvErr
	}
	f.resolvPath = path
	f.resolvContent = append([]byte(nil), content...)
	return nil
}

func TestC8Step63_GuestNetBootstrap_AbsentEth0SkipsCleanly(t *testing.T) {
	ops := &fakeNetBootstrapOps{
		lookupErr: ErrInterfaceNotFound,
	}
	configured, err := BootstrapNetwork(NetBootstrapConfig{}, ops)
	require.NoError(t, err)
	require.False(t, configured)
	require.Equal(t, []string{"eth0"}, ops.lookedUpNames)
	require.Empty(t, ops.sentMessages)
	require.Empty(t, ops.resolvPath)
}

func TestC8Step63_GuestNetBootstrap_PresentEth0ConfiguresStaticIPv4IPv6RoutesAndResolvConf(t *testing.T) {
	ops := &fakeNetBootstrapOps{
		ifIndex: 2,
	}
	configured, err := BootstrapNetwork(NetBootstrapConfig{}, ops)
	require.NoError(t, err)
	require.True(t, configured)
	require.Equal(t, []string{"eth0"}, ops.lookedUpNames)
	require.Len(t, ops.sentMessages, 5)

	require.Equal(t, uint16(16), binary.LittleEndian.Uint16(ops.sentMessages[0][4:6]))
	require.Equal(t, uint32(2), binary.LittleEndian.Uint32(ops.sentMessages[0][20:24]))
	require.Equal(t, uint32(1), binary.LittleEndian.Uint32(ops.sentMessages[0][24:28]))

	require.Equal(t, uint16(20), binary.LittleEndian.Uint16(ops.sentMessages[1][4:6]))
	require.Equal(t, uint8(2), ops.sentMessages[1][16])
	require.Equal(t, uint8(30), ops.sentMessages[1][17])
	v4Addr := netip.MustParseAddr("169.254.68.6").As4()
	require.True(t, bytes.Contains(ops.sentMessages[1], v4Addr[:]))

	require.Equal(t, uint16(24), binary.LittleEndian.Uint16(ops.sentMessages[2][4:6]))
	require.Equal(t, uint8(2), ops.sentMessages[2][16])
	require.Equal(t, uint8(0), ops.sentMessages[2][17])
	v4GW := netip.MustParseAddr("169.254.68.5").As4()
	require.True(t, bytes.Contains(ops.sentMessages[2], v4GW[:]))

	require.Equal(t, uint16(20), binary.LittleEndian.Uint16(ops.sentMessages[3][4:6]))
	require.Equal(t, uint8(10), ops.sentMessages[3][16])
	require.Equal(t, uint8(64), ops.sentMessages[3][17])
	v6Addr := netip.MustParseAddr("fd00:b001::2").As16()
	require.True(t, bytes.Contains(ops.sentMessages[3], v6Addr[:]))

	require.Equal(t, uint16(24), binary.LittleEndian.Uint16(ops.sentMessages[4][4:6]))
	require.Equal(t, uint8(10), ops.sentMessages[4][16])
	require.Equal(t, uint8(0), ops.sentMessages[4][17])
	v6GW := netip.MustParseAddr("fd00:b001::1").As16()
	require.True(t, bytes.Contains(ops.sentMessages[4], v6GW[:]))

	require.Equal(t, "/etc/resolv.conf", ops.resolvPath)
	require.Equal(t, "nameserver 169.254.68.5\n", string(ops.resolvContent))
}

func TestC8Step63_GuestNetBootstrap_BestEffortIPv6DisabledAndFailsOnIPv4Error(t *testing.T) {
	opsIPv6Off := &fakeNetBootstrapOps{
		ifIndex: 3,
		onSend: func(req []byte) error {
			if len(req) > 16 && req[16] == 10 {
				return syscall.EAFNOSUPPORT
			}
			return nil
		},
	}
	configured, err := BootstrapNetwork(NetBootstrapConfig{}, opsIPv6Off)
	require.NoError(t, err)
	require.True(t, configured)
	require.Equal(t, "/etc/resolv.conf", opsIPv6Off.resolvPath)
	require.Equal(t, "nameserver 169.254.68.5\n", string(opsIPv6Off.resolvContent))

	ipv4Err := errors.New("ipv4 route failed")
	opsIPv4Fail := &fakeNetBootstrapOps{
		ifIndex: 3,
		onSend: func(req []byte) error {
			if len(req) >= 6 && binary.LittleEndian.Uint16(req[4:6]) == 24 && req[16] == 2 {
				return ipv4Err
			}
			return nil
		},
	}
	configured, err = BootstrapNetwork(NetBootstrapConfig{}, opsIPv4Fail)
	require.ErrorIs(t, err, ipv4Err)
	require.False(t, configured)
	require.Empty(t, opsIPv4Fail.resolvPath)
}

func TestC8Step63_BootstrapPID1InvokesNetworkBootstrapAndHonorsSkipNetwork(t *testing.T) {
	sysOps := newFakeSysOps()
	netOps := &fakeNetBootstrapOps{ifIndex: 2}

	st, err := Bootstrap(BootstrapConfig{
		SkipPseudoFS: true,
		NetOps:       netOps,
	}, sysOps)
	require.NoError(t, err)
	defer func() { _ = st.Close() }()
	require.True(t, st.NetworkConfigured())
	require.Equal(t, "nameserver 169.254.68.5\n", string(netOps.resolvContent))

	skippedNetOps := &fakeNetBootstrapOps{ifIndex: 2}
	stSkipped, err := Bootstrap(BootstrapConfig{
		SkipPseudoFS: true,
		SkipNetwork:  true,
		NetOps:       skippedNetOps,
	}, sysOps)
	require.NoError(t, err)
	defer func() { _ = stSkipped.Close() }()
	require.False(t, stSkipped.NetworkConfigured())
	require.Empty(t, skippedNetOps.lookedUpNames)
}

func TestC8Step63_NetlinkAckParserHandlesSuccessErrnoAndMalformedInput(t *testing.T) {
	okAck := make([]byte, 20)
	binary.LittleEndian.PutUint32(okAck[0:4], 20)
	binary.LittleEndian.PutUint16(okAck[4:6], 2)
	binary.LittleEndian.PutUint32(okAck[16:20], 0)
	code, err := ParseNetlinkAck(okAck)
	require.NoError(t, err)
	require.Equal(t, int32(0), code)

	errAck := make([]byte, 20)
	binary.LittleEndian.PutUint32(errAck[0:4], 20)
	binary.LittleEndian.PutUint16(errAck[4:6], 2)
	negEexist := -int32(17)
	binary.LittleEndian.PutUint32(errAck[16:20], uint32(negEexist))
	code, err = ParseNetlinkAck(errAck)
	require.NoError(t, err)
	require.Equal(t, int32(-17), code)

	_, err = ParseNetlinkAck([]byte{1, 2, 3})
	require.Error(t, err)
}

func TestC8Step63_GetLinkNetlinkMessageAndLinkIndexParser(t *testing.T) {
	req := BuildGetLinkByNameNetlinkMessage("eth0", 7)
	require.GreaterOrEqual(t, len(req), 32)
	require.Equal(t, uint16(18), binary.LittleEndian.Uint16(req[4:6]))
	require.Equal(t, uint32(7), binary.LittleEndian.Uint32(req[8:12]))
	require.True(t, bytes.Contains(req, []byte("eth0\x00")))

	resp := make([]byte, 32)
	binary.LittleEndian.PutUint32(resp[0:4], 32)
	binary.LittleEndian.PutUint16(resp[4:6], 16)
	binary.LittleEndian.PutUint32(resp[20:24], 5)
	idx, errCode, err := ParseNetlinkLinkIndex(resp)
	require.NoError(t, err)
	require.Zero(t, errCode)
	require.Equal(t, 5, idx)

	enodevResp := make([]byte, 20)
	binary.LittleEndian.PutUint32(enodevResp[0:4], 20)
	binary.LittleEndian.PutUint16(enodevResp[4:6], 2)
	negEnodev := -int32(19)
	binary.LittleEndian.PutUint32(enodevResp[16:20], uint32(negEnodev))
	idx, errCode, err = ParseNetlinkLinkIndex(enodevResp)
	require.NoError(t, err)
	require.Zero(t, idx)
	require.Equal(t, int32(-19), errCode)
}
