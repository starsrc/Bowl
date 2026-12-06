package bowlvs_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/bowlvs"
)

func TestC8Step57_IPAM_FIFOCooldownImmediateReleaseDoubleReleaseAndRecovery(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	ipam, err := bowlvs.NewIPAM(bowlvs.IPAMConfig{
		IPv4CIDR: "100.64.0.0/29",
		IPv6CIDR: "fd00:b001:64::/64",
		Cooldown: 5 * time.Second,
		Now:      func() time.Time { return now },
	})
	require.NoError(t, err)
	require.Equal(t, netip.MustParseAddr("100.64.0.1"), ipam.DNSListenerIPv4())
	require.Equal(t, netip.MustParseAddr("fd00:b001:64::1"), ipam.DNSListenerIPv6())
	require.Equal(t, 5, ipam.Capacity())

	slots := make([]bowlvs.Slot, 0, 5)
	for i := range 5 {
		s, aErr := ipam.Allocate()
		require.NoError(t, aErr, "slot %d", i)
		slots = append(slots, s)
	}
	require.Equal(t, netip.MustParseAddr("100.64.0.2"), slots[0].NATIPv4)
	require.Equal(t, netip.MustParseAddr("fd00:b001:64::2"), slots[0].NATIPv6)
	require.Equal(t, netip.MustParseAddr("100.64.0.6"), slots[4].NATIPv4)
	require.Equal(t, byte(0x02), slots[0].GuestMAC[0]&0x02)
	require.Zero(t, slots[0].GuestMAC[0]&0x01)

	_, err = ipam.Allocate()
	require.ErrorIs(t, err, bowlvs.ErrIPAMExhausted)

	ipam.Release(slots[1])
	ipam.Release(slots[1])
	ipam.Release(bowlvs.Slot{Index: 999})

	now = now.Add(1 * time.Second)
	ipam.Release(slots[0])

	now = now.Add(3 * time.Second)
	_, err = ipam.Allocate()
	require.ErrorIs(t, err, bowlvs.ErrIPAMExhausted)

	now = now.Add(1 * time.Second)
	reused1, err := ipam.Allocate()
	require.NoError(t, err)
	require.Equal(t, slots[1].NATIPv4, reused1.NATIPv4)

	_, err = ipam.Allocate()
	require.ErrorIs(t, err, bowlvs.ErrIPAMExhausted)

	now = now.Add(1 * time.Second)
	reused2, err := ipam.Allocate()
	require.NoError(t, err)
	require.Equal(t, slots[0].NATIPv4, reused2.NATIPv4)

	ipam.ReleaseImmediately(slots[2])
	reused3, err := ipam.Allocate()
	require.NoError(t, err)
	require.Equal(t, slots[2].NATIPv4, reused3.NATIPv4)

	ipam.Release(slots[3])
	ipam.ReleaseImmediately(slots[3])
	reused4, err := ipam.Allocate()
	require.NoError(t, err)
	require.Equal(t, slots[3].NATIPv4, reused4.NATIPv4)
}

func TestC8Step57_IPAM_RestoreStartupRecoveryAndValidation(t *testing.T) {
	ipam, err := bowlvs.NewIPAM(bowlvs.IPAMConfig{
		IPv4CIDR: "100.64.0.0/29",
		IPv6CIDR: "fd00:b001:64::/64",
		Cooldown: 5 * time.Second,
	})
	require.NoError(t, err)

	restored, err := ipam.SlotForIndex(2)
	require.NoError(t, err)
	require.NoError(t, ipam.Restore(restored))
	require.ErrorIs(t, ipam.Restore(restored), bowlvs.ErrSlotConflict)

	require.ErrorIs(t, ipam.Restore(bowlvs.Slot{
		Index:   1,
		NATIPv4: netip.MustParseAddr("100.64.0.1"),
		NATIPv6: netip.MustParseAddr("fd00:b001:64::1"),
	}), bowlvs.ErrInvalidSlot)
	require.ErrorIs(t, ipam.Restore(bowlvs.Slot{
		Index:   7,
		NATIPv4: netip.MustParseAddr("100.64.0.7"),
		NATIPv6: netip.MustParseAddr("fd00:b001:64::7"),
	}), bowlvs.ErrInvalidSlot)

	firstAlloc, err := ipam.Allocate()
	require.NoError(t, err)
	require.Equal(t, netip.MustParseAddr("100.64.0.3"), firstAlloc.NATIPv4)
}

func TestC8Step57_NetNSWorker_SerializesTasksHonorsContextAndClosesCleanly(t *testing.T) {
	var initCalled atomic.Int32
	worker, err := bowlvs.NewNetNSWorkerWithInit("bowl-data-test", func() error {
		initCalled.Add(1)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), initCalled.Load())

	var inFlight atomic.Int32
	var maxConcurrent atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			runErr := worker.Do(context.Background(), func() error {
				cur := inFlight.Add(1)
				for {
					prev := maxConcurrent.Load()
					if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				inFlight.Add(-1)
				return nil
			})
			require.NoError(t, runErr)
		})
	}
	wg.Wait()
	require.Equal(t, int32(1), maxConcurrent.Load())

	sentinel := errors.New("boom")
	require.ErrorIs(t, worker.Do(context.Background(), func() error { return sentinel }), sentinel)

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, worker.Do(canceledCtx, func() error { return nil }), context.Canceled)

	require.NoError(t, worker.Close())
	require.NoError(t, worker.Close())
	require.ErrorIs(t, worker.Do(context.Background(), func() error { return nil }), bowlvs.ErrWorkerClosed)
}

func TestC8Step57_NetlinkEncoders_ValidMessagesAndAckParsing(t *testing.T) {
	upMsg := bowlvs.BuildLinkUpMessage(7, 1)
	require.Equal(t, bowlvs.RTMNewLink, binary.LittleEndian.Uint16(upMsg[4:6]))
	require.Equal(t, uint32(len(upMsg)), binary.LittleEndian.Uint32(upMsg[0:4]))
	require.Zero(t, len(upMsg)%4)

	delMsg := bowlvs.BuildDelLinkByNameMessage("bowl-tap-1", 2)
	require.Equal(t, bowlvs.RTMDelLink, binary.LittleEndian.Uint16(delMsg[4:6]))
	require.Contains(t, string(delMsg), "bowl-tap-1")
	require.Zero(t, len(delMsg)%4)

	fqMsg := bowlvs.BuildFQRootQdiscMessage(7, 3)
	require.Equal(t, bowlvs.RTMNewQdisc, binary.LittleEndian.Uint16(fqMsg[4:6]))
	require.Contains(t, string(fqMsg), "fq\x00")
	require.Zero(t, len(fqMsg)%4)

	addr4Msg := bowlvs.BuildAddAddrMessage(1, netip.MustParsePrefix("100.64.0.1/32"), 4)
	require.Equal(t, bowlvs.RTMNewAddr, binary.LittleEndian.Uint16(addr4Msg[4:6]))
	require.Zero(t, len(addr4Msg)%4)

	addr6Msg := bowlvs.BuildAddAddrMessage(1, netip.MustParsePrefix("fd00:b001:64::1/128"), 5)
	require.Equal(t, bowlvs.RTMNewAddr, binary.LittleEndian.Uint16(addr6Msg[4:6]))
	require.Zero(t, len(addr6Msg)%4)

	route4Msg := bowlvs.BuildLocalDefaultRouteMessage(bowlvs.AFInet, 1, 100, 6)
	require.Equal(t, bowlvs.RTMNewRoute, binary.LittleEndian.Uint16(route4Msg[4:6]))
	require.Zero(t, len(route4Msg)%4)

	route6Msg := bowlvs.BuildLocalDefaultRouteMessage(bowlvs.AFInet6, 1, 100, 7)
	require.Equal(t, bowlvs.RTMNewRoute, binary.LittleEndian.Uint16(route6Msg[4:6]))
	require.Zero(t, len(route6Msg)%4)

	rule4Msg := bowlvs.BuildPolicyRuleMessage(bowlvs.AFInet, bowlvs.PolicyRulePriority, 100, 8)
	require.Equal(t, bowlvs.RTMNewRule, binary.LittleEndian.Uint16(rule4Msg[4:6]))
	require.Greater(t, bowlvs.PolicyRulePriority, uint32(32766))
	require.Zero(t, len(rule4Msg)%4)

	hostRoute4 := bowlvs.BuildHostRouteMessage(netip.MustParseAddr("100.64.0.2"), 7, 9)
	require.Equal(t, bowlvs.RTMNewRoute, binary.LittleEndian.Uint16(hostRoute4[4:6]))
	require.Equal(t, bowlvs.AFInet, hostRoute4[16])
	require.Equal(t, uint8(32), hostRoute4[17])
	require.Equal(t, bowlvs.RTTableMain, hostRoute4[20])
	require.Equal(t, bowlvs.RTNUnicast, hostRoute4[23])
	require.Zero(t, len(hostRoute4)%4)

	hostRoute6 := bowlvs.BuildHostRouteMessage(netip.MustParseAddr("fd00:b001:64::2"), 7, 10)
	require.Equal(t, bowlvs.RTMNewRoute, binary.LittleEndian.Uint16(hostRoute6[4:6]))
	require.Equal(t, bowlvs.AFInet6, hostRoute6[16])
	require.Equal(t, uint8(128), hostRoute6[17])
	require.Equal(t, bowlvs.RTTableMain, hostRoute6[20])
	require.Equal(t, bowlvs.RTNUnicast, hostRoute6[23])
	require.Zero(t, len(hostRoute6)%4)

	delRoute4 := bowlvs.BuildDelHostRouteMessage(netip.MustParseAddr("100.64.0.2"), 7, 11)
	require.Equal(t, bowlvs.RTMDelRoute, binary.LittleEndian.Uint16(delRoute4[4:6]))
	require.Zero(t, len(delRoute4)%4)

	setMAC := bowlvs.BuildSetLinkMACMessage(7, bowlvs.DefaultGatewayMAC(), 12)
	require.Equal(t, bowlvs.RTMNewLink, binary.LittleEndian.Uint16(setMAC[4:6]))
	require.Zero(t, len(setMAC)%4)

	neigh4 := bowlvs.BuildPermanentNeighborMessage(7, netip.MustParseAddr("100.64.0.2"), [6]byte{0x02, 0xb0, 0, 0, 0, 2}, 13)
	require.Equal(t, bowlvs.RTMNewNeigh, binary.LittleEndian.Uint16(neigh4[4:6]))
	require.Equal(t, bowlvs.AFInet, neigh4[16])
	require.Equal(t, bowlvs.NUDPermanent, binary.LittleEndian.Uint16(neigh4[24:26]))
	require.Zero(t, len(neigh4)%4)

	neigh6 := bowlvs.BuildPermanentNeighborMessage(7, netip.MustParseAddr("fd00:b001:64::2"), [6]byte{0x02, 0xb0, 0, 0, 0, 2}, 14)
	require.Equal(t, bowlvs.RTMNewNeigh, binary.LittleEndian.Uint16(neigh6[4:6]))
	require.Equal(t, bowlvs.AFInet6, neigh6[16])
	require.Equal(t, bowlvs.NUDPermanent, binary.LittleEndian.Uint16(neigh6[24:26]))
	require.Zero(t, len(neigh6)%4)

	ackOK := make([]byte, 36)
	binary.LittleEndian.PutUint32(ackOK[0:4], 36)
	binary.LittleEndian.PutUint16(ackOK[4:6], bowlvs.NLMsgError)
	binary.LittleEndian.PutUint32(ackOK[16:20], 0)
	errno, err := bowlvs.ParseNetlinkAck(ackOK)
	require.NoError(t, err)
	require.Equal(t, int32(0), errno)

	ackErr := make([]byte, 36)
	binary.LittleEndian.PutUint32(ackErr[0:4], 36)
	binary.LittleEndian.PutUint16(ackErr[4:6], bowlvs.NLMsgError)
	enoent := int32(-2)
	binary.LittleEndian.PutUint32(ackErr[16:20], uint32(enoent))
	errno, err = bowlvs.ParseNetlinkAck(ackErr)
	require.NoError(t, err)
	require.Equal(t, int32(-2), errno)
}
