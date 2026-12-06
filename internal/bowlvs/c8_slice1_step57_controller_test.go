package bowlvs_test

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/bowlvs"
)

type fakeBackend struct {
	mu           sync.Mutex
	initCfg      bowlvs.BackendInitConfig
	nextIfIndex  uint32
	createErr    error
	createdTaps  map[string]bowlvs.BackendCreateTAPRequest
	updatedRates map[uint32]uint64
	destroyed    []string
	cleaned      []string
	closed       bool
	sockets      bowlvs.PreBoundSockets
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{
		nextIfIndex:  10,
		createdTaps:  make(map[string]bowlvs.BackendCreateTAPRequest),
		updatedRates: make(map[uint32]uint64),
		sockets:      bowlvs.NewClosedPreBoundSockets(),
	}
}

func (f *fakeBackend) Init(_ context.Context, cfg bowlvs.BackendInitConfig) (bowlvs.PreBoundSockets, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.initCfg = cfg
	return f.sockets, nil
}

func (f *fakeBackend) CreateTAP(_ context.Context, req bowlvs.BackendCreateTAPRequest) (uint32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return 0, f.createErr
	}
	idx := f.nextIfIndex
	f.nextIfIndex++
	f.createdTaps[req.TapName] = req
	return idx, nil
}

func (f *fakeBackend) UpdateTAPRate(_ context.Context, ifIndex uint32, cfg bowlvs.TapConfig) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updatedRates[ifIndex] = cfg.RateBytesPerSec
	return nil
}

func (f *fakeBackend) DestroyTAP(_ context.Context, tapName string, _ uint32, _ bowlvs.Slot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.createdTaps, tapName)
	f.destroyed = append(f.destroyed, tapName)
	return nil
}

func (f *fakeBackend) CleanOrphanTAP(_ context.Context, tapName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.createdTaps, tapName)
	f.cleaned = append(f.cleaned, tapName)
	return nil
}

func (f *fakeBackend) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func TestC8Step57_Controller_ProvisionReleaseCooldownRollbackOrphanAndRateUpdate(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	fb := newFakeBackend()

	ctrl, err := bowlvs.NewController(context.Background(), bowlvs.ControllerConfig{
		NetNSName:              "bowl-data",
		IPv4CIDR:               "100.64.0.0/29",
		IPv6CIDR:               "fd00:b001:64::/64",
		SlotCooldown:           5 * time.Second,
		DefaultRateBytesPerSec: 12_500_000,
		Now:                    func() time.Time { return now },
		Backend:                fb,
	})
	require.NoError(t, err)

	var dp bowlvs.DataPlane = ctrl
	require.Equal(t, "bowl-data", fb.initCfg.NetNSName)
	require.Equal(t, netip.MustParseAddr("100.64.0.1"), fb.initCfg.DNSListenerIPv4)
	require.Equal(t, netip.MustParseAddr("fd00:b001:64::1"), fb.initCfg.DNSListenerIPv6)

	_, err = dp.ProvisionTAP(context.Background(), bowlvs.ProvisionTAPRequest{
		TapName:   "tap-root-fail",
		JailerUID: 0,
		JailerGID: 100001,
	})
	require.ErrorIs(t, err, bowlvs.ErrInvalidConfig)

	_, err = dp.ProvisionTAP(context.Background(), bowlvs.ProvisionTAPRequest{
		TapName:   "tap-name-exceeds-linux-ifnamsiz",
		JailerUID: 100001,
		JailerGID: 100001,
	})
	require.ErrorIs(t, err, bowlvs.ErrInvalidConfig)

	alloc1, err := dp.ProvisionTAP(context.Background(), bowlvs.ProvisionTAPRequest{
		TapName:   "bowl-tap-001",
		JailerUID: 100001,
		JailerGID: 100001,
	})
	require.NoError(t, err)
	require.Equal(t, uint32(10), alloc1.IfIndex)
	require.Equal(t, netip.MustParseAddr("100.64.0.2"), alloc1.Slot.NATIPv4)
	require.Equal(t, netip.MustParseAddr("169.254.68.6"), alloc1.GuestIPv4)
	require.Equal(t, netip.MustParseAddr("169.254.68.5"), alloc1.GatewayIPv4)
	require.Equal(t, uint32(100001), fb.createdTaps["bowl-tap-001"].JailerUID)
	require.Equal(t, uint64(12_500_000), fb.createdTaps["bowl-tap-001"].TapConfig.RateBytesPerSec)

	require.NoError(t, dp.UpdateRateLimit(context.Background(), "bowl-tap-001", 25_000_000))
	require.Equal(t, uint64(25_000_000), fb.updatedRates[alloc1.IfIndex])

	fb.createErr = errors.New("tun ioctl failed")
	_, err = dp.ProvisionTAP(context.Background(), bowlvs.ProvisionTAPRequest{
		TapName:   "bowl-tap-fail",
		JailerUID: 100002,
		JailerGID: 100002,
	})
	require.Error(t, err)
	fb.createErr = nil

	alloc2, err := dp.ProvisionTAP(context.Background(), bowlvs.ProvisionTAPRequest{
		TapName:   "bowl-tap-002",
		JailerUID: 100002,
		JailerGID: 100002,
	})
	require.NoError(t, err)
	require.Equal(t, netip.MustParseAddr("100.64.0.4"), alloc2.Slot.NATIPv4)

	require.NoError(t, dp.ReleaseTAP(context.Background(), "bowl-tap-001", bowlvs.ReleaseOptions{}))
	require.NoError(t, dp.ReleaseTAP(context.Background(), "bowl-tap-001", bowlvs.ReleaseOptions{}))
	require.Equal(t, []string{"bowl-tap-001"}, fb.destroyed)

	require.NoError(t, dp.CleanOrphanTAP(context.Background(), "bowl-tap-orphan"))
	require.Contains(t, fb.cleaned, "bowl-tap-orphan")

	require.NoError(t, dp.Close())
	require.NoError(t, dp.Close())
	require.True(t, fb.closed)
}

func TestC8Step57_PreBoundSockets_ExtraFilesClearsCloexecAndClosesCleanly(t *testing.T) {
	fds := make([]int, 0, 4)
	for range 4 {
		var pair [2]int
		require.NoError(t, unix.Pipe(pair[:]))
		unix.CloseOnExec(pair[0])
		_ = unix.Close(pair[1])
		fds = append(fds, pair[0])
	}

	pbs := bowlvs.PreBoundSockets{
		TCPv4FD:    fds[0],
		TCPv6FD:    fds[1],
		UDPv4DNSFD: fds[2],
		UDPv6DNSFD: fds[3],
		TCPv4Port:  15001,
		TCPv6Port:  15001,
		DNSv4Addr:  netip.MustParseAddrPort("100.64.0.1:53"),
		DNSv6Addr:  netip.MustParseAddrPort("[fd00:b001:64::1]:53"),
	}
	defer func() {
		require.NoError(t, pbs.Close())
	}()

	files, err := pbs.ExtraFiles()
	require.NoError(t, err)
	require.Len(t, files, 4)
	for _, f := range files {
		flags, fErr := unix.FcntlInt(f.Fd(), unix.F_GETFD, 0)
		require.NoError(t, fErr)
		require.Zero(t, flags&unix.FD_CLOEXEC, "ExtraFiles FD must have FD_CLOEXEC cleared")
		require.NoError(t, f.Close())
	}

	require.NoError(t, pbs.Close())
	require.NoError(t, pbs.Close())
}
