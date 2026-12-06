package egress_test

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/egress"
)

type stubResolver struct {
	records map[string][]netip.Addr
}

func (r stubResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	return r.records[host], nil
}

func TestC8Step60_SmokescreenDialer_GivenSSRFAndRebindingAndPublicTargets_ThenBlocksSSRFAndPinsResolvedIP(t *testing.T) {
	var dialedAddrs []string
	baseDial := func(_ context.Context, _, address string) (net.Conn, error) {
		dialedAddrs = append(dialedAddrs, address)
		c1, c2 := net.Pipe()
		_ = c2.Close()
		return c1, nil
	}

	dialer := egress.NewSmokescreenDialer(egress.SmokescreenDialerOptions{
		Resolver: stubResolver{
			records: map[string][]netip.Addr{
				"public.example.com":  {netip.MustParseAddr("198.51.100.10")},
				"public6.example.com": {netip.MustParseAddr("2001:db8::10")},
				"rebind.evil.com":     {netip.MustParseAddr("198.51.100.10"), netip.MustParseAddr("169.254.169.254")},
				"mapped.evil.com":     {netip.MustParseAddr("::ffff:127.0.0.1")},
				"nat64.evil.com":      {netip.MustParseAddr("64:ff9b::a9fe:a9fe")},
			},
		},
		BaseDialContext: baseDial,
	})

	ctx := context.Background()

	ssrfTargets := []string{
		"127.0.0.1:80",
		"169.254.169.254:80",
		"10.0.0.1:443",
		"100.64.0.2:443",
		"172.16.0.1:443",
		"192.168.1.1:443",
		"[::1]:80",
		"[::ffff:127.0.0.1]:80",
		"[::ffff:169.254.169.254]:80",
		"[fc00::1]:443",
		"[fe80::1]:443",
		"[64:ff9b::7f00:1]:80",
		"rebind.evil.com:443",
		"mapped.evil.com:443",
		"nat64.evil.com:443",
	}
	for _, target := range ssrfTargets {
		conn, err := dialer.DialContext(ctx, "tcp", target)
		require.ErrorIs(t, err, egress.ErrSSRFBlocked, "target=%s", target)
		require.Nil(t, conn)
	}
	require.Empty(t, dialedAddrs)

	conn4, err := dialer.DialContext(ctx, "tcp", "public.example.com:443")
	require.NoError(t, err)
	require.NoError(t, conn4.Close())

	conn6, err := dialer.DialContext(ctx, "tcp", "public6.example.com:443")
	require.NoError(t, err)
	require.NoError(t, conn6.Close())

	require.Equal(t, []string{"198.51.100.10:443", "[2001:db8::10]:443"}, dialedAddrs)
}

func TestC8Step60_StratumDPI_GivenMiningAndBenignPayloads_ThenDetectsMiningWithoutFalsePositives(t *testing.T) {
	miningPayloads := []string{
		`{"id":1,"method":"mining.subscribe","params":["cpuminer/2.5.1"]}` + "\n",
		`{"id":2,"method":"mining.authorize","params":["wallet.worker","x"]}` + "\n",
		`{"id":3,"method":"mining.submit","params":["worker","job","0000","0000","0000"]}` + "\n",
		`{"id":1,"jsonrpc":"2.0","method":"eth_submitLogin","params":["0xabc"]}` + "\n",
		`{"id":2,"jsonrpc":"2.0","method":"eth_getWork","params":[]}` + "\n",
		`{"id":1,"jsonrpc":"2.0","method":"login","params":{"login":"44AFFq5kSiGBoZ","pass":"x","agent":"XMRig/6.21.0"}}` + "\n",
		`{"id":1,"method":"mining.subscribe","params":["truncated-without-newline"`,
	}
	for _, payload := range miningPayloads {
		sig, detected := egress.DetectStratumMining([]byte(payload))
		require.True(t, detected, "payload=%s", payload)
		require.NotEmpty(t, sig)
	}

	benignPayloads := []string{
		"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n",
		"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03",
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}` + "\n",
		`{"jsonrpc":"2.0","id":1,"method":"login","params":{"username":"alice","csrf":"token"}}` + "\n",
		"SSH-2.0-OpenSSH_9.6\r\n",
	}
	for _, payload := range benignPayloads {
		sig, detected := egress.DetectStratumMining([]byte(payload))
		require.False(t, detected, "payload=%s sig=%s", payload, sig)
	}
}
