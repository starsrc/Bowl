//go:build !linux

package sandbox

type uffdPager struct{}

func startUFFDPager(string, memPageSource) (*uffdPager, error) {
	return nil, errLinuxRequired
}

func (*uffdPager) Close() error { return nil }
