//go:build !linux

package sandbox

import "github.com/starsrc/bowl/internal/env"

type uffdPager struct{}

func startUFFDPager(string, *env.GoldenSnapshot) (*uffdPager, error) {
	return nil, errLinuxRequired
}

func (*uffdPager) Close() error { return nil }
