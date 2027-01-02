//go:build !linux

package sandbox

import (
	"context"

	"github.com/starsrc/bowl/internal/env"
)

func (c *GoldenCapturer) Capture(context.Context, env.SnapshotRequest) (env.SnapshotResult, error) {
	return env.SnapshotResult{}, errLinuxRequired
}
