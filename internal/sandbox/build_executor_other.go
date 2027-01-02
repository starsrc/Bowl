//go:build !linux

package sandbox

import (
	"context"

	"github.com/starsrc/bowl/internal/env"
)

func (e *BuildExecutor) Execute(context.Context, env.RunRequest) (env.RunResult, error) {
	return env.RunResult{}, errLinuxRequired
}
