package sandbox

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
)

var _ env.RunExecutor = (*BuildExecutor)(nil)

type BuildExecutorOptions struct {
	FirecrackerBin  string
	KernelImagePath string
	WorkDir         string
	NBDPool         *blk.NBDPool
	NetMgr          *sbnet.Manager
	VCPU            int
	MemoryMB        int
	DiffDiskBytes   int64
	Timeout         time.Duration
}

type BuildExecutor struct {
	opts BuildExecutorOptions
}

func NewBuildExecutor(opts BuildExecutorOptions) (*BuildExecutor, error) {
	if opts.FirecrackerBin == "" || opts.KernelImagePath == "" || opts.WorkDir == "" {
		return nil, fmt.Errorf("%w: FirecrackerBin, KernelImagePath, and WorkDir are required", ErrInvalidInput)
	}
	if opts.NBDPool == nil || opts.NetMgr == nil {
		return nil, fmt.Errorf("%w: NBDPool and NetMgr must not be nil", ErrInvalidInput)
	}
	if opts.VCPU <= 0 || opts.MemoryMB <= 0 || opts.DiffDiskBytes <= 0 || opts.Timeout <= 0 {
		return nil, fmt.Errorf("%w: build executor resource limits must be positive", ErrInvalidInput)
	}
	var err error
	if opts.KernelImagePath, err = filepath.Abs(opts.KernelImagePath); err != nil {
		return nil, err
	}
	if opts.WorkDir, err = filepath.Abs(opts.WorkDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.WorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("sandbox: create build work dir: %w", err)
	}
	return &BuildExecutor{opts: opts}, nil
}
