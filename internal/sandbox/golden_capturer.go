package sandbox

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/starsrc/bowl/internal/env"
	"github.com/starsrc/bowl/internal/sandbox/blk"
	sbnet "github.com/starsrc/bowl/internal/sandbox/net"
)

var _ env.SnapshotCapturer = (*GoldenCapturer)(nil)

type GoldenCapturerOptions struct {
	FirecrackerBin  string
	KernelImagePath string
	WorkDir         string
	NBDPool         *blk.NBDPool
	NetMgr          *sbnet.Manager
	Timeout         time.Duration
}

type GoldenCapturer struct {
	opts     GoldenCapturerOptions
	kernelID string
}

func NewGoldenCapturer(opts GoldenCapturerOptions) (*GoldenCapturer, error) {
	if opts.FirecrackerBin == "" || opts.KernelImagePath == "" || opts.WorkDir == "" {
		return nil, fmt.Errorf("%w: FirecrackerBin, KernelImagePath, and WorkDir are required", ErrInvalidInput)
	}
	if opts.NBDPool == nil || opts.NetMgr == nil {
		return nil, fmt.Errorf("%w: NBDPool and NetMgr must not be nil", ErrInvalidInput)
	}
	if opts.Timeout <= 0 {
		return nil, fmt.Errorf("%w: golden capturer timeout must be positive", ErrInvalidInput)
	}
	var err error
	if opts.KernelImagePath, err = filepath.Abs(opts.KernelImagePath); err != nil {
		return nil, err
	}
	if opts.WorkDir, err = filepath.Abs(opts.WorkDir); err != nil {
		return nil, err
	}
	kernelID, err := hashKernelImage(opts.KernelImagePath)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.WorkDir, 0o755); err != nil {
		return nil, fmt.Errorf("sandbox: create golden work dir: %w", err)
	}
	return &GoldenCapturer{
		opts:     opts,
		kernelID: kernelID,
	}, nil
}

func hashKernelImage(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("sandbox: open kernel image: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("sandbox: hash kernel image: %w", err)
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}
