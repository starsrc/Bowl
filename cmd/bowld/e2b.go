package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/starsrc/bowl/internal/e2b"
	"github.com/starsrc/bowl/internal/sandbox"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/volume"
)

type e2bSandboxBackend struct {
	sandboxes *sandbox.Manager
	volumes   volume.Store
	logger    *slog.Logger
}

func newE2BSandboxBackend(sandboxes *sandbox.Manager, volumes volume.Store, logger *slog.Logger) *e2bSandboxBackend {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &e2bSandboxBackend{
		sandboxes: sandboxes,
		volumes:   volumes,
		logger:    logger,
	}
}

func (b *e2bSandboxBackend) CreateSandbox(ctx context.Context, in e2b.CreateSandboxInput) (e2b.CreateSandboxOutput, error) {
	opts := sandbox.CreateOptions{
		NewVolume: &sandbox.NewRootfsVolumeSpec{
			ImageRef: in.ImageRef,
		},
		VCPUCount:          in.VCPUCount,
		MemSizeMiB:         in.MemSizeMiB,
		Env:                parseEnvSlice(in.Env),
		AllowAllPorts:      in.AllowAllPorts,
		EnvdAccessToken:    in.EnvdAccessToken,
		TrafficAccessToken: in.TrafficAccessToken,
		AllowPublicTraffic: in.AllowPublicTraffic,
		E2B:                true,
	}

	if b.sandboxes.Egress() != nil {
		if !in.AllowInternetAccess {
			opts.InlineEgress = &egress.Policy{
				DefaultAction: egress.ActionDeny,
			}
		} else {
			opts.InlineEgress = &egress.Policy{
				DefaultAction: egress.ActionAllow,
			}
		}
	} else if !in.AllowInternetAccess {
		b.logger.WarnContext(ctx, "e2b.egress_disabled_internet_deny_ignored", "image_ref", in.ImageRef)
	}

	sb, err := b.sandboxes.Create(ctx, opts)
	if err != nil {
		if errors.Is(err, sandbox.ErrInvalidInput) {
			return e2b.CreateSandboxOutput{}, fmt.Errorf("%w: %v", e2b.ErrInvalidInput, err)
		}
		return e2b.CreateSandboxOutput{}, err
	}

	return e2b.CreateSandboxOutput{
		SandboxID:  string(sb.ID),
		VolumeID:   string(sb.VolumeID),
		VCPUCount:  sb.VCPUCount,
		MemSizeMiB: sb.MemSizeMiB,
		StartedAt:  sb.CreatedAt,
	}, nil
}

func (b *e2bSandboxBackend) DestroySandbox(ctx context.Context, sandboxID string) error {
	err := b.sandboxes.Destroy(ctx, sandbox.SandboxID(sandboxID))
	if errors.Is(err, sandbox.ErrNotFound) || errors.Is(err, sandbox.ErrNotRunning) {
		return e2b.ErrNotFound
	}
	return err
}

func (b *e2bSandboxBackend) DeleteVolume(ctx context.Context, volumeID string) error {
	if b.volumes == nil || volumeID == "" {
		return nil
	}
	err := b.volumes.DeleteVolume(ctx, volume.VolumeID(volumeID))
	if errors.Is(err, volume.ErrNotFound) {
		return e2b.ErrNotFound
	}
	return err
}

func (b *e2bSandboxBackend) IsRunning(ctx context.Context, sandboxID string) (bool, error) {
	sb, err := b.sandboxes.Get(ctx, sandbox.SandboxID(sandboxID))
	if errors.Is(err, sandbox.ErrNotFound) {
		return false, e2b.ErrNotFound
	}
	if err != nil {
		return false, err
	}
	return sb.Status == sandbox.StatusRunning, nil
}

func parseEnvSlice(env []string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	out := make(map[string]string, len(env))
	for _, entry := range env {
		if k, v, ok := strings.Cut(entry, "="); ok && k != "" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
