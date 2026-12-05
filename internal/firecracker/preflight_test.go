package firecracker_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/firecracker"
)

func passingHostProbe() firecracker.HostProbe {
	return firecracker.HostProbe{
		FirecrackerVersion: func(_ context.Context, _ string) (string, error) {
			return "Firecracker v1.17.0\nSupported API version: 1.17.0\n", nil
		},
		KernelRelease: func() (string, error) {
			return "6.6.44-generic", nil
		},
		CheckCgroupV2: func() error {
			return nil
		},
		DisableKSM: func() error {
			return nil
		},
		CheckSchedCore: func() error {
			return nil
		},
		IsolateCoreSched: func(_ int) error {
			return nil
		},
		DetectHostCPU: func() (firecracker.HostCPUInfo, error) {
			return firecracker.HostCPUInfo{
				Arch:   firecracker.CPUArchAMD64,
				Vendor: firecracker.CPUVendorIntel,
			}, nil
		},
	}
}

func TestC4Step26_Preflight_ParsesVersionsAndEnforcesMinimumBoundaries(t *testing.T) {
	v, err := firecracker.ParseFirecrackerVersion("Firecracker v1.17.0\nSupported API version: 1.17.0\n")
	require.NoError(t, err)
	require.Equal(t, firecracker.SemVer{Major: 1, Minor: 17, Patch: 0}, v)
	require.False(t, v.LessThan(firecracker.MinFirecrackerVersion))

	vPre, err := firecracker.ParseFirecrackerVersion("Firecracker v1.17.0-rc1")
	require.NoError(t, err)
	require.True(t, vPre.LessThan(firecracker.MinFirecrackerVersion))

	vOld, err := firecracker.ParseFirecrackerVersion("Firecracker v1.16.9")
	require.NoError(t, err)
	require.True(t, vOld.LessThan(firecracker.MinFirecrackerVersion))

	_, err = firecracker.ParseFirecrackerVersion("Firecracker garbage")
	require.Error(t, err)

	kv, err := firecracker.ParseKernelVersion("6.6.0-1-amd64")
	require.NoError(t, err)
	require.Equal(t, 6, kv.Major)
	require.Equal(t, 6, kv.Minor)
	require.Equal(t, 0, kv.Patch)
	require.False(t, kv.LessThan(firecracker.MinKernelVersion))

	kvOld, err := firecracker.ParseKernelVersion("6.5.13-generic")
	require.NoError(t, err)
	require.True(t, kvOld.LessThan(firecracker.MinKernelVersion))

	_, err = firecracker.ParseKernelVersion("not-a-kernel")
	require.Error(t, err)
}

func TestC4Step26_Preflight_PassesOnCompliantHostAndFailsClosedOnAnyViolation(t *testing.T) {
	req := firecracker.PreflightRequest{
		FirecrackerBin:    "/usr/bin/firecracker",
		CPUTemplatePolicy: firecracker.CPUTemplateAuto,
	}

	report, err := firecracker.RunPreflight(context.Background(), req, passingHostProbe())
	require.NoError(t, err)
	require.Equal(t, firecracker.SemVer{Major: 1, Minor: 17, Patch: 0}, report.FirecrackerVersion)
	require.Equal(t, 6, report.KernelVersion.Major)
	require.Equal(t, 6, report.KernelVersion.Minor)
	require.Equal(t, firecracker.CPUTemplateT2S, report.CPUTemplate)

	t.Run("RejectsOldFirecracker", func(t *testing.T) {
		p := passingHostProbe()
		p.FirecrackerVersion = func(_ context.Context, _ string) (string, error) {
			return "Firecracker v1.16.2", nil
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrFirecrackerVersionTooOld)
	})

	t.Run("RejectsPreReleaseBelow1170", func(t *testing.T) {
		p := passingHostProbe()
		p.FirecrackerVersion = func(_ context.Context, _ string) (string, error) {
			return "Firecracker v1.17.0-rc2", nil
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrFirecrackerVersionTooOld)
	})

	t.Run("RejectsMalformedFirecrackerVersion", func(t *testing.T) {
		p := passingHostProbe()
		p.FirecrackerVersion = func(_ context.Context, _ string) (string, error) {
			return "unknown output", nil
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrFirecrackerVersionTooOld)
	})

	t.Run("RejectsOldKernel", func(t *testing.T) {
		p := passingHostProbe()
		p.KernelRelease = func() (string, error) {
			return "6.5.9-ubuntu", nil
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrKernelVersionTooOld)
	})

	t.Run("RejectsMissingCgroupV2", func(t *testing.T) {
		p := passingHostProbe()
		p.CheckCgroupV2 = func() error {
			return errors.New("cgroup v1 legacy mount detected")
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrCgroupV2Unavailable)
	})

	t.Run("RejectsKSMDisableFailure", func(t *testing.T) {
		p := passingHostProbe()
		p.DisableKSM = func() error {
			return errors.New("prctl PR_SET_MEMORY_MERGE EINVAL")
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrKSMDisableFailed)
	})

	t.Run("RejectsSchedCoreUnavailable", func(t *testing.T) {
		p := passingHostProbe()
		p.CheckSchedCore = func() error {
			return errors.New("CONFIG_SCHED_CORE disabled")
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrSchedCoreUnavailable)
	})

	t.Run("RejectsUnsupportedHostCPUUnderAuto", func(t *testing.T) {
		p := passingHostProbe()
		p.DetectHostCPU = func() (firecracker.HostCPUInfo, error) {
			return firecracker.HostCPUInfo{Arch: "amd64", Vendor: "UnknownVendor"}, nil
		}
		_, runErr := firecracker.RunPreflight(context.Background(), req, p)
		require.ErrorIs(t, runErr, firecracker.ErrUnsupportedHostCPU)
	})
}
