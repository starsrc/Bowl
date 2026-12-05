package firecracker_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
	"github.com/starsrc/bowl/internal/firecracker"
)

func TestC4Step24_BaseMountMode_ConstantsAlignedWithConfigAndValidatedFailClosed(t *testing.T) {
	require.Equal(t, config.ComputeBaseMountModeVirtioPmem, firecracker.BaseMountModeVirtioPmem)
	require.Equal(t, config.ComputeBaseMountModeVirtioBlk, firecracker.BaseMountModeVirtioBlk)

	gotDefault, err := firecracker.NormalizeBaseMountMode("")
	require.NoError(t, err)
	require.Equal(t, "virtio-pmem", gotDefault)

	gotPmem, err := firecracker.NormalizeBaseMountMode("  VIRTIO-PMEM ")
	require.NoError(t, err)
	require.Equal(t, "virtio-pmem", gotPmem)

	gotBlk, err := firecracker.NormalizeBaseMountMode("virtio-blk")
	require.NoError(t, err)
	require.Equal(t, "virtio-blk", gotBlk)

	_, err = firecracker.NormalizeBaseMountMode("virtio-fs")
	require.ErrorIs(t, err, firecracker.ErrUnsupportedBaseMountMode)
}

func TestC4Step25_CPUTemplatePolicy_AutoSelectionExplicitOverridesAndArchValidation(t *testing.T) {
	require.Equal(t, config.ComputeCPUTemplateAuto, firecracker.CPUTemplateAuto)
	require.Equal(t, config.ComputeCPUTemplateNone, firecracker.CPUTemplateNone)
	require.Equal(t, config.ComputeCPUTemplateT2S, firecracker.CPUTemplateT2S)
	require.Equal(t, config.ComputeCPUTemplateT2A, firecracker.CPUTemplateT2A)
	require.Equal(t, config.ComputeCPUTemplateV1N1, firecracker.CPUTemplateV1N1)

	intelCPU := firecracker.ParseCPUInfo("amd64", []byte("processor\t: 0\nvendor_id\t: GenuineIntel\nmodel name\t: Intel Xeon\n"))
	require.Equal(t, firecracker.HostCPUInfo{Arch: "amd64", Vendor: "GenuineIntel"}, intelCPU)

	amdCPU := firecracker.ParseCPUInfo("x86_64", []byte("processor\t: 0\nvendor_id\t: AuthenticAMD\nmodel name\t: AMD EPYC\n"))
	require.Equal(t, firecracker.HostCPUInfo{Arch: "amd64", Vendor: "AuthenticAMD"}, amdCPU)

	armCPU := firecracker.ParseCPUInfo("aarch64", []byte("processor\t: 0\nBogoMIPS\t: 100.00\n"))
	require.Equal(t, firecracker.HostCPUInfo{Arch: "arm64", Vendor: ""}, armCPU)

	tmpl, err := firecracker.ResolveCPUTemplate("auto", intelCPU)
	require.NoError(t, err)
	require.Equal(t, "T2S", tmpl)

	tmpl, err = firecracker.ResolveCPUTemplate("", amdCPU)
	require.NoError(t, err)
	require.Equal(t, "T2A", tmpl)

	tmpl, err = firecracker.ResolveCPUTemplate("auto", armCPU)
	require.NoError(t, err)
	require.Equal(t, "V1N1", tmpl)

	tmpl, err = firecracker.ResolveCPUTemplate("none", intelCPU)
	require.NoError(t, err)
	require.Empty(t, tmpl)

	tmpl, err = firecracker.ResolveCPUTemplate("T2S", firecracker.HostCPUInfo{Arch: "amd64", Vendor: "KVMKVMKVM"})
	require.NoError(t, err)
	require.Equal(t, "T2S", tmpl)

	tmpl, err = firecracker.ResolveCPUTemplate("T2A", amdCPU)
	require.NoError(t, err)
	require.Equal(t, "T2A", tmpl)

	tmpl, err = firecracker.ResolveCPUTemplate("V1N1", armCPU)
	require.NoError(t, err)
	require.Equal(t, "V1N1", tmpl)

	_, err = firecracker.ResolveCPUTemplate("auto", firecracker.HostCPUInfo{Arch: "amd64", Vendor: "CentaurHauls"})
	require.ErrorIs(t, err, firecracker.ErrUnsupportedHostCPU)
	require.Contains(t, err.Error(), "override")

	_, err = firecracker.ResolveCPUTemplate("auto", firecracker.HostCPUInfo{Arch: "riscv64"})
	require.ErrorIs(t, err, firecracker.ErrUnsupportedHostCPU)

	_, err = firecracker.ResolveCPUTemplate("T2S", armCPU)
	require.ErrorIs(t, err, firecracker.ErrIncompatibleCPUTemplate)

	_, err = firecracker.ResolveCPUTemplate("T2A", armCPU)
	require.ErrorIs(t, err, firecracker.ErrIncompatibleCPUTemplate)

	_, err = firecracker.ResolveCPUTemplate("V1N1", intelCPU)
	require.ErrorIs(t, err, firecracker.ErrIncompatibleCPUTemplate)

	_, err = firecracker.ResolveCPUTemplate("C3", intelCPU)
	require.ErrorIs(t, err, firecracker.ErrInvalidCPUTemplatePolicy)
}

func TestC4Step26_BootArgsGuard_RejectsSecretsGrantsSharedMemAndVhostUser(t *testing.T) {
	require.NoError(t, firecracker.ValidateBootArgs("console=ttyS0 reboot=k panic=1 pci=off nomodules random.trust_cpu=on init=/sbin/bowl-guest"))

	forbiddenSecrets := []string{
		"console=ttyS0 grant=v2-abc123",
		"console=ttyS0 bowl.grant_v2=secret",
		"BOWL_AUTH_TOKEN=tok-123",
		"token=xyz",
		"secret=mysecret",
		"api_key=k123",
		"password=pw",
		"bearer=abc",
		"console=ttyS0\nmalicious=1",
	}
	for _, raw := range forbiddenSecrets {
		require.ErrorIs(t, firecracker.ValidateBootArgs(raw), firecracker.ErrForbiddenBootArgs, "boot_args=%q", raw)
	}

	require.ErrorIs(t, firecracker.ValidateBootArgs("console=ttyS0 shared=on"), firecracker.ErrForbiddenSharedMemory)
	require.ErrorIs(t, firecracker.ValidateBootArgs("console=ttyS0 vhost-user=blk"), firecracker.ErrForbiddenVhostUser)
}
