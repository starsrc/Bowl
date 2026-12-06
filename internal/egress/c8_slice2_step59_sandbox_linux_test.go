//go:build linux

package egress

import (
	"slices"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestC8Step59_LinuxSandbox_GivenSeccompAllowlistAndSysProcAttr_ThenDeniesDangerousSyscallsAndDropsCredentials(t *testing.T) {
	attr := BuildChildSysProcAttr(65532, 65532)
	require.NotNil(t, attr)
	require.NotNil(t, attr.Credential)
	require.Equal(t, uint32(65532), attr.Credential.Uid)
	require.Equal(t, uint32(65532), attr.Credential.Gid)
	require.True(t, attr.Credential.NoSetGroups)
	require.Equal(t, syscall.SIGKILL, attr.Pdeathsig)

	allow := append(commonAllowedSyscalls(), archExtraAllowedSyscalls()...)
	forbidden := []uint32{
		unix.SYS_EXECVE,
		unix.SYS_EXECVEAT,
		unix.SYS_PTRACE,
		unix.SYS_MOUNT,
		unix.SYS_UMOUNT2,
		unix.SYS_UNSHARE,
		unix.SYS_SETNS,
		unix.SYS_BPF,
		unix.SYS_INIT_MODULE,
		unix.SYS_FINIT_MODULE,
		unix.SYS_DELETE_MODULE,
		unix.SYS_CHROOT,
		unix.SYS_PIVOT_ROOT,
		unix.SYS_SETUID,
		unix.SYS_SETGID,
		unix.SYS_CAPSET,
		unix.SYS_KEXEC_LOAD,
		unix.SYS_KEYCTL,
	}
	for _, nr := range forbidden {
		require.False(t, slices.Contains(allow, nr), "forbidden syscall %d must not be in allowlist", nr)
	}

	prog, err := buildSeccompProgram()
	require.NoError(t, err)
	require.NotEmpty(t, prog)
	require.Equal(t, seccompAuditArch, prog[1].K)
}
