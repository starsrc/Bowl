//go:build linux && amd64

package egress

import "golang.org/x/sys/unix"

const seccompAuditArch = uint32(unix.AUDIT_ARCH_X86_64)

func archExtraAllowedSyscalls() []uint32 {
	return []uint32{
		unix.SYS_ARCH_PRCTL,
		unix.SYS_EPOLL_WAIT,
		unix.SYS_EPOLL_CREATE,
		unix.SYS_POLL,
		unix.SYS_SELECT,
		unix.SYS_PIPE,
		unix.SYS_DUP2,
		unix.SYS_STAT,
		unix.SYS_LSTAT,
		unix.SYS_ACCESS,
		unix.SYS_READLINK,
		unix.SYS_GETDENTS,
	}
}
