//go:build linux && arm64

package egress

import "golang.org/x/sys/unix"

const seccompAuditArch = uint32(unix.AUDIT_ARCH_AARCH64)

func archExtraAllowedSyscalls() []uint32 {
	return nil
}
