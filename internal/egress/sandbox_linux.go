//go:build linux

package egress

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	landlockAccessFSReadOnlyDir  uint64 = unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR
	landlockAccessFSReadOnlyFile uint64 = unix.LANDLOCK_ACCESS_FS_READ_FILE

	landlockHandledV1 uint64 = unix.LANDLOCK_ACCESS_FS_EXECUTE |
		unix.LANDLOCK_ACCESS_FS_WRITE_FILE |
		unix.LANDLOCK_ACCESS_FS_READ_FILE |
		unix.LANDLOCK_ACCESS_FS_READ_DIR |
		unix.LANDLOCK_ACCESS_FS_REMOVE_DIR |
		unix.LANDLOCK_ACCESS_FS_REMOVE_FILE |
		unix.LANDLOCK_ACCESS_FS_MAKE_CHAR |
		unix.LANDLOCK_ACCESS_FS_MAKE_DIR |
		unix.LANDLOCK_ACCESS_FS_MAKE_REG |
		unix.LANDLOCK_ACCESS_FS_MAKE_SOCK |
		unix.LANDLOCK_ACCESS_FS_MAKE_FIFO |
		unix.LANDLOCK_ACCESS_FS_MAKE_BLOCK |
		unix.LANDLOCK_ACCESS_FS_MAKE_SYM

	seccompDataOffNr   = 0
	seccompDataOffArch = 4
	seccompDataOffArg0 = 16
	seccompDataOffArg1 = 24
	seccompDataOffArg2 = 32
)

type landlockRulesetAttrV1 struct {
	HandledAccessFS uint64
}

var minimalLandlockReadOnlyPaths = []string{
	"/etc/resolv.conf",
	"/etc/hosts",
	"/etc/nsswitch.conf",
	"/etc/ssl/certs",
	"/etc/ca-certificates",
	"/proc/self/task",
}

func ApplyNoNewPrivs() error {
	if _, _, errno := syscall.AllThreadsSyscall(unix.SYS_PRCTL, unix.PR_SET_NO_NEW_PRIVS, 1, 0); errno != 0 {
		return fmt.Errorf("prctl PR_SET_NO_NEW_PRIVS: %w", errno)
	}
	return nil
}

func ApplyLandlock() error {
	return applyLandlockReadOnly()
}

func ApplySeccompTSYNC() error {
	return applySeccompTSYNC()
}

func LandlockABIVersion() (int, error) {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 || abi < 1 {
		if errno == 0 {
			errno = unix.EOPNOTSUPP
		}
		return 0, errno
	}
	return int(abi), nil
}

func ApplyChildSandbox() error {
	if err := ApplyNoNewPrivs(); err != nil {
		return err
	}
	if err := ApplyLandlock(); err != nil {
		return err
	}
	if err := ApplySeccompTSYNC(); err != nil {
		return err
	}
	if err := VerifyAllThreadsProcStatus("/proc/self/task"); err != nil {
		return err
	}
	return nil
}

func applyLandlockReadOnly() error {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 || abi < 1 {
		if errno == 0 {
			errno = unix.EOPNOTSUPP
		}
		return fmt.Errorf("landlock unavailable (fail-closed): %w", errno)
	}

	handledFS := landlockHandledV1
	if abi >= 2 {
		handledFS |= unix.LANDLOCK_ACCESS_FS_REFER
	}
	if abi >= 3 {
		handledFS |= unix.LANDLOCK_ACCESS_FS_TRUNCATE
	}

	attr := landlockRulesetAttrV1{HandledAccessFS: handledFS}
	rulesetFD, _, errno := unix.Syscall(
		unix.SYS_LANDLOCK_CREATE_RULESET,
		uintptr(unsafe.Pointer(&attr)),
		unsafe.Sizeof(attr),
		0,
	)
	if errno != 0 {
		return fmt.Errorf("landlock_create_ruleset: %w", errno)
	}
	defer func() {
		_ = unix.Close(int(rulesetFD))
	}()

	for _, path := range minimalLandlockReadOnlyPaths {
		info, statErr := os.Stat(path)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("stat landlock path %s: %w", path, statErr)
		}
		fd, openErr := unix.Open(path, unix.O_PATH|unix.O_CLOEXEC, 0)
		if openErr != nil {
			if errors.Is(openErr, unix.ENOENT) {
				continue
			}
			return fmt.Errorf("open landlock path %s: %w", path, openErr)
		}

		allowed := landlockAccessFSReadOnlyFile
		if info.IsDir() {
			allowed = landlockAccessFSReadOnlyDir
		}
		rule := unix.LandlockPathBeneathAttr{
			Allowed_access: allowed,
			Parent_fd:      int32(fd),
		}
		_, _, addErrno := unix.Syscall6(
			unix.SYS_LANDLOCK_ADD_RULE,
			rulesetFD,
			unix.LANDLOCK_RULE_PATH_BENEATH,
			uintptr(unsafe.Pointer(&rule)),
			0,
			0,
			0,
		)
		_ = unix.Close(fd)
		if addErrno != 0 {
			return fmt.Errorf("landlock_add_rule %s: %w", path, addErrno)
		}
	}

	if _, _, restrictErrno := syscall.AllThreadsSyscall(unix.SYS_LANDLOCK_RESTRICT_SELF, rulesetFD, 0, 0); restrictErrno != 0 {
		return fmt.Errorf("landlock_restrict_self: %w", restrictErrno)
	}
	return nil
}

func commonAllowedSyscalls() []uint32 {
	return []uint32{
		unix.SYS_READ,
		unix.SYS_WRITE,
		unix.SYS_READV,
		unix.SYS_WRITEV,
		unix.SYS_PREAD64,
		unix.SYS_CLOSE,
		unix.SYS_FSTAT,
		unix.SYS_NEWFSTATAT,
		unix.SYS_STATX,
		unix.SYS_LSEEK,
		unix.SYS_GETDENTS64,
		unix.SYS_READLINKAT,
		unix.SYS_FCNTL,
		unix.SYS_IOCTL,
		unix.SYS_DUP,
		unix.SYS_DUP3,
		unix.SYS_PIPE2,
		unix.SYS_EVENTFD2,
		unix.SYS_EPOLL_CREATE1,
		unix.SYS_EPOLL_CTL,
		unix.SYS_EPOLL_PWAIT,
		unix.SYS_EPOLL_PWAIT2,
		unix.SYS_PPOLL,
		unix.SYS_PSELECT6,
		unix.SYS_CONNECT,
		unix.SYS_ACCEPT,
		unix.SYS_ACCEPT4,
		unix.SYS_BIND,
		unix.SYS_LISTEN,
		unix.SYS_SENDTO,
		unix.SYS_RECVFROM,
		unix.SYS_SENDMSG,
		unix.SYS_RECVMSG,
		unix.SYS_SENDMMSG,
		unix.SYS_RECVMMSG,
		unix.SYS_SHUTDOWN,
		unix.SYS_SETSOCKOPT,
		unix.SYS_GETSOCKOPT,
		unix.SYS_GETSOCKNAME,
		unix.SYS_GETPEERNAME,
		unix.SYS_MMAP,
		unix.SYS_MPROTECT,
		unix.SYS_MUNMAP,
		unix.SYS_MREMAP,
		unix.SYS_MADVISE,
		unix.SYS_BRK,
		unix.SYS_FUTEX,
		unix.SYS_FUTEX_WAITV,
		unix.SYS_CLONE,
		unix.SYS_CLONE3,
		unix.SYS_EXIT,
		unix.SYS_EXIT_GROUP,
		unix.SYS_SET_ROBUST_LIST,
		unix.SYS_GET_ROBUST_LIST,
		unix.SYS_SET_TID_ADDRESS,
		unix.SYS_RSEQ,
		unix.SYS_RT_SIGACTION,
		unix.SYS_RT_SIGPROCMASK,
		unix.SYS_RT_SIGRETURN,
		unix.SYS_SIGALTSTACK,
		unix.SYS_TGKILL,
		unix.SYS_TKILL,
		unix.SYS_KILL,
		unix.SYS_GETPID,
		unix.SYS_GETTID,
		unix.SYS_GETUID,
		unix.SYS_GETEUID,
		unix.SYS_GETGID,
		unix.SYS_GETEGID,
		unix.SYS_CLOCK_GETTIME,
		unix.SYS_CLOCK_GETRES,
		unix.SYS_CLOCK_NANOSLEEP,
		unix.SYS_NANOSLEEP,
		unix.SYS_GETRANDOM,
		unix.SYS_SCHED_YIELD,
		unix.SYS_SCHED_GETAFFINITY,
		unix.SYS_PRLIMIT64,
		unix.SYS_GETRLIMIT,
		unix.SYS_MEMBARRIER,
		unix.SYS_RESTART_SYSCALL,
		unix.SYS_TIMERFD_CREATE,
		unix.SYS_TIMERFD_SETTIME,
		unix.SYS_TIMERFD_GETTIME,
		unix.SYS_UNAME,
		unix.SYS_GETCWD,
		unix.SYS_FACCESSAT,
		unix.SYS_FACCESSAT2,
	}
}

func buildSeccompProgram() ([]unix.SockFilter, error) {
	allow := append(commonAllowedSyscalls(), archExtraAllowedSyscalls()...)
	if len(allow) > 250 {
		return nil, fmt.Errorf("%w: seccomp allowlist exceeds bpf jump range (%d)", ErrInvalidConfig, len(allow))
	}

	retAllow := uint32(unix.SECCOMP_RET_ALLOW)
	retDeny := uint32(unix.SECCOMP_RET_ERRNO) | uint32(unix.EPERM)
	retKill := uint32(unix.SECCOMP_RET_KILL_PROCESS)
	openWriteMask := uint32(unix.O_WRONLY | unix.O_RDWR | unix.O_CREAT | unix.O_TRUNC | unix.O_APPEND)

	insns := make([]unix.SockFilter, 0, len(allow)+32)
	insns = append(insns,
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataOffArch),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, seccompAuditArch, 1, 0),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retKill),
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataOffNr),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, uint32(unix.SYS_SOCKET), 0, 11),
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataOffArg0),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, unix.AF_INET, 3, 0),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, unix.AF_INET6, 2, 0),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, unix.AF_UNIX, 1, 0),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retDeny),
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataOffArg1),
		bpfStmt(unix.BPF_ALU|unix.BPF_AND|unix.BPF_K, 0xF),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, unix.SOCK_STREAM, 2, 0),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, unix.SOCK_DGRAM, 1, 0),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retDeny),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retAllow),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, uint32(unix.SYS_OPENAT), 0, 4),
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataOffArg2),
		bpfJump(unix.BPF_JMP|unix.BPF_JSET|unix.BPF_K, openWriteMask, 0, 1),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retDeny),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retAllow),
	)

	n := len(allow)
	for i, nr := range allow {
		jt := uint8(n - i)
		insns = append(insns, bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, nr, jt, 0))
	}
	insns = append(insns,
		bpfStmt(unix.BPF_RET|unix.BPF_K, retDeny),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retAllow),
	)
	return insns, nil
}

func applySeccompTSYNC() error {
	insns, err := buildSeccompProgram()
	if err != nil {
		return err
	}
	prog := unix.SockFprog{
		Len:    uint16(len(insns)),
		Filter: &insns[0],
	}
	_, _, errno := unix.Syscall(
		unix.SYS_SECCOMP,
		unix.SECCOMP_SET_MODE_FILTER,
		unix.SECCOMP_FILTER_FLAG_TSYNC,
		uintptr(unsafe.Pointer(&prog)),
	)
	if errno != 0 {
		return fmt.Errorf("seccomp SECCOMP_FILTER_FLAG_TSYNC: %w", errno)
	}
	return nil
}

func bpfStmt(code uint16, k uint32) unix.SockFilter {
	return unix.SockFilter{Code: code, K: k}
}

func bpfJump(code uint16, k uint32, jt, jf uint8) unix.SockFilter {
	return unix.SockFilter{Code: code, Jt: jt, Jf: jf, K: k}
}
