//go:build linux

package envd

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"syscall"
	"unsafe"
)

const (
	ioctlTIOCGPTN   = 0x80045430
	ioctlTIOCSPTLCK = 0x40045431
	ioctlTIOCSWINSZ = 0x5414
)

type ptyWinsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

func openPTY(cols, rows uint32) (*os.File, *os.File, error) {
	mfd, err := syscall.Open("/dev/ptmx", syscall.O_RDWR|syscall.O_NOCTTY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, newConnectError(CodeInternal, "open /dev/ptmx: "+err.Error())
	}
	master := os.NewFile(uintptr(mfd), "/dev/ptmx")

	var unlock int32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), ioctlTIOCSPTLCK, uintptr(unsafe.Pointer(&unlock))); errno != 0 {
		_ = master.Close()
		return nil, nil, newConnectError(CodeInternal, "unlock ptmx: "+errno.Error())
	}

	var ptn uint32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), ioctlTIOCGPTN, uintptr(unsafe.Pointer(&ptn))); errno != 0 {
		_ = master.Close()
		return nil, nil, newConnectError(CodeInternal, "get ptn: "+errno.Error())
	}

	slavePath := fmt.Sprintf("/dev/pts/%d", ptn)
	sfd, err := syscall.Open(slavePath, syscall.O_RDWR|syscall.O_NOCTTY|syscall.O_CLOEXEC, 0)
	if err != nil {
		_ = master.Close()
		return nil, nil, newConnectError(CodeInternal, "open "+slavePath+": "+err.Error())
	}
	slave := os.NewFile(uintptr(sfd), slavePath)

	if cols == 0 {
		cols = 80
	}
	if rows == 0 {
		rows = 24
	}
	if err := resizePTY(master, cols, rows); err != nil {
		_ = slave.Close()
		_ = master.Close()
		return nil, nil, err
	}
	return master, slave, nil
}

func resizePTY(master *os.File, cols, rows uint32) error {
	ws := ptyWinsize{
		Row: uint16(rows),
		Col: uint16(cols),
	}
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), ioctlTIOCSWINSZ, uintptr(unsafe.Pointer(&ws)))
	if errno != 0 {
		return newConnectError(CodeInternal, "resize pty: "+errno.Error())
	}
	return nil
}

func configureProcessAttrs(cmd *exec.Cmd, isPTY bool) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	if isPTY {
		cmd.SysProcAttr.Setsid = true
		cmd.SysProcAttr.Setctty = true
		cmd.SysProcAttr.Ctty = 0
		return
	}
	cmd.SysProcAttr.Setpgid = true
}

func applyUserCredential(cmd *exec.Cmd, username string) error {
	if username == "" || os.Geteuid() != 0 {
		return nil
	}
	u, err := user.Lookup(username)
	if err != nil {
		return newConnectError(CodeInvalidArgument, "unknown user: "+username)
	}
	uid, err := strconv.ParseUint(u.Uid, 10, 32)
	if err != nil {
		return newConnectError(CodeInternal, "invalid uid: "+err.Error())
	}
	gid, err := strconv.ParseUint(u.Gid, 10, 32)
	if err != nil {
		return newConnectError(CodeInternal, "invalid gid: "+err.Error())
	}
	if int(uid) == os.Getuid() && int(gid) == os.Getgid() {
		return nil
	}
	var groups []uint32
	if gids, gErr := u.GroupIds(); gErr == nil {
		groups = make([]uint32, 0, len(gids))
		for _, gs := range gids {
			if g, parseErr := strconv.ParseUint(gs, 10, 32); parseErr == nil {
				groups = append(groups, uint32(g))
			}
		}
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Credential = &syscall.Credential{
		Uid:    uint32(uid),
		Gid:    uint32(gid),
		Groups: groups,
	}
	return nil
}

func chownPathBestEffort(path, username string) {
	if username == "" || os.Geteuid() != 0 {
		return
	}
	u, err := user.Lookup(username)
	if err != nil {
		return
	}
	uid, err1 := strconv.Atoi(u.Uid)
	gid, err2 := strconv.Atoi(u.Gid)
	if err1 != nil || err2 != nil {
		return
	}
	_ = os.Chown(path, uid, gid)
}
