//go:build darwin

package main

import (
	"bytes"
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

func openPTY(cols, rows uint16) (*os.File, *os.File, error) {
	ptmxFD, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open /dev/ptmx: %w", err)
	}
	ptmx := os.NewFile(uintptr(ptmxFD), "/dev/ptmx")
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(ptmxFD), unix.TIOCPTYGRANT, 0); errno != 0 {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("grant ptmx: %w", errno)
	}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(ptmxFD), unix.TIOCPTYUNLK, 0); errno != 0 {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("unlock ptmx: %w", errno)
	}
	var name [128]byte
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(ptmxFD), unix.TIOCPTYGNAME, uintptr(unsafe.Pointer(&name[0]))); errno != 0 {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("pts name: %w", errno)
	}
	slavePath := string(name[:bytes.IndexByte(name[:], 0)])
	ttyFD, err := unix.Open(slavePath, unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("open %s: %w", slavePath, err)
	}
	tty := os.NewFile(uintptr(ttyFD), slavePath)
	if err := unix.IoctlSetWinsize(ptmxFD, unix.TIOCSWINSZ, &unix.Winsize{Row: rows, Col: cols}); err != nil {
		_ = tty.Close()
		_ = ptmx.Close()
		return nil, nil, err
	}
	return ptmx, tty, nil
}
