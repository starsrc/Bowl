//go:build linux

package main

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func openPTY(cols, rows uint16) (*os.File, *os.File, error) {
	ptmxFD, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open /dev/ptmx: %w", err)
	}
	ptmx := os.NewFile(uintptr(ptmxFD), "/dev/ptmx")
	if err := unix.IoctlSetPointerInt(ptmxFD, unix.TIOCSPTLCK, 0); err != nil {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("unlock ptmx: %w", err)
	}
	ptsNum, err := unix.IoctlGetInt(ptmxFD, unix.TIOCGPTN)
	if err != nil {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("get pts number: %w", err)
	}
	slavePath := fmt.Sprintf("/dev/pts/%d", ptsNum)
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
