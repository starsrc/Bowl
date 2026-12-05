//go:build linux

package guestagent

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"

	"golang.org/x/sys/unix"
)

type linuxPTYBackend struct{}

func DefaultPTYBackend() PTYBackend {
	return linuxPTYBackend{}
}

type linuxPTYPair struct {
	master    *os.File
	slave     *os.File
	closeOnce sync.Once
}

func (linuxPTYBackend) Open(cols, rows uint16) (PTYPair, error) {
	masterFD, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open /dev/ptmx: %w", err)
	}
	if err := unix.IoctlSetPointerInt(masterFD, unix.TIOCSPTLCK, 0); err != nil {
		_ = unix.Close(masterFD)
		return nil, fmt.Errorf("unlock ptmx: %w", err)
	}
	ptyNum, err := unix.IoctlGetInt(masterFD, unix.TIOCGPTN)
	if err != nil {
		_ = unix.Close(masterFD)
		return nil, fmt.Errorf("get pty number: %w", err)
	}
	slavePath := "/dev/pts/" + strconv.Itoa(ptyNum)
	slaveFD, err := unix.Open(slavePath, unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = unix.Close(masterFD)
		return nil, fmt.Errorf("open %s: %w", slavePath, err)
	}
	pair := &linuxPTYPair{
		master: os.NewFile(uintptr(masterFD), "/dev/ptmx"),
		slave:  os.NewFile(uintptr(slaveFD), slavePath),
	}
	if cols > 0 && rows > 0 {
		_ = pair.Resize(cols, rows)
	}
	return pair, nil
}

func (p *linuxPTYPair) Master() io.ReadWriteCloser { return p.master }

func (p *linuxPTYPair) SlaveFile() *os.File { return p.slave }

func (p *linuxPTYPair) Resize(cols, rows uint16) error {
	if cols == 0 {
		cols = 80
	}
	if rows == 0 {
		rows = 24
	}
	ws := &unix.Winsize{Row: rows, Col: cols}
	return unix.IoctlSetWinsize(int(p.master.Fd()), unix.TIOCSWINSZ, ws)
}

func (p *linuxPTYPair) CloseSlave() error {
	var err error
	p.closeOnce.Do(func() {
		if p.slave != nil {
			err = p.slave.Close()
		}
	})
	return err
}
