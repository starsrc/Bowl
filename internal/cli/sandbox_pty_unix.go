//go:build linux || darwin || freebsd || openbsd || netbsd

package cli

import (
	"context"
	"io"
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/sys/unix"
)

type osPTYTerminal struct{}

func defaultPTYTerminal() ptyTerminal {
	return osPTYTerminal{}
}

func fileDescriptor(r io.Reader) (int, bool) {
	f, ok := r.(*os.File)
	if !ok {
		return -1, false
	}
	return int(f.Fd()), true
}

func (osPTYTerminal) IsTTY(r io.Reader) bool {
	fd, ok := fileDescriptor(r)
	if !ok {
		return false
	}
	_, err := unix.IoctlGetTermios(fd, termiosGetReq)
	return err == nil
}

func (osPTYTerminal) MakeRaw(r io.Reader) (func(), error) {
	fd, ok := fileDescriptor(r)
	if !ok {
		return nil, nil
	}
	orig, err := unix.IoctlGetTermios(fd, termiosGetReq)
	if err != nil {
		return nil, err
	}
	raw := *orig
	raw.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL | unix.IXON
	raw.Oflag &^= unix.OPOST
	raw.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	raw.Cflag &^= unix.CSIZE | unix.PARENB
	raw.Cflag |= unix.CS8
	raw.Cc[unix.VMIN] = 1
	raw.Cc[unix.VTIME] = 0
	if err := unix.IoctlSetTermios(fd, termiosSetReq, &raw); err != nil {
		return nil, err
	}
	return func() {
		_ = unix.IoctlSetTermios(fd, termiosSetReq, orig)
	}, nil
}

func (osPTYTerminal) Size(r io.Reader) (ptySize, bool) {
	fd, ok := fileDescriptor(r)
	if !ok {
		return ptySize{}, false
	}
	ws, err := unix.IoctlGetWinsize(fd, unix.TIOCGWINSZ)
	if err != nil || ws.Col == 0 || ws.Row == 0 {
		return ptySize{}, false
	}
	return ptySize{Cols: uint32(ws.Col), Rows: uint32(ws.Row)}, true
}

func (t osPTYTerminal) WatchResize(ctx context.Context, r io.Reader) <-chan ptySize {
	if !t.IsTTY(r) {
		return nil
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGWINCH)
	out := make(chan ptySize, 1)
	go func() {
		defer signal.Stop(sigCh)
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case <-sigCh:
				if sz, ok := t.Size(r); ok {
					select {
					case out <- sz:
					default:
					}
				}
			}
		}
	}()
	return out
}
