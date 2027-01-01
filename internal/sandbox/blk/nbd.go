//go:build linux

package blk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	nbdSetSock       uint = 0xab00
	nbdSetBlkSize    uint = 0xab01
	nbdDoIt          uint = 0xab03
	nbdClearSock     uint = 0xab04
	nbdSetSizeBlocks uint = 0xab07
	nbdDisconnect    uint = 0xab08
	nbdSetFlags      uint = 0xab0a

	nbdFlagHasFlags  = 1 << 0
	nbdFlagSendFlush = 1 << 2
	nbdFlagSendTrim  = 1 << 5
)

type NBDPool struct {
	free chan string
}

type NBDAttachment struct {
	DevicePath string
	disk       *COWDisk
	closeOnce  sync.Once

	pool    *NBDPool
	devFile *os.File
	sock    *os.File
	wg      sync.WaitGroup
}

func NewNBDPool(maxDevices int) (*NBDPool, error) {
	if maxDevices <= 0 {
		return nil, fmt.Errorf("blk: invalid nbd maxDevices %d", maxDevices)
	}
	free := make(chan string, maxDevices)
	for i := range maxDevices {
		dev := fmt.Sprintf("/dev/nbd%d", i)
		if _, err := os.Stat(dev); err != nil {
			return nil, fmt.Errorf("blk: nbd device %s unavailable: %w", dev, err)
		}
		free <- dev
	}
	return &NBDPool{free: free}, nil
}

func (p *NBDPool) Attach(ctx context.Context, disk *COWDisk) (*NBDAttachment, error) {
	var devPath string
	select {
	case devPath = <-p.free:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	ok := false
	defer func() {
		if !ok {
			p.free <- devPath
		}
	}()

	devFile, err := os.OpenFile(devPath, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !ok {
			devFile.Close()
		}
	}()

	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		return nil, err
	}
	sock := os.NewFile(uintptr(fds[1]), "nbd-sock")
	defer func() {
		if !ok {
			sock.Close()
		}
	}()

	devFd := int(devFile.Fd())
	setupErr := unix.IoctlSetInt(devFd, nbdSetBlkSize, BlockSize)
	if setupErr == nil {
		setupErr = unix.IoctlSetInt(devFd, nbdSetSizeBlocks, int(disk.Size()/BlockSize))
	}
	flags := nbdFlagHasFlags | nbdFlagSendFlush | nbdFlagSendTrim
	if disk.ReadOnly() {
		flags = nbdFlagHasFlags
	}
	if setupErr == nil {
		setupErr = unix.IoctlSetInt(devFd, nbdSetFlags, flags)
	}
	if setupErr == nil {
		setupErr = unix.IoctlSetInt(devFd, nbdSetSock, fds[0])
	}
	_ = unix.Close(fds[0])
	if setupErr != nil {
		return nil, setupErr
	}

	att := &NBDAttachment{
		DevicePath: devPath,
		disk:       disk,
		pool:       p,
		devFile:    devFile,
		sock:       sock,
	}
	att.wg.Add(2)
	go func() {
		defer att.wg.Done()
		_ = serveNBD(sock, att.disk)
	}()
	go func() {
		defer att.wg.Done()

		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		sigurg := uint64(1) << (uint(unix.SIGURG) - 1)
		var oldMask uint64
		_, _, _ = unix.Syscall6(unix.SYS_RT_SIGPROCMASK, unix.SIG_BLOCK, uintptr(unsafe.Pointer(&sigurg)), uintptr(unsafe.Pointer(&oldMask)), 8, 0, 0)
		defer unix.Syscall6(unix.SYS_RT_SIGPROCMASK, unix.SIG_SETMASK, uintptr(unsafe.Pointer(&oldMask)), 0, 8, 0, 0)
		_ = unix.IoctlSetInt(devFd, nbdDoIt, 0)
	}()

	sizePath := filepath.Join("/sys/block", filepath.Base(devPath), "size")
	wantSectors := strconv.FormatInt(disk.Size()/512, 10)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if raw, err := os.ReadFile(sizePath); err == nil && string(bytes.TrimSpace(raw)) == wantSectors {
			break
		}
		select {
		case <-ctx.Done():
			_ = att.Detach()
			ok = true
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}

	ok = true
	return att, nil
}

func (a *NBDAttachment) Detach() error {
	var retErr error
	a.closeOnce.Do(func() {
		devFd := int(a.devFile.Fd())
		retErr = errors.Join(
			unix.IoctlSetInt(devFd, nbdDisconnect, 0),
			unix.IoctlSetInt(devFd, nbdClearSock, 0),
		)
		_ = unix.Shutdown(int(a.sock.Fd()), unix.SHUT_RDWR)
		a.wg.Wait()
		retErr = errors.Join(retErr, a.sock.Close(), a.devFile.Close())
		a.pool.free <- a.DevicePath
	})
	return retErr
}
