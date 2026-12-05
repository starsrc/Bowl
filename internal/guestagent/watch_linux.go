//go:build linux

package guestagent

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/starsrc/bowl/internal/guestproto"
)

type linuxInotifyWatcher struct{}

func DefaultWatcherBackend() WatcherBackend {
	return linuxInotifyWatcher{}
}

func (linuxInotifyWatcher) Watch(ctx context.Context, path string, maxQueue int) (<-chan guestproto.WatchEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if path == "" {
		return nil, fmt.Errorf("%w: watch path is required", ErrInvalidArgument)
	}
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return nil, fmt.Errorf("inotify_init1: %w", err)
	}
	const mask = unix.IN_CREATE | unix.IN_MODIFY | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO | unix.IN_CLOSE_WRITE | unix.IN_ATTRIB
	if _, err := unix.InotifyAddWatch(fd, path, mask); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("inotify_add_watch %q: %w", path, err)
	}

	file := os.NewFile(uintptr(fd), "inotify")
	qSize := clampWatchQueue(maxQueue)
	out := make(chan guestproto.WatchEvent, qSize)

	stopClose := context.AfterFunc(ctx, func() {
		_ = file.SetReadDeadline(time.Now())
		_ = file.Close()
	})

	go func() {
		defer stopClose()
		defer close(out)
		defer func() { _ = file.Close() }()

		buf := make([]byte, 8192)
		for {
			n, rErr := file.Read(buf)
			if n > 0 {
				parseInotifyEvents(buf[:n], path, out)
			}
			if rErr != nil {
				if ctx.Err() != nil || errors.Is(rErr, os.ErrClosed) {
					return
				}
				return
			}
		}
	}()

	return out, nil
}

func parseInotifyEvents(buf []byte, basePath string, out chan guestproto.WatchEvent) {
	const headerLen = unix.SizeofInotifyEvent
	for offset := 0; offset+headerLen <= len(buf); {
		mask := binary.NativeEndian.Uint32(buf[offset+4 : offset+8])
		nameLen := int(binary.NativeEndian.Uint32(buf[offset+12 : offset+16]))
		offset += headerLen
		if offset+nameLen > len(buf) {
			break
		}
		rawName := buf[offset : offset+nameLen]
		offset += nameLen

		if mask&unix.IN_Q_OVERFLOW != 0 {
			enqueueWatchEvent(out, guestproto.WatchEvent{Path: basePath, Op: "overflow", Overflow: true}, basePath)
			continue
		}
		name := string(bytes.TrimRight(rawName, "\x00"))
		evPath := basePath
		if name != "" {
			evPath = filepath.Join(basePath, name)
		}
		op := inotifyMaskToOp(mask)
		if op == "" {
			continue
		}
		enqueueWatchEvent(out, guestproto.WatchEvent{Path: evPath, Op: op}, basePath)
	}
}

func inotifyMaskToOp(mask uint32) string {
	switch {
	case mask&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0:
		return "create"
	case mask&(unix.IN_DELETE|unix.IN_MOVED_FROM) != 0:
		return "remove"
	case mask&(unix.IN_MODIFY|unix.IN_CLOSE_WRITE|unix.IN_ATTRIB) != 0:
		return "modify"
	default:
		return ""
	}
}
