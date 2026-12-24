//go:build linux

package envd

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

const inotifyWatchMask = uint32(
	syscall.IN_CREATE |
		syscall.IN_MODIFY |
		syscall.IN_CLOSE_WRITE |
		syscall.IN_DELETE |
		syscall.IN_DELETE_SELF |
		syscall.IN_MOVED_FROM |
		syscall.IN_MOVED_TO |
		syscall.IN_ATTRIB,
)

func startDirWatcher(ctx context.Context, rootDir string, recursive, includeEntry bool) (<-chan watchFilesystemEvent, <-chan error, error) {
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), "inotify")
	rawConn, err := f.SyscallConn()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}

	wdToDir := make(map[int]string)
	dirToWD := make(map[string]int)

	addWatch := func(dir string) error {
		if _, exists := dirToWD[dir]; exists {
			return nil
		}
		var (
			wd     int
			addErr error
		)
		ctrlErr := rawConn.Control(func(u uintptr) {
			wd, addErr = syscall.InotifyAddWatch(int(u), dir, inotifyWatchMask)
		})
		if ctrlErr != nil {
			return ctrlErr
		}
		if addErr != nil {
			return addErr
		}
		wdToDir[wd] = dir
		dirToWD[dir] = wd
		return nil
	}

	addTree := func(base string) error {
		if !recursive {
			return addWatch(base)
		}
		return filepath.WalkDir(base, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if os.IsNotExist(walkErr) {
					return nil
				}
				return walkErr
			}
			if d.IsDir() {
				if addErr := addWatch(path); addErr != nil && !os.IsNotExist(addErr) {
					return addErr
				}
			}
			return nil
		})
	}

	if err := addTree(rootDir); err != nil {
		_ = f.Close()
		return nil, nil, err
	}

	events := make(chan watchFilesystemEvent, 128)
	errCh := make(chan error, 1)

	go func() {
		<-ctx.Done()
		_ = f.Close()
	}()

	go func() {
		defer close(events)
		defer close(errCh)
		defer f.Close()

		buf := make([]byte, 32*1024)
		for {
			n, readErr := f.Read(buf)
			if readErr != nil {
				if ctx.Err() != nil || errors.Is(readErr, os.ErrClosed) {
					return
				}
				errCh <- readErr
				return
			}
			offset := 0
			for offset+syscall.SizeofInotifyEvent <= n {
				raw := (*syscall.InotifyEvent)(unsafe.Pointer(&buf[offset]))
				nameEnd := offset + syscall.SizeofInotifyEvent + int(raw.Len)
				if nameEnd > n {
					break
				}
				var name string
				if raw.Len > 0 {
					nameBytes := buf[offset+syscall.SizeofInotifyEvent : nameEnd]
					name = string(bytes.TrimRight(nameBytes, "\x00"))
				}
				offset = nameEnd

				wd := int(raw.Wd)
				mask := raw.Mask

				if mask&syscall.IN_IGNORED != 0 {
					if dir, ok := wdToDir[wd]; ok {
						delete(wdToDir, wd)
						delete(dirToWD, dir)
					}
					continue
				}

				dir, ok := wdToDir[wd]
				if !ok {
					continue
				}
				fullPath := dir
				if name != "" {
					fullPath = filepath.Join(dir, name)
				}

				if recursive && mask&syscall.IN_ISDIR != 0 && mask&(syscall.IN_CREATE|syscall.IN_MOVED_TO) != 0 {
					_ = addTree(fullPath)
				}

				evType := mapInotifyMask(mask)
				if evType == eventTypeUnspecified {
					continue
				}

				relName, relErr := filepath.Rel(rootDir, fullPath)
				if relErr != nil || relName == "." {
					relName = name
				}
				ev := watchFilesystemEvent{
					Name: filepath.ToSlash(relName),
					Type: evType,
				}
				if includeEntry && evType != eventTypeRemove {
					if info, infoErr := buildEntryInfo(fullPath); infoErr == nil {
						ev.Entry = &info
					}
				}
				select {
				case events <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	return events, errCh, nil
}

func mapInotifyMask(mask uint32) string {
	switch {
	case mask&syscall.IN_CREATE != 0:
		return eventTypeCreate
	case mask&(syscall.IN_DELETE|syscall.IN_DELETE_SELF) != 0:
		return eventTypeRemove
	case mask&(syscall.IN_MOVED_FROM|syscall.IN_MOVED_TO) != 0:
		return eventTypeRename
	case mask&(syscall.IN_MODIFY|syscall.IN_CLOSE_WRITE) != 0:
		return eventTypeWrite
	case mask&syscall.IN_ATTRIB != 0:
		return eventTypeChmod
	default:
		return eventTypeUnspecified
	}
}
