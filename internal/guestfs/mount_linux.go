//go:build linux

package guestfs

import (
	"bufio"
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

func defaultMountServerFactory(fs fuse.RawFileSystem, mountPoint string, opts *fuse.MountOptions) (fuseServer, error) {
	return fuse.NewServer(fs, mountPoint, opts)
}

func lazyDetachMount(mountPoint string) error {
	return unix.Unmount(mountPoint, unix.MNT_DETACH)
}

func unescapeMountInfoField(s string) string {
	if !strings.Contains(s, "\\") {
		return s
	}
	var buf bytes.Buffer
	buf.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] == '\\' && i+3 < len(s) &&
			s[i+1] >= '0' && s[i+1] <= '7' &&
			s[i+2] >= '0' && s[i+2] <= '7' &&
			s[i+3] >= '0' && s[i+3] <= '7' {
			val, err := strconv.ParseUint(s[i+1:i+4], 8, 8)
			if err == nil {
				buf.WriteByte(byte(val))
				i += 4
				continue
			}
		}
		buf.WriteByte(s[i])
		i++
	}
	return buf.String()
}

func isMountPointActive(mountPoint string) (bool, error) {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		return false, err
	}
	defer func() { _ = file.Close() }()

	target := filepath.Clean(mountPoint)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(strings.TrimSpace(scanner.Text()))
		if len(fields) < 5 {
			continue
		}
		if filepath.Clean(unescapeMountInfoField(fields[4])) == target {
			return true, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return false, err
	}
	return false, nil
}
