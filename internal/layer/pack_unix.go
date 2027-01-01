//go:build linux || darwin

package layer

import (
	"bytes"
	"errors"
	"strings"

	"golang.org/x/sys/unix"
)

func inspectFileMeta(fullPath string) (fileMeta, error) {
	var st unix.Stat_t
	if err := unix.Lstat(fullPath, &st); err != nil {
		return fileMeta{}, err
	}
	meta := fileMeta{
		uid:      st.Uid,
		gid:      st.Gid,
		dev:      uint64(st.Dev),
		ino:      st.Ino,
		nlink:    uint64(st.Nlink),
		devMajor: int64(unix.Major(uint64(st.Rdev))),
		devMinor: int64(unix.Minor(uint64(st.Rdev))),
	}

	sz, err := unix.Llistxattr(fullPath, nil)
	if err != nil {
		if isUnsupportedXattrErr(err) {
			return meta, nil
		}
		return fileMeta{}, err
	}
	if sz <= 0 {
		return meta, nil
	}
	buf := make([]byte, sz)
	n, err := unix.Llistxattr(fullPath, buf)
	if err != nil {
		return fileMeta{}, err
	}
	for _, rawName := range bytes.Split(buf[:n], []byte{0}) {
		if len(rawName) == 0 {
			continue
		}
		name := string(rawName)
		if strings.HasPrefix(name, "trusted.overlay.") || strings.HasPrefix(name, "user.overlay.") {
			continue
		}
		vsz, err := unix.Lgetxattr(fullPath, name, nil)
		if err != nil {
			if isUnsupportedXattrErr(err) || errors.Is(err, unix.ENODATA) {
				continue
			}
			return fileMeta{}, err
		}
		val := make([]byte, vsz)
		if vsz > 0 {
			vn, err := unix.Lgetxattr(fullPath, name, val)
			if err != nil {
				return fileMeta{}, err
			}
			val = val[:vn]
		}
		if meta.xattrs == nil {
			meta.xattrs = make(map[string][]byte)
		}
		meta.xattrs[name] = val
	}
	return meta, nil
}

func isUnsupportedXattrErr(err error) bool {
	return errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EPERM)
}
