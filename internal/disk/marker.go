package disk

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const catalogMarkerPrefix = "marker.catalog."

type diskMarkerInfo struct {
	exists bool
	name   string
	epoch  uint64
	clean  bool
	stale  []string
}

func formatDiskMarkerName(epoch uint64, clean bool) string {
	state := "dirty"
	if clean {
		state = "clean"
	}
	return fmt.Sprintf("%s%d.%s", catalogMarkerPrefix, epoch, state)
}

func parseDiskMarkerName(name string) (epoch uint64, clean, ok bool) {
	if !strings.HasPrefix(name, catalogMarkerPrefix) {
		return 0, false, false
	}
	rest := strings.TrimPrefix(name, catalogMarkerPrefix)
	dot := strings.IndexByte(rest, '.')
	if dot <= 0 || dot == len(rest)-1 {
		return 0, false, false
	}
	ep, err := strconv.ParseUint(rest[:dot], 10, 64)
	if err != nil {
		return 0, false, false
	}
	switch rest[dot+1:] {
	case "clean":
		return ep, true, true
	case "dirty":
		return ep, false, true
	default:
		return 0, false, false
	}
}

func scanDiskMarker(diskDir string) (diskMarkerInfo, error) {
	entries, err := os.ReadDir(diskDir)
	if err != nil {
		return diskMarkerInfo{}, err
	}

	var info diskMarkerInfo
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		ep, clean, ok := parseDiskMarkerName(name)
		if !ok {
			continue
		}
		if !info.exists {
			info.exists = true
			info.name = name
			info.epoch = ep
			info.clean = clean
			continue
		}
		if ep > info.epoch || (ep == info.epoch && !clean && info.clean) {
			info.stale = append(info.stale, info.name)
			info.name = name
			info.epoch = ep
			info.clean = clean
		} else {
			info.stale = append(info.stale, name)
		}
	}
	return info, nil
}

func writeDiskMarker(diskDir, prevName string, nextEpoch uint64, clean bool, stale []string) (string, error) {
	nextName := formatDiskMarkerName(nextEpoch, clean)
	nextPath := filepath.Join(diskDir, nextName)

	renamed := false
	if prevName != "" && prevName != nextName {
		prevPath := filepath.Join(diskDir, prevName)
		if err := os.Rename(prevPath, nextPath); err == nil {
			renamed = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}

	if !renamed {
		f, err := os.OpenFile(nextPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			return "", err
		}
		if closeErr := f.Close(); closeErr != nil {
			return "", closeErr
		}
		if prevName != "" && prevName != nextName {
			if rmErr := os.Remove(filepath.Join(diskDir, prevName)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return "", rmErr
			}
		}
	}

	for _, name := range stale {
		if name == "" || name == nextName {
			continue
		}
		if rmErr := os.Remove(filepath.Join(diskDir, name)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return "", rmErr
		}
	}

	if err := syncDir(diskDir); err != nil {
		return "", err
	}
	return nextName, nil
}

func verifyDiskCleanMarker(diskDir string, expectedEpoch uint64) bool {
	if expectedEpoch == 0 {
		return false
	}
	path := filepath.Join(diskDir, formatDiskMarkerName(expectedEpoch, true))
	fi, err := os.Stat(path)
	return err == nil && !fi.IsDir()
}
