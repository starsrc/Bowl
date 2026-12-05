//go:build !linux

package guestagent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/starsrc/bowl/internal/guestproto"
)

type pollingWatcher struct{}

func DefaultWatcherBackend() WatcherBackend {
	return pollingWatcher{}
}

type fileSnapshot struct {
	modUnixNano int64
	size        int64
}

func (pollingWatcher) Watch(ctx context.Context, path string, maxQueue int) (<-chan guestproto.WatchEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if path == "" {
		return nil, fmt.Errorf("%w: watch path is required", ErrInvalidArgument)
	}
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	qSize := clampWatchQueue(maxQueue)
	out := make(chan guestproto.WatchEvent, qSize)
	prev := snapshotDir(path)

	go func() {
		defer close(out)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				curr := snapshotDir(path)
				for name, curSnap := range curr {
					oldSnap, exists := prev[name]
					if !exists {
						enqueueWatchEvent(out, guestproto.WatchEvent{Path: filepath.Join(path, name), Op: "create"}, path)
					} else if curSnap != oldSnap {
						enqueueWatchEvent(out, guestproto.WatchEvent{Path: filepath.Join(path, name), Op: "modify"}, path)
					}
				}
				for name := range prev {
					if _, exists := curr[name]; !exists {
						enqueueWatchEvent(out, guestproto.WatchEvent{Path: filepath.Join(path, name), Op: "remove"}, path)
					}
				}
				prev = curr
			}
		}
	}()
	return out, nil
}

func snapshotDir(path string) map[string]fileSnapshot {
	res := make(map[string]fileSnapshot)
	entries, err := os.ReadDir(path)
	if err != nil {
		return res
	}
	for _, entry := range entries {
		info, iErr := entry.Info()
		if iErr != nil {
			continue
		}
		res[entry.Name()] = fileSnapshot{
			modUnixNano: info.ModTime().UnixNano(),
			size:        info.Size(),
		}
	}
	return res
}
