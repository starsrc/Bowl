//go:build !linux

package envd

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

type pollEntryState struct {
	modTime time.Time
	size    int64
	mode    os.FileMode
}

func startDirWatcher(ctx context.Context, rootDir string, recursive, includeEntry bool) (<-chan watchFilesystemEvent, <-chan error, error) {
	prev, err := snapshotDir(rootDir, recursive)
	if err != nil {
		return nil, nil, err
	}

	events := make(chan watchFilesystemEvent, 128)
	errCh := make(chan error, 1)

	go func() {
		defer close(events)
		defer close(errCh)

		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				curr, snapErr := snapshotDir(rootDir, recursive)
				if snapErr != nil {
					if os.IsNotExist(snapErr) {
						return
					}
					errCh <- snapErr
					return
				}
				for rel, st := range curr {
					old, existed := prev[rel]
					var evType string
					switch {
					case !existed:
						evType = eventTypeCreate
					case old.mode != st.mode:
						evType = eventTypeChmod
					case !old.modTime.Equal(st.modTime) || old.size != st.size:
						evType = eventTypeWrite
					}
					if evType == "" {
						continue
					}
					ev := watchFilesystemEvent{
						Name: rel,
						Type: evType,
					}
					if includeEntry {
						full := filepath.Join(rootDir, filepath.FromSlash(rel))
						if info, infoErr := buildEntryInfo(full); infoErr == nil {
							ev.Entry = &info
						}
					}
					select {
					case events <- ev:
					case <-ctx.Done():
						return
					}
				}
				for rel := range prev {
					if _, exists := curr[rel]; !exists {
						ev := watchFilesystemEvent{
							Name: rel,
							Type: eventTypeRemove,
						}
						select {
						case events <- ev:
						case <-ctx.Done():
							return
						}
					}
				}
				prev = curr
			}
		}
	}()

	return events, errCh, nil
}

func snapshotDir(rootDir string, recursive bool) (map[string]pollEntryState, error) {
	out := make(map[string]pollEntryState)
	if !recursive {
		entries, err := os.ReadDir(rootDir)
		if err != nil {
			return nil, err
		}
		for _, de := range entries {
			info, infoErr := de.Info()
			if infoErr != nil {
				continue
			}
			out[de.Name()] = pollEntryState{
				modTime: info.ModTime(),
				size:    info.Size(),
				mode:    info.Mode(),
			}
		}
		return out, nil
	}

	err := filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if path == rootDir {
			return nil
		}
		rel, relErr := filepath.Rel(rootDir, path)
		if relErr != nil {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return nil
		}
		out[filepath.ToSlash(rel)] = pollEntryState{
			modTime: info.ModTime(),
			size:    info.Size(),
			mode:    info.Mode(),
		}
		return nil
	})
	return out, err
}
