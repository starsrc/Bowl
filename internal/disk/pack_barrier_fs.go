package disk

import (
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2/vfs"
)

type packBarrierFS struct {
	vfs.FS
	hook atomic.Pointer[func(source string) error]
}

func newPackBarrierFS(base vfs.FS) *packBarrierFS {
	if base == nil {
		base = vfs.Default
	}
	return &packBarrierFS{FS: base}
}

func (f *packBarrierFS) bind(fn func(source string) error) {
	if f == nil {
		return
	}
	if fn == nil {
		f.hook.Store(nil)
		return
	}
	f.hook.Store(&fn)
}

func (f *packBarrierFS) runBarrier(source string) error {
	if f == nil {
		return nil
	}
	fnPtr := f.hook.Load()
	if fnPtr == nil || *fnPtr == nil {
		return nil
	}
	return (*fnPtr)(source)
}

func (f *packBarrierFS) Unwrap() vfs.FS {
	return f.FS
}

func packBarrierSource(name string) (string, bool) {
	base := filepath.Base(name)
	switch {
	case strings.HasSuffix(base, ".sst"):
		return "pebble_sst_sync", true
	case strings.HasPrefix(base, "MANIFEST-"):
		return "pebble_manifest_sync", true
	case strings.HasSuffix(base, ".log"):
		return "pebble_wal_sync", true
	default:
		return "", false
	}
}

func (f *packBarrierFS) wrapFile(name string, file vfs.File) vfs.File {
	if file == nil {
		return nil
	}
	source, intercept := packBarrierSource(name)
	if !intercept {
		return file
	}
	return &packBarrierFile{
		File:    file,
		barrier: f,
		source:  source,
	}
}

func (f *packBarrierFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	return f.wrapFile(name, file), nil
}

func (f *packBarrierFS) OpenReadWrite(name string, category vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := f.FS.OpenReadWrite(name, category, opts...)
	if err != nil {
		return nil, err
	}
	return f.wrapFile(name, file), nil
}

func (f *packBarrierFS) ReuseForWrite(oldname, newname string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := f.FS.ReuseForWrite(oldname, newname, category)
	if err != nil {
		return nil, err
	}
	return f.wrapFile(newname, file), nil
}

type packBarrierFile struct {
	vfs.File
	barrier *packBarrierFS
	source  string
}

func (f *packBarrierFile) Sync() error {
	if err := f.barrier.runBarrier(f.source); err != nil {
		if f.source == "pebble_wal_sync" {
			return nil
		}
		return err
	}
	return f.File.Sync()
}

func (f *packBarrierFile) SyncData() error {
	if err := f.barrier.runBarrier(f.source); err != nil {
		if f.source == "pebble_wal_sync" {
			return nil
		}
		return err
	}
	return f.File.SyncData()
}

func (f *packBarrierFile) SyncTo(length int64) (bool, error) {
	if err := f.barrier.runBarrier(f.source); err != nil {
		if f.source == "pebble_wal_sync" {
			return false, nil
		}
		return false, err
	}
	return f.File.SyncTo(length)
}

type diskPebbleHooks struct {
	barrierFS       *packBarrierFS
	onBackgroundErr atomic.Pointer[func(error)]
}

func newDiskPebbleHooks(base vfs.FS) *diskPebbleHooks {
	return &diskPebbleHooks{
		barrierFS: newPackBarrierFS(base),
	}
}

func (h *diskPebbleHooks) bindBackgroundError(fn func(error)) {
	if h == nil {
		return
	}
	if fn == nil {
		h.onBackgroundErr.Store(nil)
		return
	}
	h.onBackgroundErr.Store(&fn)
}
