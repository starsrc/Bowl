package wschan

import (
	"context"
	"strings"

	"github.com/starsrc/bowl/internal/fsmodel"
	"github.com/starsrc/bowl/internal/vfs"
)

type HardeningPolicy struct {
	DenyDeviceMknod      bool
	StripSUIDSGID        bool
	DenyPrivilegedXattrs bool
}

func DefaultGuestHardening() HardeningPolicy {
	return HardeningPolicy{
		DenyDeviceMknod:      true,
		StripSUIDSGID:        true,
		DenyPrivilegedXattrs: true,
	}
}

func isPrivilegedXattr(name string) bool {
	return strings.HasPrefix(name, "security.") ||
		strings.HasPrefix(name, "trusted.") ||
		strings.HasPrefix(name, "system.")
}

type guardedBackend struct {
	vfs.Backend
	policy HardeningPolicy
}

func newGuardedBackend(base vfs.Backend, policy HardeningPolicy) vfs.Backend {
	return &guardedBackend{
		Backend: base,
		policy:  policy,
	}
}

func (g *guardedBackend) stripSpecialBits(mode uint32) uint32 {
	if !g.policy.StripSUIDSGID {
		return mode
	}
	return mode &^ (fsmodel.ModeSetUID | fsmodel.ModeSetGID)
}

func (g *guardedBackend) Create(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error) {
	return g.Backend.Create(ctx, parentIno, name, g.stripSpecialBits(mode), uid, gid)
}

func (g *guardedBackend) CreateTmpfile(ctx context.Context, parentIno uint64, mode, uid, gid uint32, exclusive bool) (fsmodel.Inode, error) {
	return g.Backend.CreateTmpfile(ctx, parentIno, g.stripSpecialBits(mode), uid, gid, exclusive)
}

func (g *guardedBackend) Mkdir(ctx context.Context, parentIno uint64, name string, mode, uid, gid uint32) (fsmodel.Inode, error) {
	return g.Backend.Mkdir(ctx, parentIno, name, g.stripSpecialBits(mode), uid, gid)
}

func (g *guardedBackend) Mknod(ctx context.Context, parentIno uint64, name string, mode, uid, gid, rdev uint32) (fsmodel.Inode, error) {
	if g.policy.DenyDeviceMknod {
		modeType := mode & fsmodel.ModeTypeMask
		if modeType == fsmodel.ModeBlock || modeType == fsmodel.ModeChar {
			return fsmodel.Inode{}, fsmodel.ErrPerm
		}
	}
	return g.Backend.Mknod(ctx, parentIno, name, g.stripSpecialBits(mode), uid, gid, rdev)
}

func (g *guardedBackend) SetAttr(ctx context.Context, ino uint64, req fsmodel.SetAttrReq) (fsmodel.Inode, error) {
	if g.policy.StripSUIDSGID && req.Mode != nil {
		stripped := *req.Mode &^ (fsmodel.ModeSetUID | fsmodel.ModeSetGID)
		req.Mode = &stripped
	}
	return g.Backend.SetAttr(ctx, ino, req)
}

func (g *guardedBackend) GetXattr(ctx context.Context, ino uint64, name string) ([]byte, error) {
	if g.policy.DenyPrivilegedXattrs && isPrivilegedXattr(name) {
		return nil, fsmodel.ErrNoData
	}
	return g.Backend.GetXattr(ctx, ino, name)
}

func (g *guardedBackend) ListXattr(ctx context.Context, ino uint64) ([]string, error) {
	names, err := g.Backend.ListXattr(ctx, ino)
	if err != nil || !g.policy.DenyPrivilegedXattrs {
		return names, err
	}
	filtered := make([]string, 0, len(names))
	for _, n := range names {
		if !isPrivilegedXattr(n) {
			filtered = append(filtered, n)
		}
	}
	return filtered, nil
}

func (g *guardedBackend) SetXattr(ctx context.Context, ino uint64, name string, value []byte, flags uint32) error {
	if g.policy.DenyPrivilegedXattrs && isPrivilegedXattr(name) {
		return fsmodel.ErrPerm
	}
	return g.Backend.SetXattr(ctx, ino, name, value, flags)
}

func (g *guardedBackend) RemoveXattr(ctx context.Context, ino uint64, name string) error {
	if g.policy.DenyPrivilegedXattrs && isPrivilegedXattr(name) {
		return fsmodel.ErrPerm
	}
	return g.Backend.RemoveXattr(ctx, ino, name)
}
