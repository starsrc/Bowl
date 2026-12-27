package volume

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"unicode/utf8"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const (
	defaultFileMode uint32 = 0o644
	defaultDirMode  uint32 = 0o755
	maxFileMode     uint32 = 0o7777
)

type WritePathOptions struct {
	Mode uint32
}

func normalizePath(p string) (string, error) {
	if !utf8.ValidString(p) {
		return "", fmt.Errorf("%w: path is not valid UTF-8", ErrInvalidInput)
	}
	if strings.IndexByte(p, 0) >= 0 {
		return "", fmt.Errorf("%w: path must not contain NUL byte", ErrInvalidInput)
	}
	return path.Clean("/" + p), nil
}

func pathCoveredByScope(p, scope string) bool {
	if scope == "" || scope == "/" {
		return true
	}
	return p == scope || strings.HasPrefix(p, scope+"/")
}

func (s *Store) StatPath(ctx context.Context, volID VolumeID, ref, path string) (layer.Attr, error) {
	layerID, cleanPath, err := s.resolveReadablePath(ctx, volID, ref, path)
	if err != nil {
		return layer.Attr{}, err
	}
	attr, err := s.layers.ResolvePath(ctx, layerID, cleanPath, false)
	if err != nil {
		return layer.Attr{}, mapLayerErr(err)
	}
	return attr, nil
}

func (s *Store) ReadDir(ctx context.Context, volID VolumeID, ref, path string) ([]layer.DirEntry, error) {
	layerID, cleanPath, err := s.resolveReadablePath(ctx, volID, ref, path)
	if err != nil {
		return nil, err
	}
	attr, err := s.layers.ResolvePath(ctx, layerID, cleanPath, true)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	if attr.Kind != layer.KindDir {
		return nil, fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotDir)
	}
	entries, err := s.layers.ReadDir(ctx, layerID, attr.Ino)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	return entries, nil
}

func (s *Store) ReadFile(ctx context.Context, volID VolumeID, ref, path string) ([]byte, error) {
	layerID, cleanPath, err := s.resolveReadablePath(ctx, volID, ref, path)
	if err != nil {
		return nil, err
	}
	attr, err := s.layers.ResolvePath(ctx, layerID, cleanPath, true)
	if err != nil {
		return nil, mapLayerErr(err)
	}
	if err := requireRegular(attr); err != nil {
		return nil, err
	}
	if attr.Size == 0 {
		return []byte{}, nil
	}

	buf := make([]byte, attr.Size)
	var off int64
	for off < attr.Size {
		n, err := s.layers.ReadAt(ctx, layerID, attr.Ino, buf[off:], off)
		off += int64(n)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, mapLayerErr(err)
		}
		if n == 0 {
			break
		}
	}
	return buf[:off], nil
}

func (s *Store) WriteFile(ctx context.Context, volID VolumeID, branch, path string, data []byte, opts WritePathOptions) (Branch, error) {
	mode := opts.Mode
	if mode == 0 {
		mode = defaultFileMode
	}
	return s.mutateBranchPath(ctx, volID, branch, path, func(cleanPath string) error {
		if cleanPath == "/" {
			return fmt.Errorf("%w: cannot write file at root path \"/\"", ErrInvalidInput)
		}
		if mode > maxFileMode {
			return fmt.Errorf("%w: mode 0%o exceeds 07777", ErrInvalidInput, mode)
		}
		return nil
	}, func(u *tempUpper, cleanPath string) error {
		parentIno, name, err := u.ensureParentDirs(ctx, cleanPath)
		if err != nil {
			return err
		}
		attr, err := u.prepareRegularFile(ctx, parentIno, name, mode, opts.Mode != 0)
		if err != nil {
			return err
		}
		_, err = u.writeFile(ctx, attr.Ino, bytes.NewReader(data))
		return mapLayerErr(err)
	})
}

func (s *Store) DeletePath(ctx context.Context, volID VolumeID, branch, path string) (Branch, error) {
	return s.mutateBranchPath(ctx, volID, branch, path, func(cleanPath string) error {
		if cleanPath == "/" {
			return fmt.Errorf("%w: cannot delete root path \"/\"", ErrInvalidInput)
		}
		return nil
	}, func(u *tempUpper, cleanPath string) error {
		parentIno, name, err := u.lookupParentDir(ctx, cleanPath)
		if err != nil {
			return err
		}
		attr, err := u.lookup(ctx, parentIno, name)
		if err != nil {
			return mapLayerErr(err)
		}
		return u.removeEntryRecursive(ctx, parentIno, name, attr)
	})
}

func (s *Store) resolveReadablePath(ctx context.Context, volID VolumeID, ref, path string) (layer.LayerID, string, error) {
	if ctx == nil {
		return "", "", ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return "", "", err
	}
	if err := validateRefInput(ref); err != nil {
		return "", "", err
	}
	cleanPath, err := normalizePath(path)
	if err != nil {
		return "", "", err
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	layerID, err := s.resolveReadableLayer(ctx, volID, ref)
	if err != nil {
		return "", "", err
	}
	return layerID, cleanPath, nil
}

func (s *Store) mutateBranchPath(
	ctx context.Context,
	volID VolumeID,
	branch, path string,
	validate func(cleanPath string) error,
	mutate func(u *tempUpper, cleanPath string) error,
) (Branch, error) {
	if ctx == nil {
		return Branch{}, ErrNilContext
	}
	if err := ValidateVolumeID(volID); err != nil {
		return Branch{}, err
	}
	if err := ValidateRefName(branch); err != nil {
		return Branch{}, err
	}
	cleanPath, err := normalizePath(path)
	if err != nil {
		return Branch{}, err
	}
	if err := validate(cleanPath); err != nil {
		return Branch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Branch{}, err
	}

	vol, branchRow, commitRow, err := s.loadBranchState(ctx, volID, branch, true)
	if err != nil {
		return Branch{}, err
	}
	baseLayerID, baseUsage := effectiveBranchLayerAndUsage(branchRow, commitRow)

	u, err := s.openTempUpper(ctx, vol, baseLayerID, baseUsage)
	if err != nil {
		return Branch{}, err
	}
	defer s.closeTempUpper(ctx, u)

	if err := mutate(u, cleanPath); err != nil {
		return Branch{}, err
	}

	var (
		updatedRow sqlcgen.VolumeBranch
		reclaim    []string
	)
	consumed, err := u.commitLocked(func(stagingID layer.LayerID, usage Usage) (bool, error) {
		if _, err := s.layers.Seal(ctx, stagingID); err != nil {
			return true, mapLayerErr(err)
		}
		err := s.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
			if _, err := q.GetVolumeForUpdate(ctx, string(volID)); err != nil {
				return mapNotFoundErr(err)
			}
			now := s.nowUnixNano()
			expiredReclaim, err := expireMountsAndCollectUnreferencedTx(ctx, q, now)
			if err != nil {
				return err
			}
			reclaim = append(reclaim, expiredReclaim...)
			curBranch, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
				VolumeID: string(volID),
				Name:     branch,
			})
			if err != nil {
				return mapNotFoundErr(err)
			}
			if err := ensureNoActiveBranchRWMountTx(ctx, q, volID, branch, now); err != nil {
				return err
			}
			if curBranch.CommitID != branchRow.CommitID || curBranch.UpperLayerID != branchRow.UpperLayerID {
				return fmt.Errorf("%w: branch %q modified concurrently", ErrConflict, branch)
			}
			oldUpper := curBranch.UpperLayerID
			updatedRow, err = q.SwapBranchUpper(ctx, sqlcgen.SwapBranchUpperParams{
				VolumeID:     string(volID),
				Name:         branch,
				UpperLayerID: string(stagingID),
				UpperBytes:   usage.Bytes,
				UpperFiles:   usage.Files,
				UpdatedAtNs:  now,
			})
			if err != nil {
				return err
			}
			if oldUpper != "" {
				oldReclaim, err := collectUnreferencedLayersTx(ctx, q, []string{oldUpper}, now)
				if err != nil {
					return err
				}
				reclaim = append(reclaim, oldReclaim...)
			}
			return nil
		})
		return true, err
	})
	if err != nil {
		if consumed {
			s.reclaimLayerBestEffort(ctx, u.layerID)
		}
		return Branch{}, err
	}
	s.reclaimLayersBestEffort(ctx, reclaim)
	return branchFromRow(updatedRow), nil
}

func requireRegular(attr layer.Attr) error {
	switch attr.Kind {
	case layer.KindRegular:
		return nil
	case layer.KindDir:
		return fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrIsDir)
	default:
		return fmt.Errorf("%w: %w", ErrInvalidInput, layer.ErrNotRegular)
	}
}

func splitCleanPath(cleanPath string) (dirs []string, name string) {
	parts := strings.Split(cleanPath[1:], "/")
	return parts[:len(parts)-1], parts[len(parts)-1]
}
