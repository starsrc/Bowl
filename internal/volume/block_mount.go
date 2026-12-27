package volume

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	blockCleanupTimeout  = 10 * time.Second
	lastManifestFileName = "last.manifest.zst"
	branchDeltasDirName  = "branch-deltas"
)

type BlockMount struct {
	store     *Store
	workDir   string
	sharedImg *ext4blk.SharedImage
	cow       *ext4blk.CoWDevice

	commitMu sync.Mutex

	mu           sync.Mutex
	mount        Mount
	baseCommitID CommitID
	baseLayerID  layer.LayerID
	manifestPath string
	closed       bool
}

func (s *Store) OpenBlockMount(ctx context.Context, opts AcquireMountOptions) (*BlockMount, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if s.imgCache == nil || s.blockDataDir == "" {
		return nil, fmt.Errorf("%w: BlockDataDir must be configured for OpenBlockMount", ErrInvalidInput)
	}
	mount, err := s.acquireMount(ctx, opts)
	if err != nil {
		return nil, err
	}

	bm := &BlockMount{
		store:        s,
		mount:        mount,
		baseCommitID: mount.CommitID,
		baseLayerID:  mount.LayerID,
	}
	committed := false
	defer func() {
		if !committed {
			bm.rollbackOpen(ctx)
		}
	}()

	bm.sharedImg, err = s.imgCache.Acquire(ctx, mount.LayerID, func(loadCtx context.Context) (*ext4meta.Bundle, error) {
		return s.loadExt4Meta(loadCtx, mount.LayerID)
	}, s)
	if err != nil {
		return nil, err
	}

	readOnly := opts.Mode == MountModeRO
	if !readOnly {
		bm.workDir = s.mountDeltaDir(mount.VolumeID, mount.ID)
		if err := os.MkdirAll(bm.workDir, 0o755); err != nil {
			return nil, err
		}
	}

	devID := opts.HolderID
	if devID == "" {
		devID = string(mount.ID)
	}
	bm.cow, err = ext4blk.NewCoWDevice(bm.sharedImg, bm.workDir, devID, readOnly, ext4blk.CoWDeviceOptions{
		DirectIO:           s.blockDirectIO,
		Logger:             s.logger,
		SlowBlockThreshold: s.slowBlockThreshold,
	})
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	committed = true
	return bm, nil
}

func (b *BlockMount) rollbackOpen(ctx context.Context) {
	var errs []error
	if b.cow != nil {
		errs = append(errs, b.cow.Close())
	}
	if b.workDir != "" {
		errs = append(errs, os.RemoveAll(b.workDir))
	}
	if b.sharedImg != nil {
		errs = append(errs, b.sharedImg.Release())
	}
	cleanupCtx, cancel := detachedCleanupContext(ctx, blockCleanupTimeout)
	defer cancel()
	errs = append(errs, b.store.releaseMount(cleanupCtx, b.mount.ID))
	if err := errors.Join(errs...); err != nil {
		b.store.logger.Warn("volume.open_block_mount_rollback_failed", "mount_id", string(b.mount.ID), "error", err)
	}
}

func (b *BlockMount) ReadAt(p []byte, off int64) (int, error) {
	n, err := b.cow.ReadAt(p, off)
	return n, mapExt4BlkErr(err)
}

func (b *BlockMount) WriteAt(p []byte, off int64) (int, error) {
	n, err := b.cow.WriteAt(p, off)
	return n, mapExt4BlkErr(err)
}

func (b *BlockMount) Flush() error {
	return mapExt4BlkErr(b.cow.Flush())
}

func (b *BlockMount) Discard(off, length int64) error {
	return mapExt4BlkErr(b.cow.Discard(off, length))
}

func (b *BlockMount) Size() int64       { return b.cow.Size() }
func (b *BlockMount) BlockSize() uint32 { return b.cow.BlockSize() }
func (b *BlockMount) ReadOnly() bool    { return b.cow.ReadOnly() }
func (b *BlockMount) ID() string        { return b.cow.ID() }

func (b *BlockMount) Mount() Mount {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.mount
}

func (b *BlockMount) BaseCommitID() CommitID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.baseCommitID
}

func (b *BlockMount) BaseLayerID() layer.LayerID {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.baseLayerID
}

func (b *BlockMount) Heartbeat(ctx context.Context, ttl time.Duration) (Mount, error) {
	if ctx == nil {
		return Mount{}, ErrNilContext
	}
	b.mu.Lock()
	closed, mountID := b.closed, b.mount.ID
	b.mu.Unlock()
	if closed {
		return Mount{}, ErrNotFound
	}
	m, err := b.store.heartbeatMount(ctx, mountID, ttl)
	if err != nil {
		return Mount{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return Mount{}, ErrNotFound
	}
	b.mount = m
	return m, nil
}

func (b *BlockMount) Snapshot() (*BlockSnapshot, error) {
	if b.ReadOnly() {
		return nil, ErrReadOnly
	}
	snap, err := b.cow.Snapshot()
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	return snap, nil
}

func (b *BlockMount) AbortSnapshot(snap *BlockSnapshot) error {
	return mapExt4BlkErr(b.cow.AbortSnapshot(snap))
}

type blockCommitState struct {
	mount          Mount
	expectedParent CommitID
	manifestPath   string
}

func (b *BlockMount) beginCommit(opts CommitOptions) (blockCommitState, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return blockCommitState{}, ErrUpperClosed
	}
	expectedParent := opts.ExpectedParent
	if expectedParent == "" {
		expectedParent = b.baseCommitID
	}
	if err := validateCommitID(expectedParent); err != nil {
		return blockCommitState{}, err
	}
	return blockCommitState{
		mount:          b.mount,
		expectedParent: expectedParent,
		manifestPath:   b.manifestPath,
	}, nil
}

func (b *BlockMount) Commit(ctx context.Context, snap *BlockSnapshot, opts CommitOptions) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}
	if b.ReadOnly() {
		return Commit{}, ErrReadOnly
	}
	if snap == nil {
		return Commit{}, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}

	b.commitMu.Lock()
	defer b.commitMu.Unlock()

	st, err := b.beginCommit(opts)
	if err != nil {
		return Commit{}, err
	}
	vol, base, err := b.store.loadBranchHeadExpecting(ctx, st.mount.VolumeID, st.mount.Branch, st.expectedParent)
	if err != nil {
		return Commit{}, err
	}
	u, err := b.store.openTempUpperFromCommit(ctx, vol, base)
	if err != nil {
		return Commit{}, err
	}
	defer b.store.closeTempUpper(ctx, u)

	stagedManifest, err := b.replayAndStageManifest(ctx, u, snap, st.manifestPath)
	if err != nil {
		return Commit{}, err
	}
	manifestCommitted := false
	defer func() {
		if !manifestCommitted {
			_ = os.Remove(stagedManifest)
		}
	}()

	commit, err := b.store.commitTempLayer(ctx, commitLayerParams{
		volumeID:       st.mount.VolumeID,
		branch:         st.mount.Branch,
		upper:          u,
		expectedParent: st.expectedParent,
		message:        opts.Message,
		author:         opts.Author,
	})
	if err != nil {
		return Commit{}, err
	}
	if err := b.cow.CommitSnapshot(snap); err != nil {
		return commit, mapExt4BlkErr(err)
	}
	finalManifest := filepath.Join(b.workDir, lastManifestFileName)
	if err := os.Rename(stagedManifest, finalManifest); err != nil {
		return commit, err
	}
	manifestCommitted = true

	b.mu.Lock()
	b.manifestPath = finalManifest
	b.baseCommitID = commit.ID
	b.baseLayerID = commit.LayerID
	b.mu.Unlock()
	return commit, nil
}

func (b *BlockMount) replayAndStageManifest(ctx context.Context, u *tempUpper, snap *BlockSnapshot, manifestPath string) (string, error) {
	prevManifest, err := b.loadLastManifest(manifestPath)
	if err != nil {
		return "", err
	}
	nextManifest, err := ext4blk.ReplayDiffToUpper(ctx, u, prevManifest, snap)
	if err != nil {
		return "", mapExt4BlkErr(err)
	}
	return stageBaseManifestFile(b.workDir, nextManifest)
}

func (b *BlockMount) loadLastManifest(manifestPath string) (*ext4meta.BaseManifest, error) {
	if manifestPath != "" {
		return readBaseManifestFile(manifestPath)
	}
	m, err := b.sharedImg.LoadBaseManifest()
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	return m, nil
}

func (b *BlockMount) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrNilContext
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	mountID := b.mount.ID
	b.mu.Unlock()

	b.commitMu.Lock()
	b.commitMu.Unlock()

	cleanupCtx, cancel := detachedCleanupContext(ctx, blockCleanupTimeout)
	defer cancel()

	cowErr := mapExt4BlkErr(b.cow.Close())
	var removeErr error
	if b.workDir != "" {
		if err := os.RemoveAll(b.workDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = err
		}
	}
	releaseErr := b.sharedImg.Release()
	mountErr := b.store.releaseMount(cleanupCtx, mountID)
	return errors.Join(cowErr, removeErr, releaseErr, mountErr)
}

func (s *Store) ReadExtent(ctx context.Context, ext layer.FileExtent, dst []byte, relOff int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := s.layers.ReadExtent(ctx, ext, dst, relOff)
	return n, mapLayerErr(err)
}

func (s *Store) ReadExtentBatch(ctx context.Context, reqs []layer.ExtentReadRequest) ([]layer.ExtentReadResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results, err := s.layers.ReadExtentBatch(ctx, reqs)
	for i := range results {
		results[i].Err = mapLayerErr(results[i].Err)
	}
	return results, mapLayerErr(err)
}

func (s *Store) mountDeltaDir(volID VolumeID, mountID MountID) string {
	if s.blockDataDir == "" {
		return ""
	}
	return filepath.Join(s.blockDataDir, branchDeltasDirName, string(volID), string(mountID))
}

func (s *Store) volumeDeltaDir(volID VolumeID) string {
	if s.blockDataDir == "" {
		return ""
	}
	return filepath.Join(s.blockDataDir, branchDeltasDirName, string(volID))
}

func (s *Store) removeVolumeDeltaDir(volID VolumeID) {
	dir := s.volumeDeltaDir(volID)
	if dir == "" {
		return
	}
	if err := os.RemoveAll(dir); err != nil {
		s.logger.Warn("volume.remove_delta_dir_failed", "volume_id", string(volID), "error", err)
	}
}

func mapExt4BlkErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ext4blk.ErrQuotaExceeded):
		return fmt.Errorf("%w: %w", ErrQuotaExceeded, err)
	case errors.Is(err, ext4blk.ErrReadOnly):
		return fmt.Errorf("%w: %w", ErrReadOnly, err)
	case errors.Is(err, ext4blk.ErrNilContext):
		return fmt.Errorf("%w: %w", ErrNilContext, err)
	case errors.Is(err, ext4blk.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidInput, err)
	default:
		return err
	}
}

func stageBaseManifestFile(dir string, m *ext4meta.BaseManifest) (path string, err error) {
	compressed, _, err := ext4meta.EncodeBaseManifest(m)
	if err != nil {
		return "", err
	}
	f, err := os.CreateTemp(dir, "manifest-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp manifest file: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if _, err := f.Write(compressed); err != nil {
		return "", fmt.Errorf("write temp manifest file: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close temp manifest file: %w", err)
	}
	return f.Name(), nil
}

func readBaseManifestFile(path string) (*ext4meta.BaseManifest, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open manifest file: %w", err)
	}
	defer f.Close()
	return ext4meta.DecodeBaseManifest(f)
}
