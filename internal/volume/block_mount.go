package volume

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4blk"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

var _ ext4blk.UpperWriter = (*upper)(nil)

const (
	blockCleanupTimeout  = 10 * time.Second
	lastManifestFileName = "last.manifest.zst"
)

type BlockMount struct {
	store     *Store
	readOnly  bool
	workDir   string
	sharedImg *ext4blk.SharedImage
	cow       *ext4blk.CoWDevice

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

	var (
		sharedImg *ext4blk.SharedImage
		cow       *ext4blk.CoWDevice
		workDir   string
		committed bool
	)
	defer func() {
		if committed {
			return
		}
		if cow != nil {
			_ = cow.Close()
		}
		if workDir != "" {
			_ = os.RemoveAll(workDir)
		}
		if sharedImg != nil {
			_ = sharedImg.Release()
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), blockCleanupTimeout)
		_ = s.releaseMount(cleanCtx, mount.ID)
		cancel()
	}()

	readOnly := opts.Mode == MountModeRO
	devID := opts.HolderID
	if devID == "" {
		devID = string(mount.ID)
	}

	sharedImg, err = s.imgCache.Acquire(ctx, mount.LayerID, func(loadCtx context.Context) (*ext4meta.Bundle, error) {
		return s.loadExt4Meta(loadCtx, mount.LayerID)
	}, s)
	if err != nil {
		return nil, err
	}

	if !readOnly {
		workDir = s.mountDeltaDir(mount.VolumeID, mount.ID)
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, err
		}
	}

	cowOpts := ext4blk.CoWDeviceOptions{
		DirectIO:           s.blockDirectIO,
		Logger:             s.logger,
		SlowBlockThreshold: s.slowBlockThreshold,
		Stats:              s.imgCache.IOStatsPtr(),
	}
	cow, err = ext4blk.NewCoWDeviceWithOptions(sharedImg, workDir, devID, readOnly, cowOpts)
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}

	bm := &BlockMount{
		store:        s,
		readOnly:     readOnly,
		workDir:      workDir,
		sharedImg:    sharedImg,
		cow:          cow,
		mount:        mount,
		baseCommitID: mount.CommitID,
		baseLayerID:  mount.LayerID,
	}
	committed = true
	return bm, nil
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
	closed := b.closed
	mountID := b.mount.ID
	b.mu.Unlock()
	if closed {
		return Mount{}, ErrNotFound
	}
	m, err := b.store.heartbeatMount(ctx, mountID, ttl)
	if err != nil {
		return Mount{}, err
	}
	b.mu.Lock()
	b.mount = m
	b.mu.Unlock()
	return m, nil
}

func (b *BlockMount) Snapshot() (*ext4blk.FrozenSnapshot, error) {
	if b.readOnly {
		return nil, ErrReadOnly
	}
	snap, err := b.cow.Snapshot()
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	return snap, nil
}

func (b *BlockMount) AbortSnapshot(snap *ext4blk.FrozenSnapshot) error {
	return mapExt4BlkErr(b.cow.AbortSnapshot(snap))
}

func (b *BlockMount) loadLastManifest() (*ext4meta.BaseManifest, error) {
	if b.manifestPath == "" {
		m, err := b.sharedImg.LoadBaseManifest()
		if err != nil {
			return nil, mapExt4BlkErr(err)
		}
		return m, nil
	}
	return readBaseManifestFile(b.manifestPath)
}

func (b *BlockMount) Commit(ctx context.Context, snap *ext4blk.FrozenSnapshot, opts CommitOptions) (Commit, error) {
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}
	if b.readOnly {
		return Commit{}, ErrReadOnly
	}
	if snap == nil {
		return Commit{}, fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return Commit{}, ErrUpperClosed
	}

	expectedParent := opts.ExpectedParent
	if expectedParent == "" {
		expectedParent = b.baseCommitID
	}
	if err := ValidateCommitID(expectedParent); err != nil {
		return Commit{}, err
	}

	var (
		vol        Volume
		baseCommit Commit
	)
	err := b.store.withReadTx(ctx, func(q *sqlcgen.Queries) error {
		volRow, err := q.GetVolume(ctx, string(b.mount.VolumeID))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		branchRow, err := q.GetBranch(ctx, sqlcgen.GetBranchParams{
			VolumeID: string(b.mount.VolumeID),
			Name:     b.mount.Branch,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if branchRow.CommitID != string(expectedParent) {
			return fmt.Errorf("%w: branch %q head is %s, expected %s", ErrConflict, b.mount.Branch, branchRow.CommitID, expectedParent)
		}
		commitRow, err := q.GetCommit(ctx, sqlcgen.GetCommitParams{
			VolumeID: string(b.mount.VolumeID),
			ID:       branchRow.CommitID,
		})
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		vol = volumeRowToVolume(volRow)
		baseCommit = commitRowToCommit(commitRow)
		return nil
	})
	if err != nil {
		return Commit{}, err
	}

	tempUpper, err := b.store.openTempUpperFromCommit(ctx, vol, baseCommit)
	if err != nil {
		return Commit{}, err
	}
	defer func() {
		if closeErr := tempUpper.Close(context.Background()); closeErr != nil {
			b.store.reclaimLayerBestEffort(tempUpper.LayerID())
		}
	}()

	prevManifest, err := b.loadLastManifest()
	if err != nil {
		return Commit{}, err
	}

	nextManifest, err := ext4blk.ReplayDiffToUpper(ctx, tempUpper, prevManifest, snap)
	prevManifest = nil
	if err != nil {
		return Commit{}, mapExt4BlkErr(err)
	}

	stagedManifest, err := stageBaseManifestFile(b.workDir, nextManifest)
	nextManifest = nil
	if err != nil {
		return Commit{}, err
	}
	manifestCommitted := false
	defer func() {
		if !manifestCommitted {
			_ = os.Remove(stagedManifest)
		}
	}()

	commit, err := b.store.commitTempLayer(
		ctx,
		b.mount.VolumeID,
		b.mount.Branch,
		tempUpper,
		expectedParent,
		"",
		"",
		opts.Message,
		opts.Author,
	)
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
	b.manifestPath = finalManifest
	b.baseCommitID = commit.ID
	b.baseLayerID = commit.LayerID
	return commit, nil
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
	workDir := b.workDir
	b.mu.Unlock()

	var firstErr error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	opCtx := ctx
	var cancel context.CancelFunc
	if opCtx.Err() != nil {
		opCtx, cancel = context.WithTimeout(context.Background(), blockCleanupTimeout)
		defer cancel()
	}

	recordErr(mapExt4BlkErr(b.cow.Close()))
	if workDir != "" {
		if err := os.RemoveAll(workDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			recordErr(err)
		}
	}

	recordErr(b.sharedImg.Release())
	recordErr(b.store.releaseMount(opCtx, mountID))
	return firstErr
}

func mapExt4BlkErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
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

func stageBaseManifestFile(dir string, m *ext4meta.BaseManifest) (string, error) {
	compressed, _, err := ext4meta.EncodeBaseManifest(m)
	if err != nil {
		return "", err
	}
	tmpFile, err := os.CreateTemp(dir, "manifest-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp manifest file: %w", err)
	}
	tmpPath := tmpFile.Name()
	closed := false
	cleanup := true
	defer func() {
		if !closed {
			_ = tmpFile.Close()
		}
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(compressed); err != nil {
		return "", fmt.Errorf("write temp manifest file: %w", err)
	}
	closed = true
	if err := tmpFile.Close(); err != nil {
		return "", fmt.Errorf("close temp manifest file: %w", err)
	}
	cleanup = false
	return tmpPath, nil
}

func readBaseManifestFile(path string) (*ext4meta.BaseManifest, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open manifest file: %w", err)
	}
	defer f.Close()
	return ext4meta.DecodeBaseManifest(f)
}
