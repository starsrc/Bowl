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
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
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

	mu               sync.Mutex
	mount            Mount
	baseCommitID     CommitID
	baseLayerID      layer.LayerID
	upperLayerID     layer.LayerID
	effectiveLayerID layer.LayerID
	manifestPath     string
	closed           bool
}

func (s *Store) OpenBlockMount(ctx context.Context, opts AcquireMountOptions) (*BlockMount, error) {
	start := time.Now()
	if ctx == nil {
		return nil, ErrNilContext
	}
	if s.imgCache == nil || s.blockDataDir == "" {
		return nil, fmt.Errorf("%w: BlockDataDir must be configured for OpenBlockMount", ErrInvalidInput)
	}
	info, err := s.acquireMountInfo(ctx, opts)
	if err != nil {
		return nil, err
	}

	bm := &BlockMount{
		store:            s,
		mount:            info.mount,
		baseCommitID:     info.mount.CommitID,
		baseLayerID:      info.mount.LayerID,
		upperLayerID:     info.upperLayerID,
		effectiveLayerID: info.mount.PinnedLayerID,
	}
	committed := false
	defer func() {
		if !committed {
			bm.rollbackOpen(ctx)
		}
	}()

	readOnly := opts.Mode == MountModeRO
	needWorkDir := !readOnly || (opts.CommitID == "" && info.upperLayerID != "")
	if needWorkDir {
		bm.workDir = s.mountDeltaDir(info.mount.VolumeID, info.mount.ID)
		if err := os.MkdirAll(bm.workDir, 0o755); err != nil {
			return nil, err
		}
	}

	source := "cached"
	if opts.CommitID != "" || info.upperLayerID == "" {
		bm.sharedImg, err = s.imgCache.Acquire(ctx, info.mount.LayerID, func(loadCtx context.Context) (*ext4meta.Bundle, error) {
			return s.loadExt4Meta(loadCtx, info.mount.LayerID)
		}, s)
	} else {
		source = "transient_upper"
		bm.sharedImg, err = s.synthesizeTransientExt4Image(ctx, info.mount.LayerID, info.upperLayerID, info.vol.Quota.MaxBytes, bm.workDir)
	}
	if err != nil {
		return nil, err
	}

	devID := opts.HolderID
	if devID == "" {
		devID = string(info.mount.ID)
	}
	cowWorkDir := ""
	if !readOnly {
		cowWorkDir = bm.workDir
	}
	bm.cow, err = ext4blk.NewCoWDevice(bm.sharedImg, cowWorkDir, devID, readOnly, ext4blk.CoWDeviceOptions{
		DirectIO:           s.blockDirectIO,
		Logger:             s.logger,
		SlowBlockThreshold: s.slowBlockThreshold,
	})
	if err != nil {
		return nil, mapExt4BlkErr(err)
	}
	committed = true
	s.logger.InfoContext(ctx, "volume.open_block_mount",
		"volume_id", string(info.mount.VolumeID),
		"mount_id", string(info.mount.ID),
		"branch", info.mount.Branch,
		"mode", string(opts.Mode),
		"source", source,
		"duration_ms", time.Since(start).Milliseconds(),
	)
	return bm, nil
}

func (b *BlockMount) rollbackOpen(ctx context.Context) {
	var errs []error
	if b.cow != nil {
		errs = append(errs, b.cow.Close())
	}
	if b.sharedImg != nil {
		errs = append(errs, b.sharedImg.Release())
	}
	if b.workDir != "" {
		errs = append(errs, os.RemoveAll(b.workDir))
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

func (b *BlockMount) ActiveDirtyBytes() int64 {
	return b.cow.ActiveDirtyBytes()
}

func (b *BlockMount) SetDirtyThresholdCallback(threshold int64, fn func()) {
	b.cow.SetDirtyThresholdCallback(threshold, fn)
}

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

type blockFlushState struct {
	mount        Mount
	baseCommitID CommitID
	baseLayerID  layer.LayerID
	upperLayerID layer.LayerID
	manifestPath string
}

func (b *BlockMount) snapshotFlushState() (blockFlushState, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return blockFlushState{}, ErrUpperClosed
	}
	return blockFlushState{
		mount:        b.mount,
		baseCommitID: b.baseCommitID,
		baseLayerID:  b.baseLayerID,
		upperLayerID: b.upperLayerID,
		manifestPath: b.manifestPath,
	}, nil
}

func (b *BlockMount) FlushSnapshot(ctx context.Context, snap *BlockSnapshot) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.ReadOnly() {
		return ErrReadOnly
	}
	if snap == nil {
		return fmt.Errorf("%w: snapshot must not be nil", ErrInvalidInput)
	}

	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	return b.flushSnapshotLocked(ctx, snap)
}

func (b *BlockMount) flushSnapshotLocked(ctx context.Context, snap *BlockSnapshot) error {
	start := time.Now()
	st, err := b.snapshotFlushState()
	if err != nil {
		return err
	}

	var (
		u                 *tempUpper
		stagingID         layer.LayerID
		stagingRegistered bool
		stagedManifest    string
		manifestCommitted bool
		swapped           bool
		snapCommitted     bool
	)
	defer func() {
		if !manifestCommitted && stagedManifest != "" {
			_ = os.Remove(stagedManifest)
		}
		if !swapped {
			cleanupCtx, cancel := detachedCleanupContext(ctx, blockCleanupTimeout)
			defer cancel()
			if stagingRegistered && stagingID != "" {
				_ = b.store.queries.ClearMountStagingLayer(cleanupCtx, sqlcgen.ClearMountStagingLayerParams{
					ID:             string(st.mount.ID),
					StagingLayerID: string(stagingID),
				})
			}
			if u != nil {
				_ = u.close(cleanupCtx)
			}
			if stagingID != "" {
				b.store.reclaimLayerBestEffort(cleanupCtx, stagingID)
			}
		}
		if !snapCommitted {
			_ = b.cow.AbortSnapshot(snap)
		}
	}()

	if snap.DirtyLBACount() == 0 {
		if err := b.cow.CommitSnapshot(snap); err != nil {
			return mapExt4BlkErr(err)
		}
		snapCommitted = true
		b.store.recordReplay(ext4blk.ReplayModeNoChanges)
		b.store.logger.InfoContext(ctx, "volume.flush_snapshot",
			"volume_id", string(st.mount.VolumeID),
			"mount_id", string(st.mount.ID),
			"branch", st.mount.Branch,
			"mode", ext4blk.ReplayModeNoChanges,
			"fallback_reason", "",
			"changed", false,
			"dirty_lbas", 0,
			"touched_inodes", 0,
			"tree_ops", 0,
			"data_writes", 0,
			"duration_ms", time.Since(start).Milliseconds(),
		)
		return nil
	}

	vol, branchRow, commitRow, err := b.store.loadBranchState(ctx, st.mount.VolumeID, st.mount.Branch, false)
	if err != nil {
		return err
	}
	if branchRow.CommitID != string(st.baseCommitID) || branchRow.UpperLayerID != string(st.upperLayerID) {
		return fmt.Errorf("%w: branch %q modified concurrently", ErrConflict, st.mount.Branch)
	}

	curBaseLayerID, curBaseUsage := effectiveBranchLayerAndUsage(branchRow, commitRow)
	u, err = b.store.openTempUpper(ctx, vol, curBaseLayerID, curBaseUsage)
	if err != nil {
		return err
	}
	stagingID = u.layerID

	updated, err := b.store.queries.SetMountStagingLayer(ctx, sqlcgen.SetMountStagingLayerParams{
		ID:             string(st.mount.ID),
		StagingLayerID: string(stagingID),
		NowNs:          b.store.nowUnixNano(),
	})
	if err != nil {
		return err
	}
	if updated == 0 {
		return fmt.Errorf("%w: mount lease %s expired or released", ErrNotFound, st.mount.ID)
	}
	stagingRegistered = true

	var replayRes ext4blk.ReplayResult
	stagedManifest, replayRes, err = b.replayAndStageManifest(ctx, u, snap, st.manifestPath)
	if err != nil {
		return err
	}
	if !replayRes.Changed {
		if err := b.cow.CommitSnapshot(snap); err != nil {
			return mapExt4BlkErr(err)
		}
		snapCommitted = true
		if stagedManifest != "" {
			finalManifest := filepath.Join(b.workDir, lastManifestFileName)
			if err := os.Rename(stagedManifest, finalManifest); err != nil {
				return err
			}
			manifestCommitted = true
			b.mu.Lock()
			b.manifestPath = finalManifest
			b.mu.Unlock()
		}
		b.store.recordReplay(ext4blk.ReplayModeNoChanges)
		b.store.logger.InfoContext(ctx, "volume.flush_snapshot",
			"volume_id", string(st.mount.VolumeID),
			"mount_id", string(st.mount.ID),
			"branch", st.mount.Branch,
			"mode", replayRes.Mode,
			"fallback_reason", replayRes.FallbackReason,
			"changed", false,
			"dirty_lbas", replayRes.DirtyLBAs,
			"touched_inodes", replayRes.TouchedInodes,
			"tree_ops", replayRes.TreeOps,
			"data_writes", replayRes.DataWrites,
			"duration_ms", time.Since(start).Milliseconds(),
		)
		return nil
	}

	var reclaimOldUpper string
	_, err = u.commitLocked(func(layerID layer.LayerID, usage Usage) (bool, error) {
		if _, err := b.store.layers.Seal(ctx, layerID); err != nil {
			return true, mapLayerErr(err)
		}
		err := b.store.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
			if _, err := q.GetVolumeForUpdate(ctx, string(st.mount.VolumeID)); err != nil {
				return mapNotFoundErr(err)
			}
			now := b.store.nowUnixNano()
			mountRow, err := q.GetActiveMountForUpdate(ctx, sqlcgen.GetActiveMountForUpdateParams{
				ID:    string(st.mount.ID),
				NowNs: now,
			})
			if err != nil {
				return mapNotFoundErr(err)
			}
			if mountRow.StagingLayerID != string(layerID) {
				return fmt.Errorf("%w: mount %s staging layer mismatch", ErrConflict, st.mount.ID)
			}
			curBranch, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
				VolumeID: string(st.mount.VolumeID),
				Name:     st.mount.Branch,
			})
			if err != nil {
				return mapNotFoundErr(err)
			}
			if curBranch.CommitID != string(st.baseCommitID) || curBranch.UpperLayerID != string(st.upperLayerID) {
				return fmt.Errorf("%w: branch %q modified concurrently", ErrConflict, st.mount.Branch)
			}
			oldUpper := curBranch.UpperLayerID
			if _, err := q.SwapBranchUpper(ctx, sqlcgen.SwapBranchUpperParams{
				VolumeID:     string(st.mount.VolumeID),
				Name:         st.mount.Branch,
				UpperLayerID: string(layerID),
				UpperBytes:   usage.Bytes,
				UpperFiles:   usage.Files,
				UpdatedAtNs:  now,
			}); err != nil {
				return err
			}
			if err := q.ClearMountStagingLayer(ctx, sqlcgen.ClearMountStagingLayerParams{
				ID:             string(st.mount.ID),
				StagingLayerID: string(layerID),
			}); err != nil {
				return err
			}
			if oldUpper != "" && oldUpper != string(st.baseLayerID) {
				pinnedCount, err := q.CountActiveMountsByPinnedLayer(ctx, sqlcgen.CountActiveMountsByPinnedLayerParams{
					PinnedLayerID: oldUpper,
					NowNs:         now,
				})
				if err != nil {
					return err
				}
				if pinnedCount == 0 {
					reclaimOldUpper = oldUpper
				}
			}
			return nil
		})
		return true, err
	})
	if err != nil {
		return err
	}
	swapped = true

	if err := b.cow.CommitSnapshot(snap); err != nil {
		return mapExt4BlkErr(err)
	}
	snapCommitted = true

	finalManifest := filepath.Join(b.workDir, lastManifestFileName)
	if err := os.Rename(stagedManifest, finalManifest); err != nil {
		return err
	}
	manifestCommitted = true

	b.mu.Lock()
	b.manifestPath = finalManifest
	b.upperLayerID = stagingID
	b.effectiveLayerID = stagingID
	b.mu.Unlock()

	if reclaimOldUpper != "" {
		b.store.reclaimLayerBestEffort(ctx, layer.LayerID(reclaimOldUpper))
	}
	b.store.recordReplay(replayRes.Mode)
	b.store.logger.InfoContext(ctx, "volume.flush_snapshot",
		"volume_id", string(st.mount.VolumeID),
		"mount_id", string(st.mount.ID),
		"branch", st.mount.Branch,
		"mode", replayRes.Mode,
		"fallback_reason", replayRes.FallbackReason,
		"changed", true,
		"dirty_lbas", replayRes.DirtyLBAs,
		"touched_inodes", replayRes.TouchedInodes,
		"tree_ops", replayRes.TreeOps,
		"data_writes", replayRes.DataWrites,
		"duration_ms", time.Since(start).Milliseconds(),
	)
	return nil
}

func (b *BlockMount) Commit(ctx context.Context, snap *BlockSnapshot, opts CommitOptions) (Commit, error) {
	start := time.Now()
	if ctx == nil {
		return Commit{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Commit{}, err
	}
	if b.ReadOnly() {
		return Commit{}, ErrReadOnly
	}

	b.commitMu.Lock()
	defer b.commitMu.Unlock()

	st, err := b.snapshotFlushState()
	if err != nil {
		return Commit{}, err
	}
	expectedParent := opts.ExpectedParent
	if expectedParent == "" {
		expectedParent = st.baseCommitID
	}
	if err := validateCommitID(expectedParent); err != nil {
		if snap != nil {
			_ = b.cow.AbortSnapshot(snap)
		}
		return Commit{}, err
	}
	if err := checkBranchHead(st.mount.Branch, string(st.baseCommitID), expectedParent); err != nil {
		if snap != nil {
			_ = b.cow.AbortSnapshot(snap)
		}
		return Commit{}, err
	}

	_, preBranch, _, err := b.store.loadBranchState(ctx, st.mount.VolumeID, st.mount.Branch, false)
	if err != nil {
		if snap != nil {
			_ = b.cow.AbortSnapshot(snap)
		}
		return Commit{}, err
	}
	if err := checkBranchHead(st.mount.Branch, preBranch.CommitID, expectedParent); err != nil {
		if snap != nil {
			_ = b.cow.AbortSnapshot(snap)
		}
		return Commit{}, err
	}

	if snap != nil {
		if err := b.flushSnapshotLocked(ctx, snap); err != nil {
			return Commit{}, err
		}
	}

	vol, branchRow, commitRow, err := b.store.loadBranchState(ctx, st.mount.VolumeID, st.mount.Branch, false)
	if err != nil {
		return Commit{}, err
	}
	if err := checkBranchHead(st.mount.Branch, branchRow.CommitID, expectedParent); err != nil {
		return Commit{}, err
	}

	commitID, err := generateCommitID()
	if err != nil {
		return Commit{}, err
	}

	var (
		targetLayerID layer.LayerID
		usage         Usage
		ownedLayer    bool
	)
	if branchRow.UpperLayerID != "" {
		targetLayerID = layer.LayerID(branchRow.UpperLayerID)
		usage = Usage{Bytes: branchRow.UpperBytes, Files: branchRow.UpperFiles}
	} else {
		cloned, err := b.store.layers.Clone(ctx, layer.LayerID(commitRow.LayerID))
		if err != nil {
			return Commit{}, mapLayerErr(err)
		}
		targetLayerID = cloned.ID
		usage = Usage{Bytes: commitRow.SnapshotBytes, Files: commitRow.SnapshotFiles}
		ownedLayer = true
		if _, err := b.store.layers.Seal(ctx, targetLayerID); err != nil {
			b.store.reclaimLayerBestEffort(ctx, targetLayerID)
			return Commit{}, mapLayerErr(err)
		}
	}

	committed := false
	defer func() {
		if ownedLayer && !committed {
			b.store.reclaimLayerBestEffort(ctx, targetLayerID)
		}
	}()

	_, cacheMode, err := b.store.buildLayerCache(ctx, layerCacheBuildRequest{
		LayerID:       targetLayerID,
		ParentLayerID: layer.LayerID(commitRow.LayerID),
		DiskSizeBytes: b.store.diskSizeBytes(vol.Quota.MaxBytes),
	})
	if err != nil {
		return Commit{}, mapLayerErr(err)
	}

	var newCommitRow sqlcgen.VolumeCommit
	err = b.store.withWriteTx(ctx, func(q *sqlcgen.Queries) error {
		if _, err := q.GetVolumeForUpdate(ctx, string(st.mount.VolumeID)); err != nil {
			return mapNotFoundErr(err)
		}
		now := b.store.nowUnixNano()
		if _, err := q.GetActiveMountForUpdate(ctx, sqlcgen.GetActiveMountForUpdateParams{
			ID:    string(st.mount.ID),
			NowNs: now,
		}); err != nil {
			return mapNotFoundErr(err)
		}
		curBranch, err := q.GetBranchForUpdate(ctx, sqlcgen.GetBranchForUpdateParams{
			VolumeID: string(st.mount.VolumeID),
			Name:     st.mount.Branch,
		})
		if err != nil {
			return mapNotFoundErr(err)
		}
		if curBranch.CommitID != string(expectedParent) || curBranch.UpperLayerID != branchRow.UpperLayerID {
			return fmt.Errorf("%w: branch %q modified concurrently", ErrConflict, st.mount.Branch)
		}
		newCommitRow, err = q.InsertCommit(ctx, sqlcgen.InsertCommitParams{
			ID:            string(commitID),
			VolumeID:      string(st.mount.VolumeID),
			LayerID:       string(targetLayerID),
			ParentIDs:     []string{curBranch.CommitID},
			Message:       opts.Message,
			Author:        opts.Author,
			SnapshotBytes: usage.Bytes,
			SnapshotFiles: usage.Files,
			CreatedAtNs:   now,
		})
		if err != nil {
			return err
		}
		_, err = q.UpdateBranchHead(ctx, sqlcgen.UpdateBranchHeadParams{
			VolumeID:    string(st.mount.VolumeID),
			Name:        st.mount.Branch,
			CommitID:    string(commitID),
			UpdatedAtNs: now,
		})
		return err
	})
	if err != nil {
		return Commit{}, err
	}
	committed = true
	commit := commitFromRow(newCommitRow)

	b.mu.Lock()
	b.baseCommitID = commit.ID
	b.baseLayerID = commit.LayerID
	b.upperLayerID = ""
	b.effectiveLayerID = commit.LayerID
	b.mu.Unlock()
	b.store.logger.InfoContext(ctx, "volume.commit",
		"volume_id", string(st.mount.VolumeID),
		"branch", st.mount.Branch,
		"commit_id", string(commit.ID),
		"path", "active_mount",
		"cache_mode", string(cacheMode),
		"duration_ms", time.Since(start).Milliseconds(),
	)
	return commit, nil
}

func (b *BlockMount) replayAndStageManifest(ctx context.Context, u *tempUpper, snap *BlockSnapshot, manifestPath string) (string, ext4blk.ReplayResult, error) {
	prevManifest, err := b.loadLastManifest(manifestPath)
	if err != nil {
		return "", ext4blk.ReplayResult{}, err
	}
	nextManifest, res, err := ext4blk.ReplayDiffToUpper(ctx, u, prevManifest, snap)
	if err != nil {
		return "", ext4blk.ReplayResult{}, mapExt4BlkErr(err)
	}
	if !res.Changed && res.TouchedInodes == 0 {
		return "", res, nil
	}
	stagedPath, err := stageBaseManifestFile(b.workDir, nextManifest)
	if err != nil {
		return "", ext4blk.ReplayResult{}, err
	}
	return stagedPath, res, nil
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
	releaseErr := b.sharedImg.Release()
	var removeErr error
	if b.workDir != "" {
		if err := os.RemoveAll(b.workDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = err
		}
	}
	mountErr := b.store.releaseMount(cleanupCtx, mountID)
	return errors.Join(cowErr, releaseErr, removeErr, mountErr)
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
