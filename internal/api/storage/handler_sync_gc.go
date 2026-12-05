package storage

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
)

var (
	ErrSyncNotConfigured = errors.New("sync not configured on storage node")
	ErrDiskNotSyncBound  = errors.New("disk is not sync-bound")
)

func (s *Server) DrainSync(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	go func() {
		s.syncWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) acquireSyncSlot(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.syncSem == nil {
		return func() {}, nil
	}
	select {
	case s.syncSem <- struct{}{}:
		return func() { <-s.syncSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func toSyncConflictPolicy(p storagev1.SyncConflictPolicy) (syncer.ConflictPolicy, error) {
	switch p {
	case storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_UNSPECIFIED,
		storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_DEFAULT:
		return syncer.ConflictPolicyDefault, nil
	case storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_LOCAL:
		return syncer.ConflictPolicyPreferLocal, nil
	case storagev1.SyncConflictPolicy_SYNC_CONFLICT_POLICY_PREFER_REMOTE:
		return syncer.ConflictPolicyPreferRemote, nil
	default:
		return syncer.ConflictPolicyDefault, disk.ErrInvalid
	}
}

func toProtoSyncConflictKind(k syncer.ConflictKind) storagev1.SyncConflictKind {
	switch k {
	case syncer.ConflictKindDiverged:
		return storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIVERGED
	case syncer.ConflictKindDirtyWorkLayer:
		return storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_DIRTY_WORK_LAYER
	default:
		return storagev1.SyncConflictKind_SYNC_CONFLICT_KIND_UNSPECIFIED
	}
}

func toProtoResurrectDirection(d syncer.ResurrectDirection) storagev1.ResurrectDirection {
	switch d {
	case syncer.ResurrectLocalToRemote:
		return storagev1.ResurrectDirection_RESURRECT_DIRECTION_LOCAL_TO_REMOTE
	case syncer.ResurrectRemoteToLocal:
		return storagev1.ResurrectDirection_RESURRECT_DIRECTION_REMOTE_TO_LOCAL
	default:
		return storagev1.ResurrectDirection_RESURRECT_DIRECTION_UNSPECIFIED
	}
}

func toProtoSyncConflictReport(conflicts []syncer.BranchConflict) *storagev1.SyncConflictReport {
	items := make([]*storagev1.SyncBranchConflict, 0, len(conflicts))
	for _, c := range conflicts {
		items = append(items, &storagev1.SyncBranchConflict{
			Branch:         c.Branch,
			Kind:           toProtoSyncConflictKind(c.Kind),
			BaseCommitId:   formatOptionalUUID(c.BaseCommitID),
			LocalCommitId:  formatOptionalUUID(c.LocalCommitID),
			RemoteCommitId: formatOptionalUUID(c.RemoteCommitID),
		})
	}
	return &storagev1.SyncConflictReport{
		Conflicts: items,
	}
}

func toProtoSyncDiskResponse(res syncer.SyncResult) *storagev1.SyncDiskResponse {
	resurrected := make([]*storagev1.ResurrectedBranch, 0, len(res.ResurrectedBranches))
	for _, rb := range res.ResurrectedBranches {
		resurrected = append(resurrected, &storagev1.ResurrectedBranch{
			Branch:              rb.Branch,
			CommitId:            formatOptionalUUID(rb.CommitID),
			Direction:           toProtoResurrectDirection(rb.Direction),
			AncestorCloneRescue: rb.AncestorCloneRescue,
		})
	}
	return &storagev1.SyncDiskResponse{
		CommitsPulled:       uint64(max(res.CommitsPulled, 0)),
		CommitsPushed:       uint64(max(res.CommitsPushed, 0)),
		CommitsReplaced:     uint64(max(res.CommitsReplaced, 0)),
		CommitsPrunedLocal:  uint64(max(res.CommitsPrunedLocal, 0)),
		LocalPacksDeleted:   uint64(max(res.LocalPacksDeleted, 0)),
		ResurrectedBranches: resurrected,
		ManifestEtag:        res.ManifestETag,
	}
}

func (s *Server) BindDiskSync(ctx context.Context, req *connect.Request[storagev1.BindDiskSyncRequest]) (*connect.Response[storagev1.BindDiskSyncResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}

	s.syncWG.Add(1)
	defer s.syncWG.Done()

	if req.Msg.AttachRemote {
		if !req.Msg.Bound || req.Msg.MaxBytes == nil {
			return nil, toConnectError(disk.ErrInvalid)
		}
		if s.syncer == nil || s.objectStore == nil {
			return nil, toConnectError(ErrSyncNotConfigured)
		}

		if _, getErr := s.node.GetDisk(ctx, diskID); getErr == nil {
			return nil, toConnectError(disk.ErrExist)
		} else if !errors.Is(getErr, disk.ErrNotFound) {
			return nil, toConnectError(getErr)
		}

		releaseSlot, slotErr := s.acquireSyncSlot(ctx)
		if slotErr != nil {
			return nil, toConnectError(slotErr)
		}
		defer releaseSlot()

		rawManifest, _, getErr := s.objectStore.GetObject(ctx, syncer.ManifestKey(diskID))
		if getErr != nil {
			return nil, toSyncConnectError(s.logger, "BindDiskSync.GetManifest", getErr)
		}
		remoteManifest, decErr := syncer.DecodeManifest(rawManifest)
		if decErr != nil {
			return nil, toSyncConnectError(s.logger, "BindDiskSync.DecodeManifest", decErr)
		}

		if _, createErr := s.node.CreateEmptySyncDiskWithOptions(ctx, diskID, disk.CreateDiskOptions{
			Name:             req.Msg.GetName(),
			MaxBytes:         req.Msg.GetMaxBytes(),
			Kind:             disk.DiskKind(remoteManifest.DiskKind),
			VirtualSizeBytes: remoteManifest.VirtualSizeBytes,
		}); createErr != nil {
			return nil, toConnectError(createErr)
		}

		syncRes, syncErr := s.syncer.Sync(ctx, diskID, syncer.SyncOptions{})
		if syncErr != nil {
			if delErr := s.node.DeleteDisk(context.Background(), diskID); delErr != nil && !errors.Is(delErr, disk.ErrNotFound) {
				s.logger.Warn("failed to delete empty sync disk after initial pull failure",
					"disk_id", diskID.String(),
					"error", delErr,
				)
			}
			return nil, toSyncConnectError(s.logger, "BindDiskSync.InitialSync", syncErr)
		}

		diskInfo, infoErr := s.node.GetDisk(ctx, diskID)
		if infoErr != nil {
			return nil, toConnectError(infoErr)
		}
		return connect.NewResponse(&storagev1.BindDiskSyncResponse{
			Disk:        toProtoDisk(diskInfo),
			InitialSync: toProtoSyncDiskResponse(syncRes),
		}), nil
	}

	if req.Msg.Bound {
		if s.syncer == nil {
			return nil, toConnectError(ErrSyncNotConfigured)
		}
	}

	diskInfo, bindErr := s.node.BindSync(ctx, diskID, req.Msg.Bound)
	if bindErr != nil {
		return nil, toConnectError(bindErr)
	}
	return connect.NewResponse(&storagev1.BindDiskSyncResponse{
		Disk: toProtoDisk(diskInfo),
	}), nil
}

func (s *Server) SyncDisk(ctx context.Context, req *connect.Request[storagev1.SyncDiskRequest]) (*connect.Response[storagev1.SyncDiskResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	policy, err := toSyncConflictPolicy(req.Msg.ConflictPolicy)
	if err != nil {
		return nil, toConnectError(err)
	}

	s.syncWG.Add(1)
	defer s.syncWG.Done()

	if s.syncer == nil {
		return nil, toConnectError(ErrSyncNotConfigured)
	}

	diskInfo, err := s.node.GetDisk(ctx, diskID)
	if err != nil {
		return nil, toConnectError(err)
	}
	if !diskInfo.SyncBound {
		return nil, toConnectError(ErrDiskNotSyncBound)
	}

	releaseSlot, slotErr := s.acquireSyncSlot(ctx)
	if slotErr != nil {
		return nil, toConnectError(slotErr)
	}
	defer releaseSlot()

	diskInfo, err = s.node.GetDisk(ctx, diskID)
	if err != nil {
		return nil, toConnectError(err)
	}
	if !diskInfo.SyncBound {
		return nil, toConnectError(ErrDiskNotSyncBound)
	}

	syncRes, syncErr := s.syncer.Sync(ctx, diskID, syncer.SyncOptions{
		ConflictPolicy: policy,
	})
	if syncErr != nil {
		return nil, toSyncConnectError(s.logger, "SyncDisk", syncErr)
	}
	return connect.NewResponse(toProtoSyncDiskResponse(syncRes)), nil
}

func (s *Server) RunDiskGC(ctx context.Context, req *connect.Request[storagev1.RunDiskGCRequest]) (*connect.Response[storagev1.RunDiskGCResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	policy, err := toSyncConflictPolicy(req.Msg.ConflictPolicy)
	if err != nil {
		return nil, toConnectError(err)
	}

	s.syncWG.Add(1)
	defer s.syncWG.Done()

	diskInfo, err := s.node.GetDisk(ctx, diskID)
	if err != nil {
		return nil, toConnectError(err)
	}

	if !diskInfo.SyncBound || req.Msg.LocalOnly {
		stats, gcErr := s.node.RunDiskGC(ctx, diskID, true)
		if gcErr != nil {
			return nil, toConnectError(gcErr)
		}
		mode := storagev1.GCMode_GC_MODE_LOCAL_FULL
		if diskInfo.SyncBound {
			mode = storagev1.GCMode_GC_MODE_LOCAL_WORK_ONLY
		}
		return connect.NewResponse(&storagev1.RunDiskGCResponse{
			Mode:                mode,
			CommitsPruned:       uint64(max(stats.CommitsPruned, 0)),
			LocalPacksReaped:    uint64(max(stats.PacksDeleted, 0)),
			LocalBytesReclaimed: stats.BytesReclaimed,
		}), nil
	}

	if s.syncer == nil {
		return nil, toConnectError(ErrSyncNotConfigured)
	}

	releaseSlot, slotErr := s.acquireSyncSlot(ctx)
	if slotErr != nil {
		return nil, toConnectError(slotErr)
	}
	defer releaseSlot()

	gcRes, gcErr := s.syncer.RunGlobalGC(ctx, diskID, syncer.GlobalGCOptions{
		SyncOptions: syncer.SyncOptions{
			ConflictPolicy: policy,
		},
	})
	if gcErr != nil {
		return nil, toSyncConnectError(s.logger, "RunDiskGC", gcErr)
	}

	return connect.NewResponse(&storagev1.RunDiskGCResponse{
		Mode:                 storagev1.GCMode_GC_MODE_GLOBAL_S3,
		CommitsPruned:        uint64(max(gcRes.CommitsPruned, 0)),
		LocalPacksReaped:     uint64(max(gcRes.LocalPacksReaped, 0)),
		LocalBytesReclaimed:  gcRes.LocalBytesReclaimed,
		RemoteObjectsDeleted: uint64(max(gcRes.RemoteObjectsDeleted, 0)),
		OrphansDeleted:       uint64(max(gcRes.OrphansDeleted, 0)),
		ManifestEtag:         gcRes.ManifestETag,
		PreGcSync:            toProtoSyncDiskResponse(gcRes.PreGCSync),
	}), nil
}
