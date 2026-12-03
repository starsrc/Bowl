package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

const defaultGCLockReleaseTimeout = 10 * time.Second

func (s *Syncer) acquireGCLock(ctx context.Context, diskID uuid.UUID) (lockETag, leaseID string, holdStart time.Time, err error) {
	lockKey := GCLockKey(diskID)
	leaseUUID, err := disk.NextMonotonicUUIDv7()
	if err != nil {
		return "", "", time.Time{}, err
	}
	leaseID = leaseUUID.String()

	for range s.maxManifestRetries {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", "", time.Time{}, ctxErr
		}

		raw, meta, getErr := s.store.GetObject(ctx, lockKey)
		exists := true
		if errors.Is(getErr, ErrObjectNotFound) {
			exists = false
		} else if getErr != nil {
			return "", "", time.Time{}, getErr
		}

		if exists {
			var doc GCLockDocument
			if decErr := json.Unmarshal(raw, &doc); decErr != nil {
				return "", "", time.Time{}, decErr
			}
			if doc.State == GCLockStateLocked {
				age := meta.ServerDate.Sub(meta.LastModified)
				if age < s.gcLockStaleTTL {
					return "", "", time.Time{}, ErrGCLockHeld
				}
			}
		}

		nowNano := s.monoNow().UTC().UnixNano()
		newDoc := GCLockDocument{
			State:        GCLockStateLocked,
			HolderNodeID: s.nodeID,
			LeaseID:      leaseID,
			AcquiredAt:   nowNano,
			UpdatedAt:    nowNano,
		}
		enc, encErr := json.Marshal(newDoc)
		if encErr != nil {
			return "", "", time.Time{}, encErr
		}

		putOpts := PutOptions{ContentType: "application/json"}
		if !exists {
			putOpts.IfNoneMatch = "*"
		} else {
			putOpts.IfMatch = meta.ETag
		}
		putMeta, putErr := s.store.PutObject(ctx, lockKey, enc, putOpts)
		if errors.Is(putErr, ErrPreconditionFailed) {
			continue
		}
		if putErr != nil {
			return "", "", time.Time{}, putErr
		}
		return putMeta.ETag, leaseID, s.monoNow(), nil
	}

	return "", "", time.Time{}, ErrGCLockHeld
}

func (s *Syncer) releaseGCLock(ctx context.Context, diskID uuid.UUID, lockETag string) error {
	if lockETag == "" {
		return nil
	}
	nowNano := s.monoNow().UTC().UnixNano()
	doc := GCLockDocument{
		State:     GCLockStateUnlocked,
		UpdatedAt: nowNano,
	}
	enc, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	_, err = s.store.PutObject(ctx, GCLockKey(diskID), enc, PutOptions{
		IfMatch:     lockETag,
		ContentType: "application/json",
	})
	return err
}

func (s *Syncer) checkGCLockHoldDeadline(holdStart time.Time) error {
	if s.monoNow().Sub(holdStart) >= s.gcLockHardAbort {
		return ErrGCLockTimeout
	}
	return nil
}

func (s *Syncer) RunGlobalGC(ctx context.Context, diskID uuid.UUID, opts GlobalGCOptions) (GlobalGCResult, error) {
	if diskID == uuid.Nil {
		return GlobalGCResult{}, ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var res GlobalGCResult
	lockETag, _, holdStart, err := s.acquireGCLock(ctx, diskID)
	if err != nil {
		return res, err
	}
	lockReleased := false
	defer func() {
		if !lockReleased && s.checkGCLockHoldDeadline(holdStart) == nil {
			relCtx, relCancel := context.WithTimeout(context.Background(), defaultGCLockReleaseTimeout)
			defer relCancel()
			if relErr := s.releaseGCLock(relCtx, diskID, lockETag); relErr != nil {
				s.logger.Warn("global gc lock release failed",
					"disk_id", diskID.String(),
					"error", relErr,
				)
			}
		}
	}()

	if s.peer != nil {
		if peerErr := s.peer.NotifyGlobalGCStarting(ctx, diskID, s.nodeID); peerErr != nil {
			res.PeerNotifyErr = peerErr
			s.logger.Warn("peer coordinator unreachable before global gc; continuing",
				"disk_id", diskID.String(),
				"error", peerErr,
			)
		} else {
			res.PeerNotified = true
		}
	}

	if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
		return res, holdErr
	}

	handle, err := s.node.EnterDiskSync(ctx, diskID)
	if err != nil {
		return res, err
	}
	handleFinished := false
	defer func() {
		if !handleFinished {
			_ = handle.Finish(context.Background(), opts.SyncOptions.CloseDisk)
		}
	}()

	preSyncRes, preGCManifest, preGCETag, syncErr := s.syncWithHandle(ctx, handle, diskID, opts.SyncOptions)
	res.PreGCSync = preSyncRes
	if syncErr != nil {
		return res, syncErr
	}

	if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
		return res, holdErr
	}

	if transErr := handle.TransitionToGC(); transErr != nil {
		return res, transErr
	}

	ds := handle.DiskStore()
	if ds == nil {
		return res, disk.ErrClosed
	}
	commitsPruned, packsReaped, bytesReclaimed, pruneErr := ds.PruneAndReapForGlobalGC(ctx)
	if pruneErr != nil {
		return res, pruneErr
	}
	res.CommitsPruned = commitsPruned
	res.LocalPacksReaped = len(packsReaped)
	res.LocalBytesReclaimed = bytesReclaimed

	if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
		return res, holdErr
	}

	preGCObjects := manifestObjectSet(diskID, preGCManifest)

	branchHeads := make(map[string]uuid.UUID, len(preGCManifest.Branches))
	for name, br := range preGCManifest.Branches {
		headID, parseErr := uuid.Parse(br.HeadCommitID)
		if parseErr != nil {
			return res, parseErr
		}
		branchHeads[name] = headID
	}
	manifestDiskCommits := make(map[uuid.UUID]disk.CommitMeta, len(preGCManifest.Commits))
	for cidKey := range preGCManifest.Commits {
		mc := preGCManifest.Commits[cidKey]
		cm, convErr := manifestCommitToDisk(&mc)
		if convErr != nil {
			return res, convErr
		}
		manifestDiskCommits[cm.ID] = cm
	}
	reachable := reachableCommitSet(branchHeads, manifestDiskCommits, nil)

	postGCManifest := Manifest{
		Version:          ManifestVersion,
		DiskID:           preGCManifest.DiskID,
		DefaultBranch:    preGCManifest.DefaultBranch,
		DiskKind:         preGCManifest.DiskKind,
		VirtualSizeBytes: preGCManifest.VirtualSizeBytes,
		Commits:          make(map[string]ManifestCommit, len(reachable)),
		Branches:         maps.Clone(preGCManifest.Branches),
		UpdatedAt:        s.monoNow().UTC().UnixNano(),
	}
	for cid := range reachable {
		if mc, ok := preGCManifest.Commits[cid.String()]; ok {
			postGCManifest.Commits[cid.String()] = mc
		}
	}

	postGCETag := preGCETag
	if !manifestsEqual(preGCManifest, postGCManifest) {
		rawPost, encErr := json.Marshal(postGCManifest)
		if encErr != nil {
			return res, encErr
		}
		putMeta, putErr := s.store.PutObject(ctx, ManifestKey(diskID), rawPost, PutOptions{
			IfMatch:     preGCETag,
			ContentType: "application/json",
		})
		if putErr != nil {
			return res, putErr
		}
		postGCETag = putMeta.ETag
	}
	res.ManifestETag = postGCETag

	syncState, stateErr := ds.GetSyncState()
	if stateErr != nil {
		return res, stateErr
	}
	for cid := range syncState.CommitSSTKeys {
		if _, alive := reachable[cid]; !alive {
			delete(syncState.CommitSSTKeys, cid)
		}
	}
	if putStateErr := ds.PutSyncState(ctx, syncState); putStateErr != nil {
		return res, putStateErr
	}
	if refErr := ds.RefreshAfterSync(); refErr != nil {
		return res, refErr
	}

	postGCObjects := manifestObjectSet(diskID, postGCManifest)
	var toDelete []string
	for key := range preGCObjects {
		if _, keep := postGCObjects[key]; !keep && !IsPermanentKey(key) {
			toDelete = append(toDelete, key)
		}
	}
	slices.Sort(toDelete)

	for _, key := range toDelete {
		if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
			return res, holdErr
		}
		delErr := s.store.DeleteObject(ctx, key)
		if delErr != nil && !errors.Is(delErr, ErrObjectNotFound) {
			return res, delErr
		}
		res.RemoteObjectsDeleted++
	}

	if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
		return res, holdErr
	}
	allObjs, serverDate, listErr := s.store.ListObjects(ctx, DiskPrefix(diskID))
	if listErr != nil {
		return res, listErr
	}
	for _, obj := range allObjs {
		if IsPermanentKey(obj.Key) || !IsDataObjectKey(diskID, obj.Key) {
			continue
		}
		if _, keep := postGCObjects[obj.Key]; keep {
			continue
		}
		if serverDate.Sub(obj.LastModified) <= s.orphanGracePeriod {
			continue
		}
		if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
			return res, holdErr
		}
		delErr := s.store.DeleteObject(ctx, obj.Key)
		if delErr != nil && !errors.Is(delErr, ErrObjectNotFound) {
			return res, delErr
		}
		res.OrphansDeleted++
	}

	if holdErr := s.checkGCLockHoldDeadline(holdStart); holdErr != nil {
		return res, holdErr
	}
	if relErr := s.releaseGCLock(ctx, diskID, lockETag); relErr != nil {
		return res, relErr
	}
	lockReleased = true

	handleFinished = true
	if finErr := handle.Finish(context.Background(), opts.SyncOptions.CloseDisk); finErr != nil {
		return res, finErr
	}
	return res, nil
}
