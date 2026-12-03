package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

const (
	DefaultGCLockStaleTTL     = time.Hour
	DefaultGCLockHardAbort    = 55 * time.Minute
	DefaultOrphanGracePeriod  = 24 * time.Hour
	defaultMaxManifestRetries = 16
)

type Options struct {
	Node               *disk.NodeStore
	Store              ObjectStore
	Peer               PeerCoordinator
	NodeID             string
	MonoNow            func() time.Time
	GCLockStaleTTL     time.Duration
	GCLockHardAbort    time.Duration
	OrphanGracePeriod  time.Duration
	MaxManifestRetries int
	Logger             *slog.Logger
}

type Syncer struct {
	node               *disk.NodeStore
	store              ObjectStore
	peer               PeerCoordinator
	nodeID             string
	monoNow            func() time.Time
	gcLockStaleTTL     time.Duration
	gcLockHardAbort    time.Duration
	orphanGracePeriod  time.Duration
	maxManifestRetries int
	logger             *slog.Logger
}

func New(opts Options) (*Syncer, error) {
	if opts.Node == nil || opts.Store == nil {
		return nil, ErrInvalid
	}
	nodeID := opts.NodeID
	if nodeID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return nil, err
		}
		nodeID = id.String()
	}
	monoNow := opts.MonoNow
	if monoNow == nil {
		monoNow = time.Now
	}
	staleTTL := opts.GCLockStaleTTL
	if staleTTL <= 0 {
		staleTTL = DefaultGCLockStaleTTL
	}
	hardAbort := opts.GCLockHardAbort
	if hardAbort <= 0 {
		hardAbort = DefaultGCLockHardAbort
	}
	orphanGrace := opts.OrphanGracePeriod
	if orphanGrace <= 0 {
		orphanGrace = DefaultOrphanGracePeriod
	}
	maxRetries := opts.MaxManifestRetries
	if maxRetries <= 0 {
		maxRetries = defaultMaxManifestRetries
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Syncer{
		node:               opts.Node,
		store:              opts.Store,
		peer:               opts.Peer,
		nodeID:             nodeID,
		monoNow:            monoNow,
		gcLockStaleTTL:     staleTTL,
		gcLockHardAbort:    hardAbort,
		orphanGracePeriod:  orphanGrace,
		maxManifestRetries: maxRetries,
		logger:             logger,
	}, nil
}

func (s *Syncer) Sync(ctx context.Context, diskID uuid.UUID, opts SyncOptions) (SyncResult, error) {
	if diskID == uuid.Nil {
		return SyncResult{}, ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	handle, err := s.node.EnterDiskSync(ctx, diskID)
	if err != nil {
		return SyncResult{}, err
	}
	res, _, _, syncErr := s.syncWithHandle(ctx, handle, diskID, opts)
	finishErr := handle.Finish(context.Background(), opts.CloseDisk)
	return res, errors.Join(syncErr, finishErr)
}

func validateManifestDiskMeta(local disk.DiskMeta, remote Manifest) error {
	if remote.DiskKind != uint8(local.Kind) || remote.VirtualSizeBytes != local.VirtualSizeBytes {
		return fmt.Errorf(
			"%w: local(kind=%s, virtual_size_bytes=%d) != remote(kind=%s, virtual_size_bytes=%d)",
			ErrDiskMetaMismatch,
			local.Kind.String(),
			local.VirtualSizeBytes,
			disk.DiskKind(remote.DiskKind).String(),
			remote.VirtualSizeBytes,
		)
	}
	return nil
}

func DecodeManifest(raw []byte) (Manifest, error) {
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, err
	}
	if m.Commits == nil {
		m.Commits = make(map[string]ManifestCommit)
	}
	if m.Branches == nil {
		m.Branches = make(map[string]ManifestBranch)
	}
	return m, nil
}

func (s *Syncer) loadRemoteManifest(ctx context.Context, diskID uuid.UUID, diskMeta disk.DiskMeta) (m Manifest, etag string, exists bool, err error) {
	raw, meta, err := s.store.GetObject(ctx, ManifestKey(diskID))
	if errors.Is(err, ErrObjectNotFound) {
		return Manifest{
			Version:          ManifestVersion,
			DiskID:           diskID.String(),
			DefaultBranch:    diskMeta.DefaultBranch,
			DiskKind:         uint8(diskMeta.Kind),
			VirtualSizeBytes: diskMeta.VirtualSizeBytes,
			Commits:          make(map[string]ManifestCommit),
			Branches:         make(map[string]ManifestBranch),
		}, "", false, nil
	}
	if err != nil {
		return Manifest{}, "", false, err
	}
	m, decErr := DecodeManifest(raw)
	if decErr != nil {
		return Manifest{}, "", false, decErr
	}
	if m.DefaultBranch == "" {
		m.DefaultBranch = diskMeta.DefaultBranch
	}
	return m, meta.ETag, true, nil
}

func manifestCommitToDisk(mc *ManifestCommit) (disk.CommitMeta, error) {
	id, err := uuid.Parse(mc.ID)
	if err != nil {
		return disk.CommitMeta{}, err
	}
	var parentID, mergeParentID uuid.UUID
	if mc.ParentID != "" {
		parentID, err = uuid.Parse(mc.ParentID)
		if err != nil {
			return disk.CommitMeta{}, err
		}
	}
	if mc.MergeParentID != "" {
		mergeParentID, err = uuid.Parse(mc.MergeParentID)
		if err != nil {
			return disk.CommitMeta{}, err
		}
	}
	return disk.CommitMeta{
		ID:            id,
		ParentID:      parentID,
		MergeParentID: mergeParentID,
		Kind:          disk.CommitKind(mc.Kind),
		OwnedBytes:    mc.OwnedBytes,
		Message:       mc.Message,
		CreatedAt:     mc.CreatedAt,
	}, nil
}

func diskCommitToManifest(cm disk.CommitMeta, sstKey string, packIDs []uuid.UUID) ManifestCommit {
	mc := ManifestCommit{
		ID:         cm.ID.String(),
		Kind:       uint8(cm.Kind),
		OwnedBytes: cm.OwnedBytes,
		Message:    cm.Message,
		CreatedAt:  cm.CreatedAt,
		SSTKey:     sstKey,
	}
	if cm.ParentID != uuid.Nil {
		mc.ParentID = cm.ParentID.String()
	}
	if cm.MergeParentID != uuid.Nil {
		mc.MergeParentID = cm.MergeParentID.String()
	}
	if len(packIDs) > 0 {
		mc.PackIDs = make([]string, len(packIDs))
		for i, pid := range packIDs {
			mc.PackIDs[i] = pid.String()
		}
		slices.Sort(mc.PackIDs)
	}
	return mc
}

func parseUUIDList(raw []string) ([]uuid.UUID, error) {
	out := make([]uuid.UUID, 0, len(raw))
	for _, s := range raw {
		id, err := uuid.Parse(s)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	slices.SortFunc(out, func(a, b uuid.UUID) int {
		return bytes.Compare(a[:], b[:])
	})
	return out, nil
}

func reachableCommitSet(
	heads map[string]uuid.UUID,
	localCommits map[uuid.UUID]disk.CommitMeta,
	remoteCommits map[uuid.UUID]disk.CommitMeta,
) map[uuid.UUID]struct{} {
	reachable := make(map[uuid.UUID]struct{})
	stack := make([]uuid.UUID, 0, len(heads))
	for _, head := range heads {
		if head != uuid.Nil {
			stack = append(stack, head)
		}
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == uuid.Nil {
			continue
		}
		if _, seen := reachable[cur]; seen {
			continue
		}
		reachable[cur] = struct{}{}
		cm, ok := localCommits[cur]
		if !ok {
			cm, ok = remoteCommits[cur]
		}
		if !ok {
			continue
		}
		if cm.ParentID != uuid.Nil {
			stack = append(stack, cm.ParentID)
		}
		if cm.MergeParentID != uuid.Nil {
			stack = append(stack, cm.MergeParentID)
		}
	}
	return reachable
}

func commitAncestryHasAny(
	head uuid.UUID,
	targetSet map[uuid.UUID]bool,
	localCommits map[uuid.UUID]disk.CommitMeta,
	remoteCommits map[uuid.UUID]disk.CommitMeta,
) bool {
	if len(targetSet) == 0 || head == uuid.Nil {
		return false
	}
	seen := make(map[uuid.UUID]struct{})
	stack := []uuid.UUID{head}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == uuid.Nil {
			continue
		}
		if _, visited := seen[cur]; visited {
			continue
		}
		seen[cur] = struct{}{}
		if targetSet[cur] {
			return true
		}
		cm, ok := localCommits[cur]
		if !ok {
			cm, ok = remoteCommits[cur]
		}
		if !ok {
			continue
		}
		if cm.ParentID != uuid.Nil {
			stack = append(stack, cm.ParentID)
		}
		if cm.MergeParentID != uuid.Nil {
			stack = append(stack, cm.MergeParentID)
		}
	}
	return false
}

func manifestsEqual(a, b Manifest) bool {
	if a.DiskID != b.DiskID || a.DefaultBranch != b.DefaultBranch || a.DiskKind != b.DiskKind || a.VirtualSizeBytes != b.VirtualSizeBytes {
		return false
	}
	if len(a.Commits) != len(b.Commits) || len(a.Branches) != len(b.Branches) {
		return false
	}
	for k := range a.Commits {
		ca := a.Commits[k]
		cb, ok := b.Commits[k]
		if !ok {
			return false
		}
		if ca.ID != cb.ID || ca.ParentID != cb.ParentID || ca.MergeParentID != cb.MergeParentID ||
			ca.Kind != cb.Kind || ca.OwnedBytes != cb.OwnedBytes || ca.Message != cb.Message ||
			ca.CreatedAt != cb.CreatedAt || ca.SSTKey != cb.SSTKey || !slices.Equal(ca.PackIDs, cb.PackIDs) {
			return false
		}
	}
	for k, ba := range a.Branches {
		bb, ok := b.Branches[k]
		if !ok {
			return false
		}
		if ba.Name != bb.Name || ba.HeadCommitID != bb.HeadCommitID {
			return false
		}
	}
	return true
}

func manifestObjectSet(diskID uuid.UUID, m Manifest) map[string]struct{} {
	objs := make(map[string]struct{}, len(m.Commits)*2)
	for cidKey := range m.Commits {
		mc := m.Commits[cidKey]
		if mc.SSTKey != "" {
			objs[mc.SSTKey] = struct{}{}
		}
		for _, pidStr := range mc.PackIDs {
			if pid, err := uuid.Parse(pidStr); err == nil && pid != uuid.Nil {
				objs[PackObjectKey(diskID, pid)] = struct{}{}
			}
		}
	}
	return objs
}

func manifestPackSet(m Manifest) map[uuid.UUID]struct{} {
	packs := make(map[uuid.UUID]struct{})
	for cidKey := range m.Commits {
		mc := m.Commits[cidKey]
		for _, pidStr := range mc.PackIDs {
			if pid, err := uuid.Parse(pidStr); err == nil && pid != uuid.Nil {
				packs[pid] = struct{}{}
			}
		}
	}
	return packs
}

func (s *Syncer) syncWithHandle(
	ctx context.Context,
	handle *disk.DiskMaintenanceHandle,
	diskID uuid.UUID,
	opts SyncOptions,
) (SyncResult, Manifest, string, error) {
	ds := handle.DiskStore()
	if ds == nil {
		return SyncResult{}, Manifest{}, "", disk.ErrClosed
	}

	uploadedInThisSync := make(map[uuid.UUID]ManifestCommit)
	uploadedPacksInThisSync := make(map[uuid.UUID]bool)
	rescuedInThisSync := make(map[uuid.UUID]bool)
	var agg SyncResult

	for range s.maxManifestRetries {
		if err := ctx.Err(); err != nil {
			return agg, Manifest{}, "", err
		}

		syncState, err := ds.GetSyncState()
		if err != nil {
			return agg, Manifest{}, "", err
		}
		localBranches, err := ds.ListBranches()
		if err != nil {
			return agg, Manifest{}, "", err
		}
		localCommits, err := ds.ListCommits()
		if err != nil {
			return agg, Manifest{}, "", err
		}
		diskMeta := ds.DiskMeta()

		remoteManifest, remoteETag, manifestExists, err := s.loadRemoteManifest(ctx, diskID, diskMeta)
		if err != nil {
			return agg, Manifest{}, "", err
		}
		if manifestExists {
			if valErr := validateManifestDiskMeta(diskMeta, remoteManifest); valErr != nil {
				return agg, Manifest{}, "", valErr
			}
		}

		localBranchByName := make(map[string]disk.BranchMeta, len(localBranches))
		localBranchHeads := make(map[string]uuid.UUID, len(localBranches))
		for _, b := range localBranches {
			localBranchByName[b.Name] = b
			localBranchHeads[b.Name] = b.HeadCommitID
		}
		remoteBranchHeads := make(map[string]uuid.UUID, len(remoteManifest.Branches))
		for name, rb := range remoteManifest.Branches {
			headID, parseErr := uuid.Parse(rb.HeadCommitID)
			if parseErr != nil {
				return agg, Manifest{}, "", parseErr
			}
			remoteBranchHeads[name] = headID
		}

		plan, conflicts, err := reconcileBranches(
			syncState.SyncedBranches,
			localBranchHeads,
			remoteBranchHeads,
			diskMeta.DefaultBranch,
			opts.ConflictPolicy,
			func(branch string) (bool, error) {
				bm, ok := localBranchByName[branch]
				if !ok {
					return false, nil
				}
				return ds.LayerHasAnyKey(bm.WorkDeltaID)
			},
		)
		if err != nil {
			return agg, Manifest{}, "", err
		}
		if len(conflicts) > 0 {
			agg.Conflicts = conflicts
			return agg, Manifest{}, "", &SyncConflictError{Conflicts: conflicts}
		}

		localCommitMap := make(map[uuid.UUID]disk.CommitMeta, len(localCommits))
		for _, c := range localCommits {
			localCommitMap[c.ID] = c
		}
		remoteCommitMap := make(map[uuid.UUID]disk.CommitMeta, len(remoteManifest.Commits))
		remoteManifestByUUID := make(map[uuid.UUID]ManifestCommit, len(remoteManifest.Commits))
		for cidKey := range remoteManifest.Commits {
			mc := remoteManifest.Commits[cidKey]
			cm, convErr := manifestCommitToDisk(&mc)
			if convErr != nil {
				return agg, Manifest{}, "", convErr
			}
			remoteCommitMap[cm.ID] = cm
			remoteManifestByUUID[cm.ID] = mc
		}

		neededCommits := reachableCommitSet(plan.TargetBranches, localCommitMap, remoteCommitMap)

		var pullIDs []uuid.UUID
		for cid := range neededCommits {
			if _, hasLocal := localCommitMap[cid]; !hasLocal {
				if _, hasRemote := remoteManifestByUUID[cid]; hasRemote {
					pullIDs = append(pullIDs, cid)
				}
			}
		}
		slices.SortFunc(pullIDs, func(a, b uuid.UUID) int {
			return bytes.Compare(a[:], b[:])
		})

		for _, cid := range pullIDs {
			mc := remoteManifestByUUID[cid]
			packIDs, parseErr := parseUUIDList(mc.PackIDs)
			if parseErr != nil {
				return agg, Manifest{}, "", parseErr
			}
			for _, pid := range packIDs {
				if _, exists := ds.Packs().CommitPackSize(pid); exists {
					continue
				}
				rawPack, _, getErr := s.store.GetObject(ctx, PackObjectKey(diskID, pid))
				if getErr != nil {
					return agg, Manifest{}, "", getErr
				}
				if _, adoptErr := ds.Packs().AdoptCommitPack(ctx, pid, bytes.NewReader(rawPack)); adoptErr != nil {
					return agg, Manifest{}, "", adoptErr
				}
			}

			var stagedPath string
			if mc.SSTKey != "" {
				rawSST, _, getErr := s.store.GetObject(ctx, mc.SSTKey)
				if getErr != nil {
					return agg, Manifest{}, "", getErr
				}
				var stageErr error
				stagedPath, stageErr = ds.StageSSTBytes(rawSST)
				if stageErr != nil {
					return agg, Manifest{}, "", stageErr
				}
			}
			if ingestErr := ds.IngestCommitSST(ctx, stagedPath, remoteCommitMap[cid]); ingestErr != nil {
				return agg, Manifest{}, "", ingestErr
			}
			localCommitMap[cid] = remoteCommitMap[cid]
			syncState.CommitSSTKeys[cid] = mc.SSTKey
			agg.CommitsPulled++
		}

		replacedDeadPacks := make(map[uuid.UUID]struct{})
		var intersectIDs []uuid.UUID
		for cid := range neededCommits {
			if _, hasLocal := localCommitMap[cid]; hasLocal {
				if _, hasRemote := remoteManifestByUUID[cid]; hasRemote {
					intersectIDs = append(intersectIDs, cid)
				}
			}
		}
		slices.SortFunc(intersectIDs, func(a, b uuid.UUID) int {
			return bytes.Compare(a[:], b[:])
		})

		for _, cid := range intersectIDs {
			mc := remoteManifestByUUID[cid]
			localSSTKey, hasLocalKey := syncState.CommitSSTKeys[cid]
			remotePacks, parseErr := parseUUIDList(mc.PackIDs)
			if parseErr != nil {
				return agg, Manifest{}, "", parseErr
			}
			needsReplace := hasLocalKey && localSSTKey != mc.SSTKey
			if !needsReplace && !hasLocalKey {
				localPacks, lpErr := ds.CommitPackIDs(cid)
				if lpErr != nil {
					return agg, Manifest{}, "", lpErr
				}
				if !slices.Equal(localPacks, remotePacks) {
					needsReplace = true
				}
			}
			if !needsReplace {
				continue
			}

			oldPacks, opErr := ds.CommitPackIDs(cid)
			if opErr != nil {
				return agg, Manifest{}, "", opErr
			}
			for _, oldPID := range oldPacks {
				replacedDeadPacks[oldPID] = struct{}{}
				syncState.PendingDeletePacks = append(syncState.PendingDeletePacks, oldPID)
			}
			for _, pid := range remotePacks {
				if _, exists := ds.Packs().CommitPackSize(pid); exists {
					continue
				}
				rawPack, _, getErr := s.store.GetObject(ctx, PackObjectKey(diskID, pid))
				if getErr != nil {
					return agg, Manifest{}, "", getErr
				}
				if _, adoptErr := ds.Packs().AdoptCommitPack(ctx, pid, bytes.NewReader(rawPack)); adoptErr != nil {
					return agg, Manifest{}, "", adoptErr
				}
			}

			var stagedPath string
			if mc.SSTKey != "" {
				rawSST, _, getErr := s.store.GetObject(ctx, mc.SSTKey)
				if getErr != nil {
					return agg, Manifest{}, "", getErr
				}
				var stageErr error
				stagedPath, stageErr = ds.StageSSTBytes(rawSST)
				if stageErr != nil {
					return agg, Manifest{}, "", stageErr
				}
			}
			if repErr := ds.ReplaceCommitSST(ctx, cid, stagedPath, remoteCommitMap[cid]); repErr != nil {
				return agg, Manifest{}, "", repErr
			}
			syncState.CommitSSTKeys[cid] = mc.SSTKey
			agg.CommitsReplaced++
		}

		var (
			toPruneLocal []uuid.UUID
			toPush       []uuid.UUID
		)
		for cid := range localCommitMap {
			if _, hasRemote := remoteManifestByUUID[cid]; hasRemote {
				continue
			}
			if _, needed := neededCommits[cid]; needed {
				toPush = append(toPush, cid)
				continue
			}
			_, hadSST := syncState.CommitSSTKeys[cid]
			if hadSST || syncState.AttemptedUploadCommits[cid] {
				toPruneLocal = append(toPruneLocal, cid)
			}
		}
		slices.SortFunc(toPruneLocal, func(a, b uuid.UUID) int {
			return bytes.Compare(a[:], b[:])
		})
		slices.SortFunc(toPush, func(a, b uuid.UUID) int {
			return bytes.Compare(a[:], b[:])
		})

		for _, cid := range toPruneLocal {
			oldPacks, opErr := ds.CommitPackIDs(cid)
			if opErr != nil {
				return agg, Manifest{}, "", opErr
			}
			syncState.PendingDeletePacks = append(syncState.PendingDeletePacks, oldPacks...)
			if delErr := ds.DeleteCommitForSync(ctx, cid); delErr != nil {
				return agg, Manifest{}, "", delErr
			}
			delete(localCommitMap, cid)
			delete(syncState.CommitSSTKeys, cid)
			delete(syncState.AttemptedUploadCommits, cid)
			agg.CommitsPrunedLocal++
		}

		remoteKnownPacks := manifestPackSet(remoteManifest)
		pendingPackSet := make(map[uuid.UUID]struct{}, len(syncState.PendingDeletePacks)+len(replacedDeadPacks))
		for _, pid := range syncState.PendingDeletePacks {
			pendingPackSet[pid] = struct{}{}
		}
		for pid := range replacedDeadPacks {
			pendingPackSet[pid] = struct{}{}
		}

		packRemap := make(map[uuid.UUID]uuid.UUID)
		for _, cid := range toPush {
			if _, cached := uploadedInThisSync[cid]; cached {
				continue
			}
			_, hadSST := syncState.CommitSSTKeys[cid]
			previouslyUploaded := hadSST || syncState.AttemptedUploadCommits[cid]
			cPacks, cpErr := ds.CommitPackIDs(cid)
			if cpErr != nil {
				return agg, Manifest{}, "", cpErr
			}
			if previouslyUploaded {
				rescuedInThisSync[cid] = true
				for _, oldPID := range cPacks {
					if _, mapped := packRemap[oldPID]; mapped {
						continue
					}
					newPID, _, cloneErr := ds.Packs().CloneCommitPack(ctx, oldPID)
					if cloneErr != nil {
						return agg, Manifest{}, "", cloneErr
					}
					packRemap[oldPID] = newPID
					syncState.PendingDeletePacks = append(syncState.PendingDeletePacks, oldPID)
				}
				continue
			}
			for _, pid := range cPacks {
				if _, isPending := pendingPackSet[pid]; isPending {
					if _, isRemote := remoteKnownPacks[pid]; !isRemote {
						if _, mapped := packRemap[pid]; !mapped {
							newPID, _, cloneErr := ds.Packs().CloneCommitPack(ctx, pid)
							if cloneErr != nil {
								return agg, Manifest{}, "", cloneErr
							}
							packRemap[pid] = newPID
						}
					}
				}
			}
		}

		if len(packRemap) > 0 {
			for _, cid := range toPush {
				changed, remapErr := ds.RemapCommitPackIDs(ctx, cid, packRemap)
				if remapErr != nil {
					return agg, Manifest{}, "", remapErr
				}
				if changed {
					delete(uploadedInThisSync, cid)
				}
			}
		}

		if len(toPush) > 0 {
			attemptedChanged := false
			for _, cid := range toPush {
				if !syncState.AttemptedUploadCommits[cid] {
					syncState.AttemptedUploadCommits[cid] = true
					attemptedChanged = true
				}
			}
			if attemptedChanged {
				if putStateErr := ds.PutSyncState(ctx, syncState); putStateErr != nil {
					return agg, Manifest{}, "", putStateErr
				}
			}
		}

		for _, cid := range toPush {
			if _, cached := uploadedInThisSync[cid]; cached {
				continue
			}
			tmpSSTID, idErr := disk.NextMonotonicUUIDv7()
			if idErr != nil {
				return agg, Manifest{}, "", idErr
			}
			tmpSSTPath := filepath.Join(ds.StagingDir(), "export-"+tmpSSTID.String()+".sst")
			keyCount, packIDs, expErr := ds.ExportCommitSST(ctx, cid, tmpSSTPath)
			if expErr != nil {
				_ = os.Remove(tmpSSTPath)
				return agg, Manifest{}, "", expErr
			}

			for _, pid := range packIDs {
				if _, existsRemote := remoteKnownPacks[pid]; existsRemote || uploadedPacksInThisSync[pid] {
					continue
				}
				rawPack, readErr := ds.Packs().ReadCommitPackBytes(pid)
				if readErr != nil {
					_ = os.Remove(tmpSSTPath)
					return agg, Manifest{}, "", readErr
				}
				if _, putErr := s.store.PutObject(ctx, PackObjectKey(diskID, pid), rawPack, PutOptions{ContentType: "application/octet-stream"}); putErr != nil {
					_ = os.Remove(tmpSSTPath)
					return agg, Manifest{}, "", putErr
				}
				uploadedPacksInThisSync[pid] = true
			}

			var sstKey string
			if keyCount > 0 {
				rawSST, readErr := os.ReadFile(tmpSSTPath)
				_ = os.Remove(tmpSSTPath)
				if readErr != nil {
					return agg, Manifest{}, "", readErr
				}
				sstObjID, sstIDErr := disk.NextMonotonicUUIDv7()
				if sstIDErr != nil {
					return agg, Manifest{}, "", sstIDErr
				}
				sstKey = SSTObjectKey(diskID, sstObjID)
				if _, putErr := s.store.PutObject(ctx, sstKey, rawSST, PutOptions{ContentType: "application/octet-stream"}); putErr != nil {
					return agg, Manifest{}, "", putErr
				}
			} else {
				_ = os.Remove(tmpSSTPath)
			}

			uploadedInThisSync[cid] = diskCommitToManifest(localCommitMap[cid], sstKey, packIDs)
			agg.CommitsPushed++
		}

		for i := range plan.Resurrected {
			if commitAncestryHasAny(plan.Resurrected[i].CommitID, rescuedInThisSync, localCommitMap, remoteCommitMap) {
				plan.Resurrected[i].AncestorCloneRescue = true
			}
		}

		nowNano := s.monoNow().UTC().UnixNano()
		nextManifest := Manifest{
			Version:          ManifestVersion,
			DiskID:           diskID.String(),
			DefaultBranch:    diskMeta.DefaultBranch,
			DiskKind:         uint8(diskMeta.Kind),
			VirtualSizeBytes: diskMeta.VirtualSizeBytes,
			Commits:          make(map[string]ManifestCommit, len(remoteManifest.Commits)+len(toPush)),
			Branches:         make(map[string]ManifestBranch, len(plan.TargetBranches)),
			UpdatedAt:        nowNano,
		}
		maps.Copy(nextManifest.Commits, remoteManifest.Commits)
		for _, cid := range toPush {
			nextManifest.Commits[cid.String()] = uploadedInThisSync[cid]
		}
		for name, headID := range plan.TargetBranches {
			updatedAt := nowNano
			if prev, ok := remoteManifest.Branches[name]; ok && prev.HeadCommitID == headID.String() {
				updatedAt = prev.UpdatedAt
			}
			nextManifest.Branches[name] = ManifestBranch{
				Name:         name,
				HeadCommitID: headID.String(),
				UpdatedAt:    updatedAt,
			}
		}

		finalETag := remoteETag
		if !manifestExists || !manifestsEqual(remoteManifest, nextManifest) {
			rawManifest, encErr := json.Marshal(nextManifest)
			if encErr != nil {
				return agg, Manifest{}, "", encErr
			}
			putOpts := PutOptions{ContentType: "application/json"}
			if !manifestExists {
				putOpts.IfNoneMatch = "*"
			} else {
				putOpts.IfMatch = remoteETag
			}
			putMeta, putErr := s.store.PutObject(ctx, ManifestKey(diskID), rawManifest, putOpts)
			if errors.Is(putErr, ErrPreconditionFailed) {
				continue
			}
			if putErr != nil {
				return agg, Manifest{}, "", putErr
			}
			finalETag = putMeta.ETag
		}

		actionNames := make([]string, 0, len(plan.LocalActions))
		for name := range plan.LocalActions {
			actionNames = append(actionNames, name)
		}
		slices.Sort(actionNames)
		for _, name := range actionNames {
			act := plan.LocalActions[name]
			switch act.Kind {
			case localBranchCreate, localBranchUpdate:
				if _, putBrErr := ds.PutBranchForSync(ctx, name, act.HeadCommitID); putBrErr != nil {
					return agg, Manifest{}, "", putBrErr
				}
			case localBranchDelete:
				if delBrErr := ds.DeleteBranchForSync(ctx, name); delBrErr != nil {
					return agg, Manifest{}, "", delBrErr
				}
			}
		}

		syncState.SyncedBranches = maps.Clone(plan.TargetBranches)
		for cidKey := range nextManifest.Commits {
			mc := nextManifest.Commits[cidKey]
			cid, parseErr := uuid.Parse(mc.ID)
			if parseErr != nil {
				continue
			}
			if _, hasLocal := localCommitMap[cid]; hasLocal {
				syncState.CommitSSTKeys[cid] = mc.SSTKey
				delete(syncState.AttemptedUploadCommits, cid)
			}
		}
		if putStateErr := ds.PutSyncState(ctx, syncState); putStateErr != nil {
			return agg, Manifest{}, "", putStateErr
		}
		if refErr := ds.RefreshAfterSync(); refErr != nil {
			return agg, Manifest{}, "", refErr
		}

		if len(syncState.PendingDeletePacks) > 0 {
			deleted, stillLive, _, reapErr := ds.ReapPendingCommitPacks(ctx, syncState.PendingDeletePacks)
			if reapErr != nil {
				return agg, Manifest{}, "", reapErr
			}
			agg.LocalPacksDeleted += len(deleted)
			syncState.PendingDeletePacks = stillLive
			if putStateErr := ds.PutSyncState(ctx, syncState); putStateErr != nil {
				return agg, Manifest{}, "", putStateErr
			}
		}

		agg.ResurrectedBranches = plan.Resurrected
		agg.ManifestETag = finalETag
		return agg, nextManifest, finalETag, nil
	}

	return agg, Manifest{}, "", ErrPreconditionFailed
}
