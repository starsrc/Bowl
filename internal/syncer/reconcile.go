package syncer

import (
	"slices"

	"github.com/google/uuid"
)

type localBranchActionKind uint8

const (
	localBranchKeep localBranchActionKind = iota
	localBranchCreate
	localBranchUpdate
	localBranchDelete
)

type localBranchAction struct {
	Kind         localBranchActionKind
	HeadCommitID uuid.UUID
}

type branchReconcilePlan struct {
	TargetBranches map[string]uuid.UUID
	LocalActions   map[string]localBranchAction
	Resurrected    []ResurrectedBranch
}

type dirtyWorkChecker func(branch string) (bool, error)

func reconcileBranches(
	base map[string]uuid.UUID,
	local map[string]uuid.UUID,
	remote map[string]uuid.UUID,
	defaultBranch string,
	policy ConflictPolicy,
	isDirty dirtyWorkChecker,
) (branchReconcilePlan, []BranchConflict, error) {
	nameSet := make(map[string]struct{}, len(base)+len(local)+len(remote))
	for b := range base {
		nameSet[b] = struct{}{}
	}
	for b := range local {
		nameSet[b] = struct{}{}
	}
	for b := range remote {
		nameSet[b] = struct{}{}
	}
	names := make([]string, 0, len(nameSet))
	for b := range nameSet {
		names = append(names, b)
	}
	slices.Sort(names)

	plan := branchReconcilePlan{
		TargetBranches: make(map[string]uuid.UUID, len(names)),
		LocalActions:   make(map[string]localBranchAction, len(names)),
	}
	var conflicts []BranchConflict

	for _, name := range names {
		baseID, hasB := base[name]
		localID, hasL := local[name]
		remoteID, hasR := remote[name]

		switch {
		case !hasB && hasL && !hasR:
			plan.TargetBranches[name] = localID
			plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}

		case !hasB && !hasL && hasR:
			plan.TargetBranches[name] = remoteID
			plan.LocalActions[name] = localBranchAction{Kind: localBranchCreate, HeadCommitID: remoteID}

		case !hasB && hasL && hasR:
			if localID == remoteID {
				plan.TargetBranches[name] = localID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
				continue
			}
			switch policy {
			case ConflictPolicyPreferLocal:
				plan.TargetBranches[name] = localID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
			case ConflictPolicyPreferRemote:
				dirty, err := isDirty(name)
				if err != nil {
					return branchReconcilePlan{}, nil, err
				}
				if dirty {
					conflicts = append(conflicts, BranchConflict{
						Branch:         name,
						Kind:           ConflictKindDirtyWorkLayer,
						LocalCommitID:  localID,
						RemoteCommitID: remoteID,
					})
					continue
				}
				plan.TargetBranches[name] = remoteID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchUpdate, HeadCommitID: remoteID}
			default:
				conflicts = append(conflicts, BranchConflict{
					Branch:         name,
					Kind:           ConflictKindDiverged,
					LocalCommitID:  localID,
					RemoteCommitID: remoteID,
				})
			}

		case hasB && !hasL && !hasR:

		case hasB && hasL && !hasR:
			if localID == baseID {
				if policy == ConflictPolicyPreferLocal || name == defaultBranch {
					plan.TargetBranches[name] = localID
					plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
					continue
				}
				dirty, err := isDirty(name)
				if err != nil {
					return branchReconcilePlan{}, nil, err
				}
				if dirty {
					conflicts = append(conflicts, BranchConflict{
						Branch:        name,
						Kind:          ConflictKindDirtyWorkLayer,
						BaseCommitID:  baseID,
						LocalCommitID: localID,
					})
					continue
				}
				plan.LocalActions[name] = localBranchAction{Kind: localBranchDelete}
				continue
			}

			if policy == ConflictPolicyPreferRemote && name != defaultBranch {
				dirty, err := isDirty(name)
				if err != nil {
					return branchReconcilePlan{}, nil, err
				}
				if dirty {
					conflicts = append(conflicts, BranchConflict{
						Branch:        name,
						Kind:          ConflictKindDirtyWorkLayer,
						BaseCommitID:  baseID,
						LocalCommitID: localID,
					})
					continue
				}
				plan.LocalActions[name] = localBranchAction{Kind: localBranchDelete}
				continue
			}
			plan.TargetBranches[name] = localID
			plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
			plan.Resurrected = append(plan.Resurrected, ResurrectedBranch{
				Branch:    name,
				CommitID:  localID,
				Direction: ResurrectLocalToRemote,
			})

		case hasB && !hasL && hasR:
			if remoteID == baseID {
				if policy == ConflictPolicyPreferRemote || name == defaultBranch {
					plan.TargetBranches[name] = remoteID
					plan.LocalActions[name] = localBranchAction{Kind: localBranchCreate, HeadCommitID: remoteID}
				}
				continue
			}

			if policy == ConflictPolicyPreferLocal && name != defaultBranch {
				continue
			}
			plan.TargetBranches[name] = remoteID
			plan.LocalActions[name] = localBranchAction{Kind: localBranchCreate, HeadCommitID: remoteID}
			plan.Resurrected = append(plan.Resurrected, ResurrectedBranch{
				Branch:    name,
				CommitID:  remoteID,
				Direction: ResurrectRemoteToLocal,
			})

		case hasB && hasL && hasR:
			if localID == remoteID {
				plan.TargetBranches[name] = localID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
				continue
			}
			if localID == baseID {
				if policy == ConflictPolicyPreferLocal {
					plan.TargetBranches[name] = localID
					plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
					continue
				}
				dirty, err := isDirty(name)
				if err != nil {
					return branchReconcilePlan{}, nil, err
				}
				if dirty {
					conflicts = append(conflicts, BranchConflict{
						Branch:         name,
						Kind:           ConflictKindDirtyWorkLayer,
						BaseCommitID:   baseID,
						LocalCommitID:  localID,
						RemoteCommitID: remoteID,
					})
					continue
				}
				plan.TargetBranches[name] = remoteID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchUpdate, HeadCommitID: remoteID}
				continue
			}
			if remoteID == baseID {
				if policy == ConflictPolicyPreferRemote {
					dirty, err := isDirty(name)
					if err != nil {
						return branchReconcilePlan{}, nil, err
					}
					if dirty {
						conflicts = append(conflicts, BranchConflict{
							Branch:         name,
							Kind:           ConflictKindDirtyWorkLayer,
							BaseCommitID:   baseID,
							LocalCommitID:  localID,
							RemoteCommitID: remoteID,
						})
						continue
					}
					plan.TargetBranches[name] = remoteID
					plan.LocalActions[name] = localBranchAction{Kind: localBranchUpdate, HeadCommitID: remoteID}
					continue
				}
				plan.TargetBranches[name] = localID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
				continue
			}

			switch policy {
			case ConflictPolicyPreferLocal:
				plan.TargetBranches[name] = localID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchKeep, HeadCommitID: localID}
			case ConflictPolicyPreferRemote:
				dirty, err := isDirty(name)
				if err != nil {
					return branchReconcilePlan{}, nil, err
				}
				if dirty {
					conflicts = append(conflicts, BranchConflict{
						Branch:         name,
						Kind:           ConflictKindDirtyWorkLayer,
						BaseCommitID:   baseID,
						LocalCommitID:  localID,
						RemoteCommitID: remoteID,
					})
					continue
				}
				plan.TargetBranches[name] = remoteID
				plan.LocalActions[name] = localBranchAction{Kind: localBranchUpdate, HeadCommitID: remoteID}
			default:
				conflicts = append(conflicts, BranchConflict{
					Branch:         name,
					Kind:           ConflictKindDiverged,
					BaseCommitID:   baseID,
					LocalCommitID:  localID,
					RemoteCommitID: remoteID,
				})
			}
		}
	}

	return plan, conflicts, nil
}
