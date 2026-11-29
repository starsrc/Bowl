package disk

import (
	"github.com/google/uuid"
)

func collectAncestors(r pebbleReader, dk diskKeys, startCommitID uuid.UUID) (map[uuid.UUID]CommitMeta, error) {
	if startCommitID == uuid.Nil {
		return nil, ErrInvalid
	}
	anc := make(map[uuid.UUID]CommitMeta)
	stack := []uuid.UUID{startCommitID}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == uuid.Nil {
			continue
		}
		if _, seen := anc[cur]; seen {
			continue
		}
		cmt, err := readCommitMeta(r, dk, cur)
		if err != nil {
			return nil, err
		}
		anc[cur] = cmt
		if cmt.ParentID != uuid.Nil {
			stack = append(stack, cmt.ParentID)
		}
		if cmt.MergeParentID != uuid.Nil {
			stack = append(stack, cmt.MergeParentID)
		}
	}
	return anc, nil
}

func findLCA(r pebbleReader, dk diskKeys, commitA, commitB uuid.UUID) (uuid.UUID, error) {
	if commitA == uuid.Nil || commitB == uuid.Nil {
		return uuid.Nil, ErrInvalid
	}
	if commitA == commitB {
		if _, err := readCommitMeta(r, dk, commitA); err != nil {
			return uuid.Nil, err
		}
		return commitA, nil
	}

	ancA, err := collectAncestors(r, dk, commitA)
	if err != nil {
		return uuid.Nil, err
	}
	ancB, err := collectAncestors(r, dk, commitB)
	if err != nil {
		return uuid.Nil, err
	}

	common := make(map[uuid.UUID]CommitMeta)
	for id, cmt := range ancA {
		if _, ok := ancB[id]; ok {
			common[id] = cmt
		}
	}
	if len(common) == 0 {
		return uuid.Nil, ErrInvalid
	}
	if len(common) == 1 {
		for id := range common {
			return id, nil
		}
	}

	notMaximal := make(map[uuid.UUID]struct{}, len(common))
	stack := make([]uuid.UUID, 0, len(common))
	for _, cmt := range common {
		if cmt.ParentID != uuid.Nil {
			stack = append(stack, cmt.ParentID)
		}
		if cmt.MergeParentID != uuid.Nil {
			stack = append(stack, cmt.MergeParentID)
		}
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if cur == uuid.Nil {
				continue
			}
			if _, already := notMaximal[cur]; already {
				continue
			}
			notMaximal[cur] = struct{}{}
			if curMeta, ok := common[cur]; ok {
				if curMeta.ParentID != uuid.Nil {
					stack = append(stack, curMeta.ParentID)
				}
				if curMeta.MergeParentID != uuid.Nil {
					stack = append(stack, curMeta.MergeParentID)
				}
			}
		}
	}

	var mca []uuid.UUID
	for id := range common {
		if _, nonMax := notMaximal[id]; !nonMax {
			mca = append(mca, id)
		}
	}
	if len(mca) > 1 {
		return uuid.Nil, ErrAmbiguousLCA
	}
	if len(mca) == 0 {
		return uuid.Nil, ErrInvalid
	}
	return mca[0], nil
}
