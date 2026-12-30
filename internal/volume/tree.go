package volume

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/starsrc/bowl/internal/objectstore"
	"github.com/starsrc/bowl/internal/volume/metadata/sqlcgen"
)

const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

type Entry struct {
	Name          string               `json:"n"`
	Kind          Kind                 `json:"k"`
	Mode          uint32               `json:"m"`
	UID           uint32               `json:"u,omitempty"`
	GID           uint32               `json:"g,omitempty"`
	Size          int64                `json:"s,omitempty"`
	MtimeNs       int64                `json:"mt,omitempty"`
	CtimeNs       int64                `json:"ct,omitempty"`
	SymlinkTarget string               `json:"lt,omitempty"`
	ContentHash   string               `json:"ch,omitempty"`
	Extents       []objectstore.Extent `json:"e,omitempty"`
	NodeHash      string               `json:"nh,omitempty"`
}

type treeNode struct {
	Hash         string
	SubtreeBytes int64
	SubtreeFiles int64
	Entries      []Entry
	ChildHashes  []string
	ObjectKeys   []string
	rawEntries   []byte
}

var emptyTreeNode = treeNode{
	Hash:        fmt.Sprintf("%x", sha256.Sum256([]byte("[]"))),
	Entries:     []Entry{},
	ChildHashes: []string{},
	ObjectKeys:  []string{},
	rawEntries:  []byte("[]"),
}

func buildTreeNode(entries []Entry, children map[string]treeNode) (treeNode, error) {
	sorted := make([]Entry, len(entries))
	copy(sorted, entries)
	slices.SortFunc(sorted, func(a, b Entry) int {
		return cmp.Compare(a.Name, b.Name)
	})

	raw, err := json.Marshal(sorted)
	if err != nil {
		return treeNode{}, err
	}
	sum := sha256.Sum256(raw)

	var subtreeBytes, subtreeFiles int64
	childHashes := []string{}
	objectKeys := []string{}
	for _, e := range sorted {
		switch e.Kind {
		case KindDir:
			ch, ok := children[e.NodeHash]
			if !ok {
				return treeNode{}, fmt.Errorf("%w: missing child node %s", ErrIntegrityMismatch, e.NodeHash)
			}
			subtreeBytes += ch.SubtreeBytes
			subtreeFiles += 1 + ch.SubtreeFiles
			childHashes = append(childHashes, e.NodeHash)
		case KindRegular:
			subtreeBytes += e.Size
			subtreeFiles++
			for _, ext := range e.Extents {
				objectKeys = append(objectKeys, string(ext.Key))
			}
		case KindSymlink:
			subtreeFiles++
		}
	}

	slices.Sort(childHashes)
	childHashes = slices.Compact(childHashes)
	slices.Sort(objectKeys)
	objectKeys = slices.Compact(objectKeys)

	return treeNode{
		Hash:         hex.EncodeToString(sum[:]),
		SubtreeBytes: subtreeBytes,
		SubtreeFiles: subtreeFiles,
		Entries:      sorted,
		ChildHashes:  childHashes,
		ObjectKeys:   objectKeys,
		rawEntries:   raw,
	}, nil
}

func loadTreeNode(ctx context.Context, q *sqlcgen.Queries, hash string, cache map[string]treeNode) (treeNode, error) {
	if cache != nil {
		if n, ok := cache[hash]; ok {
			return n, nil
		}
	}
	row, err := q.GetTreeNode(ctx, hash)
	if err != nil {
		return treeNode{}, mapNotFoundErr(err)
	}
	var entries []Entry
	if err := json.Unmarshal(row.Entries, &entries); err != nil {
		return treeNode{}, fmt.Errorf("%w: decode tree node %s: %w", ErrIntegrityMismatch, hash, err)
	}
	n := treeNode{
		Hash:         row.Hash,
		SubtreeBytes: row.SubtreeBytes,
		SubtreeFiles: row.SubtreeFiles,
		Entries:      entries,
		ChildHashes:  row.ChildHashes,
		ObjectKeys:   row.ObjectKeys,
		rawEntries:   row.Entries,
	}
	if cache != nil {
		cache[hash] = n
	}
	return n, nil
}

func upsertTree(ctx context.Context, q *sqlcgen.Queries, rootHash string, newNodes map[string]treeNode) error {
	node, ok := newNodes[rootHash]
	if !ok {
		return q.IncTreeNodeRefs(ctx, []string{rootHash})
	}
	inserted, err := q.UpsertTreeNode(ctx, sqlcgen.UpsertTreeNodeParams{
		Hash:         node.Hash,
		SubtreeBytes: node.SubtreeBytes,
		SubtreeFiles: node.SubtreeFiles,
		Entries:      node.rawEntries,
		ChildHashes:  node.ChildHashes,
		ObjectKeys:   node.ObjectKeys,
	})
	if err != nil || !inserted {
		return err
	}
	if len(node.ObjectKeys) > 0 {
		if err := q.IncObjectRefs(ctx, node.ObjectKeys); err != nil {
			return err
		}
	}
	for _, ch := range node.ChildHashes {
		if err := upsertTree(ctx, q, ch, newNodes); err != nil {
			return err
		}
	}
	return nil
}

func decTreeNodes(ctx context.Context, q *sqlcgen.Queries, hashes []string) ([]string, error) {
	cur := hashes
	var objKeys []string
	for len(cur) > 0 {
		deleted, err := q.DecTreeNodeRefs(ctx, cur)
		if err != nil {
			return nil, err
		}
		var next []string
		for _, row := range deleted {
			next = append(next, row.ChildHashes...)
			objKeys = append(objKeys, row.ObjectKeys...)
		}
		cur = next
	}
	if len(objKeys) == 0 {
		return nil, nil
	}
	return q.DecObjectRefs(ctx, objKeys)
}

func findEntry(entries []Entry, name string) (int, bool) {
	return slices.BinarySearchFunc(entries, name, func(e Entry, target string) int {
		return cmp.Compare(e.Name, target)
	})
}

func setEntry(entries []Entry, entry Entry) []Entry {
	out := slices.Clone(entries)
	idx, found := findEntry(out, entry.Name)
	if found {
		out[idx] = entry
		return out
	}
	return slices.Insert(out, idx, entry)
}

func loadChildNodes(ctx context.Context, q *sqlcgen.Queries, entries []Entry, cache map[string]treeNode) error {
	for _, e := range entries {
		if e.Kind != KindDir {
			continue
		}
		if _, ok := cache[e.NodeHash]; ok {
			continue
		}
		if _, err := loadTreeNode(ctx, q, e.NodeHash, cache); err != nil {
			return err
		}
	}
	return nil
}
