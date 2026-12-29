package ext4blk

import (
	"fmt"
	"slices"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	replayTempNamePrefix = ".bowl_replay_tmp_"
	maxDirDepth          = 4096
)

type upperLink struct {
	parent fstree.Ino
	name   string
}

type upperTracker struct {
	dirChildren       map[fstree.Ino]map[string]fstree.Ino
	dirParent         map[fstree.Ino]fstree.Ino
	inoKind           map[fstree.Ino]fstree.Kind
	inoLinks          map[fstree.Ino][]upperLink
	stashed           map[fstree.Ino]string
	stashNames        map[string]struct{}
	rootReservedNames map[string]struct{}
	tmpSeq            int
}

func newUpperTracker(prev *ext4meta.BaseManifest) *upperTracker {
	t := &upperTracker{
		dirChildren: make(map[fstree.Ino]map[string]fstree.Ino),
		dirParent:   make(map[fstree.Ino]fstree.Ino),
		inoKind:     make(map[fstree.Ino]fstree.Kind),
		inoLinks:    make(map[fstree.Ino][]upperLink),
		stashed:     make(map[fstree.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirChildren[fstree.RootIno] = make(map[string]fstree.Ino)
	t.dirParent[fstree.RootIno] = fstree.RootIno
	t.inoKind[fstree.RootIno] = fstree.KindDir

	if prev == nil {
		return t
	}
	for i := range prev.Entries {
		e := &prev.Entries[i]
		t.inoKind[e.TreeIno] = e.Attr.Kind
		if e.Attr.Kind == fstree.KindDir {
			if t.dirChildren[e.TreeIno] == nil {
				t.dirChildren[e.TreeIno] = make(map[string]fstree.Ino, len(e.Entries))
			}
			for _, de := range e.Entries {
				if de.Name == "" || de.Name == "." || de.Name == ".." {
					continue
				}
				t.addLink(e.TreeIno, de.Name, de.Ino, de.Kind)
			}
		}
	}
	return t
}

func newScopedUpperTracker(
	prev *ext4meta.BaseManifest,
	prevByExt4 map[uint32]*ext4meta.ManifestEntry,
	affectedPrevDirs map[uint32]struct{},
) *upperTracker {
	t := &upperTracker{
		dirChildren: make(map[fstree.Ino]map[string]fstree.Ino, len(affectedPrevDirs)+1),
		dirParent:   make(map[fstree.Ino]fstree.Ino, len(affectedPrevDirs)+1),
		inoKind:     make(map[fstree.Ino]fstree.Kind),
		inoLinks:    make(map[fstree.Ino][]upperLink),
		stashed:     make(map[fstree.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirParent[fstree.RootIno] = fstree.RootIno
	t.inoKind[fstree.RootIno] = fstree.KindDir

	if prev == nil {
		return t
	}

	prevDirParent := make(map[fstree.Ino]fstree.Ino)
	prevDirParent[fstree.RootIno] = fstree.RootIno
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if e.Attr.Kind != fstree.KindDir {
			continue
		}
		for _, de := range e.Entries {
			if de.Kind == fstree.KindDir && de.Name != "" && de.Name != "." && de.Name != ".." {
				prevDirParent[de.Ino] = e.TreeIno
			}
		}
	}

	if _, rootAffected := affectedPrevDirs[ext4meta.RootIno]; !rootAffected {
		if rootPrev := prevByExt4[ext4meta.RootIno]; rootPrev != nil {
			t.rootReservedNames = make(map[string]struct{}, len(rootPrev.Entries))
			for _, de := range rootPrev.Entries {
				t.rootReservedNames[de.Name] = struct{}{}
			}
		}
	}

	for ext4Ino := range affectedPrevDirs {
		e := prevByExt4[ext4Ino]
		if e == nil || e.Attr.Kind != fstree.KindDir {
			continue
		}
		t.inoKind[e.TreeIno] = fstree.KindDir
		if t.dirChildren[e.TreeIno] == nil {
			t.dirChildren[e.TreeIno] = make(map[string]fstree.Ino, len(e.Entries))
		}
		cur := e.TreeIno
		for steps := 0; cur != fstree.RootIno && steps < maxDirDepth; steps++ {
			p, ok := prevDirParent[cur]
			if !ok || p == cur {
				break
			}
			t.dirParent[cur] = p
			cur = p
		}
		for _, de := range e.Entries {
			if de.Name == "" || de.Name == "." || de.Name == ".." {
				continue
			}
			t.addLink(e.TreeIno, de.Name, de.Ino, de.Kind)
		}
	}
	return t
}

func (t *upperTracker) addLink(parent fstree.Ino, name string, child fstree.Ino, kind fstree.Kind) {
	if t.dirChildren[parent] == nil {
		t.dirChildren[parent] = make(map[string]fstree.Ino)
	}
	t.dirChildren[parent][name] = child
	if kind != 0 {
		t.inoKind[child] = kind
	}
	if t.inoKind[child] == fstree.KindDir {
		t.dirParent[child] = parent
		if t.dirChildren[child] == nil {
			t.dirChildren[child] = make(map[string]fstree.Ino)
		}
	}
	t.inoLinks[child] = append(t.inoLinks[child], upperLink{
		parent: parent,
		name:   name,
	})
}

func (t *upperTracker) removeLink(parent fstree.Ino, name string, child fstree.Ino) {
	if m := t.dirChildren[parent]; m != nil {
		delete(m, name)
	}
	links := t.inoLinks[child]
	for i := range links {
		if links[i].parent == parent && links[i].name == name {
			links = slices.Delete(links, i, i+1)
			break
		}
	}
	if len(links) > 0 {
		t.inoLinks[child] = links
		return
	}
	delete(t.inoLinks, child)
	if t.inoKind[child] == fstree.KindDir {
		delete(t.dirParent, child)
		delete(t.dirChildren, child)
	}
}

func (t *upperTracker) moveLink(oldParent fstree.Ino, oldName string, newParent fstree.Ino, newName string, child fstree.Ino) {
	if m := t.dirChildren[oldParent]; m != nil {
		delete(m, oldName)
	}
	if t.dirChildren[newParent] == nil {
		t.dirChildren[newParent] = make(map[string]fstree.Ino)
	}
	t.dirChildren[newParent][newName] = child
	if t.inoKind[child] == fstree.KindDir {
		t.dirParent[child] = newParent
	}
	links := t.inoLinks[child]
	for i := range links {
		if links[i].parent == oldParent && links[i].name == oldName {
			links[i].parent = newParent
			links[i].name = newName
			break
		}
	}
	t.inoLinks[child] = links
}

func (t *upperTracker) recordStash(src upperLink, ino fstree.Ino, tmpName string) {
	t.moveLink(src.parent, src.name, fstree.RootIno, tmpName, ino)
	t.stashed[ino] = tmpName
	t.stashNames[tmpName] = struct{}{}
}

func (t *upperTracker) unstash(ino fstree.Ino, dstParent fstree.Ino, dstName string) {
	tmpName := t.stashed[ino]
	t.moveLink(fstree.RootIno, tmpName, dstParent, dstName, ino)
	delete(t.stashed, ino)
	delete(t.stashNames, tmpName)
}

func (t *upperTracker) stashedName(ino fstree.Ino) (string, bool) {
	name, ok := t.stashed[ino]
	return name, ok
}

func (t *upperTracker) isStashEntry(parent fstree.Ino, name string) bool {
	if parent != fstree.RootIno {
		return false
	}
	_, ok := t.stashNames[name]
	return ok
}

func (t *upperTracker) allocTempName(ino fstree.Ino) string {
	rootChildren := t.dirChildren[fstree.RootIno]
	for {
		t.tmpSeq++
		cand := fmt.Sprintf("%s%d_%d", replayTempNamePrefix, ino, t.tmpSeq)
		if _, exists := rootChildren[cand]; exists {
			continue
		}
		if _, reserved := t.rootReservedNames[cand]; reserved {
			continue
		}
		if _, used := t.stashNames[cand]; used {
			continue
		}
		return cand
	}
}

func (t *upperTracker) depthOfDir(dir fstree.Ino) int {
	depth := 0
	cur := dir
	for cur != fstree.RootIno && depth < maxDirDepth {
		p, ok := t.dirParent[cur]
		if !ok || p == cur {
			break
		}
		cur = p
		depth++
	}
	return depth
}
