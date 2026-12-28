package ext4blk

import (
	"fmt"
	"slices"

	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

const (
	replayTempNamePrefix = ".bowl_replay_tmp_"
	maxDirDepth          = 4096
)

type upperLink struct {
	parent layer.Ino
	name   string
}

type upperTracker struct {
	dirChildren       map[layer.Ino]map[string]layer.Ino
	dirParent         map[layer.Ino]layer.Ino
	inoKind           map[layer.Ino]layer.Kind
	inoLinks          map[layer.Ino][]upperLink
	stashed           map[layer.Ino]string
	stashNames        map[string]struct{}
	rootReservedNames map[string]struct{}
	tmpSeq            int
}

func newUpperTracker(prev *ext4meta.BaseManifest) *upperTracker {
	t := &upperTracker{
		dirChildren: make(map[layer.Ino]map[string]layer.Ino),
		dirParent:   make(map[layer.Ino]layer.Ino),
		inoKind:     make(map[layer.Ino]layer.Kind),
		inoLinks:    make(map[layer.Ino][]upperLink),
		stashed:     make(map[layer.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirChildren[layer.RootIno] = make(map[string]layer.Ino)
	t.dirParent[layer.RootIno] = layer.RootIno
	t.inoKind[layer.RootIno] = layer.KindDir

	if prev == nil {
		return t
	}
	for i := range prev.Entries {
		e := &prev.Entries[i]
		t.inoKind[e.LayerIno] = e.Attr.Kind
		if e.Attr.Kind == layer.KindDir {
			if t.dirChildren[e.LayerIno] == nil {
				t.dirChildren[e.LayerIno] = make(map[string]layer.Ino, len(e.Entries))
			}
			for _, de := range e.Entries {
				if de.Name == "" || de.Name == "." || de.Name == ".." {
					continue
				}
				t.addLink(e.LayerIno, de.Name, de.Ino, de.Kind)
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
		dirChildren: make(map[layer.Ino]map[string]layer.Ino, len(affectedPrevDirs)+1),
		dirParent:   make(map[layer.Ino]layer.Ino, len(affectedPrevDirs)+1),
		inoKind:     make(map[layer.Ino]layer.Kind),
		inoLinks:    make(map[layer.Ino][]upperLink),
		stashed:     make(map[layer.Ino]string),
		stashNames:  make(map[string]struct{}),
	}
	t.dirParent[layer.RootIno] = layer.RootIno
	t.inoKind[layer.RootIno] = layer.KindDir

	if prev == nil {
		return t
	}

	prevDirParent := make(map[layer.Ino]layer.Ino)
	prevDirParent[layer.RootIno] = layer.RootIno
	for i := range prev.Entries {
		e := &prev.Entries[i]
		if e.Attr.Kind != layer.KindDir {
			continue
		}
		for _, de := range e.Entries {
			if de.Kind == layer.KindDir && de.Name != "" && de.Name != "." && de.Name != ".." {
				prevDirParent[de.Ino] = e.LayerIno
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
		if e == nil || e.Attr.Kind != layer.KindDir {
			continue
		}
		t.inoKind[e.LayerIno] = layer.KindDir
		if t.dirChildren[e.LayerIno] == nil {
			t.dirChildren[e.LayerIno] = make(map[string]layer.Ino, len(e.Entries))
		}
		cur := e.LayerIno
		for steps := 0; cur != layer.RootIno && steps < maxDirDepth; steps++ {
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
			t.addLink(e.LayerIno, de.Name, de.Ino, de.Kind)
		}
	}
	return t
}

func (t *upperTracker) addLink(parent layer.Ino, name string, child layer.Ino, kind layer.Kind) {
	if t.dirChildren[parent] == nil {
		t.dirChildren[parent] = make(map[string]layer.Ino)
	}
	t.dirChildren[parent][name] = child
	if kind != 0 {
		t.inoKind[child] = kind
	}
	if t.inoKind[child] == layer.KindDir {
		t.dirParent[child] = parent
		if t.dirChildren[child] == nil {
			t.dirChildren[child] = make(map[string]layer.Ino)
		}
	}
	t.inoLinks[child] = append(t.inoLinks[child], upperLink{
		parent: parent,
		name:   name,
	})
}

func (t *upperTracker) removeLink(parent layer.Ino, name string, child layer.Ino) {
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
	if t.inoKind[child] == layer.KindDir {
		delete(t.dirParent, child)
		delete(t.dirChildren, child)
	}
}

func (t *upperTracker) moveLink(oldParent layer.Ino, oldName string, newParent layer.Ino, newName string, child layer.Ino) {
	if m := t.dirChildren[oldParent]; m != nil {
		delete(m, oldName)
	}
	if t.dirChildren[newParent] == nil {
		t.dirChildren[newParent] = make(map[string]layer.Ino)
	}
	t.dirChildren[newParent][newName] = child
	if t.inoKind[child] == layer.KindDir {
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

func (t *upperTracker) recordStash(src upperLink, ino layer.Ino, tmpName string) {
	t.moveLink(src.parent, src.name, layer.RootIno, tmpName, ino)
	t.stashed[ino] = tmpName
	t.stashNames[tmpName] = struct{}{}
}

func (t *upperTracker) unstash(ino layer.Ino, dstParent layer.Ino, dstName string) {
	tmpName := t.stashed[ino]
	t.moveLink(layer.RootIno, tmpName, dstParent, dstName, ino)
	delete(t.stashed, ino)
	delete(t.stashNames, tmpName)
}

func (t *upperTracker) stashedName(ino layer.Ino) (string, bool) {
	name, ok := t.stashed[ino]
	return name, ok
}

func (t *upperTracker) isStashEntry(parent layer.Ino, name string) bool {
	if parent != layer.RootIno {
		return false
	}
	_, ok := t.stashNames[name]
	return ok
}

func (t *upperTracker) allocTempName(ino layer.Ino) string {
	rootChildren := t.dirChildren[layer.RootIno]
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

func (t *upperTracker) depthOfDir(dir layer.Ino) int {
	depth := 0
	cur := dir
	for cur != layer.RootIno && depth < maxDirDepth {
		p, ok := t.dirParent[cur]
		if !ok || p == cur {
			break
		}
		cur = p
		depth++
	}
	return depth
}
