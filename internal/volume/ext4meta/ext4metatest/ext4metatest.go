package ext4metatest

import (
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func ManifestByPath(m *ext4meta.BaseManifest) map[string]*ext4meta.ManifestEntry {
	out := map[string]*ext4meta.ManifestEntry{}
	if m == nil || len(m.Entries) == 0 {
		return out
	}
	byLayer := make(map[layer.Ino]*ext4meta.ManifestEntry, len(m.Entries))
	for i := range m.Entries {
		byLayer[m.Entries[i].LayerIno] = &m.Entries[i]
	}
	root := byLayer[layer.RootIno]
	if root == nil {
		return out
	}
	out["/"] = root
	visited := map[layer.Ino]bool{layer.RootIno: true}
	type item struct {
		entry *ext4meta.ManifestEntry
		path  string
	}
	queue := []item{{entry: root, path: "/"}}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, de := range cur.entry.Entries {
			child := byLayer[de.Ino]
			if child == nil {
				continue
			}
			childPath := "/" + de.Name
			if cur.path != "/" {
				childPath = cur.path + "/" + de.Name
			}
			out[childPath] = child
			if child.Attr.Kind == layer.KindDir && !visited[child.LayerIno] {
				visited[child.LayerIno] = true
				queue = append(queue, item{entry: child, path: childPath})
			}
		}
	}
	return out
}
