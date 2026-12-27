package ext4meta

import "github.com/starsrc/bowl/internal/layer"

type MetaBlock struct {
	LBA  uint64
	Data []byte
}

type DataRun struct {
	StartLBA    uint64
	BlockCount  uint64
	Extent      layer.FileExtent
	ValidBytes  uint64
	BlockOffset uint32
}

const (
	ManifestFormatV1 uint8 = 1
	ManifestFormatV2 uint8 = 2
)

type ManifestEntry struct {
	Ext4Ino       uint32
	LayerIno      layer.Ino
	Attr          layer.Attr
	SymlinkTarget string
	Xattrs        map[string][]byte
	Ext4Leaves    []ExtentLeaf
	MetaLBAs      []uint64
	Entries       []layer.DirEntry
}

type BaseManifest struct {
	FormatVersion uint8
	Entries       []ManifestEntry
}

func (m *BaseManifest) ByExt4Ino() map[uint32]*ManifestEntry {
	if m == nil || len(m.Entries) == 0 {
		return map[uint32]*ManifestEntry{}
	}
	out := make(map[uint32]*ManifestEntry, len(m.Entries))
	for i := range m.Entries {
		out[m.Entries[i].Ext4Ino] = &m.Entries[i]
	}
	return out
}

func (m *BaseManifest) ByPath() map[string]*ManifestEntry {
	if m == nil || len(m.Entries) == 0 {
		return map[string]*ManifestEntry{}
	}
	byLayer := make(map[layer.Ino]*ManifestEntry, len(m.Entries))
	for i := range m.Entries {
		byLayer[m.Entries[i].LayerIno] = &m.Entries[i]
	}
	root := byLayer[layer.RootIno]
	if root == nil {
		return map[string]*ManifestEntry{}
	}
	out := make(map[string]*ManifestEntry, len(m.Entries))
	out["/"] = root
	visited := map[layer.Ino]bool{layer.RootIno: true}
	type dirNode struct {
		entry *ManifestEntry
		path  string
	}
	queue := []dirNode{{entry: root, path: "/"}}
	for i := 0; i < len(queue); i++ {
		cur := queue[i]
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
				queue = append(queue, dirNode{entry: child, path: childPath})
			}
		}
	}
	return out
}

type Bundle struct {
	DiskSizeBytes int64
	BlockSize     uint32
	MetaBlocks    []MetaBlock
	DataRuns      []DataRun
	BaseManifest  BaseManifest
}
