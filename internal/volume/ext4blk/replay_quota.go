package ext4blk

import (
	"fmt"

	"github.com/starsrc/bowl/internal/volume/fstree"
	"github.com/starsrc/bowl/internal/volume/ext4meta"
)

func checkReplayQuotaDelta(upper UpperWriter, deltaFiles, deltaBytes int64) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}
	usedBytes, usedFiles := upper.CurrentUsage()
	if maxFiles > 0 && deltaFiles > 0 && (usedFiles >= maxFiles || deltaFiles > maxFiles-usedFiles) {
		return fmt.Errorf("%w: files used=%d delta=%d max=%d", ErrQuotaExceeded, usedFiles, deltaFiles, maxFiles)
	}
	if maxBytes > 0 && deltaBytes > 0 && (usedBytes >= maxBytes || deltaBytes > maxBytes-usedBytes) {
		return fmt.Errorf("%w: bytes used=%d delta=%d max=%d", ErrQuotaExceeded, usedBytes, deltaBytes, maxBytes)
	}
	return nil
}

func checkReplayQuota(upper UpperWriter, prevManifest *ext4meta.BaseManifest, curFS *ParsedFS) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}

	var curFiles, curBytes int64
	for ext4Ino, ino := range curFS.ByExt4Ino {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		curFiles++
		if ino.Kind == fstree.KindRegular && ino.Size > 0 {
			curBytes += ino.Size
		}
	}

	var prevFiles, prevBytes int64
	if prevManifest != nil {
		for i := range prevManifest.Entries {
			e := &prevManifest.Entries[i]
			if e.Ext4Ino == ext4meta.RootIno || e.TreeIno == fstree.RootIno {
				continue
			}
			prevFiles++
			if e.Attr.Kind == fstree.KindRegular && e.Attr.Size > 0 {
				prevBytes += e.Attr.Size
			}
		}
	}

	return checkReplayQuotaDelta(upper, curFiles-prevFiles, curBytes-prevBytes)
}

func checkReplayQuotaIncremental(upper UpperWriter, inc *IncrementalFS) error {
	maxBytes, maxFiles := upper.QuotaLimits()
	if maxBytes <= 0 && maxFiles <= 0 {
		return nil
	}

	var deltaFiles, deltaBytes int64
	for ext4Ino := range inc.Removed {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		pe := inc.prevByExt4[ext4Ino]
		if pe == nil {
			continue
		}
		deltaFiles--
		if pe.Attr.Kind == fstree.KindRegular && pe.Attr.Size > 0 {
			deltaBytes -= pe.Attr.Size
		}
	}
	for ext4Ino, cur := range inc.Updated {
		if ext4Ino == ext4meta.RootIno {
			continue
		}
		pe := inc.prevByExt4[ext4Ino]
		if pe == nil {
			deltaFiles++
			if cur.Kind == fstree.KindRegular && cur.Size > 0 {
				deltaBytes += cur.Size
			}
			continue
		}
		if pe.Attr.Kind == fstree.KindRegular && pe.Attr.Size > 0 {
			deltaBytes -= pe.Attr.Size
		}
		if cur.Kind == fstree.KindRegular && cur.Size > 0 {
			deltaBytes += cur.Size
		}
	}
	return checkReplayQuotaDelta(upper, deltaFiles, deltaBytes)
}
