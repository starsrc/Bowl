package volume

import "github.com/starsrc/bowl/internal/volume/ext4blk"

func (s *Store) ImageCacheStats() (total int, idle int) {
	if s == nil || s.imgCache == nil {
		return 0, 0
	}
	return s.imgCache.Stats()
}

func (s *Store) Ext4BlkStats() ext4blk.IOStats {
	if s == nil || s.imgCache == nil {
		return ext4blk.IOStats{}
	}
	return s.imgCache.IOStats()
}
