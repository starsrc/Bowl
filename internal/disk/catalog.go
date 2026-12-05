package disk

import (
	"bytes"
	"encoding/json"
	"os"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

const defaultCatalogMemTableSize uint64 = 512 << 10

var catalogRecordPrefixBytes = []byte("c:")

type catalogRecord struct {
	Meta              DiskMeta `json:"meta"`
	UsedBytes         uint64   `json:"used_bytes"`
	UsedInodes        uint64   `json:"used_inodes"`
	PackPhysicalBytes uint64   `json:"pack_physical_bytes"`
	HasGarbage        bool     `json:"has_garbage"`
	MutatedSinceGC    bool     `json:"mutated_since_gc"`
	MaxMountExpiresAt int64    `json:"max_mount_expires_at"`
	Epoch             uint64   `json:"epoch"`
}

type diskCatalog interface {
	LoadAll() (map[uuid.UUID]catalogRecord, error)
	Put(diskID uuid.UUID, rec catalogRecord, sync bool) error
	Delete(diskID uuid.UUID, sync bool) error
	Metrics() *pebble.Metrics
	Close() error
}

type pebbleCatalog struct {
	db *pebble.DB
}

func catalogRecordKey(diskID uuid.UUID) []byte {
	out := make([]byte, len(catalogRecordPrefixBytes)+len(diskID))
	copy(out, catalogRecordPrefixBytes)
	copy(out[len(catalogRecordPrefixBytes):], diskID[:])
	return out
}

func decodeCatalogRecordKey(key []byte) (uuid.UUID, error) {
	if len(key) != len(catalogRecordPrefixBytes)+16 || !bytes.HasPrefix(key, catalogRecordPrefixBytes) {
		return uuid.Nil, ErrInvalidKey
	}
	var id uuid.UUID
	copy(id[:], key[len(catalogRecordPrefixBytes):])
	return id, nil
}

func openPebbleCatalog(dir string, cache *pebble.Cache, fileCache *pebble.FileCache) (*pebbleCatalog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	opts := &pebble.Options{
		Cache:              cache,
		FileCache:          fileCache,
		MemTableSize:       defaultCatalogMemTableSize,
		WALBytesPerSync:    defaultWALBytesPerSync,
		FormatMajorVersion: pebble.FormatNewest,
	}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	return &pebbleCatalog{db: db}, nil
}

func (c *pebbleCatalog) LoadAll() (map[uuid.UUID]catalogRecord, error) {
	out := make(map[uuid.UUID]catalogRecord)
	iter, err := c.db.NewIter(&pebble.IterOptions{
		LowerBound: catalogRecordPrefixBytes,
		UpperBound: PrefixUpperBound(catalogRecordPrefixBytes),
	})
	if err != nil {
		return nil, err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		id, keyErr := decodeCatalogRecordKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return nil, keyErr
		}
		var rec catalogRecord
		if decErr := json.Unmarshal(iter.Value(), &rec); decErr != nil {
			_ = iter.Close()
			return nil, decErr
		}
		out[id] = rec
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	return out, nil
}

func (c *pebbleCatalog) Put(diskID uuid.UUID, rec catalogRecord, sync bool) error {
	val, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	wo := pebble.NoSync
	if sync {
		wo = pebble.Sync
	}
	return c.db.Set(catalogRecordKey(diskID), val, wo)
}

func (c *pebbleCatalog) Delete(diskID uuid.UUID, sync bool) error {
	wo := pebble.NoSync
	if sync {
		wo = pebble.Sync
	}
	return c.db.Delete(catalogRecordKey(diskID), wo)
}

func (c *pebbleCatalog) Metrics() *pebble.Metrics {
	if c == nil || c.db == nil {
		return nil
	}
	return c.db.Metrics()
}

func (c *pebbleCatalog) Close() error {
	if c == nil || c.db == nil {
		return nil
	}
	return c.db.Close()
}
