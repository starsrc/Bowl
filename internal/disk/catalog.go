package disk

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"

	"github.com/cockroachdb/pebble/v2"
	"github.com/google/uuid"
)

const (
	defaultCatalogMemTableSize uint64 = 512 << 10
	sharedPackRefKeyLen               = 4 + 36 + 1 + 36
	sharedPackMetaKeyLen              = 3 + 36
)

var (
	catalogRecordPrefixBytes  = []byte("c:")
	sharedPackRefPrefixBytes  = []byte("ref/")
	sharedPackMetaPrefixBytes = []byte("sp/")
)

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

type sharedPackMeta struct {
	Size   uint64 `json:"size"`
	SHA256 string `json:"sha256"`
}

type sharedPackRefPair struct {
	PackID uuid.UUID
	DiskID uuid.UUID
}

type diskCatalog interface {
	LoadAll() (map[uuid.UUID]catalogRecord, error)
	Put(diskID uuid.UUID, rec catalogRecord, sync bool) error
	Delete(diskID uuid.UUID, sync bool) error
	Metrics() *pebble.Metrics
	Close() error
}

type sharedPackCatalog interface {
	AddSharedPackRefs(diskID uuid.UUID, packIDs []uuid.UUID, sync bool) error
	RemoveSharedPackRefs(diskID uuid.UUID, packIDs []uuid.UUID, sync bool) error
	RemoveSharedPackRefPairs(pairs []sharedPackRefPair, sync bool) error
	DeleteDiskAndSharedRefs(diskID uuid.UUID, sync bool) error
	ListSharedPackRefs() (map[uuid.UUID]map[uuid.UUID]struct{}, error)
	ListDiskSharedPackRefs(diskID uuid.UUID) ([]uuid.UUID, error)
	HasSharedPackRefs(packID uuid.UUID) (bool, error)
	PutSharedPackMeta(packID uuid.UUID, meta sharedPackMeta, sync bool) error
	GetSharedPackMeta(packID uuid.UUID) (sharedPackMeta, error)
	DeleteSharedPackMeta(packID uuid.UUID, sync bool) error
	LoadAllSharedPackMeta() (map[uuid.UUID]sharedPackMeta, error)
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

func sharedPackRefKey(packID, diskID uuid.UUID) []byte {
	out := make([]byte, sharedPackRefKeyLen)
	copy(out, sharedPackRefPrefixBytes)
	copy(out[4:40], packID.String())
	out[40] = '/'
	copy(out[41:77], diskID.String())
	return out
}

func sharedPackRefPackPrefix(packID uuid.UUID) []byte {
	out := make([]byte, 4+36+1)
	copy(out, sharedPackRefPrefixBytes)
	copy(out[4:40], packID.String())
	out[40] = '/'
	return out
}

func decodeSharedPackRefKey(key []byte) (packID, diskID uuid.UUID, err error) {
	if len(key) != sharedPackRefKeyLen || !bytes.HasPrefix(key, sharedPackRefPrefixBytes) || key[40] != '/' {
		return uuid.Nil, uuid.Nil, ErrInvalidKey
	}
	packRaw := string(key[4:40])
	diskRaw := string(key[41:77])
	packID, err = uuid.Parse(packRaw)
	if err != nil || packID == uuid.Nil || packID.String() != packRaw {
		return uuid.Nil, uuid.Nil, ErrInvalidKey
	}
	diskID, err = uuid.Parse(diskRaw)
	if err != nil || diskID == uuid.Nil || diskID.String() != diskRaw {
		return uuid.Nil, uuid.Nil, ErrInvalidKey
	}
	return packID, diskID, nil
}

func sharedPackMetaKey(packID uuid.UUID) []byte {
	out := make([]byte, sharedPackMetaKeyLen)
	copy(out, sharedPackMetaPrefixBytes)
	copy(out[3:39], packID.String())
	return out
}

func decodeSharedPackMetaKey(key []byte) (uuid.UUID, error) {
	if len(key) != sharedPackMetaKeyLen || !bytes.HasPrefix(key, sharedPackMetaPrefixBytes) {
		return uuid.Nil, ErrInvalidKey
	}
	raw := string(key[3:39])
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || id.String() != raw {
		return uuid.Nil, ErrInvalidKey
	}
	return id, nil
}

func catalogWriteOpts(sync bool) *pebble.WriteOptions {
	if sync {
		return pebble.Sync
	}
	return pebble.NoSync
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
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return nil, valErr
		}
		var rec catalogRecord
		if decErr := json.Unmarshal(val, &rec); decErr != nil {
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
	return c.db.Set(catalogRecordKey(diskID), val, catalogWriteOpts(sync))
}

func (c *pebbleCatalog) Delete(diskID uuid.UUID, sync bool) error {
	return c.db.Delete(catalogRecordKey(diskID), catalogWriteOpts(sync))
}

func (c *pebbleCatalog) AddSharedPackRefs(diskID uuid.UUID, packIDs []uuid.UUID, sync bool) error {
	if diskID == uuid.Nil {
		return ErrInvalid
	}
	if len(packIDs) == 0 {
		return nil
	}
	batch := c.db.NewBatch()
	defer func() { _ = batch.Close() }()
	count := 0
	for _, pid := range packIDs {
		if pid == uuid.Nil {
			return ErrInvalid
		}
		if err := batch.Set(sharedPackRefKey(pid, diskID), nil, nil); err != nil {
			return err
		}
		count++
	}
	if count == 0 {
		return nil
	}
	return batch.Commit(catalogWriteOpts(sync))
}

func (c *pebbleCatalog) RemoveSharedPackRefs(diskID uuid.UUID, packIDs []uuid.UUID, sync bool) error {
	if diskID == uuid.Nil {
		return ErrInvalid
	}
	if len(packIDs) == 0 {
		return nil
	}
	batch := c.db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, pid := range packIDs {
		if pid == uuid.Nil {
			continue
		}
		if err := batch.Delete(sharedPackRefKey(pid, diskID), nil); err != nil {
			return err
		}
	}
	return batch.Commit(catalogWriteOpts(sync))
}

func (c *pebbleCatalog) RemoveSharedPackRefPairs(pairs []sharedPackRefPair, sync bool) error {
	if len(pairs) == 0 {
		return nil
	}
	batch := c.db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, pair := range pairs {
		if pair.PackID == uuid.Nil || pair.DiskID == uuid.Nil {
			continue
		}
		if err := batch.Delete(sharedPackRefKey(pair.PackID, pair.DiskID), nil); err != nil {
			return err
		}
	}
	return batch.Commit(catalogWriteOpts(sync))
}

func (c *pebbleCatalog) DeleteDiskAndSharedRefs(diskID uuid.UUID, sync bool) error {
	if diskID == uuid.Nil {
		return ErrInvalid
	}
	packIDs, err := c.ListDiskSharedPackRefs(diskID)
	if err != nil {
		return err
	}
	batch := c.db.NewBatch()
	defer func() { _ = batch.Close() }()
	if delErr := batch.Delete(catalogRecordKey(diskID), nil); delErr != nil {
		return delErr
	}
	for _, pid := range packIDs {
		if delErr := batch.Delete(sharedPackRefKey(pid, diskID), nil); delErr != nil {
			return delErr
		}
	}
	return batch.Commit(catalogWriteOpts(sync))
}

func (c *pebbleCatalog) ListSharedPackRefs() (map[uuid.UUID]map[uuid.UUID]struct{}, error) {
	out := make(map[uuid.UUID]map[uuid.UUID]struct{})
	iter, err := c.db.NewIter(&pebble.IterOptions{
		LowerBound: sharedPackRefPrefixBytes,
		UpperBound: PrefixUpperBound(sharedPackRefPrefixBytes),
	})
	if err != nil {
		return nil, err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		pid, did, keyErr := decodeSharedPackRefKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return nil, keyErr
		}
		disks := out[pid]
		if disks == nil {
			disks = make(map[uuid.UUID]struct{})
			out[pid] = disks
		}
		disks[did] = struct{}{}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	return out, nil
}

func (c *pebbleCatalog) ListDiskSharedPackRefs(diskID uuid.UUID) ([]uuid.UUID, error) {
	if diskID == uuid.Nil {
		return nil, ErrInvalid
	}
	var out []uuid.UUID
	iter, err := c.db.NewIter(&pebble.IterOptions{
		LowerBound: sharedPackRefPrefixBytes,
		UpperBound: PrefixUpperBound(sharedPackRefPrefixBytes),
	})
	if err != nil {
		return nil, err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		pid, did, keyErr := decodeSharedPackRefKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return nil, keyErr
		}
		if did == diskID {
			out = append(out, pid)
		}
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	slices.SortFunc(out, compareUUID)
	return out, nil
}

func (c *pebbleCatalog) HasSharedPackRefs(packID uuid.UUID) (bool, error) {
	if packID == uuid.Nil {
		return false, ErrInvalid
	}
	prefix := sharedPackRefPackPrefix(packID)
	iter, err := c.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: PrefixUpperBound(prefix),
	})
	if err != nil {
		return false, err
	}
	has := iter.First()
	if closeErr := iter.Close(); closeErr != nil {
		return false, closeErr
	}
	return has, nil
}

func (c *pebbleCatalog) PutSharedPackMeta(packID uuid.UUID, meta sharedPackMeta, sync bool) error {
	if packID == uuid.Nil || meta.Size == 0 || meta.SHA256 == "" {
		return ErrInvalidValue
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return c.db.Set(sharedPackMetaKey(packID), raw, catalogWriteOpts(sync))
}

func (c *pebbleCatalog) GetSharedPackMeta(packID uuid.UUID) (sharedPackMeta, error) {
	if packID == uuid.Nil {
		return sharedPackMeta{}, ErrInvalid
	}
	val, closer, err := c.db.Get(sharedPackMetaKey(packID))
	if errors.Is(err, pebble.ErrNotFound) {
		return sharedPackMeta{}, ErrNotFound
	}
	if err != nil {
		return sharedPackMeta{}, err
	}
	var meta sharedPackMeta
	decErr := json.Unmarshal(val, &meta)
	closeErr := closer.Close()
	if decErr != nil || closeErr != nil {
		return sharedPackMeta{}, errors.Join(decErr, closeErr)
	}
	return meta, nil
}

func (c *pebbleCatalog) DeleteSharedPackMeta(packID uuid.UUID, sync bool) error {
	if packID == uuid.Nil {
		return ErrInvalid
	}
	return c.db.Delete(sharedPackMetaKey(packID), catalogWriteOpts(sync))
}

func (c *pebbleCatalog) LoadAllSharedPackMeta() (map[uuid.UUID]sharedPackMeta, error) {
	out := make(map[uuid.UUID]sharedPackMeta)
	iter, err := c.db.NewIter(&pebble.IterOptions{
		LowerBound: sharedPackMetaPrefixBytes,
		UpperBound: PrefixUpperBound(sharedPackMetaPrefixBytes),
	})
	if err != nil {
		return nil, err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		pid, keyErr := decodeSharedPackMetaKey(iter.Key())
		if keyErr != nil {
			_ = iter.Close()
			return nil, keyErr
		}
		val, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()
			return nil, valErr
		}
		var meta sharedPackMeta
		if decErr := json.Unmarshal(val, &meta); decErr != nil {
			_ = iter.Close()
			return nil, decErr
		}
		out[pid] = meta
	}
	if closeErr := iter.Close(); closeErr != nil {
		return nil, closeErr
	}
	return out, nil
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
