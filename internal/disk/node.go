package disk

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/fsmodel"
)

const (
	DefaultMemTableSizeBytes     = 512 << 10
	DefaultSharedCacheBytes      = 64 << 20
	DefaultFileCacheSize         = 512
	DefaultMaxOpenIdleDisks      = 64
	DefaultMaxOpenDisks          = 0
	defaultWALBytesPerSync       = 4 << 20
	defaultBloomBitsPerKey       = 10
	pebbleLevelCount             = 7
	diskPebbleComparerName       = "bowl.disk.v2"
	DefaultMountLeaseTTL         = 30 * time.Second
	DefaultDiskIdleTTL           = 5 * time.Minute
	DefaultGCIdleTTL             = 30 * time.Minute
	DefaultGCDeadRatioThreshold  = 0.30
	DefaultGCSparsePackLiveRatio = 0.50
	defaultMaintOpTimeout        = 30 * time.Second
)

type DiskState uint8

const (
	DiskClosed DiskState = iota
	DiskActive
	DiskIdle
	DiskGC
	DiskSync
)

func (s DiskState) String() string {
	switch s {
	case DiskClosed:
		return "closed"
	case DiskActive:
		return "active"
	case DiskIdle:
		return "idle"
	case DiskGC:
		return "gc"
	case DiskSync:
		return "sync"
	default:
		return "unknown"
	}
}

type NodeOptions struct {
	DataDir                string
	BlockSize              uint32
	MaxPackSize            uint32
	CacheSizeBytes         int64
	MemTableSizeBytes      int64
	FileCacheSize          int
	MaxOpenIdleDisks       int
	MaxOpenDisks           int
	MaxOpenSharedReadPacks int
	Now                    func() time.Time
	MountLeaseTTL          time.Duration
	DiskIdleTTL            time.Duration
	GCIdleTTL              time.Duration
	GCDeadRatioThreshold   float64
	GCSparsePackLiveRatio  float64
	MaxInodes              uint64
	Logger                 *slog.Logger
}

type DiskInfo = fsmodel.DiskInfo

type ListDisksQuery struct {
	PageSize  uint32
	PageToken string
}

type ListDisksPage struct {
	Disks         []DiskInfo
	NextPageToken string
}

type ListCommitsQuery struct {
	DiskID    uuid.UUID
	Kind      CommitKind
	PageSize  uint32
	PageToken string
}

type ListCommitsPage struct {
	Commits       []CommitMeta
	NextPageToken string
}

type MergeBranchResult struct {
	BaseCommitID   uuid.UUID
	TargetCommitID uuid.UUID
	SourceCommitID uuid.UUID
	CommitID       uuid.UUID
	FastForward    bool
	UpToDate       bool
	WriterEpoch    uint64
	Summary        DiffSummary
	StrippedCount  uint64
	Branch         *BranchMeta
	Commit         *CommitMeta
}

type NodeMetricsSnapshot struct {
	DisksLoaded             int
	LogicalBytes            uint64
	PackPhysicalBytes       uint64
	SharedPackPhysicalBytes uint64
	Inodes                  uint64
	SyncLatchedDisks        int
	PackSyncErrorsTotal     uint64
	Pebble                  *pebble.Metrics
	BlockCache              pebble.CacheMetrics
}

type diskEntry struct {
	id uuid.UUID

	mu                sync.Mutex
	state             DiskState
	inFlightOps       int
	store             *DiskStore
	idleSinceNano     int64
	maxMountExpiresAt int64
	packPhysicalBytes uint64
	syncBound         bool
	hasGarbage        bool
	mutatedSinceGC    bool
	markerEpoch       uint64
	markerName        string
	markerClean       bool
	deleted           bool
}

type NodeStore struct {
	dataDir               string
	disksDir              string
	catalogDir            string
	sharedPacksDir        string
	cache                 *pebble.Cache
	fileCache             *pebble.FileCache
	catalog               diskCatalog
	sharedCat             sharedPackCatalog
	sharedPool            *SharedPackPool
	sharedPackMu          sync.RWMutex
	inoAlloc              *nodeInoAllocator
	logger                *slog.Logger
	now                   func() time.Time
	blockSize             uint32
	maxPackSize           uint32
	memTableSize          uint64
	mountLeaseTTL         time.Duration
	diskIdleTTL           time.Duration
	gcIdleTTL             time.Duration
	gcDeadRatioThreshold  float64
	gcSparsePackLiveRatio float64
	maxOpenIdleDisks      int
	maxOpenDisks          int
	maxInodesOverride     uint64

	disksMu       sync.RWMutex
	disks         map[uuid.UUID]*diskEntry
	creatingDisks map[uuid.UUID]struct{}

	catalogMu    sync.RWMutex
	catalogMap   map[uuid.UUID]catalogRecord
	catalogOrder []uuid.UUID

	metricsMu             sync.Mutex
	openDBs               map[uuid.UUID]*pebble.DB
	closedWALBytesIn      uint64
	closedWALBytesWritten uint64
	closedFilterHits      int64
	closedFilterMisses    int64
	packSyncErrorsTotal   atomic.Uint64

	openBudgetMu    sync.Mutex
	openBudgetCount int

	openDiskCount atomic.Int64
	openIdleCount atomic.Int64
	idleEvictions atomic.Uint64
	maintWake     chan struct{}

	walCommitHook func(sync bool)

	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgWG      sync.WaitGroup
	closeMu   sync.RWMutex
	closed    atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

func newDiskPebbleOptions(
	cache *pebble.Cache,
	fileCache *pebble.FileCache,
	memTableSize uint64,
	hooks *diskPebbleHooks,
	logger *slog.Logger,
	diskID uuid.UUID,
) *pebble.Options {
	cmp := *pebble.DefaultComparer
	cmp.Name = diskPebbleComparerName
	cmp.Split = DiskSplitKey

	var levels [pebbleLevelCount]pebble.LevelOptions
	policy := bloom.FilterPolicy(defaultBloomBitsPerKey)
	for i := range levels {
		levels[i].FilterPolicy = policy
	}

	opts := &pebble.Options{
		Comparer:           &cmp,
		Cache:              cache,
		FileCache:          fileCache,
		MemTableSize:       memTableSize,
		WALBytesPerSync:    defaultWALBytesPerSync,
		FormatMajorVersion: pebble.FormatNewest,
		Levels:             levels,
		EventListener: &pebble.EventListener{
			BackgroundError: func(err error) {
				if err == nil {
					return
				}
				if hooks != nil {
					if fnPtr := hooks.onBackgroundErr.Load(); fnPtr != nil && *fnPtr != nil {
						(*fnPtr)(err)
						return
					}
				}
				if logger != nil {
					logger.Error("pebble background error",
						"disk_id", diskID.String(),
						"error", err,
					)
				}
			},
		},
	}
	if hooks != nil && hooks.barrierFS != nil {
		opts.FS = hooks.barrierFS
	}
	return opts
}

func OpenNode(opts NodeOptions) (*NodeStore, error) {
	if opts.DataDir == "" {
		return nil, ErrInvalid
	}
	if opts.CacheSizeBytes < 0 || opts.MemTableSizeBytes < 0 || opts.FileCacheSize < 0 {
		return nil, ErrInvalid
	}
	if opts.MaxOpenIdleDisks < 0 || opts.MaxOpenDisks < 0 || opts.MaxOpenSharedReadPacks < 0 {
		return nil, ErrInvalid
	}
	if opts.MountLeaseTTL < 0 || opts.DiskIdleTTL < 0 || opts.GCIdleTTL < 0 {
		return nil, ErrInvalid
	}
	if math.IsNaN(opts.GCDeadRatioThreshold) || opts.GCDeadRatioThreshold < 0 || opts.GCDeadRatioThreshold > 1 {
		return nil, ErrInvalid
	}
	if math.IsNaN(opts.GCSparsePackLiveRatio) || opts.GCSparsePackLiveRatio < 0 || opts.GCSparsePackLiveRatio > 1 {
		return nil, ErrInvalid
	}

	blockSize := opts.BlockSize
	if blockSize == 0 {
		blockSize = DefaultBlockSize
	} else if blockSize < MinBlockSize || blockSize > MaxBlockSize || blockSize&(blockSize-1) != 0 {
		return nil, ErrInvalid
	}

	maxPackSize := opts.MaxPackSize
	if maxPackSize == 0 {
		maxPackSize = DefaultMaxPackSize
	}
	if maxPackSize > DefaultMaxPackSize || maxPackSize < blockSize {
		return nil, ErrInvalid
	}

	cacheSize := opts.CacheSizeBytes
	if cacheSize == 0 {
		cacheSize = DefaultSharedCacheBytes
	}

	memTableSize := opts.MemTableSizeBytes
	if memTableSize == 0 {
		memTableSize = DefaultMemTableSizeBytes
	}

	fileCacheSize := opts.FileCacheSize
	if fileCacheSize == 0 {
		fileCacheSize = DefaultFileCacheSize
	}

	leaseTTL := opts.MountLeaseTTL
	if leaseTTL == 0 {
		leaseTTL = DefaultMountLeaseTTL
	}

	deadRatioThreshold := opts.GCDeadRatioThreshold
	if deadRatioThreshold == 0 {
		deadRatioThreshold = DefaultGCDeadRatioThreshold
	}

	sparsePackLiveRatio := opts.GCSparsePackLiveRatio
	if sparsePackLiveRatio == 0 {
		sparsePackLiveRatio = DefaultGCSparsePackLiveRatio
	}

	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	disksDir := filepath.Join(opts.DataDir, "disks")
	catalogDir := filepath.Join(opts.DataDir, "catalog")
	sharedPacksDir := filepath.Join(opts.DataDir, "shared-packs")
	if err := os.MkdirAll(disksDir, 0o755); err != nil {
		return nil, err
	}

	inoAlloc, err := openNodeInoAllocator(opts.DataDir)
	if err != nil {
		return nil, err
	}

	cache := pebble.NewCache(cacheSize)
	fileCacheShards := max(min(runtime.GOMAXPROCS(0), fileCacheSize), 1)
	fileCache := pebble.NewFileCache(fileCacheShards, fileCacheSize)

	catalog, err := openPebbleCatalog(catalogDir, cache, fileCache)
	if err != nil {
		fileCache.Unref()
		cache.Unref()
		return nil, err
	}

	sharedPool, err := openSharedPackPool(sharedPacksDir, catalog, opts.MaxOpenSharedReadPacks)
	if err != nil {
		_ = catalog.Close()
		fileCache.Unref()
		cache.Unref()
		return nil, err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	n := &NodeStore{
		dataDir:               opts.DataDir,
		disksDir:              disksDir,
		catalogDir:            catalogDir,
		sharedPacksDir:        sharedPacksDir,
		cache:                 cache,
		fileCache:             fileCache,
		catalog:               catalog,
		sharedCat:             catalog,
		sharedPool:            sharedPool,
		inoAlloc:              inoAlloc,
		logger:                logger,
		now:                   nowFn,
		blockSize:             blockSize,
		maxPackSize:           maxPackSize,
		memTableSize:          uint64(memTableSize),
		mountLeaseTTL:         leaseTTL,
		diskIdleTTL:           opts.DiskIdleTTL,
		gcIdleTTL:             opts.GCIdleTTL,
		gcDeadRatioThreshold:  deadRatioThreshold,
		gcSparsePackLiveRatio: sparsePackLiveRatio,
		maxOpenIdleDisks:      opts.MaxOpenIdleDisks,
		maxOpenDisks:          opts.MaxOpenDisks,
		maxInodesOverride:     opts.MaxInodes,
		disks:                 make(map[uuid.UUID]*diskEntry),
		creatingDisks:         make(map[uuid.UUID]struct{}),
		catalogMap:            make(map[uuid.UUID]catalogRecord),
		openDBs:               make(map[uuid.UUID]*pebble.DB),
		maintWake:             make(chan struct{}, 1),
		bgCtx:                 bgCtx,
		bgCancel:              bgCancel,
	}

	if err = n.scanAndCalibrateAtStartup(); err != nil {
		bgCancel()
		_ = sharedPool.Close()
		_ = catalog.Close()
		fileCache.Unref()
		cache.Unref()
		return nil, err
	}

	if n.diskIdleTTL > 0 || n.maxOpenIdleDisks > 0 || n.gcIdleTTL > 0 {
		n.bgWG.Go(n.runMaintenanceLoop)
	}

	return n, nil
}

func (n *NodeStore) scanAndCalibrateAtStartup() error {
	catRecords, err := n.catalog.LoadAll()
	if err != nil {
		return err
	}

	entries, err := os.ReadDir(n.disksDir)
	if err != nil {
		return err
	}

	bootTimeNano := n.now().UnixNano()
	seen := make(map[uuid.UUID]struct{}, len(entries))

	for _, dirEntry := range entries {
		if !dirEntry.IsDir() {
			continue
		}
		diskID, parseErr := uuid.Parse(dirEntry.Name())
		if parseErr != nil || diskID == uuid.Nil {
			continue
		}
		metaDir := n.diskMetaDir(diskID)
		metaStat, statErr := os.Stat(metaDir)
		if statErr != nil || !metaStat.IsDir() {
			continue
		}

		marker, mErr := scanDiskMarker(n.diskDir(diskID))
		if mErr != nil {
			return mErr
		}

		catRec, hasCat := catRecords[diskID]
		if hasCat && marker.exists && marker.clean && marker.epoch == catRec.Epoch && len(marker.stale) == 0 {
			seen[diskID] = struct{}{}
			idleSince := max(bootTimeNano, catRec.MaxMountExpiresAt)
			n.disks[diskID] = &diskEntry{
				id:                diskID,
				state:             DiskClosed,
				idleSinceNano:     idleSince,
				maxMountExpiresAt: catRec.MaxMountExpiresAt,
				packPhysicalBytes: catRec.PackPhysicalBytes,
				syncBound:         catRec.Meta.SyncBound,
				hasGarbage:        catRec.HasGarbage,
				mutatedSinceGC:    catRec.MutatedSinceGC,
				markerEpoch:       marker.epoch,
				markerName:        marker.name,
				markerClean:       true,
			}
			n.catalogMap[diskID] = catRec
			continue
		}

		rec, entry, found, calErr := n.calibrateDiskFromStorage(diskID, marker, catRec.Epoch, bootTimeNano)
		if calErr != nil {
			return calErr
		}
		if !found {
			continue
		}
		seen[diskID] = struct{}{}
		n.disks[diskID] = entry
		n.catalogMap[diskID] = rec
	}

	for id := range catRecords {
		if _, ok := seen[id]; !ok {
			if delErr := n.deleteCatalogDiskAndRefs(id, true); delErr != nil {
				return delErr
			}
		}
	}

	n.rebuildCatalogOrderLocked()
	return nil
}

func (n *NodeStore) calibrateDiskFromStorage(diskID uuid.UUID, marker diskMarkerInfo, catEpoch uint64, refTimeNano int64) (catalogRecord, *diskEntry, bool, error) {
	db, err := pebble.Open(n.diskMetaDir(diskID), newDiskPebbleOptions(n.cache, n.fileCache, n.memTableSize, nil, n.logger, diskID))
	if err != nil {
		return catalogRecord{}, nil, false, err
	}

	dk := newDiskKeys()
	meta, metaErr := readDiskMeta(db, dk)
	if errors.Is(metaErr, ErrNotFound) {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return catalogRecord{}, nil, false, nil
	}
	if metaErr != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return catalogRecord{}, nil, false, metaErr
	}

	used, usedErr := computeColdUsedBytes(db, dk)
	if usedErr != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return catalogRecord{}, nil, false, usedErr
	}

	usedInodes, inoErr := computeColdUsedInodes(db, dk)
	if inoErr != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return catalogRecord{}, nil, false, inoErr
	}

	maxMountExp, mntErr := maxMountExpiresAtFromReader(db, dk)
	if mntErr != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return catalogRecord{}, nil, false, mntErr
	}

	n.foldClosedMetrics(db.Metrics())
	if closeErr := db.Close(); closeErr != nil {
		return catalogRecord{}, nil, false, closeErr
	}

	packPhys := sumPackDirBytes(n.packsDir(diskID))
	cleanEpoch := max(marker.epoch, catEpoch) + 1
	rec := catalogRecord{
		Meta:              meta,
		UsedBytes:         used,
		UsedInodes:        usedInodes,
		PackPhysicalBytes: packPhys,
		HasGarbage:        false,
		MutatedSinceGC:    true,
		MaxMountExpiresAt: maxMountExp,
		Epoch:             cleanEpoch,
	}
	if putErr := n.catalog.Put(diskID, rec, true); putErr != nil {
		return catalogRecord{}, nil, false, putErr
	}

	newMarkerName, mkErr := writeDiskMarker(n.diskDir(diskID), marker.name, cleanEpoch, true, marker.stale)
	if mkErr != nil {
		return catalogRecord{}, nil, false, mkErr
	}

	entry := &diskEntry{
		id:                diskID,
		state:             DiskClosed,
		idleSinceNano:     max(refTimeNano, maxMountExp),
		maxMountExpiresAt: maxMountExp,
		packPhysicalBytes: packPhys,
		syncBound:         meta.SyncBound,
		hasGarbage:        false,
		mutatedSinceGC:    true,
		markerEpoch:       cleanEpoch,
		markerName:        newMarkerName,
		markerClean:       true,
	}
	return rec, entry, true, nil
}

func (n *NodeStore) Ready(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if n.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (n *NodeStore) MountLeaseTTL() time.Duration {
	return n.mountLeaseTTL
}

func (n *NodeStore) DiskState(diskID uuid.UUID) (DiskState, error) {
	if diskID == uuid.Nil {
		return DiskClosed, ErrInvalid
	}
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return DiskClosed, ErrClosed
	}
	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		return DiskClosed, ErrNotFound
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.deleted {
		return DiskClosed, ErrNotFound
	}
	return entry.state, nil
}

func (n *NodeStore) DiskIdleSince(diskID uuid.UUID) (time.Time, error) {
	if diskID == uuid.Nil {
		return time.Time{}, ErrInvalid
	}
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return time.Time{}, ErrClosed
	}
	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		return time.Time{}, ErrNotFound
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.deleted {
		return time.Time{}, ErrNotFound
	}
	return time.Unix(0, entry.idleSinceNano).UTC(), nil
}

type DiskMaintenanceHandle struct {
	node     *NodeStore
	entry    *diskEntry
	store    *DiskStore
	mu       sync.Mutex
	state    DiskState
	finished bool
}

func (n *NodeStore) EnterDiskGC(ctx context.Context, diskID uuid.UUID) (*DiskMaintenanceHandle, error) {
	return n.enterDiskMaintenance(ctx, diskID, DiskGC)
}

func (n *NodeStore) EnterDiskSync(ctx context.Context, diskID uuid.UUID) (*DiskMaintenanceHandle, error) {
	return n.enterDiskMaintenance(ctx, diskID, DiskSync)
}

func (n *NodeStore) enterDiskMaintenance(ctx context.Context, diskID uuid.UUID, target DiskState) (*DiskMaintenanceHandle, error) {
	if diskID == uuid.Nil {
		return nil, ErrInvalid
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}

	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		return nil, ErrNotFound
	}

	entry.mu.Lock()
	locked := true
	defer func() {
		if locked {
			entry.mu.Unlock()
		}
	}()

	if entry.deleted {
		return nil, ErrNotFound
	}
	switch entry.state {
	case DiskGC:
		return nil, ErrDiskInGC
	case DiskSync:
		return nil, ErrDiskInSync
	}
	if entry.inFlightOps > 0 {
		return nil, ErrDiskMounted
	}

	nowNano := n.now().UnixNano()
	if entry.maxMountExpiresAt > nowNano {
		return nil, ErrDiskMounted
	}

	wasIdle := entry.state == DiskIdle
	if entry.state == DiskClosed {
		locked = false
		entry.mu.Unlock()
		if slotErr := n.reserveOpenSlot(diskID); slotErr != nil {
			return nil, slotErr
		}
		entry.mu.Lock()
		locked = true
		if entry.deleted {
			n.releaseOpenSlot()
			return nil, ErrNotFound
		}
		switch entry.state {
		case DiskGC:
			n.releaseOpenSlot()
			return nil, ErrDiskInGC
		case DiskSync:
			n.releaseOpenSlot()
			return nil, ErrDiskInSync
		case DiskClosed:
			if entry.inFlightOps > 0 || entry.maxMountExpiresAt > nowNano {
				n.releaseOpenSlot()
				return nil, ErrDiskMounted
			}
			if _, err := n.openDiskLocked(entry); err != nil {
				n.releaseOpenSlot()
				return nil, err
			}
			entry.state = DiskActive
		case DiskIdle:
			n.releaseOpenSlot()
			wasIdle = true
		case DiskActive:
			n.releaseOpenSlot()
			if entry.inFlightOps > 0 || entry.maxMountExpiresAt > nowNano {
				return nil, ErrDiskMounted
			}
		}
	}

	mounted, err := hasActiveMountOnReader(entry.store.db, entry.store.keys, "", nowNano, activeMountAny)
	if err != nil {
		if !wasIdle {
			entry.state = DiskIdle
			entry.idleSinceNano = max(nowNano, entry.maxMountExpiresAt)
			n.openIdleCount.Add(1)
		}
		return nil, err
	}
	if mounted {
		n.refreshMountLeaseLocked(entry, entry.store)
		if wasIdle {
			n.openIdleCount.Add(-1)
		}
		entry.state = DiskActive
		return nil, ErrDiskMounted
	}

	if wasIdle {
		n.openIdleCount.Add(-1)
	}
	entry.state = target
	return &DiskMaintenanceHandle{
		node:  n,
		entry: entry,
		store: entry.store,
		state: target,
	}, nil
}

func (h *DiskMaintenanceHandle) State() DiskState {
	if h == nil {
		return DiskClosed
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state
}

func (h *DiskMaintenanceHandle) DiskStore() *DiskStore {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.finished {
		return nil
	}
	return h.store
}

func (h *DiskMaintenanceHandle) TransitionToGC() error {
	if h == nil || h.node == nil || h.entry == nil {
		return ErrInvalid
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.finished {
		return ErrClosed
	}

	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.deleted || h.entry.store == nil {
		return ErrClosed
	}
	if h.entry.state != DiskSync {
		return ErrInvalid
	}
	h.entry.state = DiskGC
	h.state = DiskGC
	return nil
}

func (h *DiskMaintenanceHandle) Finish(ctx context.Context, closeDisk bool) error {
	if h == nil || h.node == nil || h.entry == nil {
		return ErrInvalid
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.finished {
		return nil
	}

	n := h.node
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()

	h.entry.mu.Lock()
	h.finished = true
	h.store = nil
	if n.closed.Load() || h.entry.deleted || h.entry.store == nil {
		h.state = DiskClosed
		h.entry.mu.Unlock()
		return nil
	}

	if closeDisk {
		h.state = DiskClosed
		closeErr := n.closeDiskLocked(h.entry)
		h.entry.mu.Unlock()
		return closeErr
	}

	ds := h.entry.store
	n.refreshMountLeaseLocked(h.entry, ds)
	meta := ds.DiskMeta()
	h.entry.packPhysicalBytes = ds.PackPhysicalBytes()
	h.entry.hasGarbage = ds.hasGCGarbage()
	h.entry.mutatedSinceGC = ds.mutatedForGC.Load()
	h.entry.syncBound = meta.SyncBound
	rec := catalogRecord{
		Meta:              meta,
		UsedBytes:         ds.UsedBytes(),
		UsedInodes:        ds.UsedInodes(),
		PackPhysicalBytes: h.entry.packPhysicalBytes,
		HasGarbage:        h.entry.hasGarbage,
		MutatedSinceGC:    h.entry.mutatedSinceGC,
		MaxMountExpiresAt: h.entry.maxMountExpiresAt,
		Epoch:             h.entry.markerEpoch,
	}
	nowNano := n.now().UnixNano()
	h.entry.state = DiskIdle
	h.entry.idleSinceNano = max(nowNano, h.entry.maxMountExpiresAt)
	h.state = DiskIdle
	idleCount := n.openIdleCount.Add(1)
	if n.maxOpenIdleDisks > 0 && int(idleCount) > n.maxOpenIdleDisks {
		n.signalMaintWake()
	}
	diskID := h.entry.id
	h.entry.mu.Unlock()

	if n.catalog != nil {
		n.upsertCatalogProjection(diskID, rec)
		if putErr := n.catalog.Put(diskID, rec, false); putErr != nil {
			n.logger.Warn("catalog snapshot push failed during maintenance finish; keeping disk dirty",
				"op", "maintenance_finish",
				"disk_id", diskID.String(),
				"error", putErr,
			)
		}
	}
	return nil
}

func (n *NodeStore) Close(_ context.Context) error {
	n.closeOnce.Do(func() {
		n.bgCancel()
		n.bgWG.Wait()

		n.closeMu.Lock()
		defer n.closeMu.Unlock()

		n.closed.Store(true)

		entries := n.snapshotDiskEntries()
		var errs []error
		for _, entry := range entries {
			entry.mu.Lock()
			if entry.store != nil {
				if entry.state == DiskIdle {
					n.openIdleCount.Add(-1)
				}
				if closeErr := n.closeDiskLocked(entry); closeErr != nil {
					errs = append(errs, closeErr)
				}
			}
			entry.mu.Unlock()
		}

		n.sharedPackMu.Lock()
		if n.sharedPool != nil {
			if closeErr := n.sharedPool.Close(); closeErr != nil {
				errs = append(errs, closeErr)
			}
		}

		if n.inoAlloc != nil {
			if closeErr := n.inoAlloc.Close(); closeErr != nil {
				errs = append(errs, closeErr)
			}
		}

		if n.catalog != nil {
			if closeErr := n.catalog.Close(); closeErr != nil {
				errs = append(errs, closeErr)
			}
		}
		n.sharedPackMu.Unlock()
		if n.fileCache != nil {
			n.fileCache.Unref()
		}
		if n.cache != nil {
			n.cache.Unref()
		}
		n.closeErr = errors.Join(errs...)
	})
	return n.closeErr
}

func (n *NodeStore) diskDir(diskID uuid.UUID) string {
	return filepath.Join(n.disksDir, diskID.String())
}

func (n *NodeStore) diskMetaDir(diskID uuid.UUID) string {
	return filepath.Join(n.diskDir(diskID), "meta")
}

func (n *NodeStore) packsDir(diskID uuid.UUID) string {
	return filepath.Join(n.diskDir(diskID), "packs")
}

func (n *NodeStore) lookupDiskEntry(diskID uuid.UUID) *diskEntry {
	n.disksMu.RLock()
	entry := n.disks[diskID]
	n.disksMu.RUnlock()
	return entry
}

func (n *NodeStore) snapshotDiskEntries() []*diskEntry {
	n.disksMu.RLock()
	out := make([]*diskEntry, 0, len(n.disks))
	for _, entry := range n.disks {
		out = append(out, entry)
	}
	n.disksMu.RUnlock()
	return out
}

func compareDiskOrder(aCreatedMicro int64, aID uuid.UUID, bCreatedMicro int64, bID uuid.UUID) int {
	if aCreatedMicro != bCreatedMicro {
		if aCreatedMicro > bCreatedMicro {
			return -1
		}
		return 1
	}
	return bytes.Compare(bID[:], aID[:])
}

func (n *NodeStore) rebuildCatalogOrderLocked() {
	order := make([]uuid.UUID, 0, len(n.catalogMap))
	for id := range n.catalogMap {
		order = append(order, id)
	}
	slices.SortFunc(order, func(a, b uuid.UUID) int {
		recA := n.catalogMap[a]
		recB := n.catalogMap[b]
		return compareDiskOrder(
			createdAtMicroFromNano(recA.Meta.CreatedAt), a,
			createdAtMicroFromNano(recB.Meta.CreatedAt), b,
		)
	})
	n.catalogOrder = order
}

func (n *NodeStore) upsertCatalogProjection(diskID uuid.UUID, rec catalogRecord) {
	n.catalogMu.Lock()
	_, existed := n.catalogMap[diskID]
	n.catalogMap[diskID] = rec
	if !existed {
		n.rebuildCatalogOrderLocked()
	}
	n.catalogMu.Unlock()
}

func (n *NodeStore) deleteCatalogProjection(diskID uuid.UUID) {
	n.catalogMu.Lock()
	if _, existed := n.catalogMap[diskID]; existed {
		delete(n.catalogMap, diskID)
		n.rebuildCatalogOrderLocked()
	}
	n.catalogMu.Unlock()
}

func (n *NodeStore) lookupCatalogProjection(diskID uuid.UUID) (catalogRecord, bool) {
	n.catalogMu.RLock()
	rec, ok := n.catalogMap[diskID]
	n.catalogMu.RUnlock()
	return rec, ok
}

func (n *NodeStore) registerOpenDB(diskID uuid.UUID, db *pebble.DB) {
	n.metricsMu.Lock()
	n.openDBs[diskID] = db
	n.metricsMu.Unlock()
}

func (n *NodeStore) foldClosedMetrics(pm *pebble.Metrics) {
	if pm == nil {
		return
	}
	n.metricsMu.Lock()
	n.closedWALBytesIn += pm.WAL.BytesIn
	n.closedWALBytesWritten += pm.WAL.BytesWritten
	n.closedFilterHits += pm.Filter.Hits
	n.closedFilterMisses += pm.Filter.Misses
	n.metricsMu.Unlock()
}

func (n *NodeStore) detachAndFoldOpenDB(diskID uuid.UUID, db *pebble.DB) {
	if db == nil {
		return
	}
	n.metricsMu.Lock()
	pm := db.Metrics()
	if pm != nil {
		n.closedWALBytesIn += pm.WAL.BytesIn
		n.closedWALBytesWritten += pm.WAL.BytesWritten
		n.closedFilterHits += pm.Filter.Hits
		n.closedFilterMisses += pm.Filter.Misses
	}
	delete(n.openDBs, diskID)
	n.metricsMu.Unlock()
}

func (n *NodeStore) effectiveMaxInodes(meta DiskMeta) uint64 {
	if meta.Kind == KindRootFS {
		return 0
	}
	if n.maxInodesOverride > 0 {
		return n.maxInodesOverride
	}
	return DeriveMaxInodes(meta.MaxBytes)
}

func (n *NodeStore) instantiateDiskStore(diskID uuid.UUID, db *pebble.DB, hooks *diskPebbleHooks, meta DiskMeta, fresh bool, initialInodes uint64) (*DiskStore, error) {
	if n.maxPackSize < meta.BlockSize {
		return nil, ErrInvalid
	}
	ds := &DiskStore{
		node:        n,
		diskID:      diskID,
		keys:        newDiskKeys(),
		dir:         n.diskDir(diskID),
		db:          db,
		pebbleHooks: hooks,
		logger:      n.logger,
		now:         n.now,
		blockSize:   meta.BlockSize,
		meta:        meta,
		inoAlloc:    n.inoAlloc,
		branchLocks: make(map[string]*branchLockEntry),
		commitCache: make(map[uuid.UUID]commitCacheEntry),
		syncSem:     make(chan struct{}, 1),
		closeCh:     make(chan struct{}),
	}
	if n.maxInodesOverride > 0 {
		ds.maxInodesOverride.Store(n.maxInodesOverride)
	}

	if fresh {
		ds.usedBytes.Store(0)
		ds.usedInodes.Store(initialInodes)
	} else {
		if err := ds.recoverUsedBytes(); err != nil {
			return nil, err
		}
		if err := ds.recoverUsedInodes(); err != nil {
			return nil, err
		}
	}

	packs, err := newPackStoreWithSharedPool(n.packsDir(diskID), n.maxPackSize, n.sharedPool, nil)
	if err != nil {
		return nil, err
	}
	ds.packs = packs
	if hooks != nil {
		hooks.barrierFS.bind(ds.syncPacksForBarrierFromVFS)
		hooks.bindBackgroundError(ds.onPebbleBackgroundError)
	}
	return ds, nil
}

func (n *NodeStore) reserveOpenSlot(excludeID uuid.UUID) error {
	if n.maxOpenDisks <= 0 {
		return nil
	}
	for {
		n.openBudgetMu.Lock()
		if n.openBudgetCount < n.maxOpenDisks {
			n.openBudgetCount++
			n.openBudgetMu.Unlock()
			return nil
		}
		n.openBudgetMu.Unlock()

		if !n.evictOneIdleDisk(excludeID) {
			return ErrTooManyOpenDisks
		}
	}
}

func (n *NodeStore) releaseOpenSlot() {
	if n.maxOpenDisks <= 0 {
		return
	}
	n.openBudgetMu.Lock()
	if n.openBudgetCount > 0 {
		n.openBudgetCount--
	}
	n.openBudgetMu.Unlock()
}

func (n *NodeStore) evictOneIdleDisk(excludeID uuid.UUID) bool {
	entries := n.snapshotDiskEntries()
	nowNano := n.now().UnixNano()
	var candidates []idleEvictCandidate
	for _, entry := range entries {
		if entry.id == excludeID {
			continue
		}
		entry.mu.Lock()
		if !entry.deleted && entry.store != nil {
			if entry.state == DiskActive && entry.inFlightOps == 0 && entry.maxMountExpiresAt <= nowNano {
				entry.state = DiskIdle
				entry.idleSinceNano = max(entry.idleSinceNano, entry.maxMountExpiresAt)
				n.openIdleCount.Add(1)
			}
			if entry.state == DiskIdle {
				candidates = append(candidates, idleEvictCandidate{
					entry:         entry,
					idleSinceNano: entry.idleSinceNano,
				})
			}
		}
		entry.mu.Unlock()
	}
	if len(candidates) == 0 {
		return false
	}
	slices.SortFunc(candidates, func(a, b idleEvictCandidate) int {
		if a.idleSinceNano != b.idleSinceNano {
			if a.idleSinceNano < b.idleSinceNano {
				return -1
			}
			return 1
		}
		return bytes.Compare(a.entry.id[:], b.entry.id[:])
	})
	for _, c := range candidates {
		if n.tryEvictIdleDisk(c.entry, false) {
			return true
		}
	}
	return false
}

func (n *NodeStore) openDiskLocked(entry *diskEntry) (*DiskStore, error) {
	if entry.store != nil {
		return entry.store, nil
	}

	nextEpoch := entry.markerEpoch + 1
	newMarkerName, err := writeDiskMarker(n.diskDir(entry.id), entry.markerName, nextEpoch, false, nil)
	if err != nil {
		return nil, err
	}
	entry.markerEpoch = nextEpoch
	entry.markerName = newMarkerName
	entry.markerClean = false

	hooks := newDiskPebbleHooks(vfs.Default)
	db, err := pebble.Open(n.diskMetaDir(entry.id), newDiskPebbleOptions(n.cache, n.fileCache, n.memTableSize, hooks, n.logger, entry.id))
	if err != nil {
		return nil, err
	}

	dk := newDiskKeys()
	meta, err := readDiskMeta(db, dk)
	if err != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return nil, err
	}
	maxMountExp, err := maxMountExpiresAtFromReader(db, dk)
	if err != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return nil, err
	}

	ds, err := n.instantiateDiskStore(entry.id, db, hooks, meta, false, 0)
	if err != nil {
		n.foldClosedMetrics(db.Metrics())
		_ = db.Close()
		return nil, err
	}
	ds.hasGarbage.Store(entry.hasGarbage)
	ds.mutatedForGC.Store(entry.mutatedSinceGC)

	n.registerOpenDB(entry.id, db)
	entry.store = ds
	entry.syncBound = meta.SyncBound
	entry.maxMountExpiresAt = maxMountExp
	entry.packPhysicalBytes = ds.PackPhysicalBytes()
	n.openDiskCount.Add(1)
	return ds, nil
}

func (n *NodeStore) closeDiskLocked(entry *diskEntry) error {
	ds := entry.store
	if ds == nil {
		return nil
	}

	latchedErr := ds.latchedSyncErr()
	hadLatchedErr := latchedErr != nil
	packErr := ds.closeResources(nil)

	var walErr error
	if packErr == nil && !hadLatchedErr && ds.db != nil {
		ds.syncGate.Lock()
		ds.invokeWALCommitHooks(true)
		walErr = ds.db.LogData(nil, pebble.Sync)
		ds.syncGate.Unlock()
		if postErr := ds.latchedSyncErr(); postErr != nil {
			latchedErr = postErr
			hadLatchedErr = true
			if walErr == nil {
				walErr = postErr
			}
		}
	}

	finalMeta := ds.DiskMeta()
	finalUsed := ds.UsedBytes()
	finalUsedInodes := ds.UsedInodes()
	finalPackPhys := ds.PackPhysicalBytes()
	finalHasGarbage := entry.hasGarbage || ds.hasGCGarbage()
	finalMutated := entry.mutatedSinceGC || ds.mutatedForGC.Load()
	var (
		finalMaxMountExp int64
		mntErr           error
		dbCloseErr       error
	)
	if ds.db != nil {
		finalMaxMountExp, mntErr = maxMountExpiresAtFromReader(ds.db, ds.keys)
		n.detachAndFoldOpenDB(entry.id, ds.db)
		dbCloseErr = ds.db.Close()
		if hadLatchedErr && errors.Is(dbCloseErr, latchedErr) {
			dbCloseErr = nil
		}
	}

	entry.store = nil
	entry.state = DiskClosed
	entry.packPhysicalBytes = finalPackPhys
	entry.syncBound = finalMeta.SyncBound
	entry.hasGarbage = finalHasGarbage
	entry.mutatedSinceGC = finalMutated
	if mntErr == nil {
		entry.maxMountExpiresAt = finalMaxMountExp
	}
	n.openDiskCount.Add(-1)
	n.releaseOpenSlot()

	if packErr == nil && walErr == nil && mntErr == nil && dbCloseErr == nil && !hadLatchedErr {
		cleanEpoch := entry.markerEpoch + 1
		rec := catalogRecord{
			Meta:              finalMeta,
			UsedBytes:         finalUsed,
			UsedInodes:        finalUsedInodes,
			PackPhysicalBytes: finalPackPhys,
			HasGarbage:        finalHasGarbage,
			MutatedSinceGC:    finalMutated,
			MaxMountExpiresAt: finalMaxMountExp,
			Epoch:             cleanEpoch,
		}
		if catErr := n.catalog.Put(entry.id, rec, true); catErr != nil {
			n.logger.Warn("catalog sync failed during clean close; leaving disk marker dirty",
				"op", "close_disk",
				"disk_id", entry.id.String(),
				"error", catErr,
			)
		} else {
			n.upsertCatalogProjection(entry.id, rec)
			newMarkerName, mkErr := writeDiskMarker(n.diskDir(entry.id), entry.markerName, cleanEpoch, true, nil)
			if mkErr != nil {
				n.logger.Warn("marker clean flip failed after catalog sync",
					"op", "close_disk",
					"disk_id", entry.id.String(),
					"error", mkErr,
				)
			} else {
				entry.markerEpoch = cleanEpoch
				entry.markerName = newMarkerName
				entry.markerClean = true
			}
		}
	}

	return errors.Join(packErr, walErr, mntErr, dbCloseErr)
}

func (n *NodeStore) pushCatalogSnapshotBestEffort(entry *diskEntry, ds *DiskStore, syncCatalog bool) {
	if n.catalog == nil || ds == nil {
		return
	}
	entry.mu.Lock()
	epoch := entry.markerEpoch
	maxMountExp := entry.maxMountExpiresAt
	hasGarbage := entry.hasGarbage || ds.hasGCGarbage()
	mutatedSinceGC := entry.mutatedSinceGC || ds.mutatedForGC.Load()
	entry.hasGarbage = hasGarbage
	entry.mutatedSinceGC = mutatedSinceGC
	entry.packPhysicalBytes = ds.PackPhysicalBytes()
	entry.syncBound = ds.DiskMeta().SyncBound
	entry.mu.Unlock()

	rec := catalogRecord{
		Meta:              ds.DiskMeta(),
		UsedBytes:         ds.UsedBytes(),
		UsedInodes:        ds.UsedInodes(),
		PackPhysicalBytes: ds.PackPhysicalBytes(),
		HasGarbage:        hasGarbage,
		MutatedSinceGC:    mutatedSinceGC,
		MaxMountExpiresAt: maxMountExp,
		Epoch:             epoch,
	}
	n.upsertCatalogProjection(entry.id, rec)
	if err := n.catalog.Put(entry.id, rec, syncCatalog); err != nil {
		n.logger.Warn("best-effort catalog snapshot push failed; keeping disk dirty",
			"op", "catalog_push",
			"disk_id", entry.id.String(),
			"error", err,
		)
	}
}

func (n *NodeStore) refreshMountLeaseLocked(entry *diskEntry, ds *DiskStore) {
	if ds == nil || ds.db == nil || ds.closing.Load() {
		return
	}
	if maxExp, err := maxMountExpiresAtFromReader(ds.db, ds.keys); err == nil {
		entry.maxMountExpiresAt = maxExp
	}
}

func (n *NodeStore) signalMaintWake() {
	select {
	case n.maintWake <- struct{}{}:
	default:
	}
}

func (n *NodeStore) acquireDiskForOp(ctx context.Context, diskID uuid.UUID) (*diskEntry, *DiskStore, error) {
	if diskID == uuid.Nil {
		return nil, nil, ErrInvalid
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}

	n.closeMu.RLock()
	if n.closed.Load() {
		n.closeMu.RUnlock()
		return nil, nil, ErrClosed
	}
	entry, ds, err := n.acquireDiskForOpUnderCloseRLock(diskID)
	if err != nil {
		n.closeMu.RUnlock()
		return nil, nil, err
	}
	return entry, ds, nil
}

func (n *NodeStore) acquireDiskForOpUnderCloseRLock(diskID uuid.UUID) (*diskEntry, *DiskStore, error) {
	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		return nil, nil, ErrNotFound
	}

	entry.mu.Lock()
	if entry.deleted {
		entry.mu.Unlock()
		return nil, nil, ErrNotFound
	}

	switch entry.state {
	case DiskGC:
		entry.mu.Unlock()
		return nil, nil, ErrDiskInGC
	case DiskSync:
		entry.mu.Unlock()
		return nil, nil, ErrDiskInSync
	case DiskActive:
		entry.inFlightOps++
		ds := entry.store
		entry.mu.Unlock()
		return entry, ds, nil
	case DiskIdle:
		entry.state = DiskActive
		entry.inFlightOps++
		n.openIdleCount.Add(-1)
		ds := entry.store
		entry.mu.Unlock()
		return entry, ds, nil
	case DiskClosed:
		entry.mu.Unlock()
		if slotErr := n.reserveOpenSlot(diskID); slotErr != nil {
			return nil, nil, slotErr
		}
		entry.mu.Lock()
		if entry.deleted {
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return nil, nil, ErrNotFound
		}
		switch entry.state {
		case DiskGC:
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return nil, nil, ErrDiskInGC
		case DiskSync:
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return nil, nil, ErrDiskInSync
		case DiskActive:
			entry.inFlightOps++
			ds := entry.store
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return entry, ds, nil
		case DiskIdle:
			entry.state = DiskActive
			entry.inFlightOps++
			n.openIdleCount.Add(-1)
			ds := entry.store
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return entry, ds, nil
		case DiskClosed:
			ds, err := n.openDiskLocked(entry)
			if err != nil {
				entry.mu.Unlock()
				n.releaseOpenSlot()
				return nil, nil, err
			}
			entry.state = DiskActive
			entry.inFlightOps = 1
			entry.mu.Unlock()
			return entry, ds, nil
		default:
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return nil, nil, ErrInvalid
		}
	default:
		entry.mu.Unlock()
		return nil, nil, ErrInvalid
	}
}

func (n *NodeStore) releaseDiskAfterOpUnderCloseRLock(entry *diskEntry, refreshMounts bool) {
	entry.mu.Lock()
	if refreshMounts && entry.store != nil {
		n.refreshMountLeaseLocked(entry, entry.store)
	}
	entry.inFlightOps--
	if entry.inFlightOps == 0 && entry.state == DiskActive {
		nowNano := n.now().UnixNano()
		if entry.maxMountExpiresAt <= nowNano {
			entry.state = DiskIdle
			entry.idleSinceNano = max(nowNano, entry.maxMountExpiresAt)
			idleCount := n.openIdleCount.Add(1)
			if n.maxOpenIdleDisks > 0 && int(idleCount) > n.maxOpenIdleDisks {
				n.signalMaintWake()
			}
		} else {
			entry.idleSinceNano = max(nowNano, entry.maxMountExpiresAt)
		}
	}
	entry.mu.Unlock()
}

func (n *NodeStore) releaseDiskAfterOp(entry *diskEntry, refreshMounts bool) {
	n.releaseDiskAfterOpUnderCloseRLock(entry, refreshMounts)
	n.closeMu.RUnlock()
}

func (n *NodeStore) withDiskOp(ctx context.Context, diskID uuid.UUID, pushCatalog, refreshMounts bool, fn func(*diskEntry, *DiskStore) error) error {
	entry, ds, err := n.acquireDiskForOp(ctx, diskID)
	if err != nil {
		return err
	}
	defer func() {
		entry.mu.Lock()
		if entry.store != nil {
			if entry.store.mutatedForGC.Load() {
				entry.mutatedSinceGC = true
			}
			if entry.store.hasGCGarbage() {
				entry.hasGarbage = true
			}
			entry.packPhysicalBytes = entry.store.PackPhysicalBytes()
		}
		entry.mu.Unlock()
		n.releaseDiskAfterOp(entry, false)
	}()
	opErr := fn(entry, ds)
	if opErr == nil && refreshMounts {
		entry.mu.Lock()
		n.refreshMountLeaseLocked(entry, ds)
		entry.mu.Unlock()
	}
	if opErr == nil && pushCatalog {
		n.pushCatalogSnapshotBestEffort(entry, ds, false)
	}
	return opErr
}

func (n *NodeStore) WithDisk(ctx context.Context, diskID uuid.UUID, fn func(*DiskStore) error) error {
	return n.withDiskOp(ctx, diskID, false, false, func(_ *diskEntry, ds *DiskStore) error {
		return fn(ds)
	})
}

type CreateDiskOptions struct {
	Name             string
	MaxBytes         uint64
	Kind             DiskKind
	VirtualSizeBytes uint64
}

func validateCreateDiskOptions(opts CreateDiskOptions) error {
	if err := validateDiskName(opts.Name); err != nil {
		return err
	}
	if opts.MaxBytes == 0 || opts.MaxBytes > math.MaxInt64 {
		return ErrInvalid
	}
	switch opts.Kind {
	case KindWorkspace:
		if opts.VirtualSizeBytes != 0 {
			return ErrInvalid
		}
	case KindRootFS:
		if opts.VirtualSizeBytes < RootFSMinVirtualSize ||
			opts.VirtualSizeBytes > MaxFileSize ||
			opts.VirtualSizeBytes%RootFSSectorSize != 0 {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

func (n *NodeStore) CreateDiskWithOptions(ctx context.Context, opts CreateDiskOptions) (DiskInfo, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}
	if n.closed.Load() {
		return DiskInfo{}, ErrClosed
	}
	if err := validateCreateDiskOptions(opts); err != nil {
		return DiskInfo{}, err
	}

	diskID, err := uuid.NewV7()
	if err != nil {
		return DiskInfo{}, err
	}
	return n.createDiskWithIDAndOptions(ctx, diskID, opts)
}

func (n *NodeStore) CreateDisk(ctx context.Context, name string, maxBytes uint64) (DiskInfo, error) {
	return n.CreateDiskWithOptions(ctx, CreateDiskOptions{
		Name:     name,
		MaxBytes: maxBytes,
		Kind:     KindWorkspace,
	})
}

func (n *NodeStore) CreateEmptySyncDisk(ctx context.Context, diskID uuid.UUID, name string, maxBytes uint64) (DiskInfo, error) {
	return n.CreateEmptySyncDiskWithOptions(ctx, diskID, CreateDiskOptions{
		Name:     name,
		MaxBytes: maxBytes,
		Kind:     KindWorkspace,
	})
}

func (n *NodeStore) CreateEmptySyncDiskWithOptions(ctx context.Context, diskID uuid.UUID, opts CreateDiskOptions) (DiskInfo, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}
	if diskID == uuid.Nil {
		return DiskInfo{}, ErrInvalid
	}
	if err := validateCreateDiskOptions(opts); err != nil {
		return DiskInfo{}, err
	}

	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return DiskInfo{}, ErrClosed
	}

	n.disksMu.Lock()
	if _, exists := n.disks[diskID]; exists {
		n.disksMu.Unlock()
		return DiskInfo{}, ErrExist
	}
	if _, creating := n.creatingDisks[diskID]; creating {
		n.disksMu.Unlock()
		return DiskInfo{}, ErrExist
	}
	n.creatingDisks[diskID] = struct{}{}
	n.disksMu.Unlock()
	defer func() {
		n.disksMu.Lock()
		delete(n.creatingDisks, diskID)
		n.disksMu.Unlock()
	}()

	if err := n.reserveOpenSlot(diskID); err != nil {
		return DiskInfo{}, err
	}
	slotCommitted := false
	defer func() {
		if !slotCommitted {
			n.releaseOpenSlot()
		}
	}()

	diskDir := n.diskDir(diskID)
	metaDir := n.diskMetaDir(diskID)
	packsDir := n.packsDir(diskID)
	if err := os.MkdirAll(packsDir, 0o755); err != nil {
		return DiskInfo{}, err
	}
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	markerName, err := writeDiskMarker(diskDir, "", 1, false, nil)
	if err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	hooks := newDiskPebbleHooks(vfs.Default)
	db, err := pebble.Open(metaDir, newDiskPebbleOptions(n.cache, n.fileCache, n.memTableSize, hooks, n.logger, diskID))
	if err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	nowNano := n.now().UnixNano()
	meta := DiskMeta{
		DiskID:           diskID.String(),
		Name:             opts.Name,
		DefaultBranch:    DefaultBranchName,
		MaxBytes:         opts.MaxBytes,
		BlockSize:        n.blockSize,
		SyncBound:        true,
		CreatedAt:        nowNano,
		UpdatedAt:        nowNano,
		Kind:             opts.Kind,
		VirtualSizeBytes: opts.VirtualSizeBytes,
	}

	dk := newDiskKeys()
	if setErr := db.Set(dk.MetaDiskKey(), EncodeDiskMeta(meta), pebble.Sync); setErr != nil {
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, setErr
	}

	ds, err := n.instantiateDiskStore(diskID, db, hooks, meta, true, 0)
	if err != nil {
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	n.disksMu.Lock()
	if _, exists := n.disks[diskID]; exists {
		delete(n.creatingDisks, diskID)
		n.disksMu.Unlock()
		_ = ds.closeResources(nil)
		_ = db.Close()
		return DiskInfo{}, ErrExist
	}
	entry := &diskEntry{
		id:            diskID,
		state:         DiskIdle,
		store:         ds,
		idleSinceNano: nowNano,
		syncBound:     true,
		markerEpoch:   1,
		markerName:    markerName,
		markerClean:   false,
	}
	n.disks[diskID] = entry
	delete(n.creatingDisks, diskID)
	n.disksMu.Unlock()

	n.registerOpenDB(diskID, db)
	slotCommitted = true
	n.openDiskCount.Add(1)
	idleCount := n.openIdleCount.Add(1)
	n.pushCatalogSnapshotBestEffort(entry, ds, false)
	if n.maxOpenIdleDisks > 0 && int(idleCount) > n.maxOpenIdleDisks {
		n.signalMaintWake()
	}

	return DiskInfo{
		DiskMeta:   meta,
		UsedBytes:  0,
		UsedInodes: ds.UsedInodes(),
		MaxInodes:  ds.MaxInodes(),
	}, nil
}

func (n *NodeStore) createDiskWithID(ctx context.Context, diskID uuid.UUID, name string, maxBytes uint64) (DiskInfo, error) {
	return n.createDiskWithIDAndOptions(ctx, diskID, CreateDiskOptions{
		Name:     name,
		MaxBytes: maxBytes,
		Kind:     KindWorkspace,
	})
}

func (n *NodeStore) createDiskWithIDAndOptions(ctx context.Context, diskID uuid.UUID, opts CreateDiskOptions) (DiskInfo, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return DiskInfo{}, ErrClosed
	}

	if err := n.reserveOpenSlot(diskID); err != nil {
		return DiskInfo{}, err
	}
	slotCommitted := false
	defer func() {
		if !slotCommitted {
			n.releaseOpenSlot()
		}
	}()

	diskDir := n.diskDir(diskID)
	metaDir := n.diskMetaDir(diskID)
	packsDir := n.packsDir(diskID)
	if err := os.MkdirAll(packsDir, 0o755); err != nil {
		return DiskInfo{}, err
	}
	if err := os.MkdirAll(metaDir, 0o755); err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	markerName, err := writeDiskMarker(diskDir, "", 1, false, nil)
	if err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	hooks := newDiskPebbleHooks(vfs.Default)
	db, err := pebble.Open(metaDir, newDiskPebbleOptions(n.cache, n.fileCache, n.memTableSize, hooks, n.logger, diskID))
	if err != nil {
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	initCommitID, err := nextMonotonicUUIDv7()
	if err != nil {
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}
	mainWorkDeltaID, err := nextMonotonicUUIDv7()
	if err != nil {
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	nowNano := n.now().UnixNano()
	meta := DiskMeta{
		DiskID:           diskID.String(),
		Name:             opts.Name,
		DefaultBranch:    DefaultBranchName,
		MaxBytes:         opts.MaxBytes,
		BlockSize:        n.blockSize,
		CreatedAt:        nowNano,
		UpdatedAt:        nowNano,
		Kind:             opts.Kind,
		VirtualSizeBytes: opts.VirtualSizeBytes,
	}

	initCommit := CommitMeta{
		ID:        initCommitID,
		ParentID:  uuid.Nil,
		Kind:      CommitKindInit,
		Message:   "init",
		CreatedAt: nowNano,
	}
	mainBranch := BranchMeta{
		Name:         DefaultBranchName,
		HeadCommitID: initCommitID,
		WorkDeltaID:  mainWorkDeltaID,
		WriterEpoch:  1,
		CreatedAt:    nowNano,
		UpdatedAt:    nowNano,
	}

	dk := newDiskKeys()
	batch := db.NewBatch()
	if setErr := batch.Set(dk.MetaDiskKey(), EncodeDiskMeta(meta), nil); setErr != nil {
		_ = batch.Close()
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, setErr
	}
	if setErr := batch.Set(dk.MetaCommitKey(initCommitID), EncodeCommitMeta(initCommit), nil); setErr != nil {
		_ = batch.Close()
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, setErr
	}
	if opts.Kind == KindWorkspace {
		rootInode := Inode{
			Ino:        RootIno,
			ParentIno:  RootIno,
			Mode:       ModeDir | 0o755,
			Nlink:      2,
			Size:       DefaultDirSize,
			Atime:      nowNano,
			Mtime:      nowNano,
			Ctime:      nowNano,
			Generation: 1,
		}
		encodedRoot, encErr := EncodeInode(rootInode)
		if encErr != nil {
			_ = batch.Close()
			_ = db.Close()
			_ = os.RemoveAll(diskDir)
			return DiskInfo{}, encErr
		}
		if setErr := batch.Set(dk.LayerInodeKey(initCommitID, RootIno), EncodeLiveEnvelope(encodedRoot), nil); setErr != nil {
			_ = batch.Close()
			_ = db.Close()
			_ = os.RemoveAll(diskDir)
			return DiskInfo{}, setErr
		}
	}
	if setErr := batch.Set(dk.MetaBranchKey(DefaultBranchName), EncodeBranchMeta(mainBranch), nil); setErr != nil {
		_ = batch.Close()
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, setErr
	}
	commitErr := batch.Commit(pebble.Sync)
	_ = batch.Close()
	if commitErr != nil {
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, commitErr
	}

	var initialInodes uint64
	if opts.Kind == KindWorkspace {
		initialInodes = 1
	}
	ds, err := n.instantiateDiskStore(diskID, db, hooks, meta, true, initialInodes)
	if err != nil {
		_ = db.Close()
		_ = os.RemoveAll(diskDir)
		return DiskInfo{}, err
	}

	n.registerOpenDB(diskID, db)
	entry := &diskEntry{
		id:            diskID,
		state:         DiskIdle,
		store:         ds,
		idleSinceNano: nowNano,
		markerEpoch:   1,
		markerName:    markerName,
		markerClean:   false,
	}

	n.disksMu.Lock()
	n.disks[diskID] = entry
	n.disksMu.Unlock()

	slotCommitted = true
	n.openDiskCount.Add(1)
	idleCount := n.openIdleCount.Add(1)
	n.pushCatalogSnapshotBestEffort(entry, ds, false)
	if n.maxOpenIdleDisks > 0 && int(idleCount) > n.maxOpenIdleDisks {
		n.signalMaintWake()
	}

	return DiskInfo{
		DiskMeta:   meta,
		UsedBytes:  0,
		UsedInodes: ds.UsedInodes(),
		MaxInodes:  ds.MaxInodes(),
	}, nil
}

func (n *NodeStore) readDiskInfoEntry(entry *diskEntry) (info DiskInfo, ok bool, readErr error) {
	entry.mu.Lock()
	defer entry.mu.Unlock()

	if entry.deleted {
		return DiskInfo{}, false, nil
	}
	if entry.store != nil {
		return DiskInfo{
			DiskMeta:   entry.store.DiskMeta(),
			UsedBytes:  entry.store.UsedBytes(),
			UsedInodes: entry.store.UsedInodes(),
			MaxInodes:  entry.store.MaxInodes(),
		}, true, nil
	}

	catRec, hasCat := n.lookupCatalogProjection(entry.id)
	if hasCat && entry.markerClean && entry.markerEpoch == catRec.Epoch && verifyDiskCleanMarker(n.diskDir(entry.id), entry.markerEpoch) {
		return DiskInfo{
			DiskMeta:   catRec.Meta,
			UsedBytes:  catRec.UsedBytes,
			UsedInodes: catRec.UsedInodes,
			MaxInodes:  n.effectiveMaxInodes(catRec.Meta),
		}, true, nil
	}

	marker, mErr := scanDiskMarker(n.diskDir(entry.id))
	if mErr != nil {
		return DiskInfo{}, false, mErr
	}
	rec, calEntry, found, calErr := n.calibrateDiskFromStorage(entry.id, marker, catRec.Epoch, n.now().UnixNano())
	if calErr != nil {
		return DiskInfo{}, false, calErr
	}
	if !found {
		return DiskInfo{}, false, nil
	}
	entry.markerEpoch = calEntry.markerEpoch
	entry.markerName = calEntry.markerName
	entry.markerClean = calEntry.markerClean
	entry.maxMountExpiresAt = calEntry.maxMountExpiresAt
	entry.packPhysicalBytes = calEntry.packPhysicalBytes
	entry.syncBound = calEntry.syncBound
	entry.hasGarbage = calEntry.hasGarbage
	entry.mutatedSinceGC = calEntry.mutatedSinceGC
	entry.idleSinceNano = max(entry.idleSinceNano, calEntry.idleSinceNano)
	n.upsertCatalogProjection(entry.id, rec)
	return DiskInfo{
		DiskMeta:   rec.Meta,
		UsedBytes:  rec.UsedBytes,
		UsedInodes: rec.UsedInodes,
		MaxInodes:  n.effectiveMaxInodes(rec.Meta),
	}, true, nil
}

func (n *NodeStore) GetDisk(ctx context.Context, diskID uuid.UUID) (DiskInfo, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}
	if diskID == uuid.Nil {
		return DiskInfo{}, ErrInvalid
	}
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return DiskInfo{}, ErrClosed
	}

	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		return DiskInfo{}, ErrNotFound
	}
	info, ok, err := n.readDiskInfoEntry(entry)
	if err != nil {
		return DiskInfo{}, err
	}
	if !ok {
		return DiskInfo{}, ErrNotFound
	}
	return info, nil
}

func (n *NodeStore) ListDisks(ctx context.Context, q ListDisksQuery) (ListDisksPage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ListDisksPage{}, err
		}
	}
	limit, err := NormalizePageSize(q.PageSize)
	if err != nil {
		return ListDisksPage{}, err
	}
	var (
		hasCursor  bool
		cursorUS   int64
		cursorID   uuid.UUID
		cursorTime time.Time
	)
	if q.PageToken != "" {
		cursorTime, cursorID, err = DecodeDiskPageCursor(q.PageToken)
		if err != nil {
			return ListDisksPage{}, err
		}
		cursorUS = cursorTime.UnixMicro()
		hasCursor = true
	}

	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return ListDisksPage{}, ErrClosed
	}

	n.catalogMu.RLock()
	ordered := make([]uuid.UUID, len(n.catalogOrder))
	copy(ordered, n.catalogOrder)
	snapshotMap := make(map[uuid.UUID]catalogRecord, len(n.catalogMap))
	maps.Copy(snapshotMap, n.catalogMap)
	n.catalogMu.RUnlock()

	disks := make([]DiskInfo, 0, min(int(limit), 64))
	var (
		hasMore       bool
		lastDiskID    uuid.UUID
		lastCreatedAt time.Time
	)
	for _, diskID := range ordered {
		if ctx != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ListDisksPage{}, ctxErr
			}
		}
		rec := snapshotMap[diskID]
		us := createdAtMicroFromNano(rec.Meta.CreatedAt)
		if hasCursor && compareDiskOrder(us, diskID, cursorUS, cursorID) <= 0 {
			continue
		}
		entry := n.lookupDiskEntry(diskID)
		if entry == nil {
			continue
		}
		if len(disks) == int(limit) {
			hasMore = true
			break
		}
		info, ok, readErr := n.readDiskInfoEntry(entry)
		if readErr != nil {
			return ListDisksPage{}, readErr
		}
		if !ok {
			continue
		}
		disks = append(disks, info)
		lastDiskID = diskID
		lastCreatedAt = time.UnixMicro(us).UTC()
	}

	page := ListDisksPage{
		Disks: disks,
	}
	if hasMore {
		page.NextPageToken = EncodeDiskPageCursor(lastCreatedAt, lastDiskID)
	}
	return page, nil
}

func (n *NodeStore) UpdateDisk(ctx context.Context, diskID uuid.UUID, name *string, maxBytes *uint64) (DiskInfo, error) {
	if diskID == uuid.Nil {
		return DiskInfo{}, ErrInvalid
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}
	if name == nil && maxBytes == nil {
		return DiskInfo{}, ErrInvalid
	}
	if name != nil {
		if err := validateDiskName(*name); err != nil {
			return DiskInfo{}, err
		}
	}
	if maxBytes != nil {
		if *maxBytes == 0 || *maxBytes > math.MaxInt64 {
			return DiskInfo{}, ErrInvalid
		}
	}

	var out DiskInfo
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		meta, uErr := ds.UpdateDiskMeta(ctx, name, maxBytes)
		if uErr != nil {
			return uErr
		}
		out = DiskInfo{
			DiskMeta:   meta,
			UsedBytes:  ds.UsedBytes(),
			UsedInodes: ds.UsedInodes(),
			MaxInodes:  ds.MaxInodes(),
		}
		return nil
	})
	if err != nil {
		return DiskInfo{}, err
	}
	return out, nil
}

func (n *NodeStore) BindSync(ctx context.Context, diskID uuid.UUID, bound bool) (DiskInfo, error) {
	if diskID == uuid.Nil {
		return DiskInfo{}, ErrInvalid
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return DiskInfo{}, err
		}
	}

	var out DiskInfo
	err := n.withDiskOp(ctx, diskID, true, false, func(entry *diskEntry, ds *DiskStore) error {
		meta, bErr := ds.SetSyncBound(ctx, bound)
		if bErr != nil {
			return bErr
		}
		entry.mu.Lock()
		entry.syncBound = meta.SyncBound
		entry.mu.Unlock()
		out = DiskInfo{
			DiskMeta:   meta,
			UsedBytes:  ds.UsedBytes(),
			UsedInodes: ds.UsedInodes(),
			MaxInodes:  ds.MaxInodes(),
		}
		return nil
	})
	if err != nil {
		return DiskInfo{}, err
	}
	return out, nil
}

func (n *NodeStore) DeleteDisk(ctx context.Context, diskID uuid.UUID) error {
	if diskID == uuid.Nil {
		return ErrInvalid
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return ErrClosed
	}

	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		return ErrNotFound
	}

	entry.mu.Lock()
	if entry.deleted {
		entry.mu.Unlock()
		return ErrNotFound
	}
	if entry.state == DiskGC {
		entry.mu.Unlock()
		return ErrDiskInGC
	}
	if entry.state == DiskSync {
		entry.mu.Unlock()
		return ErrDiskInSync
	}
	if entry.inFlightOps > 0 {
		entry.mu.Unlock()
		return ErrDiskMounted
	}

	wasIdle := entry.state == DiskIdle
	if entry.store == nil {
		entry.mu.Unlock()
		if slotErr := n.reserveOpenSlot(diskID); slotErr != nil {
			return slotErr
		}
		entry.mu.Lock()
		if entry.deleted {
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return ErrNotFound
		}
		if entry.state == DiskGC {
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return ErrDiskInGC
		}
		if entry.state == DiskSync {
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return ErrDiskInSync
		}
		if entry.inFlightOps > 0 {
			entry.mu.Unlock()
			n.releaseOpenSlot()
			return ErrDiskMounted
		}
		if entry.store == nil {
			if _, err := n.openDiskLocked(entry); err != nil {
				entry.mu.Unlock()
				n.releaseOpenSlot()
				return err
			}
			entry.state = DiskActive
		} else {
			n.releaseOpenSlot()
			if entry.state == DiskIdle {
				entry.state = DiskActive
				n.openIdleCount.Add(-1)
			}
		}
	} else if wasIdle {
		entry.state = DiskActive
		n.openIdleCount.Add(-1)
	}

	nowNano := n.now().UnixNano()
	mounted, err := hasActiveMountOnReader(entry.store.db, entry.store.keys, "", nowNano, activeMountAny)
	if err != nil {
		entry.state = DiskIdle
		entry.idleSinceNano = max(nowNano, entry.maxMountExpiresAt)
		n.openIdleCount.Add(1)
		entry.mu.Unlock()
		return err
	}
	if mounted {
		entry.maxMountExpiresAt = max(entry.maxMountExpiresAt, nowNano+1)
		n.refreshMountLeaseLocked(entry, entry.store)
		entry.state = DiskActive
		entry.mu.Unlock()
		return ErrDiskMounted
	}

	ds := entry.store
	entry.deleted = true
	entry.store = nil
	entry.state = DiskClosed
	n.openDiskCount.Add(-1)
	n.releaseOpenSlot()

	packCloseErr := ds.closeResources(nil)
	var dbCloseErr error
	if ds.db != nil {
		n.detachAndFoldOpenDB(diskID, ds.db)
		dbCloseErr = ds.db.Close()
	}

	n.disksMu.Lock()
	delete(n.disks, diskID)
	n.disksMu.Unlock()
	entry.mu.Unlock()

	n.deleteCatalogProjection(diskID)
	n.sharedPackMu.RLock()
	catErr := n.deleteCatalogDiskAndRefs(diskID, true)
	n.sharedPackMu.RUnlock()
	rmErr := os.RemoveAll(n.diskDir(diskID))
	return errors.Join(packCloseErr, dbCloseErr, catErr, rmErr)
}

func (n *NodeStore) ForkBranch(ctx context.Context, diskID uuid.UUID, srcBranch, newBranch string, fromCommitID uuid.UUID) (BranchMeta, error) {
	var br BranchMeta
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		var fErr error
		br, fErr = ds.Fork(ctx, srcBranch, newBranch, fromCommitID)
		return fErr
	})
	if err != nil {
		return BranchMeta{}, err
	}
	return br, nil
}

func (n *NodeStore) ListBranches(ctx context.Context, diskID uuid.UUID) ([]BranchMeta, error) {
	var out []BranchMeta
	err := n.withDiskOp(ctx, diskID, false, false, func(_ *diskEntry, ds *DiskStore) error {
		var lErr error
		out, lErr = ds.ListBranches()
		return lErr
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (n *NodeStore) DeleteBranch(ctx context.Context, diskID uuid.UUID, branch string) error {
	return n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		return ds.DeleteBranch(ctx, branch)
	})
}

func (n *NodeStore) ResetBranch(ctx context.Context, diskID uuid.UUID, branch string, targetCommitID uuid.UUID) (BranchMeta, error) {
	var br BranchMeta
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		var rErr error
		br, rErr = ds.Reset(ctx, branch, targetCommitID)
		return rErr
	})
	if err != nil {
		return BranchMeta{}, err
	}
	return br, nil
}

func (n *NodeStore) ResetBranchOnline(
	ctx context.Context,
	diskID uuid.UUID,
	branch string,
	targetCommitID uuid.UUID,
	opts ResetBranchOnlineOptions,
) (BranchMeta, error) {
	var br BranchMeta
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		var rErr error
		br, rErr = ds.ResetBranchOnline(ctx, branch, targetCommitID, opts)
		return rErr
	})
	if err != nil {
		return BranchMeta{}, err
	}
	return br, nil
}

func (n *NodeStore) Commit(ctx context.Context, diskID uuid.UUID, branch, message string) (CommitMeta, error) {
	var cmt CommitMeta
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		var cErr error
		cmt, cErr = ds.Commit(ctx, branch, message)
		return cErr
	})
	if err != nil {
		return CommitMeta{}, err
	}
	return cmt, nil
}

func (n *NodeStore) SealOnlineCommit(ctx context.Context, diskID uuid.UUID, branch string, opts SealOnlineCommitOptions) (CommitMeta, error) {
	var cmt CommitMeta
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		var cErr error
		cmt, cErr = ds.SealOnlineCommit(ctx, branch, opts)
		return cErr
	})
	if err != nil {
		return CommitMeta{}, err
	}
	return cmt, nil
}

func (n *NodeStore) ListCommits(ctx context.Context, q ListCommitsQuery) (ListCommitsPage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ListCommitsPage{}, err
		}
	}
	if q.DiskID == uuid.Nil {
		return ListCommitsPage{}, ErrInvalid
	}
	limit, err := NormalizePageSize(q.PageSize)
	if err != nil {
		return ListCommitsPage{}, err
	}
	if !isValidCommitKindFilter(q.Kind) {
		return ListCommitsPage{}, ErrInvalid
	}
	var (
		hasCursor bool
		cursorID  uuid.UUID
	)
	if q.PageToken != "" {
		cursorID, err = DecodeCommitPageCursor(q.PageToken)
		if err != nil {
			return ListCommitsPage{}, err
		}
		hasCursor = true
	}

	var page ListCommitsPage
	err = n.withDiskOp(ctx, q.DiskID, false, false, func(_ *diskEntry, ds *DiskStore) error {
		snap := ds.db.NewSnapshot()
		defer func() { _ = snap.Close() }()

		dk := ds.keys
		prefix := dk.MetaCommitPrefix()
		iter, iterErr := snap.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: PrefixUpperBound(prefix),
		})
		if iterErr != nil {
			return iterErr
		}

		var valid bool
		if hasCursor {
			valid = iter.SeekLT(dk.MetaCommitKey(cursorID))
		} else {
			valid = iter.Last()
		}

		commits := make([]CommitMeta, 0, min(int(limit), 64))
		hasMore := false
		for ; valid; valid = iter.Prev() {
			val, valErr := iter.ValueAndErr()
			if valErr != nil {
				_ = iter.Close()
				return valErr
			}
			cmt, decErr := DecodeCommitMeta(val)
			if decErr != nil {
				_ = iter.Close()
				return decErr
			}
			if q.Kind != CommitKindUnspecified && cmt.Kind != q.Kind {
				continue
			}
			if len(commits) == int(limit) {
				hasMore = true
				break
			}
			commits = append(commits, cmt)
		}
		if closeErr := iter.Close(); closeErr != nil {
			return closeErr
		}

		page = ListCommitsPage{
			Commits: commits,
		}
		if hasMore {
			page.NextPageToken = EncodeCommitPageCursor(commits[len(commits)-1].ID)
		}
		return nil
	})
	if err != nil {
		return ListCommitsPage{}, err
	}
	return page, nil
}

func (n *NodeStore) DeleteCommit(ctx context.Context, diskID, commitID uuid.UUID) error {
	return n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		return ds.DeleteCommit(ctx, commitID)
	})
}

func (n *NodeStore) PruneCommits(ctx context.Context, diskID uuid.UUID) (int, error) {
	var pruned int
	err := n.withDiskOp(ctx, diskID, true, false, func(_ *diskEntry, ds *DiskStore) error {
		var pErr error
		pruned, pErr = ds.PruneCommits(ctx)
		return pErr
	})
	if err != nil {
		return 0, err
	}
	return pruned, nil
}

func (n *NodeStore) MergeBranch(ctx context.Context, diskID uuid.UUID, opts MergeOptions) (MergeBranchResult, error) {
	var out MergeBranchResult
	err := n.withDiskOp(ctx, diskID, !opts.DryRun, false, func(_ *diskEntry, ds *DiskStore) error {
		res, mErr := ds.Merge(ctx, opts)
		if mErr != nil {
			return mErr
		}
		out = MergeBranchResult{
			BaseCommitID:   res.BaseCommitID,
			TargetCommitID: res.TargetCommitID,
			SourceCommitID: res.SourceCommitID,
			CommitID:       res.CommitID,
			FastForward:    res.FastForward,
			UpToDate:       res.UpToDate,
			WriterEpoch:    res.WriterEpoch,
			Summary:        res.Summary,
			StrippedCount:  res.StrippedCount,
		}
		if opts.DryRun {
			return nil
		}
		br, brErr := ds.GetBranch(opts.TargetBranch)
		if brErr != nil {
			return brErr
		}
		out.Branch = &br
		if res.CommitID != uuid.Nil {
			cmt, cmtErr := ds.GetCommit(res.CommitID)
			if cmtErr != nil {
				return cmtErr
			}
			out.Commit = &cmt
		}
		return nil
	})
	if err != nil {
		return MergeBranchResult{}, err
	}
	return out, nil
}

func (n *NodeStore) MountBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly, force bool) (MountBranchResult, error) {
	var out MountBranchResult
	err := n.withDiskOp(ctx, diskID, true, true, func(_ *diskEntry, ds *DiskStore) error {
		var mErr error
		out, mErr = ds.MountBranch(ctx, branch, readOnly, force, n.mountLeaseTTL)
		return mErr
	})
	if err != nil {
		return MountBranchResult{}, err
	}
	return out, nil
}

func (n *NodeStore) ReattachBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly bool, expectedEpoch uint64) (MountBranchResult, error) {
	var out MountBranchResult
	err := n.withDiskOp(ctx, diskID, true, true, func(_ *diskEntry, ds *DiskStore) error {
		var rErr error
		out, rErr = ds.ReattachBranch(ctx, branch, readOnly, expectedEpoch, n.mountLeaseTTL)
		return rErr
	})
	if err != nil {
		return MountBranchResult{}, err
	}
	return out, nil
}

func (n *NodeStore) RenewMount(ctx context.Context, diskID uuid.UUID, branch string, mountID uuid.UUID, readOnly bool, epoch uint64) (MountMeta, error) {
	if diskID == uuid.Nil || mountID == uuid.Nil {
		return MountMeta{}, ErrInvalid
	}
	var out MountMeta
	err := n.withDiskOp(ctx, diskID, true, true, func(_ *diskEntry, ds *DiskStore) error {
		var rErr error
		out, rErr = ds.RenewMount(ctx, branch, mountID.String(), readOnly, epoch, n.mountLeaseTTL)
		return rErr
	})
	if err != nil {
		return MountMeta{}, err
	}
	return out, nil
}

func (n *NodeStore) UnmountBranch(ctx context.Context, diskID, mountID uuid.UUID) error {
	if diskID == uuid.Nil || mountID == uuid.Nil {
		return ErrInvalid
	}
	return n.withDiskOp(ctx, diskID, true, true, func(_ *diskEntry, ds *DiskStore) error {
		return ds.Unmount(ctx, mountID.String())
	})
}

func (n *NodeStore) ListMounts(ctx context.Context, diskID uuid.UUID, branch string) ([]MountMeta, error) {
	if branch != "" {
		if err := validateBranchName(branch); err != nil {
			return nil, err
		}
	}
	var out []MountMeta
	err := n.withDiskOp(ctx, diskID, false, false, func(_ *diskEntry, ds *DiskStore) error {
		var lErr error
		out, lErr = ds.ListMounts(branch, n.now())
		return lErr
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (n *NodeStore) EvictMounts(ctx context.Context, diskID uuid.UUID, branch string, mountID uuid.UUID) (EvictMountsResult, error) {
	var out EvictMountsResult
	err := n.withDiskOp(ctx, diskID, true, true, func(_ *diskEntry, ds *DiskStore) error {
		mountIDStr := ""
		if mountID != uuid.Nil {
			mountIDStr = mountID.String()
		}
		var eErr error
		out, eErr = ds.EvictMounts(ctx, branch, mountIDStr)
		return eErr
	})
	if err != nil {
		return EvictMountsResult{}, err
	}
	return out, nil
}

func accumulatePebbleMetrics(dst, src *pebble.Metrics) {
	if src == nil {
		return
	}
	dst.WAL.BytesIn += src.WAL.BytesIn
	dst.WAL.BytesWritten += src.WAL.BytesWritten
	dst.Filter.Hits += src.Filter.Hits
	dst.Filter.Misses += src.Filter.Misses
	dst.Compact.EstimatedDebt += src.Compact.EstimatedDebt
	dst.Compact.NumInProgress += src.Compact.NumInProgress
	dst.Flush.NumInProgress += src.Flush.NumInProgress
	dst.TableIters += src.TableIters
	for i := range dst.Levels {
		dst.Levels[i].Sublevels += src.Levels[i].Sublevels
		dst.Levels[i].TablesCount += src.Levels[i].TablesCount
	}
}

func (n *NodeStore) MetricsSnapshot() NodeMetricsSnapshot {
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return NodeMetricsSnapshot{
			PackSyncErrorsTotal: n.packSyncErrorsTotal.Load(),
		}
	}

	var snap NodeMetricsSnapshot
	entries := n.snapshotDiskEntries()
	for _, entry := range entries {
		entry.mu.Lock()
		if !entry.deleted && entry.store != nil {
			ds := entry.store
			snap.DisksLoaded++
			snap.LogicalBytes += ds.UsedBytes()
			snap.PackPhysicalBytes += ds.PackPhysicalBytes()
			if ds.latchedSyncErr() != nil {
				snap.SyncLatchedDisks++
			}
		}
		entry.mu.Unlock()
	}
	if n.sharedPool != nil {
		snap.SharedPackPhysicalBytes = n.sharedPool.PhysicalBytes()
	}
	if n.inoAlloc != nil {
		snap.Inodes = uint64(n.inoAlloc.LastAllocatedLo()) + uint64(snap.DisksLoaded)
	}
	snap.PackSyncErrorsTotal = n.packSyncErrorsTotal.Load()

	agg := &pebble.Metrics{}
	n.metricsMu.Lock()
	agg.WAL.BytesIn = n.closedWALBytesIn
	agg.WAL.BytesWritten = n.closedWALBytesWritten
	agg.Filter.Hits = n.closedFilterHits
	agg.Filter.Misses = n.closedFilterMisses
	for _, db := range n.openDBs {
		accumulatePebbleMetrics(agg, db.Metrics())
	}
	n.metricsMu.Unlock()

	if n.catalog != nil {
		accumulatePebbleMetrics(agg, n.catalog.Metrics())
	}
	snap.Pebble = agg

	if n.cache != nil {
		snap.BlockCache = n.cache.Metrics()
	}
	return snap
}

func (n *NodeStore) runMaintenanceLoop() {
	var tickCh <-chan time.Time
	var minTTL time.Duration
	if n.diskIdleTTL > 0 {
		minTTL = n.diskIdleTTL
	}
	if n.gcIdleTTL > 0 && (minTTL == 0 || n.gcIdleTTL < minTTL) {
		minTTL = n.gcIdleTTL
	}
	if minTTL > 0 {
		interval := min(max(minTTL/2, 5*time.Millisecond), time.Second)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	for {
		select {
		case <-n.bgCtx.Done():
			return
		case <-tickCh:
			opCtx, cancel := context.WithTimeout(n.bgCtx, defaultMaintOpTimeout)
			n.evictIdleDisks(opCtx)
			n.runAutoIdleGC(opCtx)
			cancel()
		case <-n.maintWake:
			opCtx, cancel := context.WithTimeout(n.bgCtx, defaultMaintOpTimeout)
			n.evictIdleDisks(opCtx)
			cancel()
		}
	}
}

func (n *NodeStore) preScreenDiskForGC(entry *diskEntry) (bool, error) {
	entry.mu.Lock()
	if entry.deleted {
		entry.mu.Unlock()
		return false, ErrNotFound
	}
	switch entry.state {
	case DiskGC:
		entry.mu.Unlock()
		return false, ErrDiskInGC
	case DiskSync:
		entry.mu.Unlock()
		return false, ErrDiskInSync
	}
	nowNano := n.now().UnixNano()
	if entry.inFlightOps > 0 || entry.maxMountExpiresAt > nowNano {
		entry.mu.Unlock()
		return false, ErrDiskMounted
	}

	var (
		usedBytes     uint64
		physicalBytes uint64
		workBytes     uint64
		syncBound     bool
		hasGarbage    bool
		isClosed      bool
	)
	if entry.store != nil {
		usedBytes = entry.store.UsedBytes()
		physicalBytes = entry.store.PackPhysicalBytes()
		workBytes = entry.store.packs.WorkPhysicalBytes()
		syncBound = entry.store.DiskMeta().SyncBound
		hasGarbage = entry.hasGarbage || entry.store.hasGCGarbage()
	} else {
		isClosed = true
		syncBound = entry.syncBound
		catRec, ok := n.lookupCatalogProjection(entry.id)
		if ok {
			usedBytes = catRec.UsedBytes
			physicalBytes = catRec.PackPhysicalBytes
			syncBound = catRec.Meta.SyncBound
			hasGarbage = entry.hasGarbage || catRec.HasGarbage
		} else {
			physicalBytes = sumPackDirBytes(n.packsDir(entry.id))
			hasGarbage = entry.hasGarbage
		}
		if syncBound {
			workBytes = sumWorkPackDirBytes(n.packsDir(entry.id))
		}
	}

	deadBytes := saturatingSub(physicalBytes, usedBytes)
	needsDeadRatio := physicalBytes > 0 && float64(deadBytes) >= n.gcDeadRatioThreshold*float64(physicalBytes)
	if syncBound && workBytes == 0 {
		needsDeadRatio = false
	}
	if !hasGarbage && !needsDeadRatio {
		entry.mutatedSinceGC = false
		if entry.store != nil {
			entry.store.mutatedForGC.Store(false)
		}
		entry.mu.Unlock()
		if isClosed {
			if catRec, ok := n.lookupCatalogProjection(entry.id); ok && catRec.MutatedSinceGC {
				catRec.MutatedSinceGC = false
				n.upsertCatalogProjection(entry.id, catRec)
				_ = n.catalog.Put(entry.id, catRec, false)
			}
		}
		return false, nil
	}
	entry.mu.Unlock()
	return true, nil
}

func (n *NodeStore) RunDiskGC(ctx context.Context, diskID uuid.UUID, force bool) (GCStats, error) {
	if diskID == uuid.Nil {
		return GCStats{}, ErrInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return GCStats{}, err
	}

	n.closeMu.RLock()
	if n.closed.Load() {
		n.closeMu.RUnlock()
		return GCStats{}, ErrClosed
	}
	entry := n.lookupDiskEntry(diskID)
	if entry == nil {
		n.closeMu.RUnlock()
		return GCStats{}, ErrNotFound
	}

	if !force {
		entry.mu.Lock()
		if entry.deleted {
			entry.mu.Unlock()
			n.closeMu.RUnlock()
			return GCStats{}, ErrNotFound
		}
		switch entry.state {
		case DiskGC:
			entry.mu.Unlock()
			n.closeMu.RUnlock()
			return GCStats{}, ErrDiskInGC
		case DiskSync:
			entry.mu.Unlock()
			n.closeMu.RUnlock()
			return GCStats{}, ErrDiskInSync
		}
		nowNano := n.now().UnixNano()
		if entry.inFlightOps > 0 || entry.maxMountExpiresAt > nowNano {
			entry.mu.Unlock()
			n.closeMu.RUnlock()
			return GCStats{}, ErrDiskMounted
		}
		if n.gcIdleTTL > 0 && nowNano-entry.idleSinceNano < n.gcIdleTTL.Nanoseconds() {
			entry.mu.Unlock()
			n.closeMu.RUnlock()
			return GCStats{Skipped: true}, nil
		}
		entry.mu.Unlock()

		needsGC, preErr := n.preScreenDiskForGC(entry)
		if preErr != nil {
			n.closeMu.RUnlock()
			return GCStats{}, preErr
		}
		if !needsGC {
			n.closeMu.RUnlock()
			return GCStats{Skipped: true}, nil
		}
	}

	entry.mu.Lock()
	wasClosed := entry.state == DiskClosed
	entry.mu.Unlock()
	n.closeMu.RUnlock()

	handle, err := n.EnterDiskGC(ctx, diskID)
	if err != nil {
		return GCStats{}, err
	}

	ds := handle.DiskStore()
	mode := gcModeFull
	if ds.DiskMeta().SyncBound {
		mode = gcModeWorkOnly
	}
	stats, gcErr := ds.runExclusiveGC(ctx, n.gcSparsePackLiveRatio, mode)
	if gcErr == nil {
		entry.mu.Lock()
		entry.hasGarbage = false
		entry.mutatedSinceGC = false
		entry.packPhysicalBytes = ds.PackPhysicalBytes()
		entry.mu.Unlock()
		if !wasClosed {
			n.pushCatalogSnapshotBestEffort(entry, ds, false)
		}
	}
	finishErr := handle.Finish(context.Background(), wasClosed)
	return stats, errors.Join(gcErr, finishErr)
}

func (n *NodeStore) runAutoIdleGC(ctx context.Context) {
	if n.gcIdleTTL <= 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	entries := n.snapshotDiskEntries()
	nowNano := n.now().UnixNano()
	ttlNano := n.gcIdleTTL.Nanoseconds()

	for _, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		entry.mu.Lock()
		eligible := false
		if !entry.deleted {
			if entry.state == DiskActive && entry.inFlightOps == 0 && entry.maxMountExpiresAt <= nowNano {
				entry.state = DiskIdle
				entry.idleSinceNano = max(entry.idleSinceNano, entry.maxMountExpiresAt)
				n.openIdleCount.Add(1)
			}
			if (entry.state == DiskClosed || entry.state == DiskIdle) && entry.inFlightOps == 0 && entry.maxMountExpiresAt <= nowNano {
				mutated := entry.mutatedSinceGC || entry.hasGarbage || (entry.store != nil && (entry.store.mutatedForGC.Load() || entry.store.hasGCGarbage()))
				if mutated && nowNano-entry.idleSinceNano >= ttlNano {
					eligible = true
				}
			}
		}
		entry.mu.Unlock()
		if !eligible {
			continue
		}
		if _, err := n.RunDiskGC(ctx, entry.id, false); err != nil &&
			!errors.Is(err, ErrDiskMounted) &&
			!errors.Is(err, ErrDiskInGC) &&
			!errors.Is(err, ErrDiskInSync) &&
			!errors.Is(err, ErrNotFound) &&
			!errors.Is(err, ErrClosed) {
			n.logger.Warn("auto idle gc failed",
				"disk_id", entry.id.String(),
				"error", err,
			)
		}
	}
}

type idleEvictCandidate struct {
	entry         *diskEntry
	idleSinceNano int64
}

func (n *NodeStore) evictIdleDisks(ctx context.Context) int {
	if n.diskIdleTTL <= 0 && n.maxOpenIdleDisks <= 0 {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}

	entries := n.snapshotDiskEntries()
	nowNano := n.now().UnixNano()
	ttlNano := n.diskIdleTTL.Nanoseconds()

	var candidates []idleEvictCandidate
	for _, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		entry.mu.Lock()
		if !entry.deleted && entry.store != nil {
			if entry.state == DiskActive && entry.inFlightOps == 0 && entry.maxMountExpiresAt <= nowNano {
				entry.state = DiskIdle
				entry.idleSinceNano = max(entry.idleSinceNano, entry.maxMountExpiresAt)
				n.openIdleCount.Add(1)
			}
			if entry.state == DiskIdle {
				candidates = append(candidates, idleEvictCandidate{
					entry:         entry,
					idleSinceNano: entry.idleSinceNano,
				})
			}
		}
		entry.mu.Unlock()
	}

	evicted := 0
	var remaining []idleEvictCandidate
	for _, c := range candidates {
		if ctx.Err() != nil {
			break
		}
		if n.diskIdleTTL > 0 && nowNano-c.idleSinceNano >= ttlNano {
			if n.tryEvictIdleDisk(c.entry, true) {
				evicted++
				continue
			}
		}
		remaining = append(remaining, c)
	}

	if n.maxOpenIdleDisks > 0 && len(remaining) > n.maxOpenIdleDisks {
		slices.SortFunc(remaining, func(a, b idleEvictCandidate) int {
			if a.idleSinceNano != b.idleSinceNano {
				if a.idleSinceNano < b.idleSinceNano {
					return -1
				}
				return 1
			}
			return bytes.Compare(a.entry.id[:], b.entry.id[:])
		})
		excess := len(remaining) - n.maxOpenIdleDisks
		for i := range excess {
			if ctx.Err() != nil {
				break
			}
			if n.tryEvictIdleDisk(remaining[i].entry, false) {
				evicted++
			}
		}
	}
	return evicted
}

func (n *NodeStore) tryEvictIdleDisk(entry *diskEntry, checkTTL bool) bool {
	n.closeMu.RLock()
	defer n.closeMu.RUnlock()
	if n.closed.Load() {
		return false
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()

	if entry.deleted || entry.store == nil || entry.state != DiskIdle || entry.inFlightOps > 0 {
		return false
	}

	nowNano := n.now().UnixNano()
	if checkTTL && nowNano-entry.idleSinceNano < n.diskIdleTTL.Nanoseconds() {
		return false
	}

	mounted, err := hasActiveMountOnReader(entry.store.db, entry.store.keys, "", nowNano, activeMountAny)
	if err != nil || mounted {
		if mounted {
			n.refreshMountLeaseLocked(entry, entry.store)
			entry.state = DiskActive
			n.openIdleCount.Add(-1)
		}
		return false
	}

	n.openIdleCount.Add(-1)
	if closeErr := n.closeDiskLocked(entry); closeErr != nil {
		n.logger.Warn("node idle eviction disk close failed",
			"op", "evict_idle_disk",
			"disk_id", entry.id.String(),
			"error", closeErr,
		)
	}
	n.idleEvictions.Add(1)
	return true
}
