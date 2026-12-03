package syncer

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

var (
	ErrObjectNotFound                 = errors.New("syncer: object not found")
	ErrPreconditionFailed             = errors.New("syncer: conditional write precondition failed")
	ErrPermanentObjectDeleteForbidden = errors.New("syncer: delete forbidden on permanent object")
	ErrGCLockHeld                     = errors.New("syncer: gc lock held by another node")
	ErrGCLockTimeout                  = errors.New("syncer: gc lock local hold deadline exceeded")
	ErrBranchConflict                 = errors.New("syncer: branch reconciliation conflict")
	ErrDiskMetaMismatch               = errors.New("syncer: disk kind or virtual size mismatch with remote manifest")
	ErrInvalid                        = errors.New("syncer: invalid argument")
)

type ObjectMeta struct {
	Key          string
	ETag         string
	Size         int64
	LastModified time.Time
	ServerDate   time.Time
}

type PutOptions struct {
	IfNoneMatch string
	IfMatch     string
	ContentType string
}

type ObjectStore interface {
	GetObject(ctx context.Context, key string) ([]byte, ObjectMeta, error)
	HeadObject(ctx context.Context, key string) (ObjectMeta, error)
	PutObject(ctx context.Context, key string, body []byte, opts PutOptions) (ObjectMeta, error)
	DeleteObject(ctx context.Context, key string) error
	ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, time.Time, error)
}

type PeerCoordinator interface {
	NotifyGlobalGCStarting(ctx context.Context, diskID uuid.UUID, holderNodeID string) error
}

func ClassifyConditionalWriteError(statusCode int, errorCode string) error {
	if statusCode == 412 {
		return ErrPreconditionFailed
	}
	if statusCode == 409 && (errorCode == "" || errorCode == "ConditionalRequestConflict") {
		return ErrPreconditionFailed
	}
	return nil
}

func DiskPrefix(diskID uuid.UUID) string {
	return "disks/" + diskID.String() + "/"
}

func ManifestKey(diskID uuid.UUID) string {
	return DiskPrefix(diskID) + "manifest.json"
}

func GCLockKey(diskID uuid.UUID) string {
	return DiskPrefix(diskID) + "gc.lock"
}

func PackObjectKey(diskID, packID uuid.UUID) string {
	return DiskPrefix(diskID) + "packs/" + packID.String() + ".pack"
}

func SSTObjectKey(diskID, sstID uuid.UUID) string {
	return DiskPrefix(diskID) + "ssts/" + sstID.String() + ".sst"
}

func IsPermanentKey(key string) bool {
	return strings.HasSuffix(key, "/manifest.json") || strings.HasSuffix(key, "/gc.lock")
}

func IsDataObjectKey(diskID uuid.UUID, key string) bool {
	prefix := DiskPrefix(diskID)
	return strings.HasPrefix(key, prefix+"packs/") || strings.HasPrefix(key, prefix+"ssts/")
}
