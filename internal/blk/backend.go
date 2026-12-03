package blk

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/disk"
)

type BlockBackend interface {
	ReadBlock(ctx context.Context, offset uint64, dst []byte) (int, error)
	WriteBlock(ctx context.Context, offset uint64, data []byte) (int, error)
	DiscardBlock(ctx context.Context, offset, length uint64) error
	WriteZeroesBlock(ctx context.Context, offset, length uint64) error
	FlushBlock(ctx context.Context) error
	VirtualSizeBytes() uint64
}

type LeaseClient interface {
	GetDisk(ctx context.Context, diskID uuid.UUID) (disk.DiskInfo, error)
	MountBranch(ctx context.Context, diskID uuid.UUID, branch string, readOnly, force bool) (disk.MountBranchResult, error)
	RenewMount(ctx context.Context, diskID uuid.UUID, branch string, mountID uuid.UUID, readOnly bool, epoch uint64) (disk.MountMeta, error)
	UnmountBranch(ctx context.Context, diskID, mountID uuid.UUID) error
	MountLeaseTTL() time.Duration
}

type BackendFactory func(diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) BlockBackend

var (
	_ LeaseClient  = (*disk.NodeStore)(nil)
	_ BlockBackend = (*NodeBackend)(nil)
)

type NodeBackend struct {
	node             *disk.NodeStore
	diskID           uuid.UUID
	branch           string
	virtualSizeBytes uint64
	readOnly         bool
	epoch            uint64
}

func NewNodeBackend(node *disk.NodeStore, diskID uuid.UUID, branch string, virtualSizeBytes uint64, readOnly bool, epoch uint64) *NodeBackend {
	if node == nil {
		return nil
	}
	if branch == "" {
		branch = disk.DefaultBranchName
	}
	return &NodeBackend{
		node:             node,
		diskID:           diskID,
		branch:           branch,
		virtualSizeBytes: virtualSizeBytes,
		readOnly:         readOnly,
		epoch:            epoch,
	}
}

func (b *NodeBackend) withEpoch(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.epoch != 0 {
		return disk.WithWriterEpoch(ctx, b.epoch)
	}
	return ctx
}

func (b *NodeBackend) VirtualSizeBytes() uint64 {
	if b == nil {
		return 0
	}
	return b.virtualSizeBytes
}

func (b *NodeBackend) ReadBlock(ctx context.Context, offset uint64, dst []byte) (int, error) {
	if b == nil || b.node == nil {
		return 0, disk.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return b.node.ReadBlock(ctx, b.diskID, b.branch, offset, dst)
}

func (b *NodeBackend) WriteBlock(ctx context.Context, offset uint64, data []byte) (int, error) {
	if b == nil || b.node == nil {
		return 0, disk.ErrClosed
	}
	if b.readOnly {
		return 0, ErrReadOnly
	}
	return b.node.WriteBlock(b.withEpoch(ctx), b.diskID, b.branch, offset, data)
}

func (b *NodeBackend) DiscardBlock(ctx context.Context, offset, length uint64) error {
	if b == nil || b.node == nil {
		return disk.ErrClosed
	}
	if b.readOnly {
		return ErrReadOnly
	}
	return b.node.DiscardBlock(b.withEpoch(ctx), b.diskID, b.branch, offset, length)
}

func (b *NodeBackend) WriteZeroesBlock(ctx context.Context, offset, length uint64) error {
	if b == nil || b.node == nil {
		return disk.ErrClosed
	}
	if b.readOnly {
		return ErrReadOnly
	}
	return b.node.WriteZeroesBlock(b.withEpoch(ctx), b.diskID, b.branch, offset, length)
}

func (b *NodeBackend) FlushBlock(ctx context.Context) error {
	if b == nil || b.node == nil {
		return disk.ErrClosed
	}
	if b.readOnly {
		return nil
	}
	return b.node.FlushBlock(b.withEpoch(ctx), b.diskID, b.branch)
}
