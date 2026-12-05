package storage

import (
	"context"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
)

func parseRequiredUUID(raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, disk.ErrInvalid
	}
	return id, nil
}

func parseOptionalUUID(raw *string) (uuid.UUID, error) {
	if raw == nil || *raw == "" {
		return uuid.Nil, nil
	}
	return parseRequiredUUID(*raw)
}

func formatOptionalUUID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

func toProtoTimeFromNano(ns int64) *timestamppb.Timestamp {
	return timestamppb.New(time.Unix(0, ns).UTC().Truncate(time.Microsecond))
}

func toProtoAttribute(inode disk.Inode) *storagev1.InodeAttribute {
	size := inode.Size
	fileType := inode.Mode & disk.ModeTypeMask
	if fileType == disk.ModeDir && size == 0 {
		size = disk.DefaultDirSize
	}
	var blocks uint64
	switch fileType {
	case disk.ModeDir, disk.ModeRegular, disk.ModeSymlink:
		blocks = (size + 511) / 512
	}
	var rdev uint32
	if fileType == disk.ModeChar || fileType == disk.ModeBlock {
		rdev = inode.Rdev
	}
	return &storagev1.InodeAttribute{
		Mode:    inode.Mode,
		Size:    size,
		Nlink:   inode.Nlink,
		Uid:     inode.UID,
		Gid:     inode.GID,
		Rdev:    rdev,
		Blksize: disk.DefaultBlockSize,
		Blocks:  blocks,
		Atime:   timestamppb.New(time.Unix(0, inode.Atime).UTC()),
		Mtime:   timestamppb.New(time.Unix(0, inode.Mtime).UTC()),
		Ctime:   timestamppb.New(time.Unix(0, inode.Ctime).UTC()),
		Flags:   inode.Flags &^ disk.InodeFlagEverLinked,
	}
}

func toProtoInode(inode disk.Inode) *storagev1.Inode {
	return &storagev1.Inode{
		Ino:        inode.Ino,
		Generation: inode.Generation,
		Attr:       toProtoAttribute(inode),
	}
}

func toProtoDiskKind(k disk.DiskKind) storagev1.DiskKind {
	switch k {
	case disk.KindRootFS:
		return storagev1.DiskKind_DISK_KIND_ROOTFS
	default:
		return storagev1.DiskKind_DISK_KIND_WORKSPACE
	}
}

func toEngineDiskKind(k storagev1.DiskKind) (disk.DiskKind, error) {
	switch k {
	case storagev1.DiskKind_DISK_KIND_UNSPECIFIED, storagev1.DiskKind_DISK_KIND_WORKSPACE:
		return disk.KindWorkspace, nil
	case storagev1.DiskKind_DISK_KIND_ROOTFS:
		return disk.KindRootFS, nil
	default:
		return disk.KindWorkspace, disk.ErrInvalid
	}
}

func toProtoDisk(d disk.DiskInfo) *storagev1.Disk {
	return &storagev1.Disk{
		DiskId:           d.DiskID,
		Name:             d.Name,
		DefaultBranch:    d.DefaultBranch,
		MaxBytes:         d.MaxBytes,
		UsedBytes:        d.UsedBytes,
		CreatedAt:        toProtoTimeFromNano(d.CreatedAt),
		UpdatedAt:        toProtoTimeFromNano(d.UpdatedAt),
		SyncBound:        d.SyncBound,
		Kind:             toProtoDiskKind(d.Kind),
		VirtualSizeBytes: d.VirtualSizeBytes,
		UsedInodes:       d.UsedInodes,
		MaxInodes:        d.MaxInodes,
	}
}

func toProtoBranch(diskID uuid.UUID, b disk.BranchMeta) *storagev1.Branch {
	return &storagev1.Branch{
		DiskId:       diskID.String(),
		Name:         b.Name,
		HeadCommitId: formatOptionalUUID(b.HeadCommitID),
		WriterEpoch:  b.WriterEpoch,
		CreatedAt:    toProtoTimeFromNano(b.CreatedAt),
		UpdatedAt:    toProtoTimeFromNano(b.UpdatedAt),
	}
}

func toProtoCommitKind(kind disk.CommitKind) storagev1.CommitKind {
	switch kind {
	case disk.CommitKindInit:
		return storagev1.CommitKind_COMMIT_KIND_INIT
	case disk.CommitKindManual:
		return storagev1.CommitKind_COMMIT_KIND_MANUAL
	case disk.CommitKindMerge:
		return storagev1.CommitKind_COMMIT_KIND_MERGE
	default:
		return storagev1.CommitKind_COMMIT_KIND_UNSPECIFIED
	}
}

func toEngineCommitKind(kind storagev1.CommitKind) (disk.CommitKind, error) {
	switch kind {
	case storagev1.CommitKind_COMMIT_KIND_UNSPECIFIED:
		return disk.CommitKindUnspecified, nil
	case storagev1.CommitKind_COMMIT_KIND_INIT:
		return disk.CommitKindInit, nil
	case storagev1.CommitKind_COMMIT_KIND_MANUAL:
		return disk.CommitKindManual, nil
	case storagev1.CommitKind_COMMIT_KIND_MERGE:
		return disk.CommitKindMerge, nil
	default:
		return disk.CommitKindUnspecified, disk.ErrInvalid
	}
}

func toProtoCommit(diskID uuid.UUID, c disk.CommitMeta) *storagev1.Commit {
	return &storagev1.Commit{
		DiskId:        diskID.String(),
		CommitId:      formatOptionalUUID(c.ID),
		ParentId:      formatOptionalUUID(c.ParentID),
		MergeParentId: formatOptionalUUID(c.MergeParentID),
		Kind:          toProtoCommitKind(c.Kind),
		Message:       c.Message,
		CreatedAt:     toProtoTimeFromNano(c.CreatedAt),
	}
}

func toProtoMountLease(m disk.MountMeta) *storagev1.MountLease {
	return &storagev1.MountLease{
		MountId:   m.ID,
		Branch:    m.BranchName,
		ReadOnly:  m.ReadOnly,
		Epoch:     m.WriterEpoch,
		MountedAt: toProtoTimeFromNano(m.MountedAt),
		ExpiresAt: toProtoTimeFromNano(m.ExpiresAt),
	}
}

func (s *Server) CreateDisk(ctx context.Context, req *connect.Request[storagev1.CreateDiskRequest]) (*connect.Response[storagev1.CreateDiskResponse], error) {
	kind, err := toEngineDiskKind(req.Msg.Kind)
	if err != nil {
		return nil, toConnectError(err)
	}
	diskInfo, err := s.node.CreateDiskWithOptions(ctx, disk.CreateDiskOptions{
		Name:             req.Msg.Name,
		MaxBytes:         req.Msg.MaxBytes,
		Kind:             kind,
		VirtualSizeBytes: req.Msg.VirtualSizeBytes,
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.CreateDiskResponse{
		Disk: toProtoDisk(diskInfo),
	}), nil
}

func (s *Server) GetDisk(ctx context.Context, req *connect.Request[storagev1.GetDiskRequest]) (*connect.Response[storagev1.GetDiskResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	diskInfo, err := s.node.GetDisk(ctx, diskID)
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.GetDiskResponse{
		Disk: toProtoDisk(diskInfo),
	}), nil
}

func (s *Server) ListDisks(ctx context.Context, req *connect.Request[storagev1.ListDisksRequest]) (*connect.Response[storagev1.ListDisksResponse], error) {
	page, err := s.node.ListDisks(ctx, disk.ListDisksQuery{
		PageSize:  req.Msg.PageSize,
		PageToken: req.Msg.PageToken,
	})
	if err != nil {
		return nil, toConnectError(err)
	}
	disks := make([]*storagev1.Disk, 0, len(page.Disks))
	for _, d := range page.Disks {
		disks = append(disks, toProtoDisk(d))
	}
	return connect.NewResponse(&storagev1.ListDisksResponse{
		Disks:         disks,
		NextPageToken: page.NextPageToken,
	}), nil
}

func (s *Server) UpdateDisk(ctx context.Context, req *connect.Request[storagev1.UpdateDiskRequest]) (*connect.Response[storagev1.UpdateDiskResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	diskInfo, err := s.node.UpdateDisk(ctx, diskID, req.Msg.Name, req.Msg.MaxBytes)
	if err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.UpdateDiskResponse{
		Disk: toProtoDisk(diskInfo),
	}), nil
}

func (s *Server) DeleteDisk(ctx context.Context, req *connect.Request[storagev1.DeleteDiskRequest]) (*connect.Response[storagev1.DeleteDiskResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	if err = s.node.DeleteDisk(ctx, diskID); err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.DeleteDiskResponse{}), nil
}

func (s *Server) MountBranch(ctx context.Context, req *connect.Request[storagev1.MountBranchRequest]) (*connect.Response[storagev1.MountBranchResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	res, err := s.node.MountBranch(ctx, diskID, req.Msg.Branch, req.Msg.ReadOnly, req.Msg.Force)
	if err != nil {
		return nil, toConnectError(err)
	}
	var rootInode *storagev1.Inode
	if res.RootInode.Ino != 0 {
		rootInode = toProtoInode(res.RootInode)
	}
	return connect.NewResponse(&storagev1.MountBranchResponse{
		Epoch:               res.Mount.WriterEpoch,
		RootInode:           rootInode,
		EntryTimeoutSeconds: s.entryTimeoutForMode(res.RootInode.Mode),
		AttrTimeoutSeconds:  s.attrTimeoutSeconds(),
		MountId:             res.Mount.ID,
		LeaseTtlSeconds:     s.leaseTTLSeconds(),
	}), nil
}

func (s *Server) RenewMount(ctx context.Context, req *connect.Request[storagev1.RenewMountRequest]) (*connect.Response[storagev1.RenewMountResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	mountID, err := parseRequiredUUID(req.Msg.MountId)
	if err != nil {
		return nil, toConnectError(err)
	}
	if _, err = s.node.RenewMount(ctx, diskID, req.Msg.Branch, mountID, req.Msg.ReadOnly, req.Msg.Epoch); err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.RenewMountResponse{
		LeaseTtlSeconds: s.leaseTTLSeconds(),
	}), nil
}

func (s *Server) UnmountBranch(ctx context.Context, req *connect.Request[storagev1.UnmountBranchRequest]) (*connect.Response[storagev1.UnmountBranchResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	mountID, err := parseRequiredUUID(req.Msg.MountId)
	if err != nil {
		return nil, toConnectError(err)
	}
	if err = s.node.UnmountBranch(ctx, diskID, mountID); err != nil {
		return nil, toConnectError(err)
	}
	return connect.NewResponse(&storagev1.UnmountBranchResponse{}), nil
}

func (s *Server) ListMounts(ctx context.Context, req *connect.Request[storagev1.ListMountsRequest]) (*connect.Response[storagev1.ListMountsResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	leases, err := s.node.ListMounts(ctx, diskID, req.Msg.Branch)
	if err != nil {
		return nil, toConnectError(err)
	}
	mounts := make([]*storagev1.MountLease, 0, len(leases))
	for _, lease := range leases {
		mounts = append(mounts, toProtoMountLease(lease))
	}
	return connect.NewResponse(&storagev1.ListMountsResponse{
		Mounts: mounts,
	}), nil
}

func (s *Server) EvictMounts(ctx context.Context, req *connect.Request[storagev1.EvictMountsRequest]) (*connect.Response[storagev1.EvictMountsResponse], error) {
	diskID, err := parseRequiredUUID(req.Msg.DiskId)
	if err != nil {
		return nil, toConnectError(err)
	}
	mountID, err := parseOptionalUUID(req.Msg.MountId)
	if err != nil {
		return nil, toConnectError(err)
	}
	res, err := s.node.EvictMounts(ctx, diskID, req.Msg.Branch, mountID)
	if err != nil {
		return nil, toConnectError(err)
	}
	updatedBranches := make([]*storagev1.Branch, 0, len(res.UpdatedBranches))
	for _, br := range res.UpdatedBranches {
		updatedBranches = append(updatedBranches, toProtoBranch(diskID, br))
	}
	return connect.NewResponse(&storagev1.EvictMountsResponse{
		EvictedCount:    res.EvictedCount,
		UpdatedBranches: updatedBranches,
	}), nil
}
