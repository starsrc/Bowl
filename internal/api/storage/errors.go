package storage

import (
	"context"
	"errors"
	"log/slog"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
)

const ErrorDomain = "bowl.storage"

type errorMapping struct {
	sentinel        error
	code            codes.Code
	reason          string
	sanitizeMessage bool
}

var errorMappings = []errorMapping{
	{sentinel: ErrSyncNotConfigured, code: codes.FailedPrecondition, reason: "ESYNCUNCONFIGURED"},
	{sentinel: ErrDiskNotSyncBound, code: codes.FailedPrecondition, reason: "ENOTSYNCBOUND"},
	{sentinel: syncer.ErrGCLockHeld, code: codes.Aborted, reason: "EGCLOCKED", sanitizeMessage: true},
	{sentinel: syncer.ErrGCLockTimeout, code: codes.DeadlineExceeded, reason: "EGCTIMEOUT", sanitizeMessage: true},
	{sentinel: syncer.ErrObjectNotFound, code: codes.NotFound, reason: "ENOENT", sanitizeMessage: true},
	{sentinel: syncer.ErrPreconditionFailed, code: codes.Aborted, reason: "EBUSY", sanitizeMessage: true},
	{sentinel: syncer.ErrPermanentObjectDeleteForbidden, code: codes.PermissionDenied, reason: "EPERM", sanitizeMessage: true},
	{sentinel: syncer.ErrDiskMetaMismatch, code: codes.FailedPrecondition, reason: "EDISKKIND"},
	{sentinel: syncer.ErrInvalid, code: codes.InvalidArgument, reason: "EINVAL", sanitizeMessage: true},
	{sentinel: disk.ErrDiskKindMismatch, code: codes.FailedPrecondition, reason: "EDISKKIND"},
	{sentinel: disk.ErrQuotaShrinkBelowUsed, code: codes.FailedPrecondition, reason: "EINVAL"},
	{sentinel: disk.ErrStaleEpoch, code: codes.FailedPrecondition, reason: "EBUSY"},
	{sentinel: disk.ErrDirtyWorkLayer, code: codes.FailedPrecondition, reason: "EDIRTY"},
	{sentinel: disk.ErrDefaultBranch, code: codes.FailedPrecondition, reason: "EPERM"},
	{sentinel: disk.ErrSyncBoundDisk, code: codes.FailedPrecondition, reason: "EPERM"},
	{sentinel: disk.ErrCommitInUse, code: codes.FailedPrecondition, reason: "EBUSY"},
	{sentinel: disk.ErrAmbiguousLCA, code: codes.FailedPrecondition, reason: "EINVAL"},
	{sentinel: disk.ErrDiskMounted, code: codes.Aborted, reason: "EBUSY"},
	{sentinel: disk.ErrDiskInGC, code: codes.Aborted, reason: "EBUSY"},
	{sentinel: disk.ErrDiskInSync, code: codes.Aborted, reason: "EBUSY"},
	{sentinel: disk.ErrNotFound, code: codes.NotFound, reason: "ENOENT"},
	{sentinel: disk.ErrNoData, code: codes.NotFound, reason: "ENODATA"},
	{sentinel: disk.ErrExist, code: codes.AlreadyExists, reason: "EEXIST"},
	{sentinel: disk.ErrPerm, code: codes.PermissionDenied, reason: "EPERM"},
	{sentinel: disk.ErrNotDir, code: codes.FailedPrecondition, reason: "ENOTDIR"},
	{sentinel: disk.ErrIsDir, code: codes.FailedPrecondition, reason: "EISDIR"},
	{sentinel: disk.ErrNotEmpty, code: codes.FailedPrecondition, reason: "ENOTEMPTY"},
	{sentinel: disk.ErrNoSpace, code: codes.ResourceExhausted, reason: "ENOSPC"},
	{sentinel: disk.ErrInodeExhausted, code: codes.ResourceExhausted, reason: "ENOSPC"},
	{sentinel: disk.ErrTooManyLinks, code: codes.ResourceExhausted, reason: "EMLINK"},
	{sentinel: disk.ErrTooManyOpenDisks, code: codes.ResourceExhausted, reason: "EMFILE"},
	{sentinel: disk.ErrFileTooLarge, code: codes.InvalidArgument, reason: "EFBIG"},
	{sentinel: disk.ErrNameTooLong, code: codes.InvalidArgument, reason: "ENAMETOOLONG"},
	{sentinel: disk.ErrNotSupported, code: codes.Unimplemented, reason: "EOPNOTSUPP"},
	{sentinel: disk.ErrInvalid, code: codes.InvalidArgument, reason: "EINVAL"},
	{sentinel: disk.ErrInvalidKey, code: codes.InvalidArgument, reason: "EINVAL"},
	{sentinel: disk.ErrInvalidValue, code: codes.InvalidArgument, reason: "EINVAL"},
	{sentinel: disk.ErrClosed, code: codes.Internal, reason: "EIO"},
}

func grpcCodeToConnectCode(c codes.Code) connect.Code {
	switch c {
	case codes.Canceled:
		return connect.CodeCanceled
	case codes.Unknown:
		return connect.CodeUnknown
	case codes.InvalidArgument:
		return connect.CodeInvalidArgument
	case codes.DeadlineExceeded:
		return connect.CodeDeadlineExceeded
	case codes.NotFound:
		return connect.CodeNotFound
	case codes.AlreadyExists:
		return connect.CodeAlreadyExists
	case codes.PermissionDenied:
		return connect.CodePermissionDenied
	case codes.ResourceExhausted:
		return connect.CodeResourceExhausted
	case codes.FailedPrecondition:
		return connect.CodeFailedPrecondition
	case codes.Aborted:
		return connect.CodeAborted
	case codes.OutOfRange:
		return connect.CodeOutOfRange
	case codes.Unimplemented:
		return connect.CodeUnimplemented
	case codes.Internal:
		return connect.CodeInternal
	case codes.Unavailable:
		return connect.CodeUnavailable
	case codes.DataLoss:
		return connect.CodeDataLoss
	case codes.Unauthenticated:
		return connect.CodeUnauthenticated
	default:
		return connect.CodeUnknown
	}
}

func ToStatus(err error) *status.Status {
	if err == nil {
		return nil
	}

	if conflictErr, ok := errors.AsType[*disk.ErrMergeConflict](err); ok {
		st := status.New(codes.Aborted, conflictErr.Error())
		stWithDetails, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "ECONFLICT",
			Domain: ErrorDomain,
		})
		if detailErr == nil {
			return stWithDetails
		}
		return st
	}

	if syncConflictErr, ok := errors.AsType[*syncer.SyncConflictError](err); ok {
		st := status.New(codes.Aborted, syncConflictErr.Error())
		stWithDetails, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "ECONFLICT",
			Domain: ErrorDomain,
		})
		if detailErr == nil {
			return stWithDetails
		}
		return st
	}

	for _, m := range errorMappings {
		if !errors.Is(err, m.sentinel) {
			continue
		}
		msg := err.Error()
		if m.sanitizeMessage {
			msg = m.sentinel.Error()
		}
		st := status.New(m.code, msg)
		stWithDetails, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: m.reason,
			Domain: ErrorDomain,
		})
		if detailErr == nil {
			return stWithDetails
		}
		return st
	}

	if s, ok := status.FromError(err); ok {
		return s
	}
	if storageValErr, ok := errors.AsType[*ValidationError](err); ok {
		return buildInvalidArgumentStatus(err.Error(), storageValErr.Reason(), storageValErr.Domain())
	}
	if protoValErr, ok := errors.AsType[*protovalidate.ValidationError](err); ok {
		reason, domain := translateValidation(protoValErr, ErrorDomain)
		return buildInvalidArgumentStatus(err.Error(), reason, domain)
	}
	if errors.Is(err, context.Canceled) {
		return status.New(codes.Canceled, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.New(codes.DeadlineExceeded, err.Error())
	}
	return status.New(codes.Unknown, err.Error())
}

func statusToConnectError(st *status.Status) error {
	return StatusToConnectError(st)
}

func StatusToConnectError(st *status.Status) error {
	if st == nil || st.Code() == codes.OK {
		return nil
	}

	code := grpcCodeToConnectCode(st.Code())
	connectErr := connect.NewError(code, errors.New(st.Message()))

	if stProto := st.Proto(); stProto != nil {
		for _, anyDetail := range stProto.GetDetails() {
			if anyDetail == nil {
				continue
			}
			detail, err := connect.NewErrorDetail(anyDetail)
			if err != nil {
				continue
			}
			connectErr.AddDetail(detail)
		}
	}

	return connectErr
}

func toConnectError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return connect.NewError(connect.CodeCanceled, err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	}
	if conflictErr, ok := errors.AsType[*disk.ErrMergeConflict](err); ok {
		connectErr := connect.NewError(connect.CodeAborted, conflictErr)
		if infoDetail, detailErr := connect.NewErrorDetail(&errdetails.ErrorInfo{
			Reason: "ECONFLICT",
			Domain: ErrorDomain,
		}); detailErr == nil {
			connectErr.AddDetail(infoDetail)
		}
		if reportDetail, detailErr := connect.NewErrorDetail(toProtoMergeConflictReport(&conflictErr.Report)); detailErr == nil {
			connectErr.AddDetail(reportDetail)
		}
		return connectErr
	}
	if syncConflictErr, ok := errors.AsType[*syncer.SyncConflictError](err); ok {
		connectErr := connect.NewError(connect.CodeAborted, syncConflictErr)
		if infoDetail, detailErr := connect.NewErrorDetail(&errdetails.ErrorInfo{
			Reason: "ECONFLICT",
			Domain: ErrorDomain,
		}); detailErr == nil {
			connectErr.AddDetail(infoDetail)
		}
		if reportDetail, detailErr := connect.NewErrorDetail(toProtoSyncConflictReport(syncConflictErr.Conflicts)); detailErr == nil {
			connectErr.AddDetail(reportDetail)
		}
		return connectErr
	}
	return StatusToConnectError(ToStatus(err))
}

func isMappedServerError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if _, ok := errors.AsType[*disk.ErrMergeConflict](err); ok {
		return true
	}
	if _, ok := errors.AsType[*syncer.SyncConflictError](err); ok {
		return true
	}
	for _, m := range errorMappings {
		if errors.Is(err, m.sentinel) {
			return true
		}
	}
	if _, ok := errors.AsType[*ValidationError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*protovalidate.ValidationError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*connect.Error](err); ok {
		return true
	}
	if _, ok := status.FromError(err); ok {
		return true
	}
	return false
}

func toSyncConnectError(logger *slog.Logger, op string, err error) error {
	if err == nil {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	if errors.Is(err, context.Canceled) {
		logger.Warn("sync storage operation canceled", "op", op, "error", err)
		return connect.NewError(connect.CodeCanceled, context.Canceled)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		logger.Warn("sync storage operation deadline exceeded", "op", op, "error", err)
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
	if isMappedServerError(err) {
		return toConnectError(err)
	}
	logger.Error("sync storage backend error", "op", op, "error", err)
	connectErr := connect.NewError(connect.CodeUnavailable, errors.New("remote object store unavailable"))
	if infoDetail, detailErr := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Reason: "EUNAVAILABLE",
		Domain: ErrorDomain,
	}); detailErr == nil {
		connectErr.AddDetail(infoDetail)
	}
	return connectErr
}

func ToConnectError(err error) error {
	return toConnectError(err)
}

func extractErrorInfoFromStatus(st *status.Status) *errdetails.ErrorInfo {
	if st == nil || st.Code() == codes.OK {
		return nil
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info
		}
	}
	if stProto := st.Proto(); stProto != nil {
		for _, anyDetail := range stProto.GetDetails() {
			if anyDetail == nil {
				continue
			}
			msg, unmarshalErr := anyDetail.UnmarshalNew()
			if unmarshalErr != nil {
				continue
			}
			if info, ok := msg.(*errdetails.ErrorInfo); ok {
				return info
			}
		}
	}
	return nil
}

func ExtractErrorInfo(err error) *errdetails.ErrorInfo {
	if err == nil {
		return nil
	}

	if connectErr, ok := errors.AsType[*connect.Error](err); ok {
		for _, detail := range connectErr.Details() {
			msg, valErr := detail.Value()
			if valErr != nil {
				continue
			}
			if info, infoOK := msg.(*errdetails.ErrorInfo); infoOK {
				return info
			}
		}
	}

	for curr := err; curr != nil; curr = errors.Unwrap(curr) {
		if st, ok := status.FromError(curr); ok {
			if info := extractErrorInfoFromStatus(st); info != nil {
				return info
			}
		}
	}

	if se, ok := errors.AsType[interface {
		error
		GRPCStatus() *status.Status
	}](err); ok {
		if info := extractErrorInfoFromStatus(se.GRPCStatus()); info != nil {
			return info
		}
	}

	return nil
}
