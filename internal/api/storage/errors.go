package storage

import (
	"context"
	"errors"
	"log/slog"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
)

const ErrorDomain = "bowl.storage"

type errorMapping struct {
	sentinel        error
	code            connect.Code
	reason          string
	sanitizeMessage bool
}

var errorMappings = []errorMapping{
	{sentinel: ErrSyncNotConfigured, code: connect.CodeFailedPrecondition, reason: "ESYNCUNCONFIGURED"},
	{sentinel: ErrDiskNotSyncBound, code: connect.CodeFailedPrecondition, reason: "ENOTSYNCBOUND"},
	{sentinel: syncer.ErrGCLockHeld, code: connect.CodeAborted, reason: "EGCLOCKED", sanitizeMessage: true},
	{sentinel: syncer.ErrGCLockTimeout, code: connect.CodeDeadlineExceeded, reason: "EGCTIMEOUT", sanitizeMessage: true},
	{sentinel: syncer.ErrObjectNotFound, code: connect.CodeNotFound, reason: "ENOENT", sanitizeMessage: true},
	{sentinel: syncer.ErrPreconditionFailed, code: connect.CodeAborted, reason: "EBUSY", sanitizeMessage: true},
	{sentinel: syncer.ErrPermanentObjectDeleteForbidden, code: connect.CodePermissionDenied, reason: "EPERM", sanitizeMessage: true},
	{sentinel: syncer.ErrDiskMetaMismatch, code: connect.CodeFailedPrecondition, reason: "EDISKKIND"},
	{sentinel: syncer.ErrInvalid, code: connect.CodeInvalidArgument, reason: "EINVAL", sanitizeMessage: true},
	{sentinel: disk.ErrDiskKindMismatch, code: connect.CodeFailedPrecondition, reason: "EDISKKIND"},
	{sentinel: disk.ErrQuotaShrinkBelowUsed, code: connect.CodeFailedPrecondition, reason: "EINVAL"},
	{sentinel: disk.ErrStaleEpoch, code: connect.CodeFailedPrecondition, reason: "EBUSY"},
	{sentinel: disk.ErrDirtyWorkLayer, code: connect.CodeFailedPrecondition, reason: "EDIRTY"},
	{sentinel: disk.ErrDefaultBranch, code: connect.CodeFailedPrecondition, reason: "EPERM"},
	{sentinel: disk.ErrSyncBoundDisk, code: connect.CodeFailedPrecondition, reason: "EPERM"},
	{sentinel: disk.ErrCommitInUse, code: connect.CodeFailedPrecondition, reason: "EBUSY"},
	{sentinel: disk.ErrAmbiguousLCA, code: connect.CodeFailedPrecondition, reason: "EINVAL"},
	{sentinel: disk.ErrDiskMounted, code: connect.CodeAborted, reason: "EBUSY"},
	{sentinel: disk.ErrDiskInGC, code: connect.CodeAborted, reason: "EBUSY"},
	{sentinel: disk.ErrDiskInSync, code: connect.CodeAborted, reason: "EBUSY"},
	{sentinel: disk.ErrNotFound, code: connect.CodeNotFound, reason: "ENOENT"},
	{sentinel: disk.ErrNoData, code: connect.CodeNotFound, reason: "ENODATA"},
	{sentinel: disk.ErrExist, code: connect.CodeAlreadyExists, reason: "EEXIST"},
	{sentinel: disk.ErrPerm, code: connect.CodePermissionDenied, reason: "EPERM"},
	{sentinel: disk.ErrNotDir, code: connect.CodeFailedPrecondition, reason: "ENOTDIR"},
	{sentinel: disk.ErrIsDir, code: connect.CodeFailedPrecondition, reason: "EISDIR"},
	{sentinel: disk.ErrNotEmpty, code: connect.CodeFailedPrecondition, reason: "ENOTEMPTY"},
	{sentinel: disk.ErrNoSpace, code: connect.CodeResourceExhausted, reason: "ENOSPC"},
	{sentinel: disk.ErrInodeExhausted, code: connect.CodeResourceExhausted, reason: "ENOSPC"},
	{sentinel: disk.ErrTooManyLinks, code: connect.CodeResourceExhausted, reason: "EMLINK"},
	{sentinel: disk.ErrTooManyOpenDisks, code: connect.CodeResourceExhausted, reason: "EMFILE"},
	{sentinel: disk.ErrFileTooLarge, code: connect.CodeInvalidArgument, reason: "EFBIG"},
	{sentinel: disk.ErrNameTooLong, code: connect.CodeInvalidArgument, reason: "ENAMETOOLONG"},
	{sentinel: disk.ErrNotSupported, code: connect.CodeUnimplemented, reason: "EOPNOTSUPP"},
	{sentinel: disk.ErrInvalid, code: connect.CodeInvalidArgument, reason: "EINVAL"},
	{sentinel: disk.ErrInvalidKey, code: connect.CodeInvalidArgument, reason: "EINVAL"},
	{sentinel: disk.ErrInvalidValue, code: connect.CodeInvalidArgument, reason: "EINVAL"},
	{sentinel: disk.ErrClosed, code: connect.CodeInternal, reason: "EIO"},
}

func newConnectErrorWithInfo(code connect.Code, err error, reason, domain string) *connect.Error {
	if domain == "" {
		domain = ErrorDomain
	}
	connectErr := connect.NewError(code, err)
	if infoDetail, detailErr := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: domain,
	}); detailErr == nil {
		connectErr.AddDetail(infoDetail)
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
		connectErr := newConnectErrorWithInfo(connect.CodeAborted, conflictErr, "ECONFLICT", ErrorDomain)
		if reportDetail, detailErr := connect.NewErrorDetail(toProtoMergeConflictReport(&conflictErr.Report)); detailErr == nil {
			connectErr.AddDetail(reportDetail)
		}
		return connectErr
	}
	if syncConflictErr, ok := errors.AsType[*syncer.SyncConflictError](err); ok {
		connectErr := newConnectErrorWithInfo(connect.CodeAborted, syncConflictErr, "ECONFLICT", ErrorDomain)
		if reportDetail, detailErr := connect.NewErrorDetail(toProtoSyncConflictReport(syncConflictErr.Conflicts)); detailErr == nil {
			connectErr.AddDetail(reportDetail)
		}
		return connectErr
	}
	for _, m := range errorMappings {
		if !errors.Is(err, m.sentinel) {
			continue
		}
		msg := err.Error()
		if m.sanitizeMessage {
			msg = m.sentinel.Error()
		}
		return newConnectErrorWithInfo(m.code, errors.New(msg), m.reason, ErrorDomain)
	}
	if connectErr, ok := errors.AsType[*connect.Error](err); ok {
		return connectErr
	}
	if storageValErr, ok := errors.AsType[*ValidationError](err); ok {
		return newConnectErrorWithInfo(connect.CodeInvalidArgument, errors.New(err.Error()), storageValErr.Reason(), storageValErr.Domain())
	}
	if protoValErr, ok := errors.AsType[*protovalidate.ValidationError](err); ok {
		reason, domain := translateValidation(protoValErr, ErrorDomain)
		return newConnectErrorWithInfo(connect.CodeInvalidArgument, errors.New(err.Error()), reason, domain)
	}
	return connect.NewError(connect.CodeUnknown, err)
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
	return newConnectErrorWithInfo(connect.CodeUnavailable, errors.New("remote object store unavailable"), "EUNAVAILABLE", ErrorDomain)
}

func ToConnectError(err error) error {
	return toConnectError(err)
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

	return nil
}
