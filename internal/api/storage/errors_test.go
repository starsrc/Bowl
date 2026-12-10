package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/syncer"
)

func TestToConnectError_MapsAllDomainSentinelsAndPreservesDetails(t *testing.T) {
	require.NoError(t, ToConnectError(nil))

	for _, m := range errorMappings {
		t.Run(m.sentinel.Error(), func(t *testing.T) {
			wrapped := fmt.Errorf("secret context: %w", m.sentinel)
			cErr := ToConnectError(wrapped)
			requireConnectErr(t, cErr, m.code, m.reason)

			var got *connect.Error
			require.ErrorAs(t, cErr, &got)
			if m.sanitizeMessage {
				require.Equal(t, m.sentinel.Error(), got.Message())
			} else {
				require.Equal(t, wrapped.Error(), got.Message())
			}
		})
	}
}

func TestToConnectError_HandlesContextConflictsPassthroughAndUnknown(t *testing.T) {
	canceledErr := ToConnectError(fmt.Errorf("op: %w", context.Canceled))
	require.Equal(t, connect.CodeCanceled, connect.CodeOf(canceledErr))

	deadlineErr := ToConnectError(fmt.Errorf("op: %w", context.DeadlineExceeded))
	require.Equal(t, connect.CodeDeadlineExceeded, connect.CodeOf(deadlineErr))

	mergeConflict := &disk.ErrMergeConflict{
		Report: disk.MergeConflictReport{
			TotalConflicts: 1,
			Conflicts:      []disk.MergeConflict{{Path: []byte("a.txt")}},
		},
	}
	mergeErr := ToConnectError(mergeConflict)
	requireConnectErr(t, mergeErr, connect.CodeAborted, "ECONFLICT")

	syncConflict := &syncer.SyncConflictError{
		Conflicts: []syncer.BranchConflict{{Branch: "main"}},
	}
	syncErr := ToConnectError(syncConflict)
	requireConnectErr(t, syncErr, connect.CodeAborted, "ECONFLICT")

	existing := newConnectErrorWithInfo(connect.CodeUnavailable, errors.New("upstream"), "EUNAVAILABLE", ErrorDomain)
	require.Same(t, existing, ToConnectError(existing))

	unknownErr := ToConnectError(errors.New("unmapped boom"))
	require.Equal(t, connect.CodeUnknown, connect.CodeOf(unknownErr))
	require.Nil(t, ExtractErrorInfo(unknownErr))
}

func TestExtractErrorInfo_ExtractsFromConnectErrorChain(t *testing.T) {
	require.Nil(t, ExtractErrorInfo(nil))
	require.Nil(t, ExtractErrorInfo(errors.New("plain")))

	connectErr := connect.NewError(connect.CodeNotFound, errors.New("missing"))
	detail, err := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Reason: "ENOENT",
		Domain: ErrorDomain,
	})
	require.NoError(t, err)
	connectErr.AddDetail(detail)

	gotDirect := ExtractErrorInfo(connectErr)
	require.NotNil(t, gotDirect)
	require.Equal(t, "ENOENT", gotDirect.GetReason())
	require.Equal(t, ErrorDomain, gotDirect.GetDomain())

	wrappedConnect := fmt.Errorf("wrap connect: %w", connectErr)
	gotConnect := ExtractErrorInfo(wrappedConnect)
	require.NotNil(t, gotConnect)
	require.Equal(t, "ENOENT", gotConnect.GetReason())
	require.Equal(t, ErrorDomain, gotConnect.GetDomain())
}

func TestErrorReasonInterceptor_RecordsSpanAttributeAndInjectsTraceparent(t *testing.T) {
	installOTelCleanup(t)
	spanRec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithSpanProcessor(spanRec),
	)
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	ctx, span := tp.Tracer("test").Start(context.Background(), "test-rpc")
	wrapped := (errorReasonInterceptor{}).WrapUnary(func(_ context.Context, _ connect.AnyRequest) (connect.AnyResponse, error) {
		return nil, ToConnectError(disk.ErrStaleEpoch)
	})
	_, callErr := wrapped(ctx, connect.NewRequest(&storagev1.GetDiskRequest{}))
	span.End()

	var cErr *connect.Error
	require.ErrorAs(t, callErr, &cErr)
	require.NotEmpty(t, cErr.Meta().Get("traceparent"))

	ended := spanRec.Ended()
	require.Len(t, ended, 1)
	require.Contains(t, ended[0].Attributes(), attribute.String(attrKeyRPCErrorReason, "EBUSY"))
}

func TestToConnectError_MapsErrSyncBoundDiskToFailedPreconditionEPERM(t *testing.T) {
	cErr := ToConnectError(disk.ErrSyncBoundDisk)
	requireConnectErr(t, cErr, connect.CodeFailedPrecondition, "EPERM")
}
