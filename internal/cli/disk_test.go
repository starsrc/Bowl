package cli

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/internal/hostuds"
)

func requireCLIError2(t *testing.T, wantSubstr string, args ...string) {
	t.Helper()
	code, out, errOut := runCLI(args...)
	require.Equal(t, 2, code, "args=%v stderr=%s", args, errOut)
	require.Empty(t, out)
	require.Contains(t, errOut, wantSubstr, "args=%v", args)
}

func requireHelpExit0(t *testing.T, wantSubstr string, args ...string) {
	t.Helper()
	code, out, errOut := runCLI(args...)
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	require.Contains(t, out, wantSubstr)
}

func setupDiskTestTracer(t *testing.T) *tracetest.InMemoryExporter {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})
	return exporter
}

func TestDisk_GivenHelpAndRoutingArgs_ReturnsExpectedUsageAndExitCodes(t *testing.T) {
	requireCLIError2(t, "bowl disk [command]", "disk")
	requireCLIError2(t, `unknown command "unknown" for "bowl disk"`, "disk", "unknown")
	for _, removed := range []string{"fork", "diff", "merge", "mounts", "evict"} {
		requireCLIError2(t, `unknown command "`+removed+`" for "bowl disk"`, "disk", removed)
	}

	for _, args := range [][]string{{"help", "disk"}, {"disk", "-h"}, {"disk", "--help"}} {
		for _, sub := range []string{"create", "list", "get", "update", "delete"} {
			requireHelpExit0(t, sub, args...)
		}
	}

	requireHelpExit0(t, "bowl disk create", "disk", "create", "-h")
	requireHelpExit0(t, "list, ls", "disk", "list", "-h")
	requireHelpExit0(t, "get, view", "disk", "get", "--help")
	requireHelpExit0(t, "update, edit", "disk", "update", "-h")
	requireHelpExit0(t, "update, edit", "disk", "edit", "--help")
	requireHelpExit0(t, "delete, rm", "disk", "delete", "-h")
}

func TestDisk_GivenInvalidValidationInputs_ReturnsExit2WithDiagnostics(t *testing.T) {
	requireCLIError2(t, "unknown flag: --unknown-opt", "disk", "create", "--size", "1GiB", "--unknown-opt", "val")
	requireCLIError2(t, `unknown command "extra"`, "disk", "create", "--size", "1GiB", "extra")
	requireCLIError2(t, "--size is required", "disk", "create")
	requireCLIError2(t, "cannot be used together", "disk", "create", "--size", "1GiB", "-q", "--json")
	requireCLIError2(t, "invalid --size", "disk", "create", "--size", "bad")
	requireCLIError2(t, "cannot exceed 255 bytes", "disk", "create", "--size", "1GiB", "--name", strings.Repeat("a", 256))
	requireCLIError2(t, "cannot contain NUL", "disk", "create", "--size", "1GiB", "--name", "bad\x00")
	requireCLIError2(t, "invalid endpoint", "disk", "create", "--size", "1GiB", "--endpoint", "ftp://127.0.0.1:9000")
	requireCLIError2(t, "Error:", "disk", "create", "--size", "1GiB", "-q=bad")
	requireCLIError2(t, "Error:", "disk", "create", "--size", "1GiB", "--json=bad")

	requireCLIError2(t, `unknown command "extra"`, "disk", "list", "extra")
	requireCLIError2(t, "cannot be used together", "disk", "list", "-q", "--json")
	requireCLIError2(t, "flag needs an argument: --limit", "disk", "list", "--limit")
	requireCLIError2(t, "flag needs an argument: --page-token", "disk", "list", "--page-token")
	requireCLIError2(t, "must be an integer in [1, 1000]", "disk", "list", "--limit", "0")
	requireCLIError2(t, "must be an integer in [1, 1000]", "disk", "list", "--limit", "1001")
	requireCLIError2(t, "Error:", "disk", "list", "--limit", "abc")
	requireCLIError2(t, "Error:", "disk", "list", "--json=bad")

	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "get")
	requireCLIError2(t, "invalid disk-id", "disk", "get", "bad")
	requireCLIError2(t, "unknown shorthand flag", "disk", "get", testDiskID1, "-q")
	requireCLIError2(t, "bad flag syntax: ---json", "disk", "get", testDiskID1, "---json")
	requireCLIError2(t, "Error:", "disk", "get", testDiskID1, "--json=bad")

	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "update")
	requireCLIError2(t, "invalid disk-id", "disk", "update", testNilUUID, "--size", "1GiB")
	requireCLIError2(t, "unknown flag: --quiet", "disk", "update", testDiskID1, "--size", "1GiB", "--quiet")
	requireCLIError2(t, "at least one of --size or --name must be specified", "disk", "update", testDiskID1)
	requireCLIError2(t, "at least one of --size or --name must be specified", "disk", "edit", testDiskID1)
	requireCLIError2(t, "cannot exceed 255 bytes", "disk", "update", testDiskID1, "--name", strings.Repeat("b", 256))
	requireCLIError2(t, "invalid --size", "disk", "update", testDiskID1, "--size", "0")
	requireCLIError2(t, "Error:", "disk", "update", testDiskID1, "--size", "1GiB", "--json=bad")

	requireCLIError2(t, "accepts 1 arg(s), received 0", "disk", "delete")
	requireCLIError2(t, "invalid disk-id", "disk", "delete", "bad")
	requireCLIError2(t, "unknown shorthand flag", "disk", "delete", testDiskID1, "-q")
	requireCLIError2(t, "unknown flag: --recursive", "disk", "delete", testDiskID1, "--recursive")
	requireCLIError2(t, "unknown shorthand flag", "disk", "delete", testDiskID1, "-r")
	requireCLIError2(t, "unknown shorthand flag", "disk", "delete", testDiskID1, "-yes")
	requireCLIError2(t, "unknown flag: --y", "disk", "delete", testDiskID1, "--y")
	requireCLIError2(t, "Error:", "disk", "delete", testDiskID1, "--yes=abc")
	requireCLIError2(t, "Error:", "disk", "delete", testDiskID1, "-y=bad")
	requireCLIError2(t, "Error:", "disk", "delete", testDiskID1, "--json=bad")
}

func TestDiskCreate_GivenValidSizeAndBowlTokenEnv_CreatesDiskInQuietAndJSONModesWithBearerAuth(t *testing.T) {
	t.Setenv("BOWL_TOKEN", "env-sec-tok")
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	setDiskStorageFake(rt, storage)

	code, quietOut, errOut := runCLIWithRuntime(rt, "disk", "create", "--size", "1GiB", "--name", "c1", "-q")

	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	createdID := strings.TrimSpace(quietOut)
	require.NotEmpty(t, createdID)
	require.Equal(t, "Bearer env-sec-tok", storage.lastAuth)

	code, jsonOut, errOut := runCLIWithRuntime(rt, "--json", "disk", "create", "--size=2GiB", "--name=c2")

	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &dj))
	require.Equal(t, "c2", dj.Name)
	require.Equal(t, "main", dj.DefaultBranch)
	require.Equal(t, uint64(2<<30), dj.MaxBytes)
	require.NotContains(t, jsonOut, "parent_disk_id")
	require.NotContains(t, jsonOut, "root_ino")
	require.Contains(t, jsonOut, "used_inodes")
	require.Contains(t, jsonOut, "max_inodes")
}

func TestDiskGet_GivenSeededDisk_RendersGitModelFieldsAndViewAlias(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "root-disk", 1<<30, 4096)
	setDiskStorageFake(rt, storage)

	code, out, errOut := runCLIWithRuntime(rt, "disk", "view", testDiskID1)
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	require.Contains(t, out, "Disk ID:        "+testDiskID1)
	require.Contains(t, out, "Default Branch: main")
	require.NotContains(t, out, "Parent Disk:")
	require.NotContains(t, out, "Root Ino:")
	require.Contains(t, out, "Used Inodes:")
	require.Contains(t, out, "Max Inodes:")

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "get", testDiskID1, "--json")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &dj))
	require.Equal(t, testDiskID1, dj.DiskID)
	require.Equal(t, "main", dj.DefaultBranch)
}

func TestDiskList_GivenTwoDisksWithLimit_RendersTableQuietPaginationAndJSON(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "alpha", 2<<30, 1<<30)
	storage.seedDisk(testDiskID2, "beta", 4<<30, 0)
	setDiskStorageFake(rt, storage)

	code, out, errOut := runCLIWithRuntime(rt, "disk", "ls", "--limit", "1")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	require.Contains(t, out, "DISK ID")
	require.Contains(t, out, "DEFAULT BRANCH")
	require.Contains(t, out, "50.00%")
	require.Contains(t, out, "Next Page Token: "+testDiskID2)

	code, quietOut, errOut := runCLIWithRuntime(rt, "disk", "list", "-q")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	require.Equal(t, testDiskID1+"\n"+testDiskID2+"\n", quietOut)

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "list", "--limit", "1", "--page-token", testDiskID2, "--json")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	var listRes diskListJSON
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &listRes))
	require.Len(t, listRes.Disks, 1)
	require.Equal(t, testDiskID2, listRes.Disks[0].DiskID)
	require.Empty(t, listRes.NextPageToken)
}

func TestDiskEdit_GivenValidExpansionAndEmptyName_UpdatesMetadata(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "old-name", 2<<30, 4096)
	setDiskStorageFake(rt, storage)

	code, out, errOut := runCLIWithRuntime(rt, "disk", "edit", testDiskID1, "--size", "4GiB", "--name", "", "--json")

	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(out), &dj))
	require.Empty(t, dj.Name)
	require.Equal(t, uint64(4<<30), dj.MaxBytes)
	require.Zero(t, storage.getDiskCalls, "disk edit must not issue a pre-check GetDisk RPC")
	require.Equal(t, 1, storage.updateCalls)
}

func TestDiskUpdate_GivenTargetBelowUsedBytes_CallsUpdateDiskDirectlyAndSurfacesPrecondition(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "used-disk", 100<<20, 10<<20)
	setDiskStorageFake(rt, storage)

	code, out, errOut := runCLIWithRuntime(rt, "disk", "update", testDiskID1, "--size", "1MiB")

	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "shrink failed because target size is smaller than current used bytes")
	require.Equal(t, 0, storage.getDiskCalls, "disk update must not issue a pre-check GetDisk RPC")
	require.Equal(t, 1, storage.updateCalls, "disk update must call UpdateDisk directly in 1 RPC")
}

func TestDiskDelete_GivenLocalBranchMountOrInteractiveCancel_BlocksBeforeRPC(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "busy-disk", 1<<30, 0)
	setDiskStorageFake(rt, storage)
	setMountInfoContent(t, rt, "100 30 0:50 / /mnt/bowl-feat rw - fuse.bowl bowl:"+testDiskID1+"@feat rw\n")

	code, out, errOut := runCLIWithRuntime(rt, "disk", "rm", testDiskID1, "-y")

	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "bowl umount /mnt/bowl-feat")
	require.Equal(t, 0, storage.deleteCalls)

	setUnreadableMountInfo(t, rt)
	code, out, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1, "-y")
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "check local mount table")
	require.Equal(t, 0, storage.deleteCalls)

	setMissingMountInfo(t, rt)
	setDiskStdin(rt, strings.NewReader("n\n"))
	code, out, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "Operation canceled")
	require.NotContains(t, errOut, "Error:")
	require.Equal(t, 0, storage.deleteCalls)

	setDiskStdin(rt, errReader{err: errors.New("broken pipe")})
	code, out, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "read confirmation input")
	require.Equal(t, 0, storage.deleteCalls)
}

func TestDiskDelete_GivenYesFlagJSONAndInteractiveYES_DeletesDisk(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "d1", 1<<30, 0)
	storage.seedDisk(testDiskID2, "d2", 1<<30, 0)
	setDiskStorageFake(rt, storage)
	setMissingMountInfo(t, rt)

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "delete", testDiskID1, "--yes", "--json")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	var delRes diskDeleteJSON
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &delRes))
	require.Equal(t, testDiskID1, delRes.DiskID)
	require.True(t, delRes.Deleted)
	require.NotNil(t, storage.lastDeleteReq)

	setDiskStdin(rt, strings.NewReader("YES\n"))
	code, textOut, errOut := runCLIWithRuntime(rt, "disk", "delete", testDiskID2)
	require.Equal(t, 0, code)
	require.Contains(t, errOut, "Delete virtual disk "+testDiskID2)
	require.Equal(t, "Deleted virtual disk "+testDiskID2+"\n", textOut)
}

func TestDisk_GivenServerErrorsAndEmptyResponses_MapsExpectedExitCodes(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	setDiskStorageFake(rt, storage)
	setMissingMountInfo(t, rt)

	code, _, errOut := runCLIWithRuntime(rt, "disk", "get", testDiskID1)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "disk not found: "+testDiskID1)

	code, _, errOut = runCLIWithRuntime(rt, "disk", "update", testDiskID1, "--name", "only-name")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "disk not found: "+testDiskID1)

	code, _, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1, "-y")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "disk not found: "+testDiskID1)

	storage.seedDisk(testDiskID1, "root", 100<<20, 10<<20)
	storage.mounted[testDiskID1] = true
	code, _, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1, "-y")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "still mounted")
	require.Contains(t, errOut, "bowl lease list -d "+testDiskID1)
	require.Contains(t, errOut, "bowl lease evict -d "+testDiskID1)
	delete(storage.mounted, testDiskID1)

	ebusyErr := connect.NewError(connect.CodeAborted, errors.New("busy"))
	detail, detailErr := connect.NewErrorDetail(&errdetails.ErrorInfo{Reason: "EBUSY"})
	require.NoError(t, detailErr)
	ebusyErr.AddDetail(detail)
	storage.forcedErr["DeleteDisk"] = ebusyErr
	code, _, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1, "-y")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "bowl lease list -d "+testDiskID1)
	require.Contains(t, errOut, "bowl lease evict -d "+testDiskID1)
	delete(storage.forcedErr, "DeleteDisk")

	storage.returnNilDisk["CreateDisk"] = true
	code, _, errOut = runCLIWithRuntime(rt, "disk", "create", "--size", "1GiB")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "empty virtual disk metadata")
	delete(storage.returnNilDisk, "CreateDisk")

	storage.returnNilDisk["UpdateDisk"] = true
	code, _, errOut = runCLIWithRuntime(rt, "disk", "update", testDiskID1, "--name", "only-name")
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "empty virtual disk metadata")
}

func TestDisk_GivenActiveOTelTracer_PropagatesTraceparentRequestIDAndSpanStatus(t *testing.T) {
	exporter := setupDiskTestTracer(t)
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "root", 1<<30, 0)
	setDiskStorageFake(rt, storage)
	setMissingMountInfo(t, rt)

	exporter.Reset()
	code, createOut, errOut := runCLIWithRuntime(rt, "disk", "create", "--size", "1GiB", "-q")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	createdID := strings.TrimSpace(createOut)
	createSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.create")
	require.Contains(t, storage.lastTraceparent, createSpan.SpanContext.TraceID().String())
	require.NotEmpty(t, storage.lastRequestID)
	require.NotEqual(t, "1", storage.lastRequestID)

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "list")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	listSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.list")
	require.Contains(t, storage.lastTraceparent, listSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "get", createdID)
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	getSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.get")
	require.Contains(t, storage.lastTraceparent, getSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "edit", createdID, "--name", "renamed")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	updateSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.update")
	require.Contains(t, storage.lastTraceparent, updateSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "delete", createdID, "-y")
	require.Equal(t, 0, code)
	require.Empty(t, errOut)
	deleteSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.delete")
	require.Contains(t, storage.lastTraceparent, deleteSpan.SpanContext.TraceID().String())

	exporter.Reset()
	code, _, errOut = runCLIWithRuntime(rt, "disk", "get", testDiskID2)
	require.Equal(t, 1, code)
	require.Contains(t, errOut, "disk not found")
	errSpan := requireSpanByName(t, exporter.GetSpans(), "cli.disk.get")
	require.Equal(t, codes.Error, errSpan.Status.Code)
}

func TestDiskGetAndList_GivenSyncBoundDisk_ExposesSyncBoundInTextTableAndJSON(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "synced-disk", 2<<30, 1<<30)
	storage.setDiskSyncBound(testDiskID1, true)
	storage.seedDisk(testDiskID2, "local-disk", 4<<30, 0)
	setDiskStorageFake(rt, storage)

	code, out, errOut := runCLIWithRuntime(rt, "disk", "get", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Contains(t, out, "Sync Bound:     true")

	code, jsonOut, errOut := runCLIWithRuntime(rt, "disk", "get", testDiskID1, "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var getMap map[string]any
	require.NoError(t, json.Unmarshal([]byte(jsonOut), &getMap))
	require.Equal(t, true, getMap["sync_bound"])

	code, listOut, errOut := runCLIWithRuntime(rt, "disk", "list")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	require.Contains(t, listOut, "SYNC BOUND")
	require.Contains(t, listOut, "true")
	require.Contains(t, listOut, "false")

	code, listJSONOut, errOut := runCLIWithRuntime(rt, "disk", "list", "--json")
	require.Equal(t, 0, code, errOut)
	require.Empty(t, errOut)
	var listMap struct {
		Disks []map[string]any `json:"disks"`
	}
	require.NoError(t, json.Unmarshal([]byte(listJSONOut), &listMap))
	require.Len(t, listMap.Disks, 2)
	require.Equal(t, true, listMap.Disks[0]["sync_bound"])
	require.Equal(t, false, listMap.Disks[1]["sync_bound"])
}

func TestDiskDelete_GivenSyncBoundDisk_ConfirmationNotesRemoteS3Untouched(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "synced-disk", 1<<30, 0)
	storage.setDiskSyncBound(testDiskID1, true)
	setDiskStorageFake(rt, storage)
	setMissingMountInfo(t, rt)

	setDiskStdin(rt, strings.NewReader("n\n"))
	code, out, errOut := runCLIWithRuntime(rt, "disk", "delete", testDiskID1)
	require.Equal(t, 1, code)
	require.Empty(t, out)
	require.Contains(t, errOut, "local replica")
	require.Contains(t, errOut, "remote S3 objects")
	require.Contains(t, errOut, "untouched")
	require.Contains(t, errOut, "Operation canceled")
	require.Equal(t, 0, storage.deleteCalls)

	setDiskStdin(rt, strings.NewReader("y\n"))
	code, out, errOut = runCLIWithRuntime(rt, "disk", "delete", testDiskID1)
	require.Equal(t, 0, code, errOut)
	require.Contains(t, errOut, "local replica")
	require.Contains(t, errOut, "remote S3 objects")
	require.Equal(t, "Deleted virtual disk "+testDiskID1+"\n", out)
	require.Equal(t, 1, storage.deleteCalls)
}

func newConnectErrorWithReason(code connect.Code, msg, reason string) error {
	err := connect.NewError(code, errors.New(msg))
	if detail, dErr := connect.NewErrorDetail(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: "bowl.storage",
	}); dErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func TestCLIDiskCreateGetList_GivenRootFSAndWorkspace_ValidatesAndDisplaysKindAndVirtualSize(t *testing.T) {
	requireCLIError2(t, "invalid --kind", "disk", "create", "--size", "1GiB", "--kind", "block")
	requireCLIError2(t, "--virtual-size is required", "disk", "create", "--size", "1GiB", "--kind", "rootfs")
	requireCLIError2(t, "--virtual-size cannot be set", "disk", "create", "--size", "1GiB", "--kind", "workspace", "--virtual-size", "10GiB")
	requireCLIError2(t, "512-byte aligned", "disk", "create", "--size", "1GiB", "--kind", "rootfs", "--virtual-size", "4097B")
	requireCLIError2(t, "at least 4096", "disk", "create", "--size", "1GiB", "--kind", "rootfs", "--virtual-size", "2048B")

	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	setDiskStorageFake(rt, storage)

	code, wsOut, errOut := runCLIWithRuntime(rt, "disk", "create", "--size", "1GiB", "--name", "ws1")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, wsOut, "Kind:")
	require.Contains(t, wsOut, "workspace")

	code, rootfsJSON, errOut := runCLIWithRuntime(rt, "--json", "disk", "create", "--size", "64MiB", "--kind", "rootfs", "--virtual-size", "10GiB", "--name", "img1")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Empty(t, errOut)

	var dj diskJSON
	require.NoError(t, json.Unmarshal([]byte(rootfsJSON), &dj))
	require.Equal(t, "rootfs", dj.Kind)
	require.Equal(t, uint64(10<<30), dj.VirtualSizeBytes)
	require.Equal(t, uint64(64<<20), dj.MaxBytes)

	code, getOut, errOut := runCLIWithRuntime(rt, "disk", "get", dj.DiskID)
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, getOut, "Kind:")
	require.Contains(t, getOut, "rootfs")
	require.Contains(t, getOut, "Virtual Size:")
	require.Contains(t, getOut, "10.00 GiB")

	code, listOut, errOut := runCLIWithRuntime(rt, "disk", "list")
	require.Equal(t, 0, code, "stderr=%s", errOut)
	require.Contains(t, listOut, "KIND")
	require.Contains(t, listOut, "VIRTUAL SIZE")
	require.Contains(t, listOut, "rootfs")
	require.Contains(t, listOut, "workspace")
	require.Contains(t, listOut, "10.00 GiB")
}

func TestCLIRootFSOpaqueErrors_GivenMergeDiffAndMountFailures_EmitActionableMessages(t *testing.T) {
	rt := defaultCLIRuntime()
	storage := newFakeStorage()
	storage.seedDisk(testDiskID1, "vm-rootfs", 64<<20, 0)
	storage.disks[testDiskID1].Kind = storagev1.DiskKind_DISK_KIND_ROOTFS
	storage.disks[testDiskID1].VirtualSizeBytes = 10 << 30
	setDiskStorageFake(rt, storage)

	storage.forcedErr["MergeBranch"] = newConnectErrorWithReason(
		connect.CodeFailedPrecondition,
		"rootfs disks are opaque block images",
		"EDISKKIND",
	)
	code, _, errOut := runCLIWithRuntime(rt, "branch", "merge", "feat", "-d", testDiskID1, "--into", "main")
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, errOut, "--strategy ours")
	require.Contains(t, errOut, "--strategy theirs")
	require.Contains(t, strings.ToLower(errOut), "replaces")
	require.NotContains(t, errOut, "bowl diff")
	require.NotContains(t, errOut, "--resolve")

	code, _, errOut = runCLIWithRuntime(rt, "branch", "merge", "feat", "-d", testDiskID1, "--into", "main", "--resolve", "a=ours")
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, errOut, "--strategy ours")
	require.NotContains(t, errOut, "bowl diff")

	storage.forcedErr["DiffBranches"] = newConnectErrorWithReason(
		connect.CodeFailedPrecondition,
		"Diff is not supported on rootfs disks",
		"EDISKKIND",
	)
	code, _, errOut = runCLIWithRuntime(rt, "diff", "-d", testDiskID1, "main..feat")
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, strings.ToLower(errOut), "opaque")

	daemon := &fakeHostMountDaemon{
		mountErr: &hostuds.APIError{
			StatusCode: http.StatusBadRequest,
			Code:       hostuds.CodeInvalidArgument,
			Message:    "engine: operation not supported for disk kind: rootfs disk cannot be mounted via POSIX FUSE; use 'bowl blk attach' instead",
		},
	}
	sockPath := startFakeHostMountUDS(t, daemon)
	code, _, errOut = runCLIWithRuntime(rt, "mount", testDiskID1, t.TempDir(), "--host-socket", sockPath)
	require.Equal(t, 1, code)
	require.Contains(t, strings.ToLower(errOut), "rootfs")
	require.Contains(t, errOut, "bowl blk attach")
}
