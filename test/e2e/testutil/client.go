package testutil

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/starsrc/pkg/serverx"

	storagev1 "github.com/starsrc/bowl/gen/go/storage/v1"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/disk"
	"github.com/starsrc/bowl/internal/wschan"
)

const (
	defaultStorageServiceAddr = "http://localhost:9000"
	defaultStorageWSChanAddr  = "tcp://127.0.0.1:9001"
	DefaultWSChanTokenSecret  = "dev-e2e-wschan-secret"
	expectedErrorDomain       = "bowl.storage"
	DefaultBranch             = "main"
)

func GetStorageServiceAddr() string {
	return cmp.Or(os.Getenv("STORAGE_SERVICE_ADDR"), defaultStorageServiceAddr)
}

func GetStorageAdminAddr() string {
	return cmp.Or(os.Getenv("STORAGE_ADMIN_ADDR"), "http://127.0.0.1:9090")
}

func GetStorageWSChanAddr() string {
	return cmp.Or(os.Getenv("STORAGE_WSCHAN_ADDR"), defaultStorageWSChanAddr)
}

func GetStorageWSChanTokenSecret() string {
	return cmp.Or(os.Getenv("STORAGE_WSCHAN_TOKEN_SECRET"), DefaultWSChanTokenSecret)
}

func NewStorageClient(opts ...connect.ClientOption) storagev1connect.StorageServiceClient {
	return NewStorageClientAt(GetStorageServiceAddr(), opts...)
}

func NewStorageClientAt(addr string, opts ...connect.ClientOption) storagev1connect.StorageServiceClient {
	client := &http.Client{
		Timeout: 15 * time.Second,
	}
	return storagev1connect.NewStorageServiceClient(client, addr, opts...)
}

func NewH2CStorageClient(addr string, opts ...connect.ClientOption) storagev1connect.StorageServiceClient {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	client := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			Protocols: &protocols,
			HTTP2: &http.HTTP2Config{
				MaxReadFrameSize:              1 << 20,
				MaxReceiveBufferPerStream:     8 << 20,
				MaxReceiveBufferPerConnection: 32 << 20,
			},
		},
	}
	return storagev1connect.NewStorageServiceClient(client, addr, opts...)
}

type WSChanSession struct {
	Client    *wschan.Client
	Mount     disk.MountBranchResult
	closeOnce sync.Once
}

func (s *WSChanSession) Close(ctx context.Context) error {
	var unmountErr error
	s.closeOnce.Do(func() {
		if !s.Client.IsFenced() {
			unmountCtx := ctx
			if unmountCtx == nil || unmountCtx.Err() != nil {
				var cancel context.CancelFunc
				unmountCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
			}
			err := s.Client.Unmount(unmountCtx)
			if err != nil && !errors.Is(err, wschan.ErrSessionClosed) && !errors.Is(err, disk.ErrStaleEpoch) {
				unmountErr = err
			}
		}
		_ = s.Client.Close()
	})
	return unmountErr
}

func OpenWSChan(
	ctx context.Context,
	t testing.TB,
	diskID, branch string,
	readOnly, force bool,
) *WSChanSession {
	t.Helper()
	return OpenWSChanAt(ctx, t, GetStorageWSChanAddr(), GetStorageWSChanTokenSecret(), diskID, branch, readOnly, force)
}

func OpenWSChanAt(
	ctx context.Context,
	t testing.TB,
	wsAddr, secret, diskID, branch string,
	readOnly, force bool,
) *WSChanSession {
	t.Helper()
	diskUUID, err := uuid.Parse(diskID)
	require.NoError(t, err)

	tok, err := wschan.IssueToken([]byte(secret), wschan.Grant{
		DiskID:     diskUUID,
		Branch:     branch,
		ReadOnly:   readOnly,
		AllowForce: force,
		ExpiresAt:  time.Now().Add(10 * time.Minute),
	})
	require.NoError(t, err)

	client, _, err := wschan.Dial(ctx, wsAddr, wschan.ClientOptions{
		Token: tok,
	})
	require.NoError(t, err, "dial wschan %s failed", wsAddr)

	mountRes, err := client.Mount(ctx, wschan.MountRequest{
		DiskID:   diskUUID,
		Branch:   branch,
		ReadOnly: readOnly,
		Force:    force,
		Token:    tok,
	})
	if err != nil {
		_ = client.Close()
		require.NoError(t, err, "mount wschan disk=%s branch=%s failed", diskID, branch)
	}

	sess := &WSChanSession{
		Client: client,
		Mount:  mountRes,
	}
	t.Cleanup(func() {
		_ = sess.Close(context.Background())
	})
	return sess
}

func ExtractErrorInfo(err error) *errdetails.ErrorInfo {
	return serverx.ExtractErrorInfo(err)
}

func RequireConnectError(t testing.TB, err error, wantCode connect.Code, wantReason string) {
	t.Helper()
	require.Error(t, err, "expected RPC error, got nil")

	code := connect.CodeOf(err)
	assert.Equal(t, wantCode, code, "unexpected RPC code: want %v, got %v (err: %v)", wantCode, code, err)

	info := ExtractErrorInfo(err)
	require.NotNil(t, info, "RPC error must carry *errdetails.ErrorInfo (err: %v)", err)
	assert.Equal(t, expectedErrorDomain, info.GetDomain(), "ErrorInfo domain must be %s", expectedErrorDomain)
	assert.Equal(t, wantReason, info.GetReason(), "ErrorInfo reason mismatch: want %s, got %s", wantReason, info.GetReason())
}

func RequireMergeConflictReport(t testing.TB, err error) *storagev1.MergeConflictReport {
	t.Helper()
	RequireConnectError(t, err, connect.CodeAborted, "ECONFLICT")

	connErr, ok := errors.AsType[*connect.Error](err)
	require.True(t, ok, "expected *connect.Error, got %T", err)

	for _, detail := range connErr.Details() {
		val, valErr := detail.Value()
		if valErr != nil {
			continue
		}
		if report, isReport := val.(*storagev1.MergeConflictReport); isReport {
			return report
		}
	}
	require.Fail(t, "MergeConflictReport detail not found on ECONFLICT error")
	return nil
}

func RequireSyncConflictReport(t testing.TB, err error) *storagev1.SyncConflictReport {
	t.Helper()
	RequireConnectError(t, err, connect.CodeAborted, "ECONFLICT")

	connErr, ok := errors.AsType[*connect.Error](err)
	require.True(t, ok, "expected *connect.Error, got %T", err)

	for _, detail := range connErr.Details() {
		val, valErr := detail.Value()
		if valErr != nil {
			continue
		}
		if report, isReport := val.(*storagev1.SyncConflictReport); isReport {
			return report
		}
	}
	require.Fail(t, "SyncConflictReport detail not found on ECONFLICT error")
	return nil
}
