package s3store_test

import (
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/syncer"
	"github.com/starsrc/bowl/internal/syncer/s3store"
)

func newTestStore(t *testing.T, endpoint, prefix string) *s3store.Store {
	t.Helper()
	st, err := s3store.New(s3store.Config{
		Endpoint:              endpoint,
		Region:                "us-east-1",
		Bucket:                "test-bucket",
		Prefix:                prefix,
		AccessKeyID:           "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey:       "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		UsePathStyle:          true,
		ResponseHeaderTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	return st
}

func TestS3Store_ConfigValidation(t *testing.T) {
	t.Parallel()
	_, err := s3store.New(s3store.Config{Region: "us-east-1"})
	require.Error(t, err)

	_, err = s3store.New(s3store.Config{Bucket: "b"})
	require.Error(t, err)
}

func TestS3Store_PutGetHeadDelete_ChecksumConfigQuotedETagAndPrefixSymmetry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	diskID := uuid.Must(uuid.NewV7())
	packID := uuid.Must(uuid.NewV7())
	relKey := syncer.PackObjectKey(diskID, packID)
	wantWirePath := "/test-bucket/tenant/prod/" + relKey

	dateHeader := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	lastMod := time.Date(2026, 12, 3, 9, 55, 0, 0, time.UTC)
	const quotedETag = `"deadbeef-etag-1"`
	payload := []byte("immutable-pack-payload")

	var (
		gotPutPath     string
		gotPutIfNone   string
		gotPutTrailer  string
		gotPutChecksum string
		gotGetPath     string
		gotHeadPath    string
		gotDeletePath  string
		gotContentType string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Date", dateHeader.Format(http.TimeFormat))
		switch r.Method {
		case http.MethodPut:
			gotPutPath = r.URL.Path
			gotPutIfNone = r.Header.Get("If-None-Match")
			gotPutTrailer = r.Header.Get("X-Amz-Trailer")
			gotPutChecksum = r.Header.Get("X-Amz-Checksum-Crc32")
			gotContentType = r.Header.Get("Content-Type")
			_, _ = io.ReadAll(r.Body)
			w.Header().Set("ETag", quotedETag)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			gotGetPath = r.URL.Path
			w.Header().Set("ETag", quotedETag)
			w.Header().Set("Last-Modified", lastMod.Format(http.TimeFormat))
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		case http.MethodHead:
			gotHeadPath = r.URL.Path
			w.Header().Set("ETag", quotedETag)
			w.Header().Set("Last-Modified", lastMod.Format(http.TimeFormat))
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
		case http.MethodDelete:
			gotDeletePath = r.URL.Path
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)

	st := newTestStore(t, srv.URL, "/tenant/prod/")

	putMeta, err := st.PutObject(ctx, relKey, payload, syncer.PutOptions{
		IfNoneMatch: "*",
		ContentType: "application/octet-stream",
	})
	require.NoError(t, err)
	require.Equal(t, wantWirePath, gotPutPath)
	require.Equal(t, "*", gotPutIfNone)
	require.Equal(t, "application/octet-stream", gotContentType)
	require.Empty(t, gotPutTrailer, "RequestChecksumCalculationWhenRequired must not send streaming trailer headers")
	require.Empty(t, gotPutChecksum, "RequestChecksumCalculationWhenRequired must not send unsolicited CRC32 checksums")
	require.Equal(t, relKey, putMeta.Key)
	require.Equal(t, quotedETag, putMeta.ETag)
	require.Equal(t, int64(len(payload)), putMeta.Size)
	require.Equal(t, dateHeader, putMeta.ServerDate)

	gotBody, getMeta, err := st.GetObject(ctx, relKey)
	require.NoError(t, err)
	require.Equal(t, wantWirePath, gotGetPath)
	require.Equal(t, payload, gotBody)
	require.Equal(t, relKey, getMeta.Key)
	require.Equal(t, quotedETag, getMeta.ETag)
	require.Equal(t, int64(len(payload)), getMeta.Size)
	require.Equal(t, lastMod, getMeta.LastModified)
	require.Equal(t, dateHeader, getMeta.ServerDate)

	headMeta, err := st.HeadObject(ctx, relKey)
	require.NoError(t, err)
	require.Equal(t, wantWirePath, gotHeadPath)
	require.Equal(t, relKey, headMeta.Key)
	require.Equal(t, quotedETag, headMeta.ETag)
	require.Equal(t, int64(len(payload)), headMeta.Size)
	require.Equal(t, lastMod, headMeta.LastModified)
	require.Equal(t, dateHeader, headMeta.ServerDate)

	require.NoError(t, st.DeleteObject(ctx, relKey))
	require.Equal(t, wantWirePath, gotDeletePath)
}

func TestS3Store_ErrorMapping_412_409ConditionalConflict_And_404(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	diskID := uuid.Must(uuid.NewV7())
	manifestKey := syncer.ManifestKey(diskID)

	t.Run("PutObject_412_MapsToErrPreconditionFailed", func(t *testing.T) {
		t.Parallel()
		var gotIfMatch atomic.Value
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotIfMatch.Store(r.Header.Get("If-Match"))
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`))
		}))
		t.Cleanup(srv.Close)

		st := newTestStore(t, srv.URL, "")
		_, err := st.PutObject(ctx, manifestKey, []byte(`{}`), syncer.PutOptions{IfMatch: `"etag-old"`})
		require.ErrorIs(t, err, syncer.ErrPreconditionFailed)
		require.Equal(t, `"etag-old"`, gotIfMatch.Load())
	})

	t.Run("PutObject_409ConditionalRequestConflict_MapsToErrPreconditionFailed", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`<Error><Code>ConditionalRequestConflict</Code><Message>A conflicting conditional operation is currently in progress</Message></Error>`))
		}))
		t.Cleanup(srv.Close)

		st := newTestStore(t, srv.URL, "")
		_, err := st.PutObject(ctx, manifestKey, []byte(`{}`), syncer.PutOptions{IfNoneMatch: "*"})
		require.ErrorIs(t, err, syncer.ErrPreconditionFailed)
	})

	t.Run("GetAndHead_404_MapsToErrObjectNotFound", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`))
		}))
		t.Cleanup(srv.Close)

		st := newTestStore(t, srv.URL, "")
		_, _, err := st.GetObject(ctx, manifestKey)
		require.ErrorIs(t, err, syncer.ErrObjectNotFound)

		_, err = st.HeadObject(ctx, manifestKey)
		require.ErrorIs(t, err, syncer.ErrObjectNotFound)
	})
}

func TestS3Store_FailClosed_MissingOrInvalidDateAndLastModified(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	diskID := uuid.Must(uuid.NewV7())
	key := syncer.ManifestKey(diskID)
	validDate := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC).Format(http.TimeFormat)

	type tc struct {
		name    string
		wantErr error
		invoke  func(*s3store.Store) error
		serve   func(w http.ResponseWriter, r *http.Request)
	}

	cases := []tc{
		{
			name:    "GetObject_MissingDate",
			wantErr: s3store.ErrMissingServerDate,
			invoke: func(st *s3store.Store) error {
				_, _, err := st.GetObject(ctx, key)
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header()["Date"] = nil
				w.Header().Set("Last-Modified", validDate)
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			},
		},
		{
			name:    "GetObject_InvalidDate",
			wantErr: s3store.ErrMissingServerDate,
			invoke: func(st *s3store.Store) error {
				_, _, err := st.GetObject(ctx, key)
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Date", "not-a-valid-http-date")
				w.Header().Set("Last-Modified", validDate)
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			},
		},
		{
			name:    "GetObject_MissingLastModified",
			wantErr: s3store.ErrMissingLastModified,
			invoke: func(st *s3store.Store) error {
				_, _, err := st.GetObject(ctx, key)
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Date", validDate)
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			},
		},
		{
			name:    "HeadObject_MissingDate",
			wantErr: s3store.ErrMissingServerDate,
			invoke: func(st *s3store.Store) error {
				_, err := st.HeadObject(ctx, key)
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header()["Date"] = nil
				w.Header().Set("Last-Modified", validDate)
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
			},
		},
		{
			name:    "HeadObject_MissingLastModified",
			wantErr: s3store.ErrMissingLastModified,
			invoke: func(st *s3store.Store) error {
				_, err := st.HeadObject(ctx, key)
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Date", validDate)
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
			},
		},
		{
			name:    "PutObject_MissingDate",
			wantErr: s3store.ErrMissingServerDate,
			invoke: func(st *s3store.Store) error {
				_, err := st.PutObject(ctx, key, []byte("x"), syncer.PutOptions{})
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header()["Date"] = nil
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
			},
		},
		{
			name:    "ListObjects_MissingDate",
			wantErr: s3store.ErrMissingServerDate,
			invoke: func(st *s3store.Store) error {
				_, _, err := st.ListObjects(ctx, syncer.DiskPrefix(diskID))
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header()["Date"] = nil
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`))
			},
		},
		{
			name:    "ListObjects_EntryMissingLastModified",
			wantErr: s3store.ErrMissingLastModified,
			invoke: func(st *s3store.Store) error {
				_, _, err := st.ListObjects(ctx, syncer.DiskPrefix(diskID))
				return err
			},
			serve: func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Date", validDate)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><IsTruncated>false</IsTruncated><Contents><Key>disks/` + diskID.String() + `/manifest.json</Key><ETag>"e1"</ETag><Size>12</Size></Contents></ListBucketResult>`))
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(c.serve))
			t.Cleanup(srv.Close)
			st := newTestStore(t, srv.URL, "")
			require.ErrorIs(t, c.invoke(st), c.wantErr)
		})
	}
}

type listBucketResultXML struct {
	XMLName               xml.Name          `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
	Name                  string            `xml:"Name"`
	Prefix                string            `xml:"Prefix"`
	IsTruncated           bool              `xml:"IsTruncated"`
	NextContinuationToken string            `xml:"NextContinuationToken,omitempty"`
	Contents              []listContentsXML `xml:"Contents"`
}

type listContentsXML struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

func TestS3Store_ListObjects_MultiPageEarliestDateAndSymmetricPrefixStrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	diskID := uuid.Must(uuid.NewV7())
	pack1 := syncer.PackObjectKey(diskID, uuid.Must(uuid.NewV7()))
	pack2 := syncer.PackObjectKey(diskID, uuid.Must(uuid.NewV7()))

	page1Date := time.Date(2026, 12, 3, 12, 0, 10, 0, time.UTC)
	page2Date := time.Date(2026, 12, 3, 12, 0, 4, 0, time.UTC)
	lm1 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	lm2 := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)

	var (
		pages      atomic.Int32
		reqMu      sync.Mutex
		listTypes  []string
		prefixes   []string
		tokens     []string
		marshalErr error
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.URL.Query().Get("continuation-token")
		reqMu.Lock()
		listTypes = append(listTypes, r.URL.Query().Get("list-type"))
		prefixes = append(prefixes, r.URL.Query().Get("prefix"))
		tokens = append(tokens, token)
		reqMu.Unlock()

		var resp listBucketResultXML
		if token == "" {
			pages.Add(1)
			w.Header().Set("Date", page1Date.Format(http.TimeFormat))
			resp = listBucketResultXML{
				Name:                  "test-bucket",
				Prefix:                "ns/sub/" + syncer.DiskPrefix(diskID),
				IsTruncated:           true,
				NextContinuationToken: "tok-page-2",
				Contents: []listContentsXML{
					{
						Key:          "ns/sub/" + pack1,
						LastModified: lm1.Format(time.RFC3339),
						ETag:         `"etag-p1"`,
						Size:         1024,
					},
				},
			}
		} else {
			pages.Add(1)
			w.Header().Set("Date", page2Date.Format(http.TimeFormat))
			resp = listBucketResultXML{
				Name:        "test-bucket",
				Prefix:      "ns/sub/" + syncer.DiskPrefix(diskID),
				IsTruncated: false,
				Contents: []listContentsXML{
					{
						Key:          "ns/sub/" + pack2,
						LastModified: lm2.Format(time.RFC3339),
						ETag:         `"etag-p2"`,
						Size:         2048,
					},
				},
			}
		}

		raw, err := xml.Marshal(resp)
		if err != nil {
			reqMu.Lock()
			marshalErr = err
			reqMu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(raw)
	}))
	t.Cleanup(srv.Close)

	st := newTestStore(t, srv.URL, "ns/sub/")
	objs, serverDate, err := st.ListObjects(ctx, syncer.DiskPrefix(diskID))
	require.NoError(t, err)
	require.NoError(t, marshalErr)
	require.Equal(t, int32(2), pages.Load())
	require.Equal(t, []string{"2", "2"}, listTypes)
	require.Equal(t, []string{"ns/sub/" + syncer.DiskPrefix(diskID), "ns/sub/" + syncer.DiskPrefix(diskID)}, prefixes)
	require.Equal(t, []string{"", "tok-page-2"}, tokens)
	require.Equal(t, page2Date, serverDate, "must return earliest page Date conservatively for orphan grace")
	require.Len(t, objs, 2)
	require.Equal(t, pack1, objs[0].Key)
	require.Equal(t, `"etag-p1"`, objs[0].ETag)
	require.Equal(t, int64(1024), objs[0].Size)
	require.Equal(t, lm1, objs[0].LastModified)
	require.Equal(t, pack2, objs[1].Key)
	require.Equal(t, `"etag-p2"`, objs[1].ETag)
	require.Equal(t, int64(2048), objs[1].Size)
	require.Equal(t, lm2, objs[1].LastModified)
}

func TestS3Store_DeleteObject_PermanentAndKeyPrefixGuards_RejectBeforeCallingS3(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	diskID := uuid.Must(uuid.NewV7())

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	st := newTestStore(t, srv.URL, "env-prefix")

	require.ErrorIs(t, st.DeleteObject(ctx, syncer.ManifestKey(diskID)), syncer.ErrPermanentObjectDeleteForbidden)
	require.ErrorIs(t, st.DeleteObject(ctx, syncer.GCLockKey(diskID)), syncer.ErrPermanentObjectDeleteForbidden)
	require.ErrorIs(t, st.DeleteObject(ctx, "disks/"+diskID.String()+"/packs/../manifest.json"), syncer.ErrPermanentObjectDeleteForbidden)

	invalidKeys := []string{
		"",
		"unrelated/object.bin",
		"disks/not-a-uuid/packs/a.pack",
		"disks/" + uuid.Nil.String() + "/packs/a.pack",
		"disks/" + diskID.String() + "/packs/../other.pack",
		"disks/" + diskID.String() + "/ssts/sub/a.sst",
		"disks/" + diskID.String() + "/other/a.bin",
		"../escape/packs/a.pack",
	}
	for _, badKey := range invalidKeys {
		err := st.DeleteObject(ctx, badKey)
		require.ErrorIs(t, err, syncer.ErrInvalid, "key %q must be rejected before calling S3", badKey)
	}

	require.Zero(t, calls.Load(), "forbidden or invalid DeleteObject keys must never invoke S3 HTTP")

	validSST := syncer.SSTObjectKey(diskID, uuid.Must(uuid.NewV7()))
	require.NoError(t, st.DeleteObject(ctx, validSST))
	require.Equal(t, int32(1), calls.Load())
	require.True(t, strings.HasPrefix(validSST, "disks/"))
}

func TestS3Store_BoundedResponseHeaderTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	st, err := s3store.New(s3store.Config{
		Endpoint:              srv.URL,
		Region:                "us-east-1",
		Bucket:                "test-bucket",
		AccessKeyID:           "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey:       "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		UsePathStyle:          true,
		ResponseHeaderTimeout: 60 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = st.HeadObject(ctx, syncer.ManifestKey(uuid.Must(uuid.NewV7())))
	require.Error(t, err)
}
