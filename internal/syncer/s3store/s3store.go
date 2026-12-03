package s3store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/syncer"
)

const (
	DefaultResponseHeaderTimeout = 30 * time.Second
	defaultDialTimeout           = 30 * time.Second
	defaultKeepAlive             = 30 * time.Second
	defaultTLSHandshakeTimeout   = 10 * time.Second
	defaultIdleConnTimeout       = 90 * time.Second
	defaultExpectContinueTimeout = 1 * time.Second
	defaultMaxIdleConns          = 64
	defaultMaxIdleConnsPerHost   = 32
)

var (
	ErrMissingServerDate   = errors.New("s3store: missing or invalid HTTP Date header")
	ErrMissingLastModified = errors.New("s3store: missing or zero LastModified timestamp")
)

type serverDateMetadataKey struct{}

type Config struct {
	Endpoint              string
	Region                string
	Bucket                string
	Prefix                string
	AccessKeyID           string
	SecretAccessKey       string
	UsePathStyle          bool
	ResponseHeaderTimeout time.Duration
	HTTPClient            *http.Client
}

type Store struct {
	client *s3.Client
	bucket string
	prefix string
}

var _ syncer.ObjectStore = (*Store)(nil)

func New(cfg Config) (*Store, error) {
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" {
		return nil, fmt.Errorf("%w: bucket is required", syncer.ErrInvalid)
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		return nil, fmt.Errorf("%w: region is required", syncer.ErrInvalid)
	}
	if cfg.ResponseHeaderTimeout < 0 {
		return nil, fmt.Errorf("%w: response header timeout must be non-negative", syncer.ErrInvalid)
	}
	accessKey := strings.TrimSpace(cfg.AccessKeyID)
	secretKey := strings.TrimSpace(cfg.SecretAccessKey)
	if (accessKey == "") != (secretKey == "") {
		return nil, fmt.Errorf("%w: access key id and secret access key must both be set or both empty", syncer.ErrInvalid)
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		respTimeout := cfg.ResponseHeaderTimeout
		if respTimeout == 0 {
			respTimeout = DefaultResponseHeaderTimeout
		}
		httpClient = &http.Client{
			Transport: &http.Transport{
				Proxy: http.ProxyFromEnvironment,
				DialContext: (&net.Dialer{
					Timeout:   defaultDialTimeout,
					KeepAlive: defaultKeepAlive,
				}).DialContext,
				ForceAttemptHTTP2:     true,
				MaxIdleConns:          defaultMaxIdleConns,
				MaxIdleConnsPerHost:   defaultMaxIdleConnsPerHost,
				IdleConnTimeout:       defaultIdleConnTimeout,
				TLSHandshakeTimeout:   defaultTLSHandshakeTimeout,
				ExpectContinueTimeout: defaultExpectContinueTimeout,
				ResponseHeaderTimeout: respTimeout,
			},
		}
	}

	var creds aws.CredentialsProvider = aws.AnonymousCredentials{}
	if accessKey != "" {
		creds = credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")
	}

	opts := s3.Options{
		Region:                     region,
		Credentials:                creds,
		HTTPClient:                 httpClient,
		UsePathStyle:               cfg.UsePathStyle,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		APIOptions: []func(*middleware.Stack) error{
			func(stack *middleware.Stack) error {
				return stack.Deserialize.Add(captureServerDateMiddleware(), middleware.Before)
			},
		},
	}
	if endpoint := strings.TrimSpace(cfg.Endpoint); endpoint != "" {
		opts.BaseEndpoint = aws.String(endpoint)
	}

	return &Store{
		client: s3.New(opts),
		bucket: bucket,
		prefix: strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
	}, nil
}

func captureServerDateMiddleware() middleware.DeserializeMiddleware {
	return middleware.DeserializeMiddlewareFunc("CaptureHTTPDate", func(
		ctx context.Context,
		in middleware.DeserializeInput,
		next middleware.DeserializeHandler,
	) (middleware.DeserializeOutput, middleware.Metadata, error) {
		out, meta, err := next.HandleDeserialize(ctx, in)
		if rawResp, ok := out.RawResponse.(*smithyhttp.Response); ok && rawResp != nil {
			meta.Set(serverDateMetadataKey{}, rawResp.Header.Get("Date"))
		}
		return out, meta, err
	})
}

func extractServerDate(meta middleware.Metadata) (time.Time, error) {
	raw, ok := meta.Get(serverDateMetadataKey{}).(string)
	if !ok {
		return time.Time{}, ErrMissingServerDate
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, ErrMissingServerDate
	}
	parsed, err := http.ParseTime(trimmed)
	if err != nil || parsed.IsZero() {
		if err != nil {
			return time.Time{}, fmt.Errorf("%w: %w", ErrMissingServerDate, err)
		}
		return time.Time{}, ErrMissingServerDate
	}
	return parsed.UTC(), nil
}

func validateObjectKey(key string) error {
	if key == "" || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") || strings.ContainsRune(key, '\x00') {
		return syncer.ErrInvalid
	}
	for seg := range strings.SplitSeq(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return syncer.ErrInvalid
		}
	}
	return nil
}

func validateListPrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if strings.HasPrefix(prefix, "/") || strings.ContainsRune(prefix, '\x00') {
		return syncer.ErrInvalid
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return syncer.ErrInvalid
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return syncer.ErrInvalid
		}
	}
	return nil
}

func validateDeletableKey(key string) error {
	if syncer.IsPermanentKey(key) {
		return syncer.ErrPermanentObjectDeleteForbidden
	}
	if err := validateObjectKey(key); err != nil {
		return err
	}
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[0] != "disks" {
		return syncer.ErrInvalid
	}
	diskID, err := uuid.Parse(parts[1])
	if err != nil || diskID == uuid.Nil {
		return syncer.ErrInvalid
	}
	if parts[2] != "packs" && parts[2] != "ssts" {
		return syncer.ErrInvalid
	}
	if !syncer.IsDataObjectKey(diskID, key) {
		return syncer.ErrInvalid
	}
	return nil
}

func (s *Store) fullKey(relKey string) string {
	if s.prefix == "" {
		return relKey
	}
	return s.prefix + "/" + relKey
}

func (s *Store) fullListPrefix(relPrefix string) string {
	switch {
	case s.prefix == "":
		return relPrefix
	case relPrefix == "":
		return s.prefix + "/"
	default:
		return s.prefix + "/" + relPrefix
	}
}

func (s *Store) stripPrefix(wireKey string) (string, error) {
	if s.prefix == "" {
		return wireKey, nil
	}
	expected := s.prefix + "/"
	if !strings.HasPrefix(wireKey, expected) {
		return "", fmt.Errorf("%w: unexpected key outside configured prefix", syncer.ErrInvalid)
	}
	return strings.TrimPrefix(wireKey, expected), nil
}

func classifyS3Error(err error, conditionalWrite bool) error {
	if err == nil {
		return nil
	}
	var (
		statusCode int
		errorCode  string
	)
	if respErr, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && respErr != nil {
		statusCode = respErr.HTTPStatusCode()
	}
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok && apiErr != nil {
		errorCode = apiErr.ErrorCode()
	}
	if conditionalWrite {
		if condErr := syncer.ClassifyConditionalWriteError(statusCode, errorCode); condErr != nil {
			return fmt.Errorf("%w: %w", condErr, err)
		}
	}
	if statusCode == http.StatusNotFound || errorCode == "NoSuchKey" || errorCode == "NotFound" {
		return fmt.Errorf("%w: %w", syncer.ErrObjectNotFound, err)
	}
	if _, ok := errors.AsType[*types.NoSuchKey](err); ok {
		return fmt.Errorf("%w: %w", syncer.ErrObjectNotFound, err)
	}
	if _, ok := errors.AsType[*types.NotFound](err); ok {
		return fmt.Errorf("%w: %w", syncer.ErrObjectNotFound, err)
	}
	return err
}

func (s *Store) GetObject(ctx context.Context, key string) ([]byte, syncer.ObjectMeta, error) {
	if err := validateObjectKey(key); err != nil {
		return nil, syncer.ObjectMeta{}, err
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	})
	if err != nil {
		return nil, syncer.ObjectMeta{}, classifyS3Error(err, false)
	}
	defer func() {
		if out.Body != nil {
			_ = out.Body.Close()
		}
	}()

	serverDate, dateErr := extractServerDate(out.ResultMetadata)
	if dateErr != nil {
		return nil, syncer.ObjectMeta{}, dateErr
	}
	if out.LastModified == nil || out.LastModified.IsZero() {
		return nil, syncer.ObjectMeta{}, ErrMissingLastModified
	}

	body, readErr := io.ReadAll(out.Body)
	if readErr != nil {
		return nil, syncer.ObjectMeta{}, readErr
	}
	size := int64(len(body))
	if out.ContentLength != nil {
		size = aws.ToInt64(out.ContentLength)
	}

	return body, syncer.ObjectMeta{
		Key:          key,
		ETag:         aws.ToString(out.ETag),
		Size:         size,
		LastModified: out.LastModified.UTC(),
		ServerDate:   serverDate,
	}, nil
}

func (s *Store) HeadObject(ctx context.Context, key string) (syncer.ObjectMeta, error) {
	if err := validateObjectKey(key); err != nil {
		return syncer.ObjectMeta{}, err
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	})
	if err != nil {
		return syncer.ObjectMeta{}, classifyS3Error(err, false)
	}

	serverDate, dateErr := extractServerDate(out.ResultMetadata)
	if dateErr != nil {
		return syncer.ObjectMeta{}, dateErr
	}
	if out.LastModified == nil || out.LastModified.IsZero() {
		return syncer.ObjectMeta{}, ErrMissingLastModified
	}

	return syncer.ObjectMeta{
		Key:          key,
		ETag:         aws.ToString(out.ETag),
		Size:         aws.ToInt64(out.ContentLength),
		LastModified: out.LastModified.UTC(),
		ServerDate:   serverDate,
	}, nil
}

func (s *Store) PutObject(ctx context.Context, key string, body []byte, opts syncer.PutOptions) (syncer.ObjectMeta, error) {
	if err := validateObjectKey(key); err != nil {
		return syncer.ObjectMeta{}, err
	}
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.fullKey(key)),
		Body:          bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
	}
	if opts.IfNoneMatch != "" {
		input.IfNoneMatch = aws.String(opts.IfNoneMatch)
	}
	if opts.IfMatch != "" {
		input.IfMatch = aws.String(opts.IfMatch)
	}
	if opts.ContentType != "" {
		input.ContentType = aws.String(opts.ContentType)
	}

	out, err := s.client.PutObject(ctx, input)
	if err != nil {
		return syncer.ObjectMeta{}, classifyS3Error(err, opts.IfNoneMatch != "" || opts.IfMatch != "")
	}

	serverDate, dateErr := extractServerDate(out.ResultMetadata)
	if dateErr != nil {
		return syncer.ObjectMeta{}, dateErr
	}

	return syncer.ObjectMeta{
		Key:          key,
		ETag:         aws.ToString(out.ETag),
		Size:         int64(len(body)),
		LastModified: serverDate,
		ServerDate:   serverDate,
	}, nil
}

func (s *Store) DeleteObject(ctx context.Context, key string) error {
	if err := validateDeletableKey(key); err != nil {
		return err
	}
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	})
	if err != nil {
		return classifyS3Error(err, false)
	}
	return nil
}

func (s *Store) ListObjects(ctx context.Context, prefix string) ([]syncer.ObjectMeta, time.Time, error) {
	if err := validateListPrefix(prefix); err != nil {
		return nil, time.Time{}, err
	}
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
	}
	if wirePrefix := s.fullListPrefix(prefix); wirePrefix != "" {
		input.Prefix = aws.String(wirePrefix)
	}

	paginator := s3.NewListObjectsV2Paginator(s.client, input)
	var (
		items        []syncer.ObjectMeta
		earliestDate time.Time
	)

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, time.Time{}, classifyS3Error(err, false)
		}
		pageDate, dateErr := extractServerDate(page.ResultMetadata)
		if dateErr != nil {
			return nil, time.Time{}, dateErr
		}
		if earliestDate.IsZero() || pageDate.Before(earliestDate) {
			earliestDate = pageDate
		}

		for _, obj := range page.Contents {
			if obj.LastModified == nil || obj.LastModified.IsZero() {
				return nil, time.Time{}, ErrMissingLastModified
			}
			relKey, stripErr := s.stripPrefix(aws.ToString(obj.Key))
			if stripErr != nil {
				return nil, time.Time{}, stripErr
			}
			items = append(items, syncer.ObjectMeta{
				Key:          relKey,
				ETag:         aws.ToString(obj.ETag),
				Size:         aws.ToInt64(obj.Size),
				LastModified: obj.LastModified.UTC(),
				ServerDate:   pageDate,
			})
		}
	}

	if earliestDate.IsZero() {
		return nil, time.Time{}, ErrMissingServerDate
	}
	return items, earliestDate, nil
}
