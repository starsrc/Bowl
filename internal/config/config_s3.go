package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultS3MaxConcurrentSyncs    = 4
	DefaultS3ResponseHeaderTimeout = 30 * time.Second
	redactedSecretValue            = "[REDACTED]"
)

type S3Config struct {
	EndpointVal              string        `env:"STORAGE_S3_ENDPOINT"`
	RegionVal                string        `env:"STORAGE_S3_REGION"`
	BucketVal                string        `env:"STORAGE_S3_BUCKET"`
	PrefixVal                string        `env:"STORAGE_S3_PREFIX"`
	AccessKeyIDVal           string        `env:"STORAGE_S3_ACCESS_KEY_ID"`
	SecretAccessKeyVal       string        `env:"STORAGE_S3_SECRET_ACCESS_KEY"`
	PathStyleVal             bool          `env:"STORAGE_S3_PATH_STYLE" envDefault:"false"`
	MaxConcurrentSyncsVal    int           `env:"STORAGE_S3_MAX_CONCURRENT_SYNCS" envDefault:"4"`
	ResponseHeaderTimeoutVal time.Duration `env:"STORAGE_S3_RESPONSE_HEADER_TIMEOUT" envDefault:"30s"`
}

var _ slog.LogValuer = S3Config{}

func (c S3Config) Enabled() bool {
	return strings.TrimSpace(c.BucketVal) != ""
}

func (c S3Config) Endpoint() string {
	return strings.TrimSpace(c.EndpointVal)
}

func (c S3Config) Region() string {
	return strings.TrimSpace(c.RegionVal)
}

func (c S3Config) Bucket() string {
	return strings.TrimSpace(c.BucketVal)
}

func (c S3Config) Prefix() string {
	return strings.Trim(strings.TrimSpace(c.PrefixVal), "/")
}

func (c S3Config) AccessKeyID() string {
	return strings.TrimSpace(c.AccessKeyIDVal)
}

func (c S3Config) SecretAccessKey() string {
	return strings.TrimSpace(c.SecretAccessKeyVal)
}

func (c S3Config) PathStyle() bool {
	return c.PathStyleVal
}

func (c S3Config) MaxConcurrentSyncs() int {
	if c.MaxConcurrentSyncsVal <= 0 {
		return DefaultS3MaxConcurrentSyncs
	}
	return c.MaxConcurrentSyncsVal
}

func (c S3Config) ResponseHeaderTimeout() time.Duration {
	if c.ResponseHeaderTimeoutVal <= 0 {
		return DefaultS3ResponseHeaderTimeout
	}
	return c.ResponseHeaderTimeoutVal
}

func (c *S3Config) Validate() error {
	if c.MaxConcurrentSyncsVal <= 0 {
		return fmt.Errorf("invalid s3 max concurrent syncs %d: must be positive", c.MaxConcurrentSyncsVal)
	}
	if c.ResponseHeaderTimeoutVal <= 0 {
		return fmt.Errorf("invalid s3 response header timeout %s: must be positive", c.ResponseHeaderTimeoutVal)
	}

	bucket := c.Bucket()
	endpoint := c.Endpoint()
	region := c.Region()
	prefix := c.Prefix()
	accessKey := c.AccessKeyID()
	secretKey := c.SecretAccessKey()

	if bucket == "" {
		if endpoint != "" || region != "" || prefix != "" || accessKey != "" || secretKey != "" || c.PathStyleVal {
			return errors.New("partial s3 config requires STORAGE_S3_BUCKET to be set")
		}
		return nil
	}

	if region == "" {
		return errors.New("STORAGE_S3_REGION is required when STORAGE_S3_BUCKET is set")
	}
	if accessKey == "" || secretKey == "" {
		return errors.New("STORAGE_S3_ACCESS_KEY_ID and STORAGE_S3_SECRET_ACCESS_KEY are required when STORAGE_S3_BUCKET is set")
	}
	if endpoint != "" {
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("invalid STORAGE_S3_ENDPOINT %q: must be an http or https URL with host", endpoint)
		}
	}
	if strings.ContainsRune(prefix, '\x00') {
		return errors.New("invalid STORAGE_S3_PREFIX: must not contain NUL byte")
	}
	for seg := range strings.SplitSeq(prefix, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("invalid STORAGE_S3_PREFIX %q: must not contain dot segments", prefix)
		}
	}
	return nil
}

func redactCredential(val string) string {
	if strings.TrimSpace(val) == "" {
		return ""
	}
	return redactedSecretValue
}

func (c S3Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("enabled", c.Enabled()),
		slog.String("endpoint", c.Endpoint()),
		slog.String("region", c.Region()),
		slog.String("bucket", c.Bucket()),
		slog.String("prefix", c.Prefix()),
		slog.String("access_key_id", redactCredential(c.AccessKeyID())),
		slog.String("secret_access_key", redactCredential(c.SecretAccessKey())),
		slog.Bool("path_style", c.PathStyle()),
		slog.Int("max_concurrent_syncs", c.MaxConcurrentSyncs()),
		slog.Duration("response_header_timeout", c.ResponseHeaderTimeout()),
	)
}
