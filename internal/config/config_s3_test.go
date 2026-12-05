package config_test

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestS3Config_PureLocalModeWhenUnset(t *testing.T) {
	isolateConfigEnvWithAuth(t)

	cfg, err := loadConfigWithinDeadline(t)
	require.NoError(t, err)
	require.False(t, cfg.S3.Enabled())
	require.Equal(t, config.DefaultS3MaxConcurrentSyncs, cfg.S3.MaxConcurrentSyncs())
	require.Equal(t, config.DefaultS3ResponseHeaderTimeout, cfg.S3.ResponseHeaderTimeout())
}

func TestS3Config_FullConfigValidatesAndParses(t *testing.T) {
	isolateConfigEnvWithAuth(t)
	applyEnvOverrides(t, map[string]string{
		"STORAGE_S3_ENDPOINT":                "http://127.0.0.1:9000",
		"STORAGE_S3_REGION":                  "us-east-1",
		"STORAGE_S3_BUCKET":                  "bowl-sync",
		"STORAGE_S3_PREFIX":                  "/prod/cluster-a/",
		"STORAGE_S3_ACCESS_KEY_ID":           "AKIA_TEST_KEY_ID",
		"STORAGE_S3_SECRET_ACCESS_KEY":       "SUPER_SECRET_KEY_VALUE",
		"STORAGE_S3_PATH_STYLE":              "true",
		"STORAGE_S3_MAX_CONCURRENT_SYNCS":    "8",
		"STORAGE_S3_RESPONSE_HEADER_TIMEOUT": "15s",
	})

	cfg, err := loadConfigWithinDeadline(t)
	require.NoError(t, err)
	require.True(t, cfg.S3.Enabled())
	require.Equal(t, "http://127.0.0.1:9000", cfg.S3.Endpoint())
	require.Equal(t, "us-east-1", cfg.S3.Region())
	require.Equal(t, "bowl-sync", cfg.S3.Bucket())
	require.Equal(t, "prod/cluster-a", cfg.S3.Prefix())
	require.Equal(t, "AKIA_TEST_KEY_ID", cfg.S3.AccessKeyID())
	require.Equal(t, "SUPER_SECRET_KEY_VALUE", cfg.S3.SecretAccessKey())
	require.True(t, cfg.S3.PathStyle())
	require.Equal(t, 8, cfg.S3.MaxConcurrentSyncs())
	require.Equal(t, 15*time.Second, cfg.S3.ResponseHeaderTimeout())
}

func TestS3Config_PartialOrInvalidConfigFailsStartup(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "EndpointWithoutBucket",
			env:  map[string]string{"STORAGE_S3_ENDPOINT": "http://127.0.0.1:9000"},
		},
		{
			name: "CredsWithoutBucket",
			env: map[string]string{
				"STORAGE_S3_ACCESS_KEY_ID":     "ak",
				"STORAGE_S3_SECRET_ACCESS_KEY": "sk",
			},
		},
		{
			name: "PathStyleWithoutBucket",
			env:  map[string]string{"STORAGE_S3_PATH_STYLE": "true"},
		},
		{
			name: "BucketWithoutRegion",
			env: map[string]string{
				"STORAGE_S3_BUCKET":            "bowl-sync",
				"STORAGE_S3_ACCESS_KEY_ID":     "ak",
				"STORAGE_S3_SECRET_ACCESS_KEY": "sk",
			},
		},
		{
			name: "BucketWithoutSecret",
			env: map[string]string{
				"STORAGE_S3_BUCKET":        "bowl-sync",
				"STORAGE_S3_REGION":        "us-east-1",
				"STORAGE_S3_ACCESS_KEY_ID": "ak",
			},
		},
		{
			name: "BucketWithoutAccessKey",
			env: map[string]string{
				"STORAGE_S3_BUCKET":            "bowl-sync",
				"STORAGE_S3_REGION":            "us-east-1",
				"STORAGE_S3_SECRET_ACCESS_KEY": "sk",
			},
		},
		{
			name: "InvalidEndpointScheme",
			env: map[string]string{
				"STORAGE_S3_ENDPOINT":          "ftp://127.0.0.1:9000",
				"STORAGE_S3_BUCKET":            "bowl-sync",
				"STORAGE_S3_REGION":            "us-east-1",
				"STORAGE_S3_ACCESS_KEY_ID":     "ak",
				"STORAGE_S3_SECRET_ACCESS_KEY": "sk",
			},
		},
		{
			name: "ZeroMaxConcurrentSyncs",
			env:  map[string]string{"STORAGE_S3_MAX_CONCURRENT_SYNCS": "0"},
		},
		{
			name: "NegativeResponseHeaderTimeout",
			env:  map[string]string{"STORAGE_S3_RESPONSE_HEADER_TIMEOUT": "-1s"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateConfigEnvWithAuth(t)
			applyEnvOverrides(t, tc.env)
			_, err := loadConfigWithinDeadline(t)
			require.Error(t, err)
		})
	}
}

func TestS3Config_LogValuerRedactsSecrets(t *testing.T) {
	isolateConfigEnvWithAuth(t)
	applyEnvOverrides(t, map[string]string{
		"STORAGE_S3_ENDPOINT":          "https://s3.example.internal:9000",
		"STORAGE_S3_REGION":            "auto",
		"STORAGE_S3_BUCKET":            "bowl-bucket",
		"STORAGE_S3_PREFIX":            "env/a",
		"STORAGE_S3_ACCESS_KEY_ID":     "AKIA_RAW_ACCESS_KEY_9999",
		"STORAGE_S3_SECRET_ACCESS_KEY": "TOP_SECRET_S3_SIGNING_KEY_9999",
		"STORAGE_S3_PATH_STYLE":        "true",
	})

	cfg, err := loadConfigWithinDeadline(t)
	require.NoError(t, err)

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("startup", "s3", cfg.S3)

	out := buf.String()
	require.Contains(t, out, "bowl-bucket")
	require.Contains(t, out, "https://s3.example.internal:9000")
	require.Contains(t, out, "[REDACTED]")
	require.NotContains(t, out, "TOP_SECRET_S3_SIGNING_KEY_9999")
	require.NotContains(t, out, "AKIA_RAW_ACCESS_KEY_9999")
}
