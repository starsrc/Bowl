package config_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/config"
)

func TestC3Step18_MetaConfig_DefaultMemTableSizeIs512KiBAndHonorsOverride(t *testing.T) {
	t.Setenv("STORAGE_MEMTABLE_SIZE_BYTES", "")
	t.Setenv("BOWL_AUTH_TOKEN", "test-step18-token")

	cfg, err := config.Load()
	require.NoError(t, err)
	gotDefault := config.DefaultMemTableSizeBytes
	require.Equal(t, int64(512<<10), gotDefault)
	require.Equal(t, int64(524288), cfg.Meta.MemTableSizeBytes())

	t.Setenv("STORAGE_MEMTABLE_SIZE_BYTES", "2097152")
	cfgOverride, err := config.Load()
	require.NoError(t, err)
	require.Equal(t, int64(2097152), cfgOverride.Meta.MemTableSizeBytes())
}
