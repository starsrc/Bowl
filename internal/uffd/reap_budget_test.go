package uffd

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestC6Step42_REAPRecorder_DeduplicatesPreservesOrderCapsBudgetAndValidatesBinaryFormat(t *testing.T) {
	rec, err := NewREAPRecorder(4096, 3*4096)
	require.NoError(t, err)

	require.True(t, rec.Record(16384))
	require.True(t, rec.Record(4096))
	require.False(t, rec.Record(16384))
	require.False(t, rec.Record(123))
	require.True(t, rec.Record(8192))
	require.False(t, rec.Record(32768))

	require.Equal(t, []uint64{16384, 4096, 8192}, rec.Offsets())
	require.Equal(t, uint64(3*4096), rec.Bytes())

	reapPath := filepath.Join(t.TempDir(), "snap.reap")
	require.NoError(t, rec.SaveFile(reapPath))

	info, err := os.Stat(reapPath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	pageSize, loaded, err := LoadREAPFile(reapPath, 3*4096)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), pageSize)
	require.Equal(t, []uint64{16384, 4096, 8192}, loaded)

	_, _, err = LoadREAPFile(reapPath, 2*4096)
	require.ErrorIs(t, err, ErrInvalidREAPFile)

	raw, err := os.ReadFile(reapPath)
	require.NoError(t, err)

	corrupted := append([]byte(nil), raw...)
	corrupted[len(corrupted)-1] ^= 0xFF
	_, _, err = DecodeREAP(bytes.NewReader(corrupted), 0)
	require.ErrorIs(t, err, ErrInvalidREAPFile)

	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 'X'
	_, _, err = DecodeREAP(bytes.NewReader(badMagic), 0)
	require.ErrorIs(t, err, ErrInvalidREAPFile)

	truncated := raw[:len(raw)-4]
	_, _, err = DecodeREAP(bytes.NewReader(truncated), 0)
	require.ErrorIs(t, err, ErrInvalidREAPFile)

	trailing := append(append([]byte(nil), raw...), 0x01)
	_, _, err = DecodeREAP(bytes.NewReader(trailing), 0)
	require.ErrorIs(t, err, ErrInvalidREAPFile)
}

func TestC6Step42_GlobalBudget_EnforcesDualPerVMAndNodeGlobalCapsAndReleasesCleanly(t *testing.T) {
	defaultBudget := NewGlobalBudget(0)
	require.Equal(t, DefaultGlobalREAPMaxBytes, defaultBudget.Limit())
	defaultLease := defaultBudget.NewVMLease(0)
	require.Equal(t, DefaultPerVMREAPMaxBytes, defaultLease.Limit())

	global := NewGlobalBudget(20480)
	vm1 := global.NewVMLease(12288)
	vm2 := global.NewVMLease(12288)

	require.True(t, vm1.Acquire(4096))
	require.True(t, vm1.Acquire(4096))
	require.True(t, vm1.Acquire(4096))
	require.False(t, vm1.Acquire(4096))
	require.Equal(t, uint64(12288), vm1.Used())
	require.Equal(t, uint64(12288), global.Used())
	require.Equal(t, uint64(8192), global.Available())

	require.True(t, vm2.Acquire(4096))
	require.True(t, vm2.Acquire(4096))
	require.False(t, vm2.Acquire(4096))
	require.Equal(t, uint64(8192), vm2.Used())
	require.Equal(t, uint64(20480), global.Used())
	require.Equal(t, uint64(0), global.Available())

	vm1.Release()
	vm1.Release()
	require.False(t, vm1.Acquire(4096))
	require.Equal(t, uint64(0), vm1.Used())
	require.Equal(t, uint64(8192), global.Used())
	require.Equal(t, uint64(12288), global.Available())

	require.True(t, vm2.Acquire(4096))
	require.Equal(t, uint64(12288), vm2.Used())
	vm2.Release()
	require.Equal(t, uint64(0), global.Used())
	require.Equal(t, uint64(20480), global.Available())

	concurrentGlobal := NewGlobalBudget(16 * 4096)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			lease := concurrentGlobal.NewVMLease(4 * 4096)
			for range 6 {
				_ = lease.Acquire(4096)
			}
			lease.Release()
		})
	}
	wg.Wait()
	require.Equal(t, uint64(0), concurrentGlobal.Used())
}
