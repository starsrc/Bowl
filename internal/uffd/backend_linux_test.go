//go:build linux

package uffd

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestC6Step42_Linux_UFFDIoctlABISizesAndEventDecode(t *testing.T) {
	require.Equal(t, uintptr(16), unsafe.Sizeof(uffdioRange{}))
	require.Equal(t, uintptr(40), unsafe.Sizeof(uffdioCopy{}))
	require.Equal(t, uintptr(32), unsafe.Sizeof(uffdioZeroPage{}))
	require.Equal(t, uintptr(40), unsafe.Sizeof(uffdioMove{}))
	require.Equal(t, uintptr(32), unsafe.Sizeof(uffdMsg{}))

	var raw [uffdMsgSize]byte
	raw[0] = byte(EventPageFault)
	binary.NativeEndian.PutUint64(raw[8:16], 0x1)
	binary.NativeEndian.PutUint64(raw[16:24], 0x40001000)

	ev := decodeLinuxUFFDMsg(raw[:])
	require.Equal(t, EventPageFault, ev.Kind)
	require.Equal(t, uint64(0x1), ev.Flags)
	require.Equal(t, uint64(0x40001000), ev.Address)
}

func TestC6Step42_Linux_BackendConcurrentCancelAndCloseWakePipeRaceFree(t *testing.T) {
	for range 16 {
		var pipeFDs [2]int
		require.NoError(t, unix.Pipe2(pipeFDs[:], unix.O_NONBLOCK|unix.O_CLOEXEC))

		backend, err := NewLinuxBackend(pipeFDs[0])
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = backend.ReadEvent(ctx)
		})
		wg.Go(func() {
			cancel()
		})
		wg.Go(func() {
			_ = backend.Close()
		})
		wg.Wait()
		_ = unix.Close(pipeFDs[1])
	}
}
