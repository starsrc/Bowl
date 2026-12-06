//go:build linux

package uffd

import (
	"encoding/binary"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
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
