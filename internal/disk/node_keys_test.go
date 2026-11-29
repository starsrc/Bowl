package disk

import (
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestDiskSplitKey_LayerKeysAndMetaKeys(t *testing.T) {
	t.Parallel()

	dk := newDiskKeys()

	entryPrefix := dk.LayerEntryPrefix(42, 7)
	entryKey := dk.LayerEntryKey(42, 7, []byte("hello.txt"))
	require.Len(t, entryPrefix, LayerEntryPrefixLen)
	require.Equal(t, len(entryPrefix), DiskSplitKey(entryKey))
	require.Equal(t, entryPrefix, entryKey[:DiskSplitKey(entryKey)])
	require.Equal(t, len(entryPrefix), DiskSplitKey(entryPrefix))

	xattrPrefix := dk.LayerXattrPrefix(42, 7)
	xattrKey := dk.LayerXattrKey(42, 7, []byte("user.tag"))
	require.Len(t, xattrPrefix, LayerXattrPrefixLen)
	require.Equal(t, len(xattrPrefix), DiskSplitKey(xattrKey))
	require.Equal(t, xattrPrefix, xattrKey[:DiskSplitKey(xattrKey)])
	require.Equal(t, len(xattrPrefix), DiskSplitKey(xattrPrefix))

	extentPrefix := dk.LayerExtentPrefix(42, 7)
	extentKey := dk.LayerExtentKey(42, 7, 99)
	require.Len(t, extentPrefix, LayerExtentPrefixLen)
	require.Equal(t, len(extentPrefix), DiskSplitKey(extentKey))
	require.Equal(t, extentPrefix, extentKey[:DiskSplitKey(extentKey)])
	require.Equal(t, len(extentPrefix), DiskSplitKey(extentPrefix))

	parentPrefix := dk.LayerParentPrefix(42, 7)
	parentKey := dk.LayerParentKey(42, 7, 13)
	require.Len(t, parentPrefix, LayerParentPrefixLen)
	require.Equal(t, len(parentPrefix), DiskSplitKey(parentKey))
	require.Equal(t, parentPrefix, parentKey[:DiskSplitKey(parentKey)])
	require.Equal(t, len(parentPrefix), DiskSplitKey(parentPrefix))

	inodeKey := dk.LayerInodeKey(42, 7)
	require.Equal(t, len(inodeKey), DiskSplitKey(inodeKey))

	orphanKey := dk.LayerOrphanKey(42, 7)
	require.Equal(t, len(orphanKey), DiskSplitKey(orphanKey))

	metaDiskKey := dk.MetaDiskKey()
	require.Equal(t, len(metaDiskKey), DiskSplitKey(metaDiskKey))

	short := []byte("l:short")
	require.Equal(t, len(short), DiskSplitKey(short))
}

func TestDiskKeys_EncodeDecode(t *testing.T) {
	t.Parallel()

	dk := newDiskKeys()

	cmtID, err := dk.DecodeMetaCommitKey(dk.MetaCommitKey(77))
	require.NoError(t, err)
	require.Equal(t, uint64(77), cmtID)
	_, err = dk.DecodeMetaCommitKey([]byte("meta:commit:short"))
	require.ErrorIs(t, err, ErrInvalidKey)

	lid, ino, err := dk.DecodeLayerInodeKey(dk.LayerInodeKey(3, 9))
	require.NoError(t, err)
	require.Equal(t, uint64(3), lid)
	require.Equal(t, uint64(9), ino)

	lid, parent, name, err := dk.DecodeLayerEntryKey(dk.LayerEntryKey(4, 10, []byte("file.txt")))
	require.NoError(t, err)
	require.Equal(t, uint64(4), lid)
	require.Equal(t, uint64(10), parent)
	require.Equal(t, []byte("file.txt"), name)

	lid, ino, xname, err := dk.DecodeLayerXattrKey(dk.LayerXattrKey(5, 11, []byte("user.k")))
	require.NoError(t, err)
	require.Equal(t, uint64(5), lid)
	require.Equal(t, uint64(11), ino)
	require.Equal(t, []byte("user.k"), xname)

	lid, ino, err = dk.DecodeLayerOrphanKey(dk.LayerOrphanKey(6, 12))
	require.NoError(t, err)
	require.Equal(t, uint64(6), lid)
	require.Equal(t, uint64(12), ino)

	lid, ino, logicalEnd, err := dk.DecodeLayerExtentKey(dk.LayerExtentKey(7, 13, 14))
	require.NoError(t, err)
	require.Equal(t, uint64(7), lid)
	require.Equal(t, uint64(13), ino)
	require.Equal(t, uint64(14), logicalEnd)

	lid, ino, pdir, err := dk.DecodeLayerParentKey(dk.LayerParentKey(8, 15, 16))
	require.NoError(t, err)
	require.Equal(t, uint64(8), lid)
	require.Equal(t, uint64(15), ino)
	require.Equal(t, uint64(16), pdir)
}

func TestCursorPagination_FormatAndValidation(t *testing.T) {
	t.Parallel()

	sz, err := NormalizePageSize(0)
	require.NoError(t, err)
	require.Equal(t, DefaultPageSize, sz)

	sz, err = NormalizePageSize(100)
	require.NoError(t, err)
	require.Equal(t, uint32(100), sz)

	_, err = NormalizePageSize(MaxPageSize + 1)
	require.ErrorIs(t, err, ErrInvalid)

	ts := time.Date(2026, 11, 26, 12, 34, 56, 789000000, time.UTC)
	id := uuid.MustParse("01936a1b-1234-7000-8000-0000000000ab")
	tok := EncodeDiskPageCursor(ts, id)
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	require.NoError(t, err)
	var diskObj struct {
		T  int64  `json:"t"`
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal(raw, &diskObj))
	require.Equal(t, ts.UnixMicro(), diskObj.T)
	require.Equal(t, id.String(), diskObj.ID)

	gotTS, gotID, err := DecodeDiskPageCursor(tok)
	require.NoError(t, err)
	require.Equal(t, ts, gotTS)
	require.Equal(t, id, gotID)

	for _, bad := range []string{"!!!", base64.RawURLEncoding.EncodeToString([]byte(`{"t":1,"id":"not-a-uuid"}`)), base64.RawURLEncoding.EncodeToString([]byte(`{"t":1}`)), base64.RawURLEncoding.EncodeToString([]byte(`{"t":1,"id":"00000000-0000-0000-0000-000000000000"}`)), base64.RawURLEncoding.EncodeToString([]byte(`{"t":1,"id":"01936a1b-1234-7000-8000-0000000000ab","extra":1}`))} {
		_, _, decErr := DecodeDiskPageCursor(bad)
		require.ErrorIs(t, decErr, ErrInvalid)
	}

	cTok := EncodeCommitPageCursor(42)
	cRaw, err := base64.RawURLEncoding.DecodeString(cTok)
	require.NoError(t, err)
	var cObj struct {
		CID uint64 `json:"cid"`
	}
	require.NoError(t, json.Unmarshal(cRaw, &cObj))
	require.Equal(t, uint64(42), cObj.CID)

	gotCID, err := DecodeCommitPageCursor(cTok)
	require.NoError(t, err)
	require.Equal(t, uint64(42), gotCID)

	for _, bad := range []string{"!!!", base64.RawURLEncoding.EncodeToString([]byte(`{"cid":0}`)), base64.RawURLEncoding.EncodeToString([]byte(`{}`)), base64.RawURLEncoding.EncodeToString([]byte(`{"cid":5,"x":1}`))} {
		_, decErr := DecodeCommitPageCursor(bad)
		require.ErrorIs(t, decErr, ErrInvalid)
	}
}
