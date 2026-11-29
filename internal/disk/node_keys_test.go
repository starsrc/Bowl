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
	lid := uuid.MustParse("01936a1b-1234-7000-8000-000000000042")

	entryPrefix := dk.LayerEntryPrefix(lid, 7)
	entryKey := dk.LayerEntryKey(lid, 7, []byte("hello.txt"))
	require.Len(t, entryPrefix, LayerEntryPrefixLen)
	require.Equal(t, len(entryPrefix), DiskSplitKey(entryKey))
	require.Equal(t, entryPrefix, entryKey[:DiskSplitKey(entryKey)])
	require.Equal(t, len(entryPrefix), DiskSplitKey(entryPrefix))

	xattrPrefix := dk.LayerXattrPrefix(lid, 7)
	xattrKey := dk.LayerXattrKey(lid, 7, []byte("user.tag"))
	require.Len(t, xattrPrefix, LayerXattrPrefixLen)
	require.Equal(t, len(xattrPrefix), DiskSplitKey(xattrKey))
	require.Equal(t, xattrPrefix, xattrKey[:DiskSplitKey(xattrKey)])
	require.Equal(t, len(xattrPrefix), DiskSplitKey(xattrPrefix))

	extentPrefix := dk.LayerExtentPrefix(lid, 7)
	extentKey := dk.LayerExtentKey(lid, 7, 99)
	require.Len(t, extentPrefix, LayerExtentPrefixLen)
	require.Equal(t, len(extentPrefix), DiskSplitKey(extentKey))
	require.Equal(t, extentPrefix, extentKey[:DiskSplitKey(extentKey)])
	require.Equal(t, len(extentPrefix), DiskSplitKey(extentPrefix))

	parentPrefix := dk.LayerParentPrefix(lid, 7)
	parentKey := dk.LayerParentKey(lid, 7, 13)
	require.Len(t, parentPrefix, LayerParentPrefixLen)
	require.Equal(t, len(parentPrefix), DiskSplitKey(parentKey))
	require.Equal(t, parentPrefix, parentKey[:DiskSplitKey(parentKey)])
	require.Equal(t, len(parentPrefix), DiskSplitKey(parentPrefix))

	inodeKey := dk.LayerInodeKey(lid, 7)
	require.Equal(t, len(inodeKey), DiskSplitKey(inodeKey))

	orphanKey := dk.LayerOrphanKey(lid, 7)
	require.Equal(t, len(orphanKey), DiskSplitKey(orphanKey))

	metaDiskKey := dk.MetaDiskKey()
	require.Equal(t, len(metaDiskKey), DiskSplitKey(metaDiskKey))

	short := []byte("l:short")
	require.Equal(t, len(short), DiskSplitKey(short))
}

func TestDiskKeys_EncodeDecode(t *testing.T) {
	t.Parallel()

	dk := newDiskKeys()
	id1 := uuid.MustParse("01936a1b-1234-7000-8000-000000000001")
	id2 := uuid.MustParse("01936a1b-1234-7000-8000-000000000002")
	id3 := uuid.MustParse("01936a1b-1234-7000-8000-000000000003")
	id4 := uuid.MustParse("01936a1b-1234-7000-8000-000000000004")
	id5 := uuid.MustParse("01936a1b-1234-7000-8000-000000000005")
	id6 := uuid.MustParse("01936a1b-1234-7000-8000-000000000006")
	id7 := uuid.MustParse("01936a1b-1234-7000-8000-000000000007")

	cmtID, err := dk.DecodeMetaCommitKey(dk.MetaCommitKey(id1))
	require.NoError(t, err)
	require.Equal(t, id1, cmtID)
	_, err = dk.DecodeMetaCommitKey([]byte("meta:commit:short"))
	require.ErrorIs(t, err, ErrInvalidKey)

	lid, ino, err := dk.DecodeLayerInodeKey(dk.LayerInodeKey(id2, 9))
	require.NoError(t, err)
	require.Equal(t, id2, lid)
	require.Equal(t, uint64(9), ino)

	lid, parent, name, err := dk.DecodeLayerEntryKey(dk.LayerEntryKey(id3, 10, []byte("file.txt")))
	require.NoError(t, err)
	require.Equal(t, id3, lid)
	require.Equal(t, uint64(10), parent)
	require.Equal(t, []byte("file.txt"), name)

	lid, ino, xname, err := dk.DecodeLayerXattrKey(dk.LayerXattrKey(id4, 11, []byte("user.k")))
	require.NoError(t, err)
	require.Equal(t, id4, lid)
	require.Equal(t, uint64(11), ino)
	require.Equal(t, []byte("user.k"), xname)

	lid, ino, err = dk.DecodeLayerOrphanKey(dk.LayerOrphanKey(id5, 12))
	require.NoError(t, err)
	require.Equal(t, id5, lid)
	require.Equal(t, uint64(12), ino)

	lid, ino, logicalEnd, err := dk.DecodeLayerExtentKey(dk.LayerExtentKey(id6, 13, 14))
	require.NoError(t, err)
	require.Equal(t, id6, lid)
	require.Equal(t, uint64(13), ino)
	require.Equal(t, uint64(14), logicalEnd)

	lid, ino, pdir, err := dk.DecodeLayerParentKey(dk.LayerParentKey(id7, 15, 16))
	require.NoError(t, err)
	require.Equal(t, id7, lid)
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

	cID := uuid.MustParse("01936a1b-5678-7000-8000-0000000000cd")
	cTok := EncodeCommitPageCursor(cID)
	cRaw, err := base64.RawURLEncoding.DecodeString(cTok)
	require.NoError(t, err)
	var cObj struct {
		CID string `json:"cid"`
	}
	require.NoError(t, json.Unmarshal(cRaw, &cObj))
	require.Equal(t, cID.String(), cObj.CID)

	gotCID, err := DecodeCommitPageCursor(cTok)
	require.NoError(t, err)
	require.Equal(t, cID, gotCID)

	for _, bad := range []string{
		"!!!",
		base64.RawURLEncoding.EncodeToString([]byte(`{"cid":""}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"cid":"not-a-uuid"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"cid":"00000000-0000-0000-0000-000000000000"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"cid":"01936a1b-5678-7000-8000-0000000000cd","x":1}`)),
	} {
		_, decErr := DecodeCommitPageCursor(bad)
		require.ErrorIs(t, decErr, ErrInvalid)
	}
}
