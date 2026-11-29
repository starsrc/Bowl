package disk

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const (
	DefaultPageSize uint32 = 50
	MaxPageSize     uint32 = 1000
)

type diskPageCursor struct {
	CreatedAtMicro *int64 `json:"t"`
	DiskID         string `json:"id"`
}

type commitPageCursor struct {
	CommitID string `json:"cid"`
}

func NormalizePageSize(pageSize uint32) (uint32, error) {
	if pageSize == 0 {
		return DefaultPageSize, nil
	}
	if pageSize > MaxPageSize {
		return 0, fmt.Errorf("%w: page_size %d exceeds max %d", ErrInvalid, pageSize, MaxPageSize)
	}
	return pageSize, nil
}

func EncodeDiskPageCursor(createdAt time.Time, diskID uuid.UUID) string {
	us := createdAt.UTC().UnixMicro()
	raw, err := json.Marshal(diskPageCursor{
		CreatedAtMicro: &us,
		DiskID:         diskID.String(),
	})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func DecodeDiskPageCursor(token string) (time.Time, uuid.UUID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: invalid page_token base64 encoding", ErrInvalid)
	}
	var cursor diskPageCursor
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&cursor); err != nil || dec.More() || cursor.CreatedAtMicro == nil || cursor.DiskID == "" {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: malformed disk page_token payload", ErrInvalid)
	}
	id, err := uuid.Parse(cursor.DiskID)
	if err != nil || id == uuid.Nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: invalid page_token disk_id", ErrInvalid)
	}
	return time.UnixMicro(*cursor.CreatedAtMicro).UTC(), id, nil
}

func EncodeCommitPageCursor(commitID uuid.UUID) string {
	raw, err := json.Marshal(commitPageCursor{
		CommitID: commitID.String(),
	})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func DecodeCommitPageCursor(token string) (uuid.UUID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: invalid commit page_token base64 encoding", ErrInvalid)
	}
	var cursor commitPageCursor
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&cursor); err != nil || dec.More() || cursor.CommitID == "" {
		return uuid.Nil, fmt.Errorf("%w: malformed commit page_token payload", ErrInvalid)
	}
	id, err := uuid.Parse(cursor.CommitID)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, fmt.Errorf("%w: invalid page_token commit_id", ErrInvalid)
	}
	return id, nil
}
