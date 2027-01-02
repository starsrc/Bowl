package api

const (
	VFSRenameNoReplace uint32 = 1 << 0
	VFSRenameExchange  uint32 = 1 << 1

	VFSXattrCreate  uint32 = 1 << 0
	VFSXattrReplace uint32 = 1 << 1

	VFSLockUnlock uint8 = 0
	VFSLockShared uint8 = 1
	VFSLockExcl   uint8 = 2
)

type VFSAttr struct {
	Ino     uint64 `json:"ino"`
	Kind    string `json:"kind"`
	Mode    uint32 `json:"mode"`
	UID     uint32 `json:"uid"`
	GID     uint32 `json:"gid"`
	Nlink   uint32 `json:"nlink"`
	Size    int64  `json:"size"`
	MtimeNs int64  `json:"mtime_ns"`
	CtimeNs int64  `json:"ctime_ns"`
}

type VFSDirEntry struct {
	Name string   `json:"name"`
	Ino  uint64   `json:"ino"`
	Kind string   `json:"kind"`
	Attr *VFSAttr `json:"attr,omitempty"`
}

type VFSSetAttrRequest struct {
	Mode    *uint32 `json:"mode,omitempty"`
	UID     *uint32 `json:"uid,omitempty"`
	GID     *uint32 `json:"gid,omitempty"`
	MtimeNs *int64  `json:"mtime_ns,omitempty"`
	Size    *int64  `json:"size,omitempty"`
}

type VFSCreateRequest struct {
	Parent uint64 `json:"parent"`
	Name   string `json:"name"`
	Mode   uint32 `json:"mode"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
	Excl   bool   `json:"excl,omitempty"`
}

type VFSMkdirRequest struct {
	Parent uint64 `json:"parent"`
	Name   string `json:"name"`
	Mode   uint32 `json:"mode"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
}

type VFSSymlinkRequest struct {
	Parent uint64 `json:"parent"`
	Name   string `json:"name"`
	Target string `json:"target"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
}

type VFSLinkRequest struct {
	Ino       uint64 `json:"ino"`
	NewParent uint64 `json:"new_parent"`
	NewName   string `json:"new_name"`
}

type VFSRenameRequest struct {
	OldParent uint64 `json:"old_parent"`
	OldName   string `json:"old_name"`
	NewParent uint64 `json:"new_parent"`
	NewName   string `json:"new_name"`
	Flags     uint32 `json:"flags,omitempty"`
}

type VFSEntryRequest struct {
	Parent uint64 `json:"parent"`
	Name   string `json:"name"`
}

type VFSReadLinkResponse struct {
	Target string `json:"target"`
}

type VFSFlockRequest struct {
	Ino   uint64 `json:"ino"`
	Owner uint64 `json:"owner"`
	Type  uint8  `json:"type"`
	Block bool   `json:"block,omitempty"`
}

type VFSPlock struct {
	Owner uint64 `json:"owner"`
	PID   uint32 `json:"pid"`
	Type  uint8  `json:"type"`
	Start int64  `json:"start"`
	End   int64  `json:"end"`
}

type VFSGetlkRequest struct {
	Ino  uint64   `json:"ino"`
	Lock VFSPlock `json:"lock"`
}

type VFSSetlkRequest struct {
	Ino   uint64   `json:"ino"`
	Lock  VFSPlock `json:"lock"`
	Block bool     `json:"block,omitempty"`
}

type VFSInoRequest struct {
	Ino uint64 `json:"ino"`
}

type VFSWriteRange struct {
	Offset int64
	Data   []byte
}
