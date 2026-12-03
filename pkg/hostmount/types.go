package hostmount

import (
	"fmt"
	"time"
)

const (
	DefaultSocketPath = "/run/bowl/host.sock"
	EnvHostSocket     = "BOWL_HOST_SOCKET"

	PathMounts     = "/v1/mounts"
	PathUnmount    = "/v1/unmount"
	PathBlkAttach  = "/v1/blk/attach"
	PathBlkDetach  = "/v1/blk/detach"
	PathBlkDevices = "/v1/blk/devices"

	CodeInvalidArgument  = "EINVAL"
	CodePermissionDenied = "EACCES"
	CodeNotFound         = "ENOENT"
	CodeBusy             = "EBUSY"
	CodeNoDevice         = "ENODEV"
	CodeInternal         = "EIO"
)

type MountRequest struct {
	DiskID          string `json:"disk_id"`
	Branch          string `json:"branch,omitempty"`
	MountPoint      string `json:"mount_point"`
	ReadOnly        bool   `json:"read_only,omitempty"`
	DirectIO        bool   `json:"direct_io,omitempty"`
	AllowOther      bool   `json:"allow_other,omitempty"`
	Force           bool   `json:"force,omitempty"`
	EnableStatsFile bool   `json:"enable_stats_file,omitempty"`
	Debug           bool   `json:"debug,omitempty"`
}

type MountInfo struct {
	MountID    string    `json:"mount_id"`
	DiskID     string    `json:"disk_id"`
	Branch     string    `json:"branch"`
	MountPoint string    `json:"mount_point"`
	ReadOnly   bool      `json:"read_only"`
	DirectIO   bool      `json:"direct_io"`
	Epoch      uint64    `json:"epoch"`
	MountedAt  time.Time `json:"mounted_at"`
	Fenced     bool      `json:"fenced"`
}

type MountResponse struct {
	Mount MountInfo `json:"mount"`
}

type UnmountRequest struct {
	MountPoint string `json:"mount_point,omitempty"`
	MountID    string `json:"mount_id,omitempty"`
	Force      bool   `json:"force,omitempty"`
}

type UnmountResponse struct {
	Unmounted  bool   `json:"unmounted"`
	MountPoint string `json:"mount_point,omitempty"`
	MountID    string `json:"mount_id,omitempty"`
}

type ListMountsResponse struct {
	Mounts []MountInfo `json:"mounts"`
}

type BlkAttachRequest struct {
	DiskID   string `json:"disk_id"`
	Branch   string `json:"branch,omitempty"`
	ReadOnly bool   `json:"read_only,omitempty"`
	Force    bool   `json:"force,omitempty"`
}

type BlkDeviceInfo struct {
	MountID          string    `json:"mount_id"`
	DiskID           string    `json:"disk_id"`
	Branch           string    `json:"branch"`
	DeviceID         uint32    `json:"device_id"`
	DevicePath       string    `json:"device_path"`
	VirtualSizeBytes uint64    `json:"virtual_size_bytes"`
	ReadOnly         bool      `json:"read_only"`
	Epoch            uint64    `json:"epoch"`
	AttachedAt       time.Time `json:"attached_at"`
	Fenced           bool      `json:"fenced"`
}

type BlkAttachResponse struct {
	Device BlkDeviceInfo `json:"device"`
}

type BlkDetachRequest struct {
	DevicePath string `json:"device_path,omitempty"`
	MountID    string `json:"mount_id,omitempty"`
	Force      bool   `json:"force,omitempty"`
}

type BlkDetachResponse struct {
	Detached   bool   `json:"detached"`
	DevicePath string `json:"device_path,omitempty"`
	MountID    string `json:"mount_id,omitempty"`
}

type BlkListDevicesResponse struct {
	Devices []BlkDeviceInfo `json:"devices"`
}

type APIError struct {
	StatusCode int    `json:"-"`
	Code       string `json:"code"`
	Message    string `json:"message"`
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return e.Message
}
