package agentproto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	VsockControlPort      uint32 = 49983
	VsockCIDGuest         uint32 = 3
	StreamUpgradeProtocol        = "bowl-stream"

	EventStart  = "start"
	EventStdout = "stdout"
	EventStderr = "stderr"
	EventExit   = "exit"

	FrameStdin    byte = 1
	FrameStdout   byte = 2
	FrameStderr   byte = 3
	FrameResize   byte = 4
	FrameExit     byte = 5
	FrameStdinEOF byte = 6

	maxFramePayload = 4 << 20
)

var (
	ErrNotFound     = errors.New("agentproto: not found")
	ErrInvalidInput = errors.New("agentproto: invalid input")
)

type PTYSpec struct {
	Term string `json:"term,omitempty"`
	Cols uint32 `json:"cols"`
	Rows uint32 `json:"rows"`
}

type SessionRequest struct {
	Cmd  string            `json:"cmd,omitempty"`
	Env  map[string]string `json:"env,omitempty"`
	User string            `json:"user,omitempty"`
	PTY  *PTYSpec          `json:"pty,omitempty"`
}

type SFTPRequest struct {
	User string `json:"user,omitempty"`
}

type DialRequest struct {
	Port uint16 `json:"port"`
}

func WriteFrame(w io.Writer, frameType byte, payload []byte) error {
	if len(payload) > maxFramePayload {
		return fmt.Errorf("agentproto: frame payload %d exceeds limit %d", len(payload), maxFramePayload)
	}
	var hdr [5]byte
	hdr[0] = frameType
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func ReadFrame(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	size := binary.BigEndian.Uint32(hdr[1:])
	if size > maxFramePayload {
		return 0, nil, fmt.Errorf("agentproto: frame payload %d exceeds limit %d", size, maxFramePayload)
	}
	var payload []byte
	if size > 0 {
		payload = make([]byte, size)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], payload, nil
}

func EncodeResize(cols, rows uint32) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint32(buf[0:4], cols)
	binary.BigEndian.PutUint32(buf[4:8], rows)
	return buf[:]
}

func DecodeResize(payload []byte) (uint32, uint32, error) {
	if len(payload) != 8 {
		return 0, 0, fmt.Errorf("agentproto: invalid resize payload length %d", len(payload))
	}
	return binary.BigEndian.Uint32(payload[0:4]), binary.BigEndian.Uint32(payload[4:8]), nil
}

func EncodeExit(code uint32) []byte {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], code)
	return buf[:]
}

func DecodeExit(payload []byte) (uint32, error) {
	if len(payload) != 4 {
		return 0, fmt.Errorf("agentproto: invalid exit payload length %d", len(payload))
	}
	return binary.BigEndian.Uint32(payload), nil
}

type GuestNetConfig struct {
	IP         string   `json:"ip"`
	Gateway    string   `json:"gateway"`
	DNSServers []string `json:"dns_servers"`
}

type InitRequest struct {
	SandboxID    string            `json:"sandbox_id"`
	UnixTimeNano int64             `json:"unix_time_nano"`
	Env          map[string]string `json:"env"`
	Workdir      string            `json:"workdir"`
	User         string            `json:"user"`
	Network      *GuestNetConfig   `json:"network,omitempty"`
}

type ExecRequest struct {
	Cmd        string            `json:"cmd,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Cwd        string            `json:"cwd,omitempty"`
	User       string            `json:"user,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
}

type ExecResponse struct {
	ExitCode   int    `json:"exit_code"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
	DurationMs int64  `json:"duration_ms"`
}

type CommandRequest struct {
	Cmd        string            `json:"cmd,omitempty"`
	Args       []string          `json:"args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Cwd        string            `json:"cwd,omitempty"`
	User       string            `json:"user,omitempty"`
	TimeoutSec int               `json:"timeout_sec,omitempty"`
	Background bool              `json:"background,omitempty"`
}

type ProcessInfo struct {
	PID      int    `json:"pid"`
	Cmd      string `json:"cmd"`
	Running  bool   `json:"running"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

type CommandEvent struct {
	Type     string `json:"type"`
	PID      int    `json:"pid,omitempty"`
	Data     string `json:"data,omitempty"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

type StdinRequest struct {
	Data string `json:"data,omitempty"`
	EOF  bool   `json:"eof,omitempty"`
}

type KillRequest struct {
	Signal string `json:"signal,omitempty"`
}

type PTYRequest struct {
	Cmd  string            `json:"cmd,omitempty"`
	Args []string          `json:"args,omitempty"`
	Env  map[string]string `json:"env,omitempty"`
	Cwd  string            `json:"cwd,omitempty"`
	User string            `json:"user,omitempty"`
	Cols uint16            `json:"cols,omitempty"`
	Rows uint16            `json:"rows,omitempty"`
}

type PTYResizeRequest struct {
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

type GuestMetrics struct {
	CPUCount      int32   `json:"cpu_count"`
	CPUUsedPct    float32 `json:"cpu_used_pct"`
	MemUsed       int64   `json:"mem_used"`
	MemTotal      int64   `json:"mem_total"`
	MemCache      int64   `json:"mem_cache"`
	DiskUsed      int64   `json:"disk_used"`
	DiskTotal     int64   `json:"disk_total"`
	GuestOOMKills uint64  `json:"guest_oom_kills"`
}
