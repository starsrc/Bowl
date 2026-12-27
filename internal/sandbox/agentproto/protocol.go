package agentproto

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	DefaultPort       uint32 = 5200
	IngressPort       uint32 = 5201
	MaxFrameSize             = 32 << 20
	DefaultCACertPath        = "/run/bowl-egress-ca.pem"
)

var (
	ErrNilContext     = errors.New("agentproto: nil context")
	ErrInvalidRequest = errors.New("agentproto: invalid request")
	ErrClosed         = errors.New("agentproto: closed")
	ErrFrameTooLarge  = errors.New("agentproto: frame too large")
	ErrUnsupported    = errors.New("agentproto: unsupported")
)

const (
	errCodeInvalidRequest = "invalid_request"
	errCodeUnsupported    = "unsupported"
	errCodeUnknownMethod  = "unknown_method"
	errCodeInternal       = "internal"
)

type Method string

const (
	MethodHealth    Method = "health"
	MethodBootstrap Method = "bootstrap"
	MethodExec      Method = "exec"
	MethodFreeze    Method = "freeze"
	MethodThaw      Method = "thaw"
)

type Request struct {
	ID     uint64          `json:"id,omitempty"`
	Method Method          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

type Response struct {
	ID     uint64          `json:"id,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *RPCError       `json:"error,omitempty"`
}

type RPCError struct {
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

type HealthRequest struct{}

type HealthResponse struct {
	Ready   bool   `json:"ready"`
	Version string `json:"version,omitempty"`
	PID     int    `json:"pid,omitempty"`
}

type BootstrapRequest struct {
	CACertPEM    []byte   `json:"ca_cert_pem,omitempty"`
	ExposedPorts []uint16 `json:"exposed_ports,omitempty"`
	Env          []string `json:"env,omitempty"`
}

type BootstrapResponse struct {
	CACertPath   string   `json:"ca_cert_path,omitempty"`
	ExposedPorts []uint16 `json:"exposed_ports,omitempty"`
}

type ExecRequest struct {
	Command   string   `json:"command"`
	Args      []string `json:"args,omitempty"`
	Env       []string `json:"env,omitempty"`
	WorkDir   string   `json:"workdir,omitempty"`
	Stdin     []byte   `json:"stdin,omitempty"`
	TimeoutMs int64    `json:"timeout_ms,omitempty"`
}

type ExecResponse struct {
	ExitCode int    `json:"exit_code"`
	Stdout   []byte `json:"stdout,omitempty"`
	Stderr   []byte `json:"stderr,omitempty"`
	TimedOut bool   `json:"timed_out,omitempty"`
}

type FreezeRequest struct {
	MountPath string `json:"mount_path"`
	TimeoutMs int64  `json:"timeout_ms,omitempty"`
}

type FreezeResponse struct {
	Frozen    bool   `json:"frozen"`
	MountPath string `json:"mount_path"`
}

type ThawRequest struct {
	MountPath string `json:"mount_path"`
}

type ThawResponse struct {
	Thawed        bool   `json:"thawed"`
	AlreadyThawed bool   `json:"already_thawed,omitempty"`
	MountPath     string `json:"mount_path"`
}

func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) > MaxFrameSize {
		return fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(payload), MaxFrameSize)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if err := writeFull(w, hdr[:]); err != nil {
		return err
	}
	if len(payload) == 0 {
		return nil
	}
	return writeFull(w, payload)
}

func ReadFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if uint64(n) > MaxFrameSize {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, n, MaxFrameSize)
	}
	if n == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
