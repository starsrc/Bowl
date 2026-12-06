package egress

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type IPCMessageType string

const (
	IPCUpsertSlot       IPCMessageType = "upsert_slot"
	IPCBatchUpsertSlots IPCMessageType = "batch_upsert_slots"
	IPCDeregisterSlot   IPCMessageType = "deregister_slot"
	IPCResyncSlots      IPCMessageType = "resync_slots"
	IPCGetDenialStats   IPCMessageType = "get_denial_stats"
	IPCSetCA            IPCMessageType = "set_ca"
)

type IPCRequest struct {
	Version int             `json:"version"`
	ID      uint64          `json:"id"`
	Type    IPCMessageType  `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type IPCResponse struct {
	Version int             `json:"version"`
	ID      uint64          `json:"id"`
	OK      bool            `json:"ok"`
	Error   string          `json:"error,omitempty"`
	Code    string          `json:"code,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

type batchUpsertPayload struct {
	Slots []SlotBinding `json:"slots"`
}

type getDenialStatsPayload struct {
	SandboxInstanceUID string `json:"sandbox_instance_uid,omitempty"`
}

type getDenialStatsResponse struct {
	Stats []DenialStats `json:"stats"`
}

type setCAPayload struct {
	CertPEM []byte `json:"cert_pem"`
	KeyPEM  []byte `json:"key_pem"`
}

const (
	ipcErrCodeStaleGeneration = "stale_generation"
	ipcErrCodeInvalidConfig   = "invalid_config"
)

func WriteIPCFrame(w io.Writer, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal ipc frame: %w", err)
	}
	if len(body) > DefaultIPCMaxFrameBytes {
		return fmt.Errorf("%w: ipc frame exceeds %d bytes", ErrInvalidConfig, DefaultIPCMaxFrameBytes)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err = w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(body)
	return err
}

func ReadIPCFrame(r io.Reader, dst any) error {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	length := binary.BigEndian.Uint32(hdr[:])
	if length == 0 || int(length) > DefaultIPCMaxFrameBytes {
		return fmt.Errorf("%w: invalid ipc frame length %d", ErrInvalidConfig, length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	if err := json.Unmarshal(buf, dst); err != nil {
		return fmt.Errorf("unmarshal ipc frame: %w", err)
	}
	return nil
}

type IPCServer struct {
	table *SlotTable
}

func NewIPCServer(table *SlotTable) *IPCServer {
	return &IPCServer{table: table}
}

func (s *IPCServer) ServeConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return ErrIPCClosed
	}
	stopDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopDone:
		}
	}()
	defer close(stopDone)

	for {
		var req IPCRequest
		if err := ReadIPCFrame(conn, &req); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		resp := s.handleRequest(req)
		if err := WriteIPCFrame(conn, resp); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func (s *IPCServer) handleRequest(req IPCRequest) IPCResponse {
	resp := IPCResponse{
		Version: ProtocolVersion,
		ID:      req.ID,
	}
	if req.Version != ProtocolVersion {
		resp.Error = fmt.Sprintf("unsupported ipc protocol version %d (want %d)", req.Version, ProtocolVersion)
		return resp
	}

	switch req.Type {
	case IPCUpsertSlot:
		var binding SlotBinding
		if err := json.Unmarshal(req.Payload, &binding); err != nil {
			resp.Code = ipcErrCodeInvalidConfig
			resp.Error = fmt.Sprintf("invalid upsert_slot payload: %v", err)
			return resp
		}
		if err := s.table.UpsertSlot(binding); err != nil {
			resp.Code = errorToIPCCode(err)
			resp.Error = err.Error()
			return resp
		}
		resp.OK = true
		return resp

	case IPCBatchUpsertSlots:
		var payload batchUpsertPayload
		if err := json.Unmarshal(req.Payload, &payload); err != nil {
			resp.Code = ipcErrCodeInvalidConfig
			resp.Error = fmt.Sprintf("invalid batch_upsert_slots payload: %v", err)
			return resp
		}
		if err := s.table.BatchUpsertSlots(payload.Slots); err != nil {
			resp.Code = errorToIPCCode(err)
			resp.Error = err.Error()
			return resp
		}
		resp.OK = true
		return resp

	case IPCDeregisterSlot:
		var dereg DeregisterSlotRequest
		if err := json.Unmarshal(req.Payload, &dereg); err != nil {
			resp.Code = ipcErrCodeInvalidConfig
			resp.Error = fmt.Sprintf("invalid deregister_slot payload: %v", err)
			return resp
		}
		if err := s.table.DeregisterSlot(dereg); err != nil {
			resp.Code = errorToIPCCode(err)
			resp.Error = err.Error()
			return resp
		}
		resp.OK = true
		return resp

	case IPCResyncSlots:
		var payload batchUpsertPayload
		if err := json.Unmarshal(req.Payload, &payload); err != nil {
			resp.Code = ipcErrCodeInvalidConfig
			resp.Error = fmt.Sprintf("invalid resync_slots payload: %v", err)
			return resp
		}
		if err := s.table.ResyncSlots(payload.Slots); err != nil {
			resp.Code = errorToIPCCode(err)
			resp.Error = err.Error()
			return resp
		}
		resp.OK = true
		return resp

	case IPCGetDenialStats:
		var payload getDenialStatsPayload
		if len(req.Payload) > 0 {
			if err := json.Unmarshal(req.Payload, &payload); err != nil {
				resp.Code = ipcErrCodeInvalidConfig
				resp.Error = fmt.Sprintf("invalid get_denial_stats payload: %v", err)
				return resp
			}
		}
		stats := s.table.GetDenialStats(payload.SandboxInstanceUID)
		raw, err := json.Marshal(getDenialStatsResponse{Stats: stats})
		if err != nil {
			resp.Error = err.Error()
			return resp
		}
		resp.OK = true
		resp.Payload = raw
		return resp

	case IPCSetCA:
		var payload setCAPayload
		if err := json.Unmarshal(req.Payload, &payload); err != nil {
			resp.Code = ipcErrCodeInvalidConfig
			resp.Error = fmt.Sprintf("invalid set_ca payload: %v", err)
			return resp
		}
		defer clear(payload.KeyPEM)
		if err := s.table.SetCA(payload.CertPEM, payload.KeyPEM); err != nil {
			resp.Code = errorToIPCCode(err)
			resp.Error = err.Error()
			return resp
		}
		resp.OK = true
		return resp

	default:
		resp.Error = fmt.Sprintf("unknown ipc command %q", req.Type)
		return resp
	}
}

func errorToIPCCode(err error) string {
	switch {
	case errors.Is(err, ErrStaleGeneration):
		return ipcErrCodeStaleGeneration
	case errors.Is(err, ErrInvalidConfig):
		return ipcErrCodeInvalidConfig
	default:
		return ""
	}
}

func ipcResponseError(resp IPCResponse) error {
	switch resp.Code {
	case ipcErrCodeStaleGeneration:
		return fmt.Errorf("%w: %s", ErrStaleGeneration, resp.Error)
	case ipcErrCodeInvalidConfig:
		return fmt.Errorf("%w: %s", ErrInvalidConfig, resp.Error)
	default:
		return errors.New(resp.Error)
	}
}

type IPCClient struct {
	mu     sync.Mutex
	conn   net.Conn
	nextID atomic.Uint64
	closed bool
}

func NewIPCClient(conn net.Conn) *IPCClient {
	return &IPCClient{conn: conn}
}

func (c *IPCClient) call(ctx context.Context, msgType IPCMessageType, payload, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var rawPayload json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal %s payload: %w", msgType, err)
		}
		rawPayload = b
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.conn == nil {
		return ErrIPCClosed
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(deadline)
		defer func() { _ = c.conn.SetDeadline(time.Time{}) }()
	}

	reqID := c.nextID.Add(1)
	req := IPCRequest{
		Version: ProtocolVersion,
		ID:      reqID,
		Type:    msgType,
		Payload: rawPayload,
	}
	if err := WriteIPCFrame(c.conn, req); err != nil {
		return fmt.Errorf("ipc write %s: %w", msgType, err)
	}

	var resp IPCResponse
	if err := ReadIPCFrame(c.conn, &resp); err != nil {
		return fmt.Errorf("ipc read %s: %w", msgType, err)
	}
	if resp.Version != ProtocolVersion {
		return fmt.Errorf("ipc protocol version mismatch: got %d want %d", resp.Version, ProtocolVersion)
	}
	if resp.ID != reqID {
		return fmt.Errorf("ipc response id mismatch: got %d want %d", resp.ID, reqID)
	}
	if !resp.OK {
		return ipcResponseError(resp)
	}
	if out != nil && len(resp.Payload) > 0 {
		if err := json.Unmarshal(resp.Payload, out); err != nil {
			return fmt.Errorf("unmarshal %s response: %w", msgType, err)
		}
	}
	return nil
}

func (c *IPCClient) UpsertSlot(ctx context.Context, binding SlotBinding) error {
	return c.call(ctx, IPCUpsertSlot, binding, nil)
}

func (c *IPCClient) BatchUpsertSlots(ctx context.Context, bindings []SlotBinding) error {
	return c.call(ctx, IPCBatchUpsertSlots, batchUpsertPayload{Slots: bindings}, nil)
}

func (c *IPCClient) DeregisterSlot(ctx context.Context, req DeregisterSlotRequest) error {
	return c.call(ctx, IPCDeregisterSlot, req, nil)
}

func (c *IPCClient) ResyncSlots(ctx context.Context, bindings []SlotBinding) error {
	return c.call(ctx, IPCResyncSlots, batchUpsertPayload{Slots: bindings}, nil)
}

func (c *IPCClient) GetDenialStats(ctx context.Context, sandboxInstanceUID string) ([]DenialStats, error) {
	var resp getDenialStatsResponse
	if err := c.call(ctx, IPCGetDenialStats, getDenialStatsPayload{SandboxInstanceUID: sandboxInstanceUID}, &resp); err != nil {
		return nil, err
	}
	return resp.Stats, nil
}

func (c *IPCClient) SetCA(ctx context.Context, certPEM, keyPEM []byte) error {
	return c.call(ctx, IPCSetCA, setCAPayload{
		CertPEM: certPEM,
		KeyPEM:  keyPEM,
	}, nil)
}

func (c *IPCClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}
