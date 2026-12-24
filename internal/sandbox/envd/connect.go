package envd

import (
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
)

const (
	connectFlagData          = 0x00
	connectFlagCompressed    = 0x01
	connectFlagEndStream     = 0x02
	connectContentTypeUnary  = "application/json"
	connectContentTypeStream = "application/connect+json"
	maxConnectFrameSize      = 32 << 20

	CodeCanceled           = "canceled"
	CodeUnknown            = "unknown"
	CodeInvalidArgument    = "invalid_argument"
	CodeDeadlineExceeded   = "deadline_exceeded"
	CodeNotFound           = "not_found"
	CodeAlreadyExists      = "already_exists"
	CodePermissionDenied   = "permission_denied"
	CodeResourceExhausted  = "resource_exhausted"
	CodeFailedPrecondition = "failed_precondition"
	CodeUnimplemented      = "unimplemented"
	CodeInternal           = "internal"
	CodeUnavailable        = "unavailable"
	CodeUnauthenticated    = "unauthenticated"
)

type ConnectError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *ConnectError) Error() string {
	return e.Code + ": " + e.Message
}

func newConnectError(code, msg string) *ConnectError {
	return &ConnectError{Code: code, Message: msg}
}

func asConnectError(err error) *ConnectError {
	if err == nil {
		return nil
	}
	var ce *ConnectError
	if errors.As(err, &ce) {
		return ce
	}
	return connectErrorFromOS(err)
}

func connectErrorFromOS(err error) *ConnectError {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOENT):
		return newConnectError(CodeNotFound, err.Error())
	case errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST):
		return newConnectError(CodeAlreadyExists, err.Error())
	case errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM):
		return newConnectError(CodePermissionDenied, err.Error())
	case errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.EISDIR) || errors.Is(err, syscall.EINVAL):
		return newConnectError(CodeInvalidArgument, err.Error())
	default:
		return newConnectError(CodeInternal, err.Error())
	}
}

func connectHTTPStatus(code string) int {
	switch code {
	case CodeInvalidArgument, CodeFailedPrecondition:
		return http.StatusBadRequest
	case CodeUnauthenticated:
		return http.StatusUnauthorized
	case CodePermissionDenied:
		return http.StatusForbidden
	case CodeNotFound:
		return http.StatusNotFound
	case CodeAlreadyExists:
		return http.StatusConflict
	case CodeResourceExhausted:
		return http.StatusTooManyRequests
	case CodeCanceled:
		return 499
	case CodeUnimplemented:
		return http.StatusNotImplemented
	case CodeUnavailable:
		return http.StatusServiceUnavailable
	case CodeDeadlineExceeded:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

func decodeConnectUnaryRequest(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxConnectFrameSize+1))
	if err != nil {
		return newConnectError(CodeInvalidArgument, "failed to read request body")
	}
	if len(data) > maxConnectFrameSize {
		return newConnectError(CodeInvalidArgument, "request body too large")
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil
	}
	if err := json.Unmarshal(data, dst); err != nil {
		return newConnectError(CodeInvalidArgument, "invalid json request: "+err.Error())
	}
	return nil
}

func writeConnectUnaryResponse(w http.ResponseWriter, v any) {
	if v == nil {
		v = struct{}{}
	}
	payload, err := json.Marshal(v)
	if err != nil {
		writeConnectUnaryError(w, newConnectError(CodeInternal, err.Error()))
		return
	}
	w.Header().Set("Content-Type", connectContentTypeUnary)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

func writeConnectUnaryError(w http.ResponseWriter, err error) {
	ce := asConnectError(err)
	payload, _ := json.Marshal(ce)
	w.Header().Set("Content-Type", connectContentTypeUnary)
	w.WriteHeader(connectHTTPStatus(ce.Code))
	_, _ = w.Write(payload)
}

func readConnectFrame(r io.Reader, contentEncoding string) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	flags := hdr[0]
	length := binary.BigEndian.Uint32(hdr[1:5])
	if length > maxConnectFrameSize {
		return 0, nil, newConnectError(CodeInvalidArgument, "connect frame exceeds maximum size")
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
	}
	if flags&connectFlagCompressed != 0 {
		if !strings.EqualFold(strings.TrimSpace(contentEncoding), "gzip") {
			return 0, nil, newConnectError(CodeUnimplemented, "unsupported connect frame compression")
		}
		gr, err := gzip.NewReader(strings.NewReader(string(payload)))
		if err != nil {
			return 0, nil, newConnectError(CodeInvalidArgument, "invalid gzip frame")
		}
		defer gr.Close()
		decompressed, err := io.ReadAll(io.LimitReader(gr, maxConnectFrameSize+1))
		if err != nil {
			return 0, nil, newConnectError(CodeInvalidArgument, "failed to decompress gzip frame")
		}
		if len(decompressed) > maxConnectFrameSize {
			return 0, nil, newConnectError(CodeInvalidArgument, "decompressed frame too large")
		}
		payload = decompressed
		flags &^= connectFlagCompressed
	}
	return flags, payload, nil
}

func isConnectStreamContentType(ct string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(ct)), connectContentTypeStream)
}

func decodeConnectStreamRequest(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	if !isConnectStreamContentType(r.Header.Get("Content-Type")) {
		return decodeConnectUnaryRequest(r, dst)
	}
	flags, payload, err := readConnectFrame(r.Body, r.Header.Get("Connect-Content-Encoding"))
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		var ce *ConnectError
		if errors.As(err, &ce) {
			return ce
		}
		return newConnectError(CodeInvalidArgument, "failed to read connect stream frame: "+err.Error())
	}
	if flags&connectFlagEndStream != 0 {
		return nil
	}
	if len(payload) == 0 {
		return nil
	}
	if err := json.Unmarshal(payload, dst); err != nil {
		return newConnectError(CodeInvalidArgument, "invalid json stream request: "+err.Error())
	}
	return nil
}

func writeConnectFrame(w io.Writer, flusher http.Flusher, flags byte, payload []byte) error {
	frame := make([]byte, 5+len(payload))
	frame[0] = flags
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	if _, err := w.Write(frame); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

type connectEndStreamPayload struct {
	Error *ConnectError `json:"error,omitempty"`
}

type connectStreamWriter struct {
	mu         sync.Mutex
	w          http.ResponseWriter
	flusher    http.Flusher
	headerSent bool
	closed     bool
}

func newConnectStreamWriter(w http.ResponseWriter) *connectStreamWriter {
	flusher, _ := w.(http.Flusher)
	return &connectStreamWriter{
		w:       w,
		flusher: flusher,
	}
}

func (s *connectStreamWriter) ensureHeaderLocked() {
	if s.headerSent {
		return
	}
	s.w.Header().Set("Content-Type", connectContentTypeStream)
	s.w.Header().Set("Cache-Control", "no-cache")
	s.w.WriteHeader(http.StatusOK)
	if s.flusher != nil {
		s.flusher.Flush()
	}
	s.headerSent = true
}

func (s *connectStreamWriter) Send(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return io.ErrClosedPipe
	}
	s.ensureHeaderLocked()
	return writeConnectFrame(s.w, s.flusher, connectFlagData, payload)
}

func (s *connectStreamWriter) End(err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.ensureHeaderLocked()
	var endPayload connectEndStreamPayload
	if err != nil {
		endPayload.Error = asConnectError(err)
	}
	payload, marshalErr := json.Marshal(endPayload)
	if marshalErr != nil {
		payload = []byte(`{"error":{"code":"internal","message":"failed to encode error"}}`)
	}
	return writeConnectFrame(s.w, s.flusher, connectFlagEndStream, payload)
}
