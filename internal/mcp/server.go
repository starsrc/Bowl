package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/starsrc/bowl/gen/go/compute/v1/computev1connect"
	"github.com/starsrc/bowl/gen/go/storage/v1/storagev1connect"
	"github.com/starsrc/bowl/internal/version"
)

const (
	DefaultListenAddr       = "127.0.0.1:8088"
	DefaultProtocolVersion  = "2025-03-26"
	FallbackProtocolVersion = "2024-11-05"
	ServerName              = "bowl-mcp"

	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603
)

type Config struct {
	Compute        computev1connect.ComputeServiceClient
	Storage        storagev1connect.StorageServiceClient
	HTTPAuthToken  string
	AllowedOrigins []string
	ServerVersion  string
}

type Server struct {
	compute        computev1connect.ComputeServiceClient
	storage        storagev1connect.StorageServiceClient
	httpAuthToken  string
	allowedOrigins map[string]struct{}
	serverVersion  string
	tools          []toolDefinition
	toolByName     map[string]toolDefinition
}

type toolHandler func(ctx context.Context, rawArgs json.RawMessage) (any, error)

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	handler     toolHandler
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type invalidParamsError struct {
	msg string
}

func (e *invalidParamsError) Error() string {
	return e.msg
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type callToolResult struct {
	Content []contentBlock `json:"content"`
	IsError bool           `json:"isError"`
}

type initializeParams struct {
	ProtocolVersion string `json:"protocolVersion"`
}

type initializeResult struct {
	ProtocolVersion string             `json:"protocolVersion"`
	Capabilities    serverCapabilities `json:"capabilities"`
	ServerInfo      serverInfo         `json:"serverInfo"`
}

type serverCapabilities struct {
	Tools map[string]any `json:"tools"`
}

type serverInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type toolsListResult struct {
	Tools []toolDefinition `json:"tools"`
}

type toolsCallParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
}

func NewServer(cfg Config) *Server {
	ver := strings.TrimSpace(cfg.ServerVersion)
	if ver == "" {
		ver = version.Version
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedOrigins))
	for _, raw := range cfg.AllowedOrigins {
		if norm, ok := normalizeOrigin(raw); ok {
			allowed[norm] = struct{}{}
		}
	}
	s := &Server{
		compute:        cfg.Compute,
		storage:        cfg.Storage,
		httpAuthToken:  cfg.HTTPAuthToken,
		allowedOrigins: allowed,
		serverVersion:  ver,
	}
	s.registerTools()
	return s
}

func (s *Server) handleMessage(ctx context.Context, raw []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}

	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		return marshalRPCError(json.RawMessage("null"), codeParseError, "parse error: "+err.Error())
	}

	isNotification := len(bytes.TrimSpace(req.ID)) == 0
	if !isNotification && !isValidRequestID(req.ID) {
		return marshalRPCError(json.RawMessage("null"), codeInvalidRequest, "invalid request id")
	}
	if req.JSONRPC != "2.0" || strings.TrimSpace(req.Method) == "" {
		respID := req.ID
		if isNotification {
			respID = json.RawMessage("null")
		}
		return marshalRPCError(respID, codeInvalidRequest, "invalid json-rpc 2.0 request")
	}

	if isNotification {
		if req.Method == "notifications/initialized" || strings.HasPrefix(req.Method, "notifications/") {
			return nil, nil
		}
		return nil, nil
	}

	switch req.Method {
	case "initialize":
		res, rpcErr := s.handleInitialize(req.Params)
		if rpcErr != nil {
			return marshalRPCError(req.ID, rpcErr.Code, rpcErr.Message)
		}
		return marshalRPCResult(req.ID, res)
	case "ping":
		return marshalRPCResult(req.ID, map[string]any{})
	case "tools/list":
		return marshalRPCResult(req.ID, toolsListResult{Tools: s.tools})
	case "tools/call":
		res, rpcErr := s.handleToolsCall(ctx, req.Params)
		if rpcErr != nil {
			return marshalRPCError(req.ID, rpcErr.Code, rpcErr.Message)
		}
		return marshalRPCResult(req.ID, res)
	default:
		return marshalRPCError(req.ID, codeMethodNotFound, "method not found: "+req.Method)
	}
}

func isValidRequestID(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return true
	}
	switch trimmed[0] {
	case '"':
		var str string
		return json.Unmarshal(trimmed, &str) == nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		var num json.Number
		return json.Unmarshal(trimmed, &num) == nil
	default:
		return false
	}
}

func (s *Server) handleInitialize(rawParams json.RawMessage) (initializeResult, *rpcError) {
	protoVer := DefaultProtocolVersion
	if len(bytes.TrimSpace(rawParams)) > 0 && !bytes.Equal(bytes.TrimSpace(rawParams), []byte("null")) {
		var params initializeParams
		if err := json.Unmarshal(rawParams, &params); err != nil {
			return initializeResult{}, &rpcError{Code: codeInvalidParams, Message: "invalid initialize params: " + err.Error()}
		}
		switch strings.TrimSpace(params.ProtocolVersion) {
		case DefaultProtocolVersion, FallbackProtocolVersion:
			protoVer = strings.TrimSpace(params.ProtocolVersion)
		}
	}
	return initializeResult{
		ProtocolVersion: protoVer,
		Capabilities: serverCapabilities{
			Tools: map[string]any{},
		},
		ServerInfo: serverInfo{
			Name:    ServerName,
			Version: s.serverVersion,
		},
	}, nil
}

func (s *Server) handleToolsCall(ctx context.Context, rawParams json.RawMessage) (callToolResult, *rpcError) {
	if len(bytes.TrimSpace(rawParams)) == 0 {
		return callToolResult{}, &rpcError{Code: codeInvalidParams, Message: "missing tools/call params"}
	}
	var params toolsCallParams
	if err := json.Unmarshal(rawParams, &params); err != nil {
		return callToolResult{}, &rpcError{Code: codeInvalidParams, Message: "invalid tools/call params: " + err.Error()}
	}
	name := strings.TrimSpace(params.Name)
	if name == "" {
		return callToolResult{}, &rpcError{Code: codeInvalidParams, Message: "tool name is required"}
	}
	argsTrimmed := bytes.TrimSpace(params.Arguments)
	if len(argsTrimmed) == 0 || bytes.Equal(argsTrimmed, []byte("null")) {
		argsTrimmed = []byte("{}")
	} else if argsTrimmed[0] != '{' {
		return callToolResult{}, &rpcError{Code: codeInvalidParams, Message: "tool arguments must be a JSON object"}
	}

	tool, ok := s.toolByName[name]
	if !ok {
		return callToolResult{}, &rpcError{Code: codeMethodNotFound, Message: "unknown tool: " + name}
	}

	result, err := tool.handler(ctx, argsTrimmed)
	if err != nil {
		if ipErr, ok := errors.AsType[*invalidParamsError](err); ok {
			return callToolResult{}, &rpcError{Code: codeInvalidParams, Message: ipErr.Error()}
		}
		return callToolResult{
			Content: []contentBlock{
				{
					Type: "text",
					Text: err.Error(),
				},
			},
			IsError: true,
		}, nil
	}

	encoded, marshalErr := json.Marshal(result)
	if marshalErr != nil {
		return callToolResult{}, &rpcError{Code: codeInternalError, Message: "encode tool result: " + marshalErr.Error()}
	}
	return callToolResult{
		Content: []contentBlock{
			{
				Type: "text",
				Text: string(encoded),
			},
		},
		IsError: false,
	}, nil
}

func marshalRPCResult(id json.RawMessage, result any) ([]byte, error) {
	return json.Marshal(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func marshalRPCError(id json.RawMessage, code int, msg string) ([]byte, error) {
	return json.Marshal(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &rpcError{
			Code:    code,
			Message: msg,
		},
	})
}
