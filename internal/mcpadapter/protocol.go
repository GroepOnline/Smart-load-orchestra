// Package mcpadapter provides a thin Go stdlib Model Context Protocol (MCP)
// JSON-RPC 2.0 adapter over Smart-load-orchestra's Control and Telemetry APIs.
// It introduces no core domain entities and delegates all authorization,
// validation, approval, and persistence invariants to the existing planes.
package mcpadapter

//go:generate go run ../../tools/cmd/slo-tool generate-mcp-tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter/genops"
)

const (
	jsonRPCVersion  = "2.0"
	protocolVersion = "2025-06-18"
	serverName      = "smart-load-orchestra-mcp"

	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603

	// PlaneControl routes a tool request to the Control Plane API.
	PlaneControl = "control"
	// PlaneTelemetry routes a tool request to the Telemetry Plane API.
	PlaneTelemetry = "telemetry"
)

// APIRequest describes one outbound or in-process HTTP request made by a tool.
type APIRequest struct {
	Plane   string
	Method  string
	Path    string
	Body    []byte
	Headers http.Header
}

// APIResponse carries the HTTP status, headers, and body from a backend call.
type APIResponse struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// RequestFunc dispatches one tool backend request (in-process on chef-server
// or over internal/httpclient in chef-cli).
type RequestFunc func(ctx context.Context, req APIRequest) (APIResponse, error)

// CallAuth carries the authenticated caller context for one MCP request.
// When EnforceScopes is true (remote HTTP /mcp), tools/list is filtered and
// tools/call is gated against the caller's verified token scopes.
type CallAuth struct {
	Subject       string
	Scopes        []string
	EnforceScopes bool
	RequestFn     RequestFunc
}

// ServerConfig configures a stateless MCP adapter server.
type ServerConfig struct {
	Version          string
	Scopes           authz.ScopePolicy
	DefaultRequestFn RequestFunc
	ReadOnly         bool
}

// Server implements JSON-RPC 2.0 initialize, ping, tools/list, and tools/call
// over a shared registry of Orchestra control and telemetry tools.
type Server struct {
	version          string
	scopes           authz.ScopePolicy
	tools            []ToolDef
	byName           map[string]ToolDef
	defaultRequestFn RequestFunc
	readOnly         bool
}

// NewServer constructs an MCP Server with all Orchestra control and telemetry tools.
func NewServer(cfg ServerConfig) *Server {
	ver := strings.TrimSpace(cfg.Version)
	if ver == "" {
		ver = "dev"
	}
	scopes := cfg.Scopes
	if len(scopes.Read) == 0 && len(scopes.Write) == 0 && len(scopes.Approve) == 0 {
		scopes = defaultScopePolicy()
	}
	s := &Server{
		version:          ver,
		scopes:           scopes,
		byName:           make(map[string]ToolDef, 64),
		defaultRequestFn: cfg.DefaultRequestFn,
		readOnly:         cfg.ReadOnly,
	}
	s.registerTools(jobTools())
	s.registerTools(generatedJobDAGTools())
	s.registerTools(generatedEventTriggerTools())
	s.registerTools(scheduleTools())
	s.registerTools(generatedScheduleCRUDTools())
	s.registerTools(eventTriggerTools())
	s.registerTools(systemAndLeaseTools())
	s.registerTools(registrationTools())
	s.registerTools(governanceTools())
	s.registerTools(generatedWebhookCRUDTools())
	s.registerTools(generatedSourceCRUDTools())
	s.registerTools(approvalGateTools())
	s.registerTools(ilbTools())
	s.registerTools(telemetryTools())
	return s
}

func defaultScopePolicy() authz.ScopePolicy {
	return authz.ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"control:lease:deploy"},
		WorkerLease: []string{"control:lease:worker"},
	}
}

type pathParamSpec = genops.PathParamSpec
type generatedOpSpec = genops.OpSpec

func mustDecodeSchema(raw string) map[string]any { return genops.MustDecodeSchema(raw) }

func generatedToolHandler(spec generatedOpSpec) toolHandler {
	return func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
		built, err := genops.BuildRequest(spec, args)
		if err != nil {
			if inv, ok := errors.AsType[*genops.InvalidParamsError](err); ok {
				return nil, &invalidParamsError{msg: inv.Msg}
			}
			return nil, err
		}
		return dispatchJSON(ctx, do, APIRequest{
			Plane:   PlaneControl,
			Method:  built.Method,
			Path:    built.Path,
			Body:    built.Body,
			Headers: built.Headers,
		})
	}
}

func (s *Server) registerTools(defs []ToolDef) {
	for _, def := range defs {
		s.tools = append(s.tools, def)
		s.byName[def.Name] = def
	}
}

// HandleHTTPMessage processes a single JSON-RPC 2.0 payload for stateless
// Streamable HTTP POST /mcp. Valid notifications return (nil, http.StatusAccepted).
func (s *Server) HandleHTTPMessage(ctx context.Context, raw []byte, callAuth *CallAuth) ([]byte, int) {
	msg, errResp := parseJSONRPCMessage(raw)
	if errResp != nil {
		out, _ := json.Marshal(errResp)
		return out, http.StatusBadRequest
	}
	method, _ := msg["method"].(string)
	if _, hasID := msg["id"]; !hasID || strings.HasPrefix(method, "notifications/") {
		return nil, http.StatusAccepted
	}
	if ctx == nil {
		ctx = context.Background()
	}
	resp := s.handleMessage(ctx, msg, callAuth)
	if resp == nil {
		return nil, http.StatusAccepted
	}
	out, _ := json.Marshal(resp)
	return out, http.StatusOK
}

func parseJSONRPCMessage(raw []byte) (map[string]any, map[string]any) {
	var msg map[string]any
	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, rpcError(nil, codeParseError, "Parse error")
	}
	if msg == nil {
		return nil, rpcError(nil, codeInvalidRequest, "Invalid Request")
	}
	if ver, hasVer := msg["jsonrpc"]; hasVer && ver != jsonRPCVersion {
		return nil, rpcError(nil, codeInvalidRequest, "Invalid Request")
	}
	method, ok := msg["method"].(string)
	if !ok || strings.TrimSpace(method) == "" {
		return nil, rpcError(nil, codeInvalidRequest, "Invalid Request")
	}
	return msg, nil
}

func (s *Server) handleMessage(ctx context.Context, msg map[string]any, callAuth *CallAuth) map[string]any {
	id := msg["id"]
	method, _ := msg["method"].(string)
	params, _ := msg["params"].(map[string]any)

	switch method {
	case "initialize":
		return s.handleInitialize(id, params)
	case "ping":
		return rpcResult(id, map[string]any{})
	case "tools/list":
		return s.handleToolsList(id, callAuth)
	case "tools/call":
		return s.handleToolsCall(ctx, id, params, callAuth)
	default:
		return rpcError(id, codeMethodNotFound, fmt.Sprintf("Method not found: %s", method))
	}
}

func (s *Server) handleInitialize(id any, params map[string]any) map[string]any {
	ver := protocolVersion
	if params != nil {
		if requested, ok := params["protocolVersion"].(string); ok && strings.TrimSpace(requested) != "" {
			ver = strings.TrimSpace(requested)
		}
	}
	return rpcResult(id, map[string]any{
		"protocolVersion": ver,
		"capabilities": map[string]any{
			"tools": map[string]any{
				"listChanged": false,
			},
		},
		"serverInfo": map[string]any{
			"name":    serverName,
			"version": s.version,
		},
		"instructions": serverInstructions(s.readOnly),
	})
}

func serverInstructions(readOnly bool) string {
	base := "Smart-load-orchestra MCP server for Control and Telemetry Plane operations. " +
		"Start triage with read-only tools (whoami, get_telemetry_overview, list_*, get_*). " +
		"Mutating tools require strong If-Match ETags from get_* calls, Idempotency-Key headers where supported, and X-Approval-Id for approval-gated actions (systems:delete, dlq:replay, deploy:prod)."
	if readOnly {
		return base + " This session is running in read-only mode: only read tools are exposed and all mutations are disabled."
	}
	return base
}

func (s *Server) handleToolsList(id any, callAuth *CallAuth) map[string]any {
	list := make([]map[string]any, 0, len(s.tools))
	for _, tool := range s.tools {
		if !s.toolAllowed(tool, callAuth) {
			continue
		}
		list = append(list, map[string]any{
			"name":        tool.Name,
			"description": tool.Description,
			"inputSchema": tool.InputSchema,
			"annotations": tool.Annotations.toMap(),
		})
	}
	return rpcResult(id, map[string]any{"tools": list})
}

func (s *Server) handleToolsCall(ctx context.Context, id any, params map[string]any, callAuth *CallAuth) map[string]any {
	if params == nil {
		return rpcError(id, codeInvalidParams, "params object is required")
	}
	name, _ := params["name"].(string)
	name = strings.TrimSpace(name)
	if name == "" {
		return rpcError(id, codeInvalidParams, "tool name is required")
	}
	tool, ok := s.byName[name]
	if !ok {
		return rpcError(id, codeInvalidParams, fmt.Sprintf("unknown tool %q", name))
	}
	if s.readOnly && tool.Scope != ScopeRead {
		return rpcResult(id, toolErrorResult(map[string]any{
			"code":      errCodeReadOnlyMode,
			"detail":    fmt.Sprintf("tool %q is disabled because the MCP server is running in read-only mode", tool.Name),
			"retryable": false,
			"hint":      "Restart the MCP server without --read-only to allow mutating or approval tools.",
		}))
	}
	if !s.toolAllowed(tool, callAuth) {
		return rpcResult(id, toolErrorResult(map[string]any{
			"code":           "insufficient_scope",
			"detail":         fmt.Sprintf("tool %q requires scope in %v", tool.Name, s.scopesForFamily(tool.Scope)),
			"required_scope": s.scopesForFamily(tool.Scope),
		}))
	}
	args, err := extractToolArguments(params)
	if err != nil {
		return rpcError(id, codeInvalidParams, err.Error())
	}
	reqFn := s.resolveRequestFn(callAuth)
	if reqFn == nil {
		return rpcError(id, codeInternalError, "no backend request dispatcher configured")
	}
	result, callErr := tool.Handler(ctx, reqFn, args)
	if callErr != nil {
		if invalid, ok := errors.AsType[*invalidParamsError](callErr); ok {
			return rpcError(id, codeInvalidParams, invalid.Error())
		}
		if backend, ok := errors.AsType[*backendHTTPError](callErr); ok {
			return rpcResult(id, toolErrorResult(backend.toPayload()))
		}
		return rpcResult(id, toolErrorResult(classifyToolError(callErr)))
	}
	return rpcResult(id, toolSuccessResult(result))
}

func extractToolArguments(params map[string]any) (map[string]any, error) {
	raw, exists := params["arguments"]
	if !exists || raw == nil {
		return map[string]any{}, nil
	}
	args, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("arguments must be a JSON object")
	}
	return args, nil
}

func (s *Server) resolveRequestFn(callAuth *CallAuth) RequestFunc {
	if callAuth != nil && callAuth.RequestFn != nil {
		return callAuth.RequestFn
	}
	return s.defaultRequestFn
}

func rpcResult(id any, result any) map[string]any {
	return map[string]any{
		"jsonrpc": jsonRPCVersion,
		"id":      id,
		"result":  result,
	}
}

func rpcError(id any, code int, message string) map[string]any {
	return map[string]any{
		"jsonrpc": jsonRPCVersion,
		"id":      id,
		"error": map[string]any{
			"code":    code,
			"message": message,
		},
	}
}

func toolSuccessResult(payload any) map[string]any {
	raw, _ := json.Marshal(payload)
	return map[string]any{
		"content": []map[string]any{{
			"type": "text",
			"text": string(raw),
		}},
		"structuredContent": payload,
		"isError":           false,
	}
}

func toolErrorResult(payload map[string]any) map[string]any {
	raw, _ := json.Marshal(payload)
	return map[string]any{
		"content": []map[string]any{{
			"type": "text",
			"text": string(raw),
		}},
		"structuredContent": payload,
		"isError":           true,
	}
}
