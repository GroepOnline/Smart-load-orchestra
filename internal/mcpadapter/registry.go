package mcpadapter

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// ScopeFamily classifies the control-plane authorization scope required by a tool.
type ScopeFamily int

const (
	// ScopeRead requires control:read.
	ScopeRead ScopeFamily = iota
	// ScopeWrite requires control:write.
	ScopeWrite
	// ScopeApprove requires control:approve.
	ScopeApprove
	// ScopeLeaseWrite requires control:lease:deploy.
	ScopeLeaseWrite
	// ScopeWorkerLease requires control:lease:worker.
	ScopeWorkerLease
)

type toolHandler func(ctx context.Context, do RequestFunc, args map[string]any) (any, error)

// ToolAnnotations declares MCP 2025-06-18 safety and idempotency hints for a tool.
type ToolAnnotations struct {
	ReadOnlyHint    bool `json:"readOnlyHint"`
	DestructiveHint bool `json:"destructiveHint"`
	IdempotentHint  bool `json:"idempotentHint"`
	OpenWorldHint   bool `json:"openWorldHint"`
}

func readOnlyAnnotations() ToolAnnotations {
	return ToolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: false,
		IdempotentHint:  true,
		OpenWorldHint:   false,
	}
}

func writeAnnotations(destructive, idempotent bool) ToolAnnotations {
	return ToolAnnotations{
		ReadOnlyHint:    false,
		DestructiveHint: destructive,
		IdempotentHint:  idempotent,
		OpenWorldHint:   false,
	}
}

func openWorldWriteAnnotations(destructive, idempotent bool) ToolAnnotations {
	return ToolAnnotations{
		ReadOnlyHint:    false,
		DestructiveHint: destructive,
		IdempotentHint:  idempotent,
		OpenWorldHint:   true,
	}
}

// ToolDef describes one registered MCP tool.
type ToolDef struct {
	Name        string
	Description string
	Scope       ScopeFamily
	Annotations ToolAnnotations
	InputSchema map[string]any
	Handler     toolHandler
}

type invalidParamsError struct{ msg string }

func (e *invalidParamsError) Error() string { return e.msg }

type backendHTTPError struct {
	Status int
	Body   []byte
	ETag   string
}

func (e *backendHTTPError) Error() string {
	return fmt.Sprintf("backend returned HTTP %d", e.Status)
}

func (e *backendHTTPError) toPayload() map[string]any {
	out := map[string]any{
		"status": e.Status,
	}
	if e.ETag != "" {
		out["etag"] = e.ETag
	}
	trimmed := strings.TrimSpace(string(e.Body))
	if trimmed == "" {
		out["title"] = http.StatusText(e.Status)
		return out
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(trimmed), &decoded); err == nil && decoded != nil {
		maps.Copy(out, decoded)
		if _, hasStatus := out["status"]; !hasStatus {
			out["status"] = e.Status
		}
		return out
	}
	out["detail"] = trimmed
	return out
}

func (s *Server) scopesForFamily(family ScopeFamily) []string {
	switch family {
	case ScopeRead:
		return s.scopes.Read
	case ScopeWrite:
		return s.scopes.Write
	case ScopeApprove:
		return s.scopes.Approve
	case ScopeLeaseWrite:
		return s.scopes.LeaseWrite
	case ScopeWorkerLease:
		return s.scopes.WorkerLease
	default:
		return nil
	}
}

func (s *Server) toolAllowed(tool ToolDef, callAuth *CallAuth) bool {
	if s.readOnly && tool.Scope != ScopeRead {
		return false
	}
	if callAuth == nil || !callAuth.EnforceScopes {
		return true
	}
	required := s.scopesForFamily(tool.Scope)
	return hasAnyScope(callAuth.Scopes, required)
}

func hasAnyScope(granted, required []string) bool {
	for _, want := range required {
		if slices.Contains(granted, want) {
			return true
		}
	}
	return false
}

func dispatchJSON(ctx context.Context, do RequestFunc, req APIRequest) (any, error) {
	resp, err := do(ctx, req)
	if err != nil {
		return nil, err
	}
	etag := strings.TrimSpace(resp.Headers.Get("ETag"))
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, &backendHTTPError{
			Status: resp.StatusCode,
			Body:   resp.Body,
			ETag:   etag,
		}
	}
	if resp.StatusCode == http.StatusNoContent || len(strings.TrimSpace(string(resp.Body))) == 0 {
		out := map[string]any{"status": resp.StatusCode, "ok": true}
		if etag != "" {
			out["etag"] = etag
		}
		return out, nil
	}
	var decoded any
	if err := json.Unmarshal(resp.Body, &decoded); err != nil {
		out := map[string]any{"status": resp.StatusCode, "body": string(resp.Body)}
		if etag != "" {
			out["etag"] = etag
		}
		return out, nil
	}
	if obj, ok := decoded.(map[string]any); ok && etag != "" {
		if _, exists := obj["etag"]; !exists {
			obj["etag"] = etag
		}
		return obj, nil
	}
	if etag != "" {
		return map[string]any{"etag": etag, "data": decoded}, nil
	}
	return decoded, nil
}

func reqIDArg(args map[string]any, key string) (string, error) {
	val, err := reqStringArg(args, key)
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(val, "/?#\\") || strings.Contains(val, "..") {
		return "", &invalidParamsError{msg: fmt.Sprintf("invalid %s %q", key, val)}
	}
	return url.PathEscape(val), nil
}

func reqStringArg(args map[string]any, key string) (string, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return "", &invalidParamsError{msg: fmt.Sprintf("%s is required", key)}
	}
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return "", &invalidParamsError{msg: fmt.Sprintf("%s must be a non-empty string", key)}
	}
	return strings.TrimSpace(s), nil
}

func optStringArg(args map[string]any, key string) (string, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return "", nil
	}
	s, ok := raw.(string)
	if !ok {
		return "", &invalidParamsError{msg: fmt.Sprintf("%s must be a string", key)}
	}
	return strings.TrimSpace(s), nil
}

func optBoolArg(args map[string]any, key string) (bool, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return false, nil
	}
	b, ok := raw.(bool)
	if !ok {
		return false, &invalidParamsError{msg: fmt.Sprintf("%s must be a boolean", key)}
	}
	return b, nil
}

func optIntArg(args map[string]any, key string) (int, bool, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return 0, false, nil
	}
	switch v := raw.(type) {
	case float64:
		if v != float64(int(v)) {
			return 0, false, &invalidParamsError{msg: fmt.Sprintf("%s must be an integer", key)}
		}
		return int(v), true, nil
	case int:
		return v, true, nil
	default:
		return 0, false, &invalidParamsError{msg: fmt.Sprintf("%s must be an integer", key)}
	}
}

func optObjectArg(args map[string]any, key string) (map[string]any, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return nil, nil
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, &invalidParamsError{msg: fmt.Sprintf("%s must be a JSON object", key)}
	}
	return obj, nil
}

func normalizeETag(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if strings.ContainsAny(s, "\r\n") {
		return "", &invalidParamsError{msg: "invalid if_match value"}
	}
	if s == "*" {
		return "*", nil
	}
	unquoted := strings.Trim(s, `"`)
	if strings.HasPrefix(unquoted, "rev-") {
		return `"` + unquoted + `"`, nil
	}
	if _, err := strconv.Atoi(unquoted); err == nil {
		return `"rev-` + unquoted + `"`, nil
	}
	return s, nil
}

func buildMutationHeaders(args map[string]any) (http.Header, error) {
	hdr := make(http.Header)
	ifMatch, err := optStringArg(args, "if_match")
	if err != nil {
		return nil, err
	}
	if ifMatch != "" {
		etag, err := normalizeETag(ifMatch)
		if err != nil {
			return nil, err
		}
		hdr.Set("If-Match", etag)
	}
	ifNoneMatch, err := optStringArg(args, "if_none_match")
	if err != nil {
		return nil, err
	}
	if ifNoneMatch != "" {
		if strings.ContainsAny(ifNoneMatch, "\r\n") {
			return nil, &invalidParamsError{msg: "invalid if_none_match value"}
		}
		hdr.Set("If-None-Match", ifNoneMatch)
	}
	idemKey, err := optStringArg(args, "idempotency_key")
	if err != nil {
		return nil, err
	}
	if idemKey != "" {
		if len(idemKey) > 256 || strings.ContainsAny(idemKey, "\r\n") {
			return nil, &invalidParamsError{msg: "invalid idempotency_key value"}
		}
		hdr.Set("Idempotency-Key", idemKey)
	}
	approvalID, err := optStringArg(args, "approval_id")
	if err != nil {
		return nil, err
	}
	if approvalID != "" {
		if strings.ContainsAny(approvalID, "\r\n") {
			return nil, &invalidParamsError{msg: "invalid approval_id value"}
		}
		hdr.Set("X-Approval-Id", approvalID)
	}
	return hdr, nil
}

func buildPathWithQuery(path string, query url.Values) string {
	if len(query) == 0 {
		return path
	}
	return path + "?" + query.Encode()
}

func addPaginationQuery(query url.Values, args map[string]any) error {
	cursor, err := optStringArg(args, "cursor")
	if err != nil {
		return err
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	limit, hasLimit, err := optIntArg(args, "limit")
	if err != nil {
		return err
	}
	if hasLimit {
		if limit < 1 {
			return &invalidParamsError{msg: "limit must be >= 1"}
		}
		query.Set("limit", strconv.Itoa(limit))
	}
	return nil
}

func addDryRunQuery(query url.Values, args map[string]any) error {
	dryRun, err := optBoolArg(args, "dry_run")
	if err != nil {
		return err
	}
	if dryRun {
		query.Set("dry_run", "true")
	}
	return nil
}

func objectSchema(props map[string]any, required ...string) map[string]any {
	if props == nil {
		props = map[string]any{}
	}
	schema := map[string]any{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": false,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

func listTool(name, desc, plane, path string, extraQuery []string) ToolDef {
	props := map[string]any{
		"cursor": map[string]any{"type": "string", "description": "Exclusive pagination cursor from previous page."},
		"limit":  map[string]any{"type": "integer", "description": "Maximum number of items to return."},
	}
	for _, key := range extraQuery {
		props[key] = map[string]any{"type": "string", "description": "Optional filter for " + key + "."}
	}
	return ToolDef{
		Name:        name,
		Description: desc,
		Scope:       ScopeRead,
		Annotations: readOnlyAnnotations(),
		InputSchema: objectSchema(props),
		Handler: func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
			query := url.Values{}
			if err := addPaginationQuery(query, args); err != nil {
				return nil, err
			}
			for _, key := range extraQuery {
				val, err := optStringArg(args, key)
				if err != nil {
					return nil, err
				}
				if val != "" {
					query.Set(key, val)
				}
			}
			return dispatchJSON(ctx, do, APIRequest{
				Plane:  plane,
				Method: http.MethodGet,
				Path:   buildPathWithQuery(path, query),
			})
		},
	}
}

func getByIDTool(name, desc, plane, pathPrefix, idParam string) ToolDef {
	return ToolDef{
		Name:        name,
		Description: desc,
		Scope:       ScopeRead,
		Annotations: readOnlyAnnotations(),
		InputSchema: objectSchema(map[string]any{
			idParam: map[string]any{"type": "string", "description": "Entity identifier."},
		}, idParam),
		Handler: func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
			id, err := reqIDArg(args, idParam)
			if err != nil {
				return nil, err
			}
			return dispatchJSON(ctx, do, APIRequest{
				Plane:  plane,
				Method: http.MethodGet,
				Path:   pathPrefix + id,
			})
		},
	}
}
