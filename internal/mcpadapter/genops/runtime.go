// Package genops builds HTTP requests and decodes JSON schemas for
// OpenAPI-generated MCP tools registered by internal/mcpadapter.
package genops

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// InvalidParamsError indicates that a caller supplied invalid MCP tool arguments.
type InvalidParamsError struct {
	Msg string
}

// Error implements error.
func (e *InvalidParamsError) Error() string { return e.Msg }

// PathParamSpec binds an OpenAPI path placeholder to its MCP tool argument name.
type PathParamSpec struct {
	Placeholder string
	ArgName     string
}

// OpSpec describes the HTTP request mapping for one OpenAPI-generated MCP tool.
type OpSpec struct {
	Method                string
	PathTemplate          string
	IDParam               string
	PathParams            []PathParamSpec
	HasBody               bool
	RequireBody           bool
	HasCursor             bool
	HasLimit              bool
	HasDryRun             bool
	HasExpectedDispatch   bool
	HasIdempotencyKey     bool
	RequireIdempotencyKey bool
	HasIfMatch            bool
	RequireIfMatch        bool
}

// BuiltRequest holds the validated HTTP request fields produced from an OpSpec.
type BuiltRequest struct {
	Method  string
	Path    string
	Body    []byte
	Headers http.Header
}

// MustDecodeSchema parses a generated JSON Schema literal or panics if invalid.
func MustDecodeSchema(raw string) map[string]any {
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		panic(fmt.Sprintf("genops: invalid generated InputSchema JSON: %v", err))
	}
	return out
}

// BuildRequest validates tool arguments against spec and builds the control-plane request.
func BuildRequest(spec OpSpec, args map[string]any) (BuiltRequest, error) {
	path, err := ResolvePath(spec, args)
	if err != nil {
		return BuiltRequest{}, err
	}
	query, err := buildQuery(spec, args)
	if err != nil {
		return BuiltRequest{}, err
	}
	hdr, err := buildHeaders(spec, args)
	if err != nil {
		return BuiltRequest{}, err
	}
	body, err := buildBody(spec, args)
	if err != nil {
		return BuiltRequest{}, err
	}
	if len(query) > 0 {
		path = path + "?" + query.Encode()
	}
	return BuiltRequest{
		Method:  spec.Method,
		Path:    path,
		Body:    body,
		Headers: hdr,
	}, nil
}

// ResolvePath substitutes all path placeholders in spec using escaped ID arguments.
func ResolvePath(spec OpSpec, args map[string]any) (string, error) {
	if len(spec.PathParams) > 0 {
		out := spec.PathTemplate
		for _, pp := range spec.PathParams {
			val, err := reqIDArg(args, pp.ArgName)
			if err != nil {
				return "", err
			}
			out = strings.Replace(out, "{"+pp.Placeholder+"}", val, 1)
		}
		return out, nil
	}
	if spec.IDParam == "" {
		return spec.PathTemplate, nil
	}
	id, err := reqIDArg(args, spec.IDParam)
	if err != nil {
		return "", err
	}
	return strings.Replace(spec.PathTemplate, "{id}", id, 1), nil
}

func buildQuery(spec OpSpec, args map[string]any) (url.Values, error) {
	query := url.Values{}
	if spec.HasCursor || spec.HasLimit {
		if err := addPaginationQuery(query, args); err != nil {
			return nil, err
		}
	}
	if spec.HasDryRun {
		dryRun, err := optBoolArg(args, "dry_run")
		if err != nil {
			return nil, err
		}
		if dryRun {
			query.Set("dry_run", "true")
		}
	}
	if spec.HasExpectedDispatch {
		mode, err := optStringArg(args, "expected_dispatch_mode")
		if err != nil {
			return nil, err
		}
		if mode != "" {
			query.Set("expected_dispatch_mode", mode)
		}
	}
	return query, nil
}

func buildHeaders(spec OpSpec, args map[string]any) (http.Header, error) {
	if spec.RequireIfMatch {
		if _, err := reqStringArg(args, "if_match"); err != nil {
			return nil, err
		}
	}
	if spec.RequireIdempotencyKey {
		if _, err := reqStringArg(args, "idempotency_key"); err != nil {
			return nil, err
		}
	}
	if !spec.HasIfMatch && !spec.HasIdempotencyKey {
		return nil, nil
	}
	return buildMutationHeaders(args)
}

func buildBody(spec OpSpec, args map[string]any) ([]byte, error) {
	if !spec.HasBody {
		return nil, nil
	}
	bodyObj, err := optObjectArg(args, "body")
	if err != nil {
		return nil, err
	}
	if bodyObj == nil {
		if spec.RequireBody {
			return nil, &InvalidParamsError{Msg: "body object is required"}
		}
		return nil, nil
	}
	return json.Marshal(bodyObj)
}

func reqIDArg(args map[string]any, key string) (string, error) {
	val, err := reqStringArg(args, key)
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(val, "/?#\\") || strings.Contains(val, "..") {
		return "", &InvalidParamsError{Msg: fmt.Sprintf("invalid %s %q", key, val)}
	}
	return url.PathEscape(val), nil
}

func reqStringArg(args map[string]any, key string) (string, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return "", &InvalidParamsError{Msg: fmt.Sprintf("%s is required", key)}
	}
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return "", &InvalidParamsError{Msg: fmt.Sprintf("%s must be a non-empty string", key)}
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
		return "", &InvalidParamsError{Msg: fmt.Sprintf("%s must be a string", key)}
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
		return false, &InvalidParamsError{Msg: fmt.Sprintf("%s must be a boolean", key)}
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
			return 0, false, &InvalidParamsError{Msg: fmt.Sprintf("%s must be an integer", key)}
		}
		return int(v), true, nil
	case int:
		return v, true, nil
	default:
		return 0, false, &InvalidParamsError{Msg: fmt.Sprintf("%s must be an integer", key)}
	}
}

func optObjectArg(args map[string]any, key string) (map[string]any, error) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return nil, nil
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, &InvalidParamsError{Msg: fmt.Sprintf("%s must be a JSON object", key)}
	}
	return obj, nil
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
			return &InvalidParamsError{Msg: "limit must be >= 1"}
		}
		query.Set("limit", strconv.Itoa(limit))
	}
	return nil
}

func normalizeETag(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if strings.ContainsAny(s, "\r\n") {
		return "", &InvalidParamsError{Msg: "invalid if_match value"}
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
	idemKey, err := optStringArg(args, "idempotency_key")
	if err != nil {
		return nil, err
	}
	if idemKey != "" {
		if len(idemKey) > 256 || strings.ContainsAny(idemKey, "\r\n") {
			return nil, &InvalidParamsError{Msg: "invalid idempotency_key value"}
		}
		hdr.Set("Idempotency-Key", idemKey)
	}
	return hdr, nil
}
