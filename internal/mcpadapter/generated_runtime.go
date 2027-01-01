package mcpadapter

//go:generate go run ../../tools/cmd/slo-tool generate-mcp-tools

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

type pathParamSpec struct {
	Placeholder string
	ArgName     string
}

type generatedOpSpec struct {
	Method                string
	PathTemplate          string
	IDParam               string
	PathParams            []pathParamSpec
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

func mustDecodeSchema(raw string) map[string]any {
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		panic(fmt.Sprintf("mcpadapter: invalid generated InputSchema JSON: %v", err))
	}
	return out
}

func generatedToolHandler(spec generatedOpSpec) toolHandler {
	return func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
		path, err := resolveGeneratedPath(spec, args)
		if err != nil {
			return nil, err
		}
		query, err := buildGeneratedQuery(spec, args)
		if err != nil {
			return nil, err
		}
		hdr, err := buildGeneratedHeaders(spec, args)
		if err != nil {
			return nil, err
		}
		body, err := buildGeneratedBody(spec, args)
		if err != nil {
			return nil, err
		}
		return dispatchJSON(ctx, do, APIRequest{
			Plane:   PlaneControl,
			Method:  spec.Method,
			Path:    buildPathWithQuery(path, query),
			Body:    body,
			Headers: hdr,
		})
	}
}

func resolveGeneratedPath(spec generatedOpSpec, args map[string]any) (string, error) {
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

func buildGeneratedQuery(spec generatedOpSpec, args map[string]any) (url.Values, error) {
	query := url.Values{}
	if spec.HasCursor || spec.HasLimit {
		if err := addPaginationQuery(query, args); err != nil {
			return nil, err
		}
	}
	if spec.HasDryRun {
		if err := addDryRunQuery(query, args); err != nil {
			return nil, err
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

func buildGeneratedHeaders(spec generatedOpSpec, args map[string]any) (http.Header, error) {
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

func buildGeneratedBody(spec generatedOpSpec, args map[string]any) ([]byte, error) {
	if !spec.HasBody {
		return nil, nil
	}
	bodyObj, err := optObjectArg(args, "body")
	if err != nil {
		return nil, err
	}
	if bodyObj == nil {
		if spec.RequireBody {
			return nil, &invalidParamsError{msg: "body object is required"}
		}
		return nil, nil
	}
	return json.Marshal(bodyObj)
}
