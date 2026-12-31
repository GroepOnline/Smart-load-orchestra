package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
)

func jobTools() []ToolDef {
	return []ToolDef{
		listTool("list_jobs", "List control-plane jobs with optional state, tenant, pool, or source filters.", PlaneControl, "/v1/control/jobs", []string{"state", "tenant_id", "pool_id", "source_id"}),
		getByIDTool("get_job", "Get a single control-plane job by ID, including its depends_on DAG links and ETag.", PlaneControl, "/v1/control/jobs/", "job_id"),
		{
			Name:        "get_job_dependencies",
			Description: "Inspect upstream depends_on edges and downstream dependent jobs for a given job ID.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"job_id": map[string]any{"type": "string", "description": "Job identifier (job_...)."},
			}, "job_id"),
			Handler: handleGetJobDependencies,
		},
		{
			Name:        "create_job",
			Description: "Create a control-plane job (supports depends_on DAG links, idempotency_key, dry_run, and expected_dispatch_mode).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"body":                   map[string]any{"type": "object", "description": "JobAdmission JSON payload including optional depends_on array."},
				"idempotency_key":        map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"expected_dispatch_mode": map[string]any{"type": "string", "description": "Optional rollout guard (shadow|canary|live)."},
				"dry_run":                map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "body"),
			Handler: handleCreateJob,
		},
		{
			Name:        "cancel_job",
			Description: "Cancel a control-plane job by ID.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(true, true, false),
			InputSchema: objectSchema(map[string]any{
				"job_id":          map[string]any{"type": "string", "description": "Job identifier."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"dry_run":         map[string]any{"type": "boolean", "description": "Validate without mutating."},
			}, "job_id"),
			Handler: handleCancelJob,
		},
		{
			Name:        "retry_job",
			Description: "Retry a failed or canceled control-plane job by ID with optional override payload.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"job_id":                 map[string]any{"type": "string", "description": "Job identifier."},
				"body":                   map[string]any{"type": "object", "description": "Optional retry override JSON payload."},
				"idempotency_key":        map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"expected_dispatch_mode": map[string]any{"type": "string", "description": "Optional rollout guard (shadow|canary|live)."},
				"dry_run":                map[string]any{"type": "boolean", "description": "Validate without mutating."},
			}, "job_id"),
			Handler: handleRetryJob,
		},
		bulkJobActionTool("bulk_cancel_jobs", "Cancel multiple jobs in one bulk control-plane request.", "/v1/control/jobs/bulk/cancel", writeAnnotations(true, true, false)),
		bulkJobActionTool("bulk_retry_jobs", "Retry multiple jobs in one bulk control-plane request.", "/v1/control/jobs/bulk/retry", writeAnnotations(false, false, false)),
	}
}

func handleCreateJob(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	bodyObj, err := optObjectArg(args, "body")
	if err != nil {
		return nil, err
	}
	if bodyObj == nil {
		return nil, &invalidParamsError{msg: "body object is required"}
	}
	raw, err := json.Marshal(bodyObj)
	if err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addDryRunQuery(query, args); err != nil {
		return nil, err
	}
	mode, err := optStringArg(args, "expected_dispatch_mode")
	if err != nil {
		return nil, err
	}
	if mode != "" {
		query.Set("expected_dispatch_mode", mode)
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    buildPathWithQuery("/v1/control/jobs", query),
		Body:    raw,
		Headers: hdr,
	})
}

func handleCancelJob(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addDryRunQuery(query, args); err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    buildPathWithQuery("/v1/control/jobs/"+id+"/cancel", query),
		Headers: hdr,
	})
}

func handleRetryJob(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	var raw []byte
	bodyObj, err := optObjectArg(args, "body")
	if err != nil {
		return nil, err
	}
	if bodyObj != nil {
		raw, err = json.Marshal(bodyObj)
		if err != nil {
			return nil, err
		}
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addDryRunQuery(query, args); err != nil {
		return nil, err
	}
	mode, err := optStringArg(args, "expected_dispatch_mode")
	if err != nil {
		return nil, err
	}
	if mode != "" {
		query.Set("expected_dispatch_mode", mode)
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    buildPathWithQuery("/v1/control/jobs/"+id+"/retry", query),
		Body:    raw,
		Headers: hdr,
	})
}

func bulkJobActionTool(name, desc, path string, annotations ToolAnnotations) ToolDef {
	return ToolDef{
		Name:        name,
		Description: desc,
		Scope:       ScopeWrite,
		Annotations: annotations,
		InputSchema: objectSchema(map[string]any{
			"body":            map[string]any{"type": "object", "description": "Bulk job action request JSON payload."},
			"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
			"dry_run":         map[string]any{"type": "boolean", "description": "Validate without mutating."},
		}, "body"),
		Handler: func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
			bodyObj, err := optObjectArg(args, "body")
			if err != nil {
				return nil, err
			}
			if bodyObj == nil {
				return nil, &invalidParamsError{msg: "body object is required"}
			}
			raw, err := json.Marshal(bodyObj)
			if err != nil {
				return nil, err
			}
			hdr, err := buildMutationHeaders(args)
			if err != nil {
				return nil, err
			}
			query := url.Values{}
			if err := addDryRunQuery(query, args); err != nil {
				return nil, err
			}
			return dispatchJSON(ctx, do, APIRequest{
				Plane:   PlaneControl,
				Method:  http.MethodPost,
				Path:    buildPathWithQuery(path, query),
				Body:    raw,
				Headers: hdr,
			})
		},
	}
}

type jobDepEdge struct {
	JobID        string `json:"job_id"`
	State        string `json:"state,omitempty"`
	AllowFailure bool   `json:"allow_failure"`
}

type jobRecordLite struct {
	ID        string       `json:"id"`
	TenantID  string       `json:"tenant_id"`
	State     string       `json:"state"`
	DependsOn []jobDepEdge `json:"depends_on"`
}

type jobListPageLite struct {
	Items      []jobRecordLite `json:"items"`
	NextCursor string          `json:"next_cursor"`
}

func handleGetJobDependencies(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/jobs/" + id,
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, &backendHTTPError{Status: resp.StatusCode, Body: resp.Body, ETag: resp.Headers.Get("ETag")}
	}
	var target jobRecordLite
	if err := json.Unmarshal(resp.Body, &target); err != nil {
		return nil, err
	}
	upstream := resolveUpstreamStates(ctx, do, target.DependsOn)
	downstream, err := resolveDownstreamJobs(ctx, do, target.ID, target.TenantID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"job_id":     target.ID,
		"state":      target.State,
		"upstream":   upstream,
		"downstream": downstream,
	}, nil
}

func resolveUpstreamStates(ctx context.Context, do RequestFunc, deps []jobDepEdge) []jobDepEdge {
	out := make([]jobDepEdge, 0, len(deps))
	for _, dep := range deps {
		edge := dep
		resp, err := do(ctx, APIRequest{
			Plane:  PlaneControl,
			Method: http.MethodGet,
			Path:   "/v1/control/jobs/" + url.PathEscape(dep.JobID),
		})
		if err == nil && resp.StatusCode == http.StatusOK {
			var up jobRecordLite
			if json.Unmarshal(resp.Body, &up) == nil {
				edge.State = up.State
			}
		}
		out = append(out, edge)
	}
	return out
}

func resolveDownstreamJobs(ctx context.Context, do RequestFunc, targetID, tenantID string) ([]jobDepEdge, error) {
	query := url.Values{}
	if tenantID != "" {
		query.Set("tenant_id", tenantID)
	}
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/control/jobs", query),
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, &backendHTTPError{Status: resp.StatusCode, Body: resp.Body}
	}
	var page jobListPageLite
	if err := json.Unmarshal(resp.Body, &page); err != nil {
		return nil, err
	}
	downstream := make([]jobDepEdge, 0)
	for _, item := range page.Items {
		for _, dep := range item.DependsOn {
			if dep.JobID == targetID {
				downstream = append(downstream, jobDepEdge{
					JobID:        item.ID,
					State:        item.State,
					AllowFailure: dep.AllowFailure,
				})
				break
			}
		}
	}
	return downstream, nil
}
