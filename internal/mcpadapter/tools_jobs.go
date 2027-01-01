package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
)

func jobTools() []ToolDef {
	return []ToolDef{
		listTool("list_jobs", "List control-plane jobs with optional state, tenant, pool, or source filters.", PlaneControl, "/v1/control/jobs", []string{"state", "tenant_id", "pool_id", "source_id"}),
		getByIDTool("get_job", "Get a single control-plane job by ID, including its depends_on DAG links and ETag.", PlaneControl, "/v1/control/jobs/", "job_id"),
		{
			Name:        "get_job_dependencies",
			Description: "Inspect upstream depends_on edges, downstream dependent jobs, and multi-hop DAG topology for a given job ID via the server graph endpoint.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"job_id": map[string]any{"type": "string", "description": "Job identifier (job_...)."},
			}, "job_id"),
			Handler: handleGetJobDependencies,
		},
		{
			Name:        "get_job_graph",
			Description: "Get a bounded multi-hop upstream and/or downstream DAG graph for a job, including approval gates, artifact inputs, trigger context, and truncation metadata.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"job_id":           map[string]any{"type": "string", "description": "Root job identifier (job_...)."},
				"direction":        map[string]any{"type": "string", "description": "Optional traversal direction (both|upstream|downstream)."},
				"max_depth":        map[string]any{"type": "integer", "description": "Optional maximum hop depth per direction (1..16)."},
				"max_nodes":        map[string]any{"type": "integer", "description": "Optional maximum total nodes including root (1..200)."},
				"include_terminal": map[string]any{"type": "boolean", "description": "Optional flag to include non-root terminal jobs (default true)."},
			}, "job_id"),
			Handler: handleGetJobGraph,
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
		{
			Name:        "retry_job_subgraph",
			Description: "Atomically retry a terminal root job and its cancelled same-tenant downstream DAG subgraph with optional override payload.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"job_id":                 map[string]any{"type": "string", "description": "Root terminal job identifier."},
				"body":                   map[string]any{"type": "object", "description": "Optional retry override JSON payload applied to the retried root."},
				"idempotency_key":        map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"expected_dispatch_mode": map[string]any{"type": "string", "description": "Optional rollout guard (shadow|canary|live)."},
				"dry_run":                map[string]any{"type": "boolean", "description": "Validate without mutating."},
			}, "job_id"),
			Handler: handleRetryJobSubgraph,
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
	return dispatchJobRetry(ctx, do, args, "/retry")
}

func handleRetryJobSubgraph(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	return dispatchJobRetry(ctx, do, args, "/retry-subgraph")
}

func dispatchJobRetry(ctx context.Context, do RequestFunc, args map[string]any, suffix string) (any, error) {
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
		Path:    buildPathWithQuery("/v1/control/jobs/"+id+suffix, query),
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

type mcpGraphNode struct {
	ID             string         `json:"id"`
	TenantID       string         `json:"tenant_id"`
	Kind           string         `json:"kind"`
	State          string         `json:"state"`
	Depth          int            `json:"depth"`
	TriggerContext map[string]any `json:"trigger_context,omitempty"`
}

type mcpGraphEdge struct {
	FromJobID      string           `json:"from_job_id"`
	ToJobID        string           `json:"to_job_id"`
	AllowFailure   bool             `json:"allow_failure"`
	ArtifactInputs []map[string]any `json:"artifact_inputs,omitempty"`
	Status         string           `json:"status"`
}

type mcpJobGraph struct {
	RootJobID        string         `json:"root_job_id"`
	Direction        string         `json:"direction"`
	MaxDepth         int            `json:"max_depth"`
	MaxNodes         int            `json:"max_nodes"`
	IncludeTerminal  bool           `json:"include_terminal"`
	Nodes            []mcpGraphNode `json:"nodes"`
	Edges            []mcpGraphEdge `json:"edges"`
	Truncated        bool           `json:"truncated"`
	TruncationReason string         `json:"truncation_reason,omitempty"`
}

type jobDepEdge struct {
	JobID          string           `json:"job_id"`
	Kind           string           `json:"kind,omitempty"`
	State          string           `json:"state,omitempty"`
	AllowFailure   bool             `json:"allow_failure"`
	Status         string           `json:"status,omitempty"`
	ArtifactInputs []map[string]any `json:"artifact_inputs,omitempty"`
}

func buildJobGraphQuery(args map[string]any) (url.Values, error) {
	query := url.Values{}
	dir, err := optStringArg(args, "direction")
	if err != nil {
		return nil, err
	}
	if dir != "" {
		switch dir {
		case "both", "upstream", "downstream":
			query.Set("direction", dir)
		default:
			return nil, &invalidParamsError{msg: "direction must be both, upstream, or downstream"}
		}
	}
	if maxDepth, ok, err := optIntArg(args, "max_depth"); err != nil {
		return nil, err
	} else if ok {
		if maxDepth < 1 {
			return nil, &invalidParamsError{msg: "max_depth must be >= 1"}
		}
		query.Set("max_depth", strconv.Itoa(maxDepth))
	}
	if maxNodes, ok, err := optIntArg(args, "max_nodes"); err != nil {
		return nil, err
	} else if ok {
		if maxNodes < 1 {
			return nil, &invalidParamsError{msg: "max_nodes must be >= 1"}
		}
		query.Set("max_nodes", strconv.Itoa(maxNodes))
	}
	if rawTerm, exists := args["include_terminal"]; exists && rawTerm != nil {
		incTerm, err := optBoolArg(args, "include_terminal")
		if err != nil {
			return nil, err
		}
		query.Set("include_terminal", strconv.FormatBool(incTerm))
	}
	return query, nil
}

func handleGetJobGraph(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	query, err := buildJobGraphQuery(args)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/control/jobs/"+id+"/graph", query),
	})
}

func projectGraphDeps(graph *mcpJobGraph) (mcpGraphNode, []jobDepEdge, []jobDepEdge) {
	byID := make(map[string]mcpGraphNode, len(graph.Nodes))
	for _, n := range graph.Nodes {
		byID[n.ID] = n
	}
	markMissing := func() {
		graph.Truncated = true
		if graph.TruncationReason == "" {
			graph.TruncationReason = "missing_node"
		}
	}
	root, ok := byID[graph.RootJobID]
	if !ok {
		markMissing()
	}
	upstream := make([]jobDepEdge, 0)
	downstream := make([]jobDepEdge, 0)
	for _, e := range graph.Edges {
		if e.ToJobID == graph.RootJobID {
			up, ok := byID[e.FromJobID]
			if !ok {
				markMissing()
				continue
			}
			upstream = append(upstream, jobDepEdge{
				JobID:          e.FromJobID,
				Kind:           up.Kind,
				State:          up.State,
				AllowFailure:   e.AllowFailure,
				Status:         e.Status,
				ArtifactInputs: e.ArtifactInputs,
			})
		}
		if e.FromJobID == graph.RootJobID {
			down, ok := byID[e.ToJobID]
			if !ok {
				markMissing()
				continue
			}
			downstream = append(downstream, jobDepEdge{
				JobID:          e.ToJobID,
				Kind:           down.Kind,
				State:          down.State,
				AllowFailure:   e.AllowFailure,
				Status:         e.Status,
				ArtifactInputs: e.ArtifactInputs,
			})
		}
	}
	return root, upstream, downstream
}

func handleGetJobDependencies(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	resp, err := do(ctx, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodGet,
		Path:   "/v1/control/jobs/" + id + "/graph",
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, &backendHTTPError{Status: resp.StatusCode, Body: resp.Body, ETag: resp.Headers.Get("ETag")}
	}
	var graph mcpJobGraph
	if err := json.Unmarshal(resp.Body, &graph); err != nil {
		return nil, err
	}
	root, upstream, downstream := projectGraphDeps(&graph)
	out := map[string]any{
		"job_id":     graph.RootJobID,
		"state":      root.State,
		"upstream":   upstream,
		"downstream": downstream,
		"nodes":      graph.Nodes,
		"edges":      graph.Edges,
		"truncated":  graph.Truncated,
	}
	if root.Kind != "" {
		out["kind"] = root.Kind
	}
	if root.TriggerContext != nil {
		out["trigger_context"] = root.TriggerContext
	}
	if graph.TruncationReason != "" {
		out["truncation_reason"] = graph.TruncationReason
	}
	return out, nil
}
