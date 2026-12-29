package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
)

func telemetryTools() []ToolDef {
	return []ToolDef{
		{
			Name:        "get_telemetry_overview",
			Description: "Inspect telemetry overview (systems, queued jobs, and snapshot cursor).",
			Scope:       ScopeRead,
			InputSchema: objectSchema(nil),
			Handler: func(ctx context.Context, do RequestFunc, _ map[string]any) (any, error) {
				return dispatchJSON(ctx, do, APIRequest{
					Plane:  PlaneTelemetry,
					Method: http.MethodGet,
					Path:   "/v1/telemetry/overview",
				})
			},
		},
		{
			Name:        "list_job_attempts",
			Description: "List runtime execution attempts for a given job ID.",
			Scope:       ScopeRead,
			InputSchema: objectSchema(map[string]any{
				"job_id": map[string]any{"type": "string", "description": "Job identifier."},
				"cursor": map[string]any{"type": "string", "description": "Exclusive pagination cursor."},
				"limit":  map[string]any{"type": "integer", "description": "Maximum number of items to return."},
			}, "job_id"),
			Handler: handleListJobAttempts,
		},
		getByIDTool("get_attempt", "Inspect a single runtime attempt by attempt ID.", PlaneTelemetry, "/v1/telemetry/attempts/", "attempt_id"),
		{
			Name:        "get_attempt_logs",
			Description: "Fetch stored execution logs for a runtime attempt.",
			Scope:       ScopeRead,
			InputSchema: objectSchema(map[string]any{
				"attempt_id": map[string]any{"type": "string", "description": "Attempt identifier."},
				"cursor":     map[string]any{"type": "string", "description": "Exclusive log pagination cursor."},
				"limit":      map[string]any{"type": "integer", "description": "Maximum number of log lines to return."},
			}, "attempt_id"),
			Handler: handleGetAttemptLogs,
		},
		listTool("list_events", "List telemetry events with optional cursor, limit, type, or entity_id filter.", PlaneTelemetry, "/v1/telemetry/events", []string{"type", "entity_id"}),
		{
			Name:        "list_dlq",
			Description: "List dead-lettered webhook deliveries for a subscription ID.",
			Scope:       ScopeRead,
			InputSchema: objectSchema(map[string]any{
				"subscription_id": map[string]any{"type": "string", "description": "Webhook subscription identifier."},
				"cursor":          map[string]any{"type": "string", "description": "Exclusive pagination cursor."},
				"limit":           map[string]any{"type": "integer", "description": "Maximum number of items to return."},
			}, "subscription_id"),
			Handler: handleListDLQ,
		},
		{
			Name:        "replay_dlq",
			Description: "Replay dead-lettered webhook deliveries for a subscription ID (requires control:approve).",
			Scope:       ScopeApprove,
			InputSchema: objectSchema(map[string]any{
				"subscription_id": map[string]any{"type": "string", "description": "Webhook subscription identifier."},
				"body":            map[string]any{"type": "object", "description": "Optional replay request payload."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"approval_id":     map[string]any{"type": "string", "description": "Optional X-Approval-Id for dlq:replay."},
			}, "subscription_id"),
			Handler: handleReplayDLQ,
		},
	}
}

func handleListJobAttempts(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "job_id")
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addPaginationQuery(query, args); err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/telemetry/jobs/"+id+"/attempts", query),
	})
}

func handleGetAttemptLogs(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "attempt_id")
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addPaginationQuery(query, args); err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/telemetry/attempts/"+id+"/logs", query),
	})
}

func handleListDLQ(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "subscription_id")
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	if err := addPaginationQuery(query, args); err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/telemetry/dlq/"+id, query),
	})
}

func handleReplayDLQ(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "subscription_id")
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
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneTelemetry,
		Method:  http.MethodPost,
		Path:    "/v1/telemetry/dlq/" + id + "/replay",
		Body:    raw,
		Headers: hdr,
	})
}
