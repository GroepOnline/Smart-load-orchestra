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
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(nil),
			Handler: func(ctx context.Context, do RequestFunc, _ map[string]any) (any, error) {
				return dispatchJSON(ctx, do, APIRequest{
					Plane:  PlaneTelemetry,
					Method: http.MethodGet,
					Path:   "/v1/telemetry/overview",
				})
			},
		},
		listTool("list_active_attempts", "List active execution attempts (offered, claimed, running, or reconciling) with job, system, and state placement.", PlaneTelemetry, "/v1/telemetry/attempts", nil),
		{
			Name:        "list_job_attempts",
			Description: "List runtime execution attempts for a given job ID.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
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
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"attempt_id": map[string]any{"type": "string", "description": "Attempt identifier."},
				"cursor":     map[string]any{"type": "string", "description": "Exclusive log pagination cursor."},
				"limit":      map[string]any{"type": "integer", "description": "Maximum number of log lines to return."},
			}, "attempt_id"),
			Handler: handleGetAttemptLogs,
		},
		{
			Name:        "list_attempt_artifacts",
			Description: "List indexed build artifacts recorded for a running or completed attempt.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"attempt_id": map[string]any{"type": "string", "description": "Attempt identifier."},
				"cursor":     map[string]any{"type": "string", "description": "Exclusive pagination cursor."},
				"limit":      map[string]any{"type": "integer", "description": "Maximum number of items to return."},
			}, "attempt_id"),
			Handler: handleListAttemptArtifacts,
		},
		{
			Name:        "download_attempt_artifact",
			Description: "Issue a short-lived read-only presigned GET URL for an indexed attempt artifact.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"attempt_id": map[string]any{"type": "string", "description": "Attempt identifier."},
				"path":       map[string]any{"type": "string", "description": "Relative artifact path recorded in the attempt artifact index."},
			}, "attempt_id", "path"),
			Handler: handleDownloadAttemptArtifact,
		},
		listTool("list_ilb_insights", "List ILB placement decision traces with cursor pagination.", PlaneTelemetry, "/v1/telemetry/ilb/insights", nil),
		listTool("list_audit_logs", "List telemetry audit log records with cursor pagination.", PlaneTelemetry, "/v1/telemetry/audit", nil),
		listTool("list_events", "List telemetry events with optional cursor, limit, type, entity_id, or provenance filter.", PlaneTelemetry, "/v1/telemetry/events", []string{"type", "entity_id", "provenance"}),
		{
			Name:        "list_dlq",
			Description: "List dead-lettered webhook deliveries for a subscription ID.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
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
			Annotations: writeAnnotations(true, false, true),
			InputSchema: objectSchema(map[string]any{
				"subscription_id": map[string]any{"type": "string", "description": "Webhook subscription identifier."},
				"body":            map[string]any{"type": "object", "description": "Optional replay request payload."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"approval_id":     map[string]any{"type": "string", "description": "Optional X-Approval-Id for dlq:replay."},
			}, "subscription_id"),
			Handler: handleReplayDLQ,
		},
		ingestTelemetryEventTool(),
	}
}

func ingestTelemetryEventTool() ToolDef {
	return ToolDef{
		Name:        "ingest_telemetry_event",
		Description: "Ingest a canonical external alert event into POST /v1/telemetry/events/ingest with optional Standard Webhooks headers.",
		Scope:       ScopeWrite,
		Annotations: writeAnnotations(false, false, false),
		InputSchema: objectSchema(map[string]any{
			"body":              map[string]any{"type": "object", "description": "Canonical external alert event payload (source, type, optional subject, label, ts, message, detail)."},
			"webhook_id":        map[string]any{"type": "string", "description": "Optional webhook-id header for deterministic event ID derivation."},
			"webhook_timestamp": map[string]any{"type": "string", "description": "Optional webhook-timestamp header."},
			"webhook_signature": map[string]any{"type": "string", "description": "Optional webhook-signature header."},
		}, "body"),
		Handler: handleIngestTelemetryEvent,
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

func handleListAttemptArtifacts(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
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
		Path:   buildPathWithQuery("/v1/telemetry/attempts/"+id+"/artifacts", query),
	})
}

func handleDownloadAttemptArtifact(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "attempt_id")
	if err != nil {
		return nil, err
	}
	artifactPath, err := reqStringArg(args, "path")
	if err != nil {
		return nil, err
	}
	query := url.Values{}
	query.Set("path", artifactPath)
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneTelemetry,
		Method: http.MethodGet,
		Path:   buildPathWithQuery("/v1/telemetry/attempts/"+id+"/artifacts/download", query),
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

func handleIngestTelemetryEvent(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	bodyObj, err := optObjectArg(args, "body")
	if err != nil {
		return nil, err
	}
	if bodyObj == nil {
		return nil, &invalidParamsError{msg: "body is required"}
	}
	raw, err := json.Marshal(bodyObj)
	if err != nil {
		return nil, err
	}
	hdr := http.Header{}
	for _, pair := range [][2]string{
		{"webhook_id", "webhook-id"},
		{"webhook_timestamp", "webhook-timestamp"},
		{"webhook_signature", "webhook-signature"},
	} {
		val, err := optStringArg(args, pair[0])
		if err != nil {
			return nil, err
		}
		if val != "" {
			hdr.Set(pair[1], val)
		}
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneTelemetry,
		Method:  http.MethodPost,
		Path:    "/v1/telemetry/events/ingest",
		Body:    raw,
		Headers: hdr,
	})
}
