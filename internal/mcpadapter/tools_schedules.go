package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
)

func scheduleTools() []ToolDef {
	return []ToolDef{
		listTool("list_schedules", "List control-plane schedules.", PlaneControl, "/v1/control/schedules", nil),
		getByIDTool("get_schedule", "Get a single control-plane schedule by ID, including its ETag.", PlaneControl, "/v1/control/schedules/", "schedule_id"),
		scheduleActionTool("pause_schedule", "Pause a schedule by ID with optional If-Match ETag and Idempotency-Key.", "pause", writeAnnotations(false, true, false)),
		scheduleActionTool("resume_schedule", "Resume a paused schedule by ID with optional If-Match ETag and Idempotency-Key.", "resume", writeAnnotations(false, true, false)),
		scheduleActionTool("trigger_schedule", "Trigger a schedule immediately by ID with optional If-Match ETag and Idempotency-Key.", "trigger", writeAnnotations(false, false, false)),
		{
			Name:        "backfill_schedule",
			Description: "Backfill a schedule over a [start, end] RFC 3339 time window.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"schedule_id":     map[string]any{"type": "string", "description": "Schedule identifier."},
				"start":           map[string]any{"type": "string", "description": "Window start timestamp (RFC 3339)."},
				"end":             map[string]any{"type": "string", "description": "Window end timestamp (RFC 3339)."},
				"overlap_policy":  map[string]any{"type": "string", "description": "Optional overlap policy (SKIP|ALLOW|CANCEL_OTHER|BUFFER_ONE)."},
				"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition (e.g. \"rev-1\" or rev-1)."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"dry_run":         map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "schedule_id", "start", "end"),
			Handler: handleBackfillSchedule,
		},
	}
}

func scheduleActionTool(name, desc, action string, annotations ToolAnnotations) ToolDef {
	return ToolDef{
		Name:        name,
		Description: desc,
		Scope:       ScopeWrite,
		Annotations: annotations,
		InputSchema: objectSchema(map[string]any{
			"schedule_id":     map[string]any{"type": "string", "description": "Schedule identifier."},
			"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition (e.g. \"rev-1\" or rev-1)."},
			"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
			"dry_run":         map[string]any{"type": "boolean", "description": "Validate without persisting."},
		}, "schedule_id"),
		Handler: func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
			id, err := reqIDArg(args, "schedule_id")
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
				Path:    buildPathWithQuery("/v1/control/schedules/"+id+"/"+action, query),
				Headers: hdr,
			})
		},
	}
}

func handleBackfillSchedule(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "schedule_id")
	if err != nil {
		return nil, err
	}
	start, err := reqStringArg(args, "start")
	if err != nil {
		return nil, err
	}
	end, err := reqStringArg(args, "end")
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"start": start,
		"end":   end,
	}
	overlap, err := optStringArg(args, "overlap_policy")
	if err != nil {
		return nil, err
	}
	if overlap != "" {
		payload["overlap_policy"] = overlap
	}
	raw, err := json.Marshal(payload)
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
		Path:    buildPathWithQuery("/v1/control/schedules/"+id+"/backfill", query),
		Body:    raw,
		Headers: hdr,
	})
}
