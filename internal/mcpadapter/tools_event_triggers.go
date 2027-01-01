package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
)

func eventTriggerTools() []ToolDef {
	return []ToolDef{
		listTool("list_event_triggers", "List control-plane event triggers.", PlaneControl, "/v1/control/event-triggers", nil),
		getByIDTool("get_event_trigger", "Get a single control-plane event trigger by ID, including its ETag.", PlaneControl, "/v1/control/event-triggers/", "trigger_id"),
		{
			Name:        "create_event_trigger",
			Description: "Create a control-plane event trigger mapping verified webhooks or internal events to a job or workflow template.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"trigger":         map[string]any{"type": "object", "description": "EventTrigger JSON document."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"dry_run":         map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "trigger"),
			Handler: handleCreateEventTrigger,
		},
		{
			Name:        "update_event_trigger",
			Description: "Update an existing control-plane event trigger with If-Match ETag CAS.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"trigger_id":      map[string]any{"type": "string", "description": "Event trigger identifier."},
				"trigger":         map[string]any{"type": "object", "description": "Updated EventTrigger JSON document."},
				"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition (e.g. \"rev-1\" or rev-1)."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"dry_run":         map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "trigger_id", "trigger", "if_match"),
			Handler: handleUpdateEventTrigger,
		},
		{
			Name:        "delete_event_trigger",
			Description: "Delete a control-plane event trigger with If-Match ETag CAS.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(true, true, false),
			InputSchema: objectSchema(map[string]any{
				"trigger_id": map[string]any{"type": "string", "description": "Event trigger identifier."},
				"if_match":   map[string]any{"type": "string", "description": "Strong ETag precondition (e.g. \"rev-1\" or rev-1)."},
			}, "trigger_id", "if_match"),
			Handler: handleDeleteEventTrigger,
		},
		{
			Name:        "evaluate_event_triggers",
			Description: "Dry-run evaluate event triggers for a sample internal or webhook event without admitting jobs or mutating state.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"event_id":         map[string]any{"type": "string", "description": "Optional sample event identifier."},
				"provenance":       map[string]any{"type": "string", "description": "Event provenance (internal or webhook)."},
				"tenant_id":        map[string]any{"type": "string", "description": "Tenant identifier to evaluate triggers within."},
				"event_type":       map[string]any{"type": "string", "description": "Event type to evaluate."},
				"additional_types": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional additional event types."},
				"raw_source":       map[string]any{"type": "string", "description": "Optional raw webhook source name."},
				"subject":          map[string]any{"type": "string", "description": "Optional event subject."},
				"label":            map[string]any{"type": "string", "description": "Optional event label."},
				"labels":           map[string]any{"type": "object", "description": "Optional key/value string labels."},
				"hop_depth":        map[string]any{"type": "integer", "description": "Optional simulated trigger hop depth."},
				"trigger_ids":      map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Optional subset of trigger IDs to evaluate."},
			}, "provenance", "tenant_id", "event_type"),
			Handler: handleEvaluateEventTriggers,
		},
	}
}

func handleCreateEventTrigger(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	triggerObj, err := optObjectArg(args, "trigger")
	if err != nil {
		return nil, err
	}
	if triggerObj == nil {
		return nil, &invalidParamsError{msg: "trigger must be an object"}
	}
	raw, err := json.Marshal(triggerObj)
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
		Path:    buildPathWithQuery("/v1/control/event-triggers", query),
		Body:    raw,
		Headers: hdr,
	})
}

func handleUpdateEventTrigger(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "trigger_id")
	if err != nil {
		return nil, err
	}
	triggerObj, err := optObjectArg(args, "trigger")
	if err != nil {
		return nil, err
	}
	if triggerObj == nil {
		return nil, &invalidParamsError{msg: "trigger must be an object"}
	}
	if _, err := reqStringArg(args, "if_match"); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(triggerObj)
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
		Method:  http.MethodPut,
		Path:    buildPathWithQuery("/v1/control/event-triggers/"+id, query),
		Body:    raw,
		Headers: hdr,
	})
}

func handleDeleteEventTrigger(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "trigger_id")
	if err != nil {
		return nil, err
	}
	if _, err := reqStringArg(args, "if_match"); err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodDelete,
		Path:    "/v1/control/event-triggers/" + id,
		Headers: hdr,
	})
}

func handleEvaluateEventTriggers(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	provenance, err := reqStringArg(args, "provenance")
	if err != nil {
		return nil, err
	}
	tenantID, err := reqStringArg(args, "tenant_id")
	if err != nil {
		return nil, err
	}
	eventType, err := reqStringArg(args, "event_type")
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"provenance": provenance,
		"tenant_id":  tenantID,
		"event_type": eventType,
	}
	for _, key := range []string{"event_id", "raw_source", "subject", "label"} {
		val, err := optStringArg(args, key)
		if err != nil {
			return nil, err
		}
		if val != "" {
			payload[key] = val
		}
	}
	if hopDepth, ok, err := optIntArg(args, "hop_depth"); err != nil {
		return nil, err
	} else if ok {
		payload["hop_depth"] = hopDepth
	}
	if labels, err := optObjectArg(args, "labels"); err != nil {
		return nil, err
	} else if labels != nil {
		payload["labels"] = labels
	}
	for _, key := range []string{"additional_types", "trigger_ids"} {
		if raw, exists := args[key]; exists && raw != nil {
			payload[key] = raw
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodPost,
		Path:   "/v1/control/event-triggers/evaluate",
		Body:   raw,
	})
}
