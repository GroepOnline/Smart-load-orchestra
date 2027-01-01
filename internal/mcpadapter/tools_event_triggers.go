package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
)

func eventTriggerTools() []ToolDef {
	return []ToolDef{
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
