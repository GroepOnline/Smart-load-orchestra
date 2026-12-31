package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
)

func registrationTools() []ToolDef {
	return []ToolDef{
		listTool("list_registrations", "List node enrollment registrations with optional status filter (pending|approved|rejected).", PlaneControl, "/v1/control/registrations", []string{"status"}),
		getByIDTool("get_registration", "Get one node enrollment registration by ID, including its strong revision ETag.", PlaneControl, "/v1/control/registrations/", "registration_id"),
		{
			Name:        "approve_registration",
			Description: "Approve a pending node registration and bind it to a pending node-daemon system (requires control:approve, If-Match, and Idempotency-Key).",
			Scope:       ScopeApprove,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"registration_id": map[string]any{"type": "string", "description": "Registration identifier."},
				"system_id":       map[string]any{"type": "string", "description": "Target pending node-daemon System identifier (sys_...)."},
				"system_revision": map[string]any{"type": "integer", "description": "Exact reviewed System revision (>= 1)."},
				"if_match":        map[string]any{"type": "string", "description": "Strong revision ETag for the registration (e.g. \"rev-1\" or rev-1)."},
				"idempotency_key": map[string]any{"type": "string", "description": "Replay-safe Idempotency-Key header."},
			}, "registration_id", "system_id", "system_revision", "if_match", "idempotency_key"),
			Handler: handleApproveRegistration,
		},
		{
			Name:        "reject_registration",
			Description: "Reject a pending node registration bound to its reviewed revision (requires control:approve, If-Match, and Idempotency-Key).",
			Scope:       ScopeApprove,
			Annotations: writeAnnotations(true, true, false),
			InputSchema: objectSchema(map[string]any{
				"registration_id": map[string]any{"type": "string", "description": "Registration identifier."},
				"if_match":        map[string]any{"type": "string", "description": "Strong revision ETag for the registration (e.g. \"rev-1\" or rev-1)."},
				"idempotency_key": map[string]any{"type": "string", "description": "Replay-safe Idempotency-Key header."},
			}, "registration_id", "if_match", "idempotency_key"),
			Handler: handleRejectRegistration,
		},
	}
}

func requireIfMatchAndIdempotency(args map[string]any) (http.Header, error) {
	if _, err := reqStringArg(args, "if_match"); err != nil {
		return nil, err
	}
	if _, err := reqStringArg(args, "idempotency_key"); err != nil {
		return nil, err
	}
	return buildMutationHeaders(args)
}

func handleApproveRegistration(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "registration_id")
	if err != nil {
		return nil, err
	}
	systemID, err := reqStringArg(args, "system_id")
	if err != nil {
		return nil, err
	}
	systemRev, ok, err := optIntArg(args, "system_revision")
	if err != nil || !ok || systemRev < 1 {
		return nil, &invalidParamsError{msg: "system_revision must be an integer >= 1"}
	}
	hdr, err := requireIfMatchAndIdempotency(args)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(map[string]any{
		"system_id":       systemID,
		"system_revision": systemRev,
	})
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    "/v1/control/registrations/" + id + "/approve",
		Body:    raw,
		Headers: hdr,
	})
}

func handleRejectRegistration(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "registration_id")
	if err != nil {
		return nil, err
	}
	hdr, err := requireIfMatchAndIdempotency(args)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    "/v1/control/registrations/" + id + "/reject",
		Headers: hdr,
	})
}
