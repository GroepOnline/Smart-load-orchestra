package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
)

func registrationTools() []ToolDef {
	return []ToolDef{
		listTool("list_registrations", "List node enrollment registrations with optional status filter.", PlaneControl, "/v1/control/registrations", []string{"status"}),
		getByIDTool("get_registration", "Get one node enrollment registration by ID, including its strong revision ETag.", PlaneControl, "/v1/control/registrations/", "registration_id"),
		{
			Name:        "approve_registration",
			Description: "Approve a pending node registration and bind it to a pending system revision (requires control:approve, If-Match, and Idempotency-Key).",
			Scope:       ScopeApprove,
			Annotations: writeAnnotations(false, false),
			InputSchema: objectSchema(map[string]any{
				"registration_id": map[string]any{"type": "string", "description": "Registration identifier."},
				"system_id":       map[string]any{"type": "string", "description": "Pending node-daemon system identifier (sys_...)."},
				"system_revision": map[string]any{"type": "integer", "description": "Reviewed positive revision integer of the target system."},
				"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition for the registration (e.g. \"rev-1\" or rev-1)."},
				"idempotency_key": map[string]any{"type": "string", "description": "Required replay-safe Idempotency-Key header."},
			}, "registration_id", "system_id", "system_revision", "if_match", "idempotency_key"),
			Handler: handleApproveRegistration,
		},
		{
			Name:        "reject_registration",
			Description: "Reject a pending node registration bound to its reviewed revision (requires control:approve, If-Match, and Idempotency-Key).",
			Scope:       ScopeApprove,
			Annotations: writeAnnotations(false, false),
			InputSchema: objectSchema(map[string]any{
				"registration_id": map[string]any{"type": "string", "description": "Registration identifier."},
				"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition for the registration (e.g. \"rev-1\" or rev-1)."},
				"idempotency_key": map[string]any{"type": "string", "description": "Required replay-safe Idempotency-Key header."},
			}, "registration_id", "if_match", "idempotency_key"),
			Handler: handleRejectRegistration,
		},
	}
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
	sysRev, ok, err := optIntArg(args, "system_revision")
	if err != nil || !ok || sysRev < 1 {
		return nil, &invalidParamsError{msg: "system_revision must be a positive integer"}
	}
	hdr, err := requireRegistrationHeaders(args)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(map[string]any{
		"system_id":       systemID,
		"system_revision": sysRev,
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
	hdr, err := requireRegistrationHeaders(args)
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

func requireRegistrationHeaders(args map[string]any) (http.Header, error) {
	if _, err := reqStringArg(args, "if_match"); err != nil {
		return nil, err
	}
	if _, err := reqStringArg(args, "idempotency_key"); err != nil {
		return nil, err
	}
	return buildMutationHeaders(args)
}
