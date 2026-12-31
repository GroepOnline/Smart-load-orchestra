package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
)

func systemAndLeaseTools() []ToolDef {
	return []ToolDef{
		listTool("list_systems", "List registered execution systems.", PlaneControl, "/v1/control/systems", nil),
		getByIDTool("get_system", "Get one execution system by ID, including its ETag.", PlaneControl, "/v1/control/systems/", "system_id"),
		systemPostActionTool("pause_system", "Pause an execution system by ID.", "pause", ScopeWrite, writeAnnotations(false, true, false)),
		systemPostActionTool("resume_system", "Resume a paused execution system by ID.", "resume", ScopeWrite, writeAnnotations(false, true, false)),
		systemPostActionTool("drain_system", "Drain an execution system by ID so running attempts finish without accepting new placements.", "drain", ScopeWrite, writeAnnotations(false, true, false)),
		systemPostActionTool("test_system", "Trigger a connectivity/health test for an execution system by ID.", "test", ScopeWrite, writeAnnotations(false, true, false)),
		systemPostActionTool("approve_system", "Approve a pending execution system (requires control:approve).", "approve", ScopeApprove, writeAnnotations(false, true, false)),
		systemPostActionTool("reject_system", "Reject a pending execution system (requires control:approve).", "reject", ScopeApprove, writeAnnotations(true, true, false)),
		{
			Name:        "delete_system",
			Description: "Delete an execution system by ID (enforces If-Match ETag and approval_required_actions for systems:delete).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(true, true, false),
			InputSchema: objectSchema(map[string]any{
				"system_id":   map[string]any{"type": "string", "description": "System identifier."},
				"if_match":    map[string]any{"type": "string", "description": "Strong ETag precondition (e.g. \"rev-1\")."},
				"approval_id": map[string]any{"type": "string", "description": "Approved gate ID for systems:delete when required."},
			}, "system_id", "if_match"),
			Handler: handleDeleteSystem,
		},
		listTool("list_exclusive_leases", "List exclusive deploy and worker leases.", PlaneControl, "/v1/control/exclusive-leases", nil),
		getByIDTool("get_exclusive_lease", "Get one exclusive lease by ID, including its ETag.", PlaneControl, "/v1/control/exclusive-leases/", "lease_id"),
		{
			Name:        "acquire_exclusive_lease",
			Description: "Acquire a worker singleton exclusive lease (requires control:lease:worker).",
			Scope:       ScopeWorkerLease,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"key":       map[string]any{"type": "string", "description": "Exclusive lease key."},
				"holder_id": map[string]any{"type": "string", "description": "Lease holder identifier."},
				"ttl_ms":    map[string]any{"type": "integer", "description": "Lease TTL in milliseconds."},
			}, "key", "holder_id", "ttl_ms"),
			Handler: handleAcquireExclusiveLease,
		},
		{
			Name:        "renew_exclusive_lease",
			Description: "Renew a worker singleton exclusive lease with If-Match ETag (requires control:lease:worker).",
			Scope:       ScopeWorkerLease,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"lease_id": map[string]any{"type": "string", "description": "Exclusive lease identifier."},
				"ttl_ms":   map[string]any{"type": "integer", "description": "New TTL in milliseconds."},
				"if_match": map[string]any{"type": "string", "description": "Strong ETag precondition."},
			}, "lease_id", "ttl_ms", "if_match"),
			Handler: handleRenewExclusiveLease,
		},
		{
			Name:        "release_exclusive_lease",
			Description: "Release a worker singleton exclusive lease with If-Match ETag (requires control:lease:worker).",
			Scope:       ScopeWorkerLease,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"lease_id": map[string]any{"type": "string", "description": "Exclusive lease identifier."},
				"if_match": map[string]any{"type": "string", "description": "Strong ETag precondition."},
			}, "lease_id", "if_match"),
			Handler: handleReleaseExclusiveLease,
		},
		{
			Name:        "create_exclusive_lease",
			Description: "Create an exclusive deploy lease (requires control:lease:deploy).",
			Scope:       ScopeLeaseWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"body":            map[string]any{"type": "object", "description": "ExclusiveLease JSON payload."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"approval_id":     map[string]any{"type": "string", "description": "Optional X-Approval-Id for deploy:prod leases."},
			}, "body"),
			Handler: handleCreateExclusiveLease,
		},
		{
			Name:        "delete_exclusive_lease",
			Description: "Delete an exclusive deploy lease with If-Match ETag (requires control:lease:deploy).",
			Scope:       ScopeLeaseWrite,
			Annotations: writeAnnotations(true, true, false),
			InputSchema: objectSchema(map[string]any{
				"lease_id": map[string]any{"type": "string", "description": "Exclusive lease identifier."},
				"if_match": map[string]any{"type": "string", "description": "Strong ETag precondition."},
			}, "lease_id", "if_match"),
			Handler: handleDeleteExclusiveLease,
		},
	}
}

func systemPostActionTool(name, desc, action string, scope ScopeFamily, annotations ToolAnnotations) ToolDef {
	return ToolDef{
		Name:        name,
		Description: desc,
		Scope:       scope,
		Annotations: annotations,
		InputSchema: objectSchema(map[string]any{
			"system_id":       map[string]any{"type": "string", "description": "System identifier."},
			"if_match":        map[string]any{"type": "string", "description": "Optional If-Match ETag precondition."},
			"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
		}, "system_id"),
		Handler: func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
			id, err := reqIDArg(args, "system_id")
			if err != nil {
				return nil, err
			}
			hdr, err := buildMutationHeaders(args)
			if err != nil {
				return nil, err
			}
			return dispatchJSON(ctx, do, APIRequest{
				Plane:   PlaneControl,
				Method:  http.MethodPost,
				Path:    "/v1/control/systems/" + id + "/" + action,
				Headers: hdr,
			})
		},
	}
}

func handleDeleteSystem(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "system_id")
	if err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodDelete,
		Path:    "/v1/control/systems/" + id,
		Headers: hdr,
	})
}

func handleAcquireExclusiveLease(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	key, err := reqStringArg(args, "key")
	if err != nil {
		return nil, err
	}
	holderID, err := reqStringArg(args, "holder_id")
	if err != nil {
		return nil, err
	}
	ttlMS, ok, err := optIntArg(args, "ttl_ms")
	if err != nil || !ok || ttlMS < 1 {
		return nil, &invalidParamsError{msg: "ttl_ms must be a positive integer"}
	}
	raw, err := json.Marshal(map[string]any{
		"key":       key,
		"holder_id": holderID,
		"ttl_ms":    ttlMS,
	})
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodPost,
		Path:   "/v1/control/exclusive-leases/acquire",
		Body:   raw,
	})
}

func handleRenewExclusiveLease(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "lease_id")
	if err != nil {
		return nil, err
	}
	ttlMS, ok, err := optIntArg(args, "ttl_ms")
	if err != nil || !ok || ttlMS < 1 {
		return nil, &invalidParamsError{msg: "ttl_ms must be a positive integer"}
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(map[string]any{"ttl_ms": ttlMS})
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    "/v1/control/exclusive-leases/" + id + "/renew",
		Body:    raw,
		Headers: hdr,
	})
}

func handleReleaseExclusiveLease(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "lease_id")
	if err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    "/v1/control/exclusive-leases/" + id + "/release",
		Headers: hdr,
	})
}

func handleCreateExclusiveLease(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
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
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    "/v1/control/exclusive-leases",
		Body:    raw,
		Headers: hdr,
	})
}

func handleDeleteExclusiveLease(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "lease_id")
	if err != nil {
		return nil, err
	}
	hdr, err := buildMutationHeaders(args)
	if err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodDelete,
		Path:    "/v1/control/exclusive-leases/" + id,
		Headers: hdr,
	})
}
