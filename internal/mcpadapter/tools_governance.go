package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
)

func governanceTools() []ToolDef {
	return []ToolDef{
		{
			Name:        "whoami",
			Description: "Inspect the authenticated control-plane identity and granted scopes.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(nil),
			Handler: func(ctx context.Context, do RequestFunc, _ map[string]any) (any, error) {
				return dispatchJSON(ctx, do, APIRequest{
					Plane:  PlaneControl,
					Method: http.MethodGet,
					Path:   "/v1/control/whoami",
				})
			},
		},
		listTool("list_approvals", "List control-plane approval gates with optional status filter.", PlaneControl, "/v1/control/approvals", []string{"status"}),
		getByIDTool("get_approval", "Get a single approval gate by ID, including its ETag.", PlaneControl, "/v1/control/approvals/", "approval_id"),
		{
			Name:        "create_approval",
			Description: "Create an approval request for a guarded action (systems:delete, budgets:increase, deploy:prod, dlq:replay, job:approval_gate).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"action":          map[string]any{"type": "string", "description": "Approval action name (e.g. systems:delete, budgets:increase, deploy:prod, dlq:replay, job:approval_gate)."},
				"resource_id":     map[string]any{"type": "string", "description": "Target resource identifier."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
				"dry_run":         map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "action", "resource_id"),
			Handler: handleCreateApproval,
		},
		approvalDecisionTool("approve_approval", "Approve a pending approval gate (requires control:approve and If-Match ETag).", "approve", writeAnnotations(false, true, false)),
		approvalDecisionTool("reject_approval", "Reject a pending approval gate (requires control:approve and If-Match ETag).", "reject", writeAnnotations(true, true, false)),
		listTool("list_budgets", "List control-plane budgets.", PlaneControl, "/v1/control/budgets", nil),
		getByIDTool("get_budget", "Get a single budget by ID.", PlaneControl, "/v1/control/budgets/", "budget_id"),
		listTool("list_quotas", "List tenant quotas.", PlaneControl, "/v1/control/quotas", nil),
		getByIDTool("get_quota", "Get a single tenant quota by ID.", PlaneControl, "/v1/control/quotas/", "quota_id"),
		listTool("list_webhooks", "List outbound webhook destinations.", PlaneControl, "/v1/control/webhooks/out", nil),
		getByIDTool("get_webhook", "Get a single outbound webhook destination by ID.", PlaneControl, "/v1/control/webhooks/out/", "webhook_id"),
		{
			Name:        "preview_webhook",
			Description: "Render the declarative connector template envelope and template variables for an outbound webhook destination without sending an HTTP request.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"webhook_id": map[string]any{"type": "string", "description": "Webhook destination identifier."},
				"event_id":   map[string]any{"type": "string", "description": "Optional sample event identifier."},
				"event_type": map[string]any{"type": "string", "description": "Optional sample event type."},
				"payload":    map[string]any{"type": "object", "description": "Optional sample event payload object."},
			}, "webhook_id"),
			Handler: handlePreviewWebhook,
		},
		{
			Name:        "preview_source_ingest",
			Description: "Normalize a sample vendor webhook payload and optional HTTP headers against an inbound Source's ingest_mapping without persisting events or triggering jobs.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(map[string]any{
				"source_id": map[string]any{"type": "string", "description": "Inbound source identifier (src_...)."},
				"headers":   map[string]any{"type": "object", "description": "Optional sample HTTP headers (e.g. X-GitHub-Event)."},
				"payload":   map[string]any{"type": "object", "description": "Optional sample vendor webhook JSON payload object."},
			}, "source_id"),
			Handler: handlePreviewSourceIngest,
		},
		{
			Name:        "test_webhook",
			Description: "Send a signed webhook.ping test delivery to an outbound webhook destination.",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, true, true),
			InputSchema: objectSchema(map[string]any{
				"webhook_id":      map[string]any{"type": "string", "description": "Webhook destination identifier."},
				"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
			}, "webhook_id"),
			Handler: handleTestWebhook,
		},
	}
}

func handleCreateApproval(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	action, err := reqStringArg(args, "action")
	if err != nil {
		return nil, err
	}
	resourceID, err := reqStringArg(args, "resource_id")
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(map[string]any{
		"action":      action,
		"resource_id": resourceID,
	})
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
		Path:    buildPathWithQuery("/v1/control/approvals", query),
		Body:    raw,
		Headers: hdr,
	})
}

func approvalDecisionTool(name, desc, decision string, annotations ToolAnnotations) ToolDef {
	return ToolDef{
		Name:        name,
		Description: desc,
		Scope:       ScopeApprove,
		Annotations: annotations,
		InputSchema: objectSchema(map[string]any{
			"approval_id":     map[string]any{"type": "string", "description": "Approval gate identifier."},
			"if_match":        map[string]any{"type": "string", "description": "Strong ETag precondition (e.g. \"rev-1\")."},
			"idempotency_key": map[string]any{"type": "string", "description": "Optional Idempotency-Key header."},
			"dry_run":         map[string]any{"type": "boolean", "description": "Validate without mutating."},
		}, "approval_id", "if_match"),
		Handler: func(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
			id, err := reqIDArg(args, "approval_id")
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
				Path:    buildPathWithQuery("/v1/control/approvals/"+id+"/"+decision, query),
				Headers: hdr,
			})
		},
	}
}

func handlePreviewWebhook(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "webhook_id")
	if err != nil {
		return nil, err
	}
	reqBody := map[string]any{}
	if eventID, err := optStringArg(args, "event_id"); err != nil {
		return nil, err
	} else if eventID != "" {
		reqBody["event_id"] = eventID
	}
	if eventType, err := optStringArg(args, "event_type"); err != nil {
		return nil, err
	} else if eventType != "" {
		reqBody["event_type"] = eventType
	}
	if payload, err := optObjectArg(args, "payload"); err != nil {
		return nil, err
	} else if payload != nil {
		reqBody["payload"] = payload
	}
	var raw []byte
	if len(reqBody) > 0 {
		raw, err = json.Marshal(reqBody)
		if err != nil {
			return nil, err
		}
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodPost,
		Path:   "/v1/control/webhooks/out/" + id + "/preview",
		Body:   raw,
	})
}

func handlePreviewSourceIngest(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "source_id")
	if err != nil {
		return nil, err
	}
	reqBody := map[string]any{}
	if headers, err := optObjectArg(args, "headers"); err != nil {
		return nil, err
	} else if headers != nil {
		reqBody["headers"] = headers
	}
	if payload, err := optObjectArg(args, "payload"); err != nil {
		return nil, err
	} else if payload != nil {
		reqBody["payload"] = payload
	}
	var raw []byte
	if len(reqBody) > 0 {
		raw, err = json.Marshal(reqBody)
		if err != nil {
			return nil, err
		}
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:  PlaneControl,
		Method: http.MethodPost,
		Path:   "/v1/control/sources/" + id + "/preview",
		Body:   raw,
	})
}

func handleTestWebhook(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	id, err := reqIDArg(args, "webhook_id")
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
		Path:    "/v1/control/webhooks/out/" + id + "/test",
		Headers: hdr,
	})
}
