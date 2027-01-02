package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	ilbStatusPath       = "/v1/control/policy/ilb"
	ilbShadowPath       = "/v1/control/policy/ilb/shadow"
	ilbCanaryPath       = "/v1/control/policy/ilb/canary"
	ilbGuardrailsPath   = "/v1/control/policy/ilb/guardrails"
	ilbPromotePath      = "/v1/control/policy/ilb/promote"
	ilbRollbackPath     = "/v1/control/policy/ilb/rollback"
	ilbAutoresearchPath = "/v1/control/policy/ilb/autoresearch"
)

func ilbTools() []ToolDef {
	return []ToolDef{
		{
			Name:        "get_ilb_policy_status",
			Description: "Inspect cluster-wide ILB rollout status including active/shadow policies, ReadyToPromote gate progress, CanaryStats, ActiveStats, SLOGuardrails, SyncStatus, AutoresearchStatus, LastRollbackReason, and current revision ETag.",
			Scope:       ScopeRead,
			Annotations: readOnlyAnnotations(),
			InputSchema: objectSchema(nil),
			Handler: func(ctx context.Context, do RequestFunc, _ map[string]any) (any, error) {
				return dispatchJSON(ctx, do, APIRequest{
					Plane:  PlaneControl,
					Method: http.MethodGet,
					Path:   ilbStatusPath,
				})
			},
		},
		{
			Name:        "stage_ilb_shadow_policy",
			Description: "Validate and stage a candidate ILB PolicyConfig for live shadow evaluation (requires control:write and strong If-Match ETag).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"policy":                     map[string]any{"type": "object", "description": "Candidate ILB PolicyConfig JSON object."},
				"min_observations":           map[string]any{"type": "integer", "description": "Optional minimum shadow observations before promotion."},
				"min_observation_window_sec": map[string]any{"type": "integer", "description": "Optional minimum shadow observation window in seconds."},
				"if_match":                   map[string]any{"type": "string", "description": "Required strong ETag precondition (e.g. \"rev-1\")."},
				"dry_run":                    map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "policy", "if_match"),
			Handler: handleStageILBShadowPolicy,
		},
		{
			Name:        "configure_ilb_canary",
			Description: "Configure deterministic weighted canary traffic percentage and optional SLO guardrails for a staged shadow ILB policy (requires control:write and strong If-Match ETag).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"canary_weight_pct": map[string]any{"type": "integer", "description": "Canary traffic percentage (0..100)."},
				"slo_guardrails":    map[string]any{"type": "object", "description": "Optional ILBSLOGuardrails JSON object."},
				"if_match":          map[string]any{"type": "string", "description": "Required strong ETag precondition (e.g. \"rev-1\")."},
				"dry_run":           map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "canary_weight_pct", "if_match"),
			Handler: handleConfigureILBCanary,
		},
		{
			Name:        "update_ilb_slo_guardrails",
			Description: "Update ILB SLO watchdog regression thresholds for canary and post-promotion soak protection (requires control:write and strong If-Match ETag).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, true, false),
			InputSchema: objectSchema(map[string]any{
				"slo_guardrails": map[string]any{"type": "object", "description": "ILBSLOGuardrails JSON object."},
				"if_match":       map[string]any{"type": "string", "description": "Required strong ETag precondition (e.g. \"rev-1\")."},
				"dry_run":        map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "slo_guardrails", "if_match"),
			Handler: handleUpdateILBSLOGuardrails,
		},
		{
			Name:        "promote_ilb_policy",
			Description: "Promote the staged shadow ILB policy to active after server-side observation, window, and zero-safety-violation gates pass (requires control:write and strong If-Match ETag).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"min_observations":           map[string]any{"type": "integer", "description": "Optional stricter minimum shadow observations gate."},
				"min_observation_window_sec": map[string]any{"type": "integer", "description": "Optional stricter minimum shadow observation window in seconds."},
				"if_match":                   map[string]any{"type": "string", "description": "Required strong ETag precondition (e.g. \"rev-1\")."},
				"dry_run":                    map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "if_match"),
			Handler: handlePromoteILBPolicy,
		},
		{
			Name:        "rollback_ilb_policy",
			Description: "Roll back the active ILB policy to the previous active policy and clear any active canary split (requires control:write and strong If-Match ETag).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"if_match": map[string]any{"type": "string", "description": "Required strong ETag precondition (e.g. \"rev-1\")."},
				"dry_run":  map[string]any{"type": "boolean", "description": "Validate without persisting."},
			}, "if_match"),
			Handler: handleRollbackILBPolicy,
		},
		{
			Name:        "run_ilb_autoresearch",
			Description: "Run one bounded synchronous Go ILB autoresearch pass against recent anonymized telemetry, staging any verified winning candidate into shadow mode unless dry_run is true (requires control:write, and strong If-Match ETag when dry_run is false).",
			Scope:       ScopeWrite,
			Annotations: writeAnnotations(false, false, false),
			InputSchema: objectSchema(map[string]any{
				"dry_run":  map[string]any{"type": "boolean", "description": "Evaluate candidates without staging a shadow policy or modifying durable Valkey state."},
				"if_match": map[string]any{"type": "string", "description": "Strong revision ETag (e.g. \"rev-1\"); required when dry_run is false."},
			}),
			Handler: handleRunILBAutoresearch,
		},
	}
}

func reqStrongILBIfMatchHeaders(args map[string]any) (http.Header, error) {
	raw, err := reqStringArg(args, "if_match")
	if err != nil {
		return nil, err
	}
	if strings.ContainsAny(raw, "\r\n") {
		return nil, &invalidParamsError{msg: "invalid if_match value"}
	}
	unquoted := strings.Trim(strings.TrimSpace(raw), `"`)
	unquoted = strings.TrimPrefix(unquoted, "rev-")
	rev, convErr := strconv.ParseInt(unquoted, 10, 64)
	if convErr != nil || rev < 0 {
		return nil, &invalidParamsError{msg: "if_match must be a strong revision ETag (e.g. \"rev-1\")"}
	}
	return http.Header{
		"If-Match": {`"rev-` + strconv.FormatInt(rev, 10) + `"`},
	}, nil
}

func handleStageILBShadowPolicy(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	policy, err := optObjectArg(args, "policy")
	if err != nil {
		return nil, err
	}
	if policy == nil {
		return nil, &invalidParamsError{msg: "policy is required"}
	}
	hdr, err := reqStrongILBIfMatchHeaders(args)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{"policy": policy}
	if minObs, ok, err := optIntArg(args, "min_observations"); err != nil {
		return nil, err
	} else if ok {
		if minObs < 0 {
			return nil, &invalidParamsError{msg: "min_observations must be >= 0"}
		}
		payload["min_observations"] = minObs
	}
	if minWin, ok, err := optIntArg(args, "min_observation_window_sec"); err != nil {
		return nil, err
	} else if ok {
		if minWin < 0 {
			return nil, &invalidParamsError{msg: "min_observation_window_sec must be >= 0"}
		}
		payload["min_observation_window_sec"] = minWin
	}
	raw, err := json.Marshal(payload)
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
		Path:    buildPathWithQuery(ilbShadowPath, query),
		Body:    raw,
		Headers: hdr,
	})
}

func handleConfigureILBCanary(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	weight, ok, err := optIntArg(args, "canary_weight_pct")
	if err != nil {
		return nil, err
	}
	if !ok || weight < 0 || weight > 100 {
		return nil, &invalidParamsError{msg: "canary_weight_pct must be an integer between 0 and 100"}
	}
	hdr, err := reqStrongILBIfMatchHeaders(args)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{"canary_weight_pct": weight}
	if guardrails, err := optObjectArg(args, "slo_guardrails"); err != nil {
		return nil, err
	} else if guardrails != nil {
		payload["slo_guardrails"] = guardrails
	}
	raw, err := json.Marshal(payload)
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
		Path:    buildPathWithQuery(ilbCanaryPath, query),
		Body:    raw,
		Headers: hdr,
	})
}

func handleUpdateILBSLOGuardrails(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	guardrails, err := optObjectArg(args, "slo_guardrails")
	if err != nil {
		return nil, err
	}
	if guardrails == nil {
		return nil, &invalidParamsError{msg: "slo_guardrails is required"}
	}
	hdr, err := reqStrongILBIfMatchHeaders(args)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(map[string]any{"slo_guardrails": guardrails})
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
		Path:    buildPathWithQuery(ilbGuardrailsPath, query),
		Body:    raw,
		Headers: hdr,
	})
}

func handlePromoteILBPolicy(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	hdr, err := reqStrongILBIfMatchHeaders(args)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{}
	if minObs, ok, err := optIntArg(args, "min_observations"); err != nil {
		return nil, err
	} else if ok {
		if minObs < 0 {
			return nil, &invalidParamsError{msg: "min_observations must be >= 0"}
		}
		payload["min_observations"] = minObs
	}
	if minWin, ok, err := optIntArg(args, "min_observation_window_sec"); err != nil {
		return nil, err
	} else if ok {
		if minWin < 0 {
			return nil, &invalidParamsError{msg: "min_observation_window_sec must be >= 0"}
		}
		payload["min_observation_window_sec"] = minWin
	}
	var raw []byte
	if len(payload) > 0 {
		raw, err = json.Marshal(payload)
		if err != nil {
			return nil, err
		}
	}
	query := url.Values{}
	if err := addDryRunQuery(query, args); err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    buildPathWithQuery(ilbPromotePath, query),
		Body:    raw,
		Headers: hdr,
	})
}

func handleRollbackILBPolicy(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	hdr, err := reqStrongILBIfMatchHeaders(args)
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
		Path:    buildPathWithQuery(ilbRollbackPath, query),
		Headers: hdr,
	})
}

func handleRunILBAutoresearch(ctx context.Context, do RequestFunc, args map[string]any) (any, error) {
	dryRun, err := optBoolArg(args, "dry_run")
	if err != nil {
		return nil, err
	}
	var hdr http.Header
	if _, hasIfMatch := args["if_match"]; hasIfMatch || !dryRun {
		hdr, err = reqStrongILBIfMatchHeaders(args)
		if err != nil {
			return nil, err
		}
	}
	query := url.Values{}
	if err := addDryRunQuery(query, args); err != nil {
		return nil, err
	}
	return dispatchJSON(ctx, do, APIRequest{
		Plane:   PlaneControl,
		Method:  http.MethodPost,
		Path:    buildPathWithQuery(ilbAutoresearchPath, query),
		Headers: hdr,
	})
}
