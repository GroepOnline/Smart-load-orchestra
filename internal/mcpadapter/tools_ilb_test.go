package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"testing"
)

func TestILBToolsListScopeFilteringAndCalls(t *testing.T) {
	var seen []APIRequest
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			seen = append(seen, req)
			hdr := make(http.Header)
			hdr.Set("ETag", `"rev-8"`)
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    hdr,
				Body:       []byte(`{"policy_revision":8,"has_shadow":true}`),
			}, nil
		},
	})

	// Verify tools/list exposes all 6 tools without scope enforcement.
	listRaw, listStatus := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`), nil)
	if listStatus != http.StatusOK {
		t.Fatalf("tools/list status = %d, want 200", listStatus)
	}
	allTools := decodeJSONMap(t, listRaw)["result"].(map[string]any)["tools"].([]any)
	allNames := make([]string, 0, len(allTools))
	for _, entry := range allTools {
		allNames = append(allNames, entry.(map[string]any)["name"].(string))
	}
	expectedILB := []string{
		"get_ilb_policy_status",
		"stage_ilb_shadow_policy",
		"configure_ilb_canary",
		"update_ilb_slo_guardrails",
		"promote_ilb_policy",
		"rollback_ilb_policy",
		"run_ilb_autoresearch",
	}
	for _, want := range expectedILB {
		if !slices.Contains(allNames, want) {
			t.Fatalf("tools/list missing %q", want)
		}
	}

	// Verify ScopeRead exposes get_ilb_policy_status only and blocks mutations.
	readOnly := &CallAuth{
		Subject:       "reader",
		Scopes:        []string{"control:read"},
		EnforceScopes: true,
		RequestFn:     srv.defaultRequestFn,
	}
	roRaw, _ := srv.HandleHTTPMessage(context.Background(), []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`), readOnly)
	roTools := decodeJSONMap(t, roRaw)["result"].(map[string]any)["tools"].([]any)
	roNames := make([]string, 0, len(roTools))
	for _, entry := range roTools {
		roNames = append(roNames, entry.(map[string]any)["name"].(string))
	}
	if !slices.Contains(roNames, "get_ilb_policy_status") {
		t.Fatal("control:read should include get_ilb_policy_status")
	}
	for _, mut := range expectedILB[1:] {
		if slices.Contains(roNames, mut) {
			t.Fatalf("control:read leaked mutating ILB tool %q", mut)
		}
		callPayload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      3,
			"method":  "tools/call",
			"params":  map[string]any{"name": mut, "arguments": map[string]any{"if_match": "rev-8"}},
		})
		resRaw, _ := srv.HandleHTTPMessage(context.Background(), callPayload, readOnly)
		res := decodeJSONMap(t, resRaw)["result"].(map[string]any)
		if res["isError"] != true || res["structuredContent"].(map[string]any)["code"] != "insufficient_scope" {
			t.Fatalf("expected insufficient_scope for %s under control:read, got %v", mut, res)
		}
	}

	// Verify tools/call dispatches all 6 ILB tools with ETag propagation and dry_run forwarding.
	cases := []struct {
		name      string
		args      map[string]any
		wantMeth  string
		wantPath  string
		wantMatch string
	}{
		{
			name:     "get_ilb_policy_status",
			args:     map[string]any{},
			wantMeth: http.MethodGet,
			wantPath: ilbStatusPath,
		},
		{
			name: "stage_ilb_shadow_policy",
			args: map[string]any{
				"policy":                     map[string]any{"EWMADecay": 0.2},
				"min_observations":           10,
				"min_observation_window_sec": 60,
				"if_match":                   "rev-8",
				"dry_run":                    true,
			},
			wantMeth:  http.MethodPut,
			wantPath:  ilbShadowPath + "?dry_run=true",
			wantMatch: `"rev-8"`,
		},
		{
			name: "configure_ilb_canary",
			args: map[string]any{
				"canary_weight_pct": 15,
				"slo_guardrails":    map[string]any{"enabled": true},
				"if_match":          "8",
				"dry_run":           true,
			},
			wantMeth:  http.MethodPut,
			wantPath:  ilbCanaryPath + "?dry_run=true",
			wantMatch: `"rev-8"`,
		},
		{
			name: "update_ilb_slo_guardrails",
			args: map[string]any{
				"slo_guardrails": map[string]any{"enabled": true, "max_error_rate_pct": 5},
				"if_match":       `"rev-8"`,
			},
			wantMeth:  http.MethodPut,
			wantPath:  ilbGuardrailsPath,
			wantMatch: `"rev-8"`,
		},
		{
			name: "promote_ilb_policy",
			args: map[string]any{
				"min_observations":           20,
				"min_observation_window_sec": 120,
				"if_match":                   "rev-8",
				"dry_run":                    true,
			},
			wantMeth:  http.MethodPost,
			wantPath:  ilbPromotePath + "?dry_run=true",
			wantMatch: `"rev-8"`,
		},
		{
			name: "rollback_ilb_policy",
			args: map[string]any{
				"if_match": "rev-8",
				"dry_run":  true,
			},
			wantMeth:  http.MethodPost,
			wantPath:  ilbRollbackPath + "?dry_run=true",
			wantMatch: `"rev-8"`,
		},
		{
			name: "run_ilb_autoresearch",
			args: map[string]any{
				"dry_run": true,
			},
			wantMeth: http.MethodPost,
			wantPath: ilbAutoresearchPath + "?dry_run=true",
		},
		{
			name: "run_ilb_autoresearch",
			args: map[string]any{
				"if_match": "rev-8",
			},
			wantMeth:  http.MethodPost,
			wantPath:  ilbAutoresearchPath,
			wantMatch: `"rev-8"`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen = nil
			resp := callToolForTest(t, srv, tc.name, tc.args)
			if resp["error"] != nil {
				t.Fatalf("unexpected RPC error: %v", resp["error"])
			}
			result := resp["result"].(map[string]any)
			if result["isError"] != false {
				t.Fatalf("expected isError=false, got %v", result)
			}
			sc := result["structuredContent"].(map[string]any)
			if sc["etag"] != `"rev-8"` {
				t.Fatalf("expected etag in structuredContent, got %v", sc)
			}
			if len(seen) != 1 || seen[0].Plane != PlaneControl || seen[0].Method != tc.wantMeth || seen[0].Path != tc.wantPath {
				t.Fatalf("unexpected request: %+v", seen)
			}
			if tc.wantMatch != "" && seen[0].Headers.Get("If-Match") != tc.wantMatch {
				t.Fatalf("If-Match = %q, want %q", seen[0].Headers.Get("If-Match"), tc.wantMatch)
			}
		})
	}

	// Verify fail-closed validation rejects missing or wildcard if_match on mutations.
	for _, badArgs := range []map[string]any{
		{},
		{"if_match": "*"},
		{"if_match": "not-a-rev"},
	} {
		resp := callToolForTest(t, srv, "rollback_ilb_policy", badArgs)
		if resp["error"] == nil || resp["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
			t.Fatalf("expected invalid params for bad if_match %v, got %v", badArgs, resp)
		}
	}
}
