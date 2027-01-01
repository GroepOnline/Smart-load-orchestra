package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestCreateApprovalDocumentsJobApprovalGate(t *testing.T) {
	srv := NewServer(ServerConfig{Version: "test"})
	tool, ok := srv.byName["create_approval"]
	if !ok {
		t.Fatal("create_approval tool not registered")
	}
	if !strings.Contains(tool.Description, "job:approval_gate") {
		t.Fatalf("create_approval description missing job:approval_gate: %q", tool.Description)
	}
	props := tool.InputSchema["properties"].(map[string]any)
	actionProp := props["action"].(map[string]any)
	if !strings.Contains(actionProp["description"].(string), "job:approval_gate") {
		t.Fatalf("create_approval action schema description missing job:approval_gate: %q", actionProp["description"])
	}
}

func TestInspectAndDecideJobApprovalGate(t *testing.T) {
	const (
		gateID = "job_01J00000000000000000000060"
		upID   = "job_01J00000000000000000000059"
		downID = "job_01J00000000000000000000061"
		aprID  = "apr_01J00000000000000000000060"
	)
	var seen []APIRequest
	jobBody := `{"id":"` + gateID + `","tenant_id":"t-prod","kind":"approval_gate","state":"awaiting_approval","approval_id":"` + aprID + `","depends_on":[{"job_id":"` + upID + `","allow_failure":false}],"trigger_context":{"source":"webhook","event_type":"push"}}`
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			seen = append(seen, req)
			hdr := http.Header{"ETag": []string{`"rev-3"`}}
			switch {
			case req.Method == http.MethodGet && req.Path == "/v1/control/jobs/"+gateID:
				return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(jobBody)}, nil
			case req.Method == http.MethodGet && req.Path == "/v1/control/jobs/"+upID:
				return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`{"id":"` + upID + `","tenant_id":"t-prod","state":"succeeded"}`)}, nil
			case req.Method == http.MethodGet && strings.HasPrefix(req.Path, "/v1/control/jobs?"):
				return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`{"items":[{"id":"` + downID + `","tenant_id":"t-prod","state":"queued","depends_on":[{"job_id":"` + gateID + `","allow_failure":false}]}]}`)}, nil
			case req.Method == http.MethodGet && req.Path == "/v1/control/approvals/"+aprID:
				return APIResponse{StatusCode: http.StatusOK, Headers: hdr, Body: []byte(`{"id":"` + aprID + `","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":3}`)}, nil
			case req.Method == http.MethodPost && strings.HasPrefix(req.Path, "/v1/control/approvals/"+aprID+"/"):
				return APIResponse{StatusCode: http.StatusOK, Headers: http.Header{"ETag": []string{`"rev-4"`}}, Body: []byte(`{"id":"` + aprID + `","status":"approved","revision":4}`)}, nil
			default:
				return APIResponse{StatusCode: http.StatusNotFound, Headers: make(http.Header), Body: []byte(`{"title":"not found"}`)}, nil
			}
		},
	})

	resp := callToolForTest(t, srv, "inspect_approval_gate", map[string]any{"job_id": gateID})
	res := resp["result"].(map[string]any)
	if res["isError"] != false {
		t.Fatalf("inspect_approval_gate error: %v", res)
	}
	sc := res["structuredContent"].(map[string]any)
	if sc["approval_id"] != aprID || sc["etag"] != `"rev-3"` || sc["tenant_id"] != "t-prod" {
		t.Fatalf("unexpected inspect_approval_gate output: %v", sc)
	}
	tc := sc["trigger_context"].(map[string]any)
	if tc["source"] != "webhook" {
		t.Fatalf("unexpected trigger_context: %v", tc)
	}
	if len(sc["upstream"].([]any)) != 1 || len(sc["downstream"].([]any)) != 1 {
		t.Fatalf("unexpected DAG neighbors: up=%v down=%v", sc["upstream"], sc["downstream"])
	}

	seen = nil
	decResp := callToolForTest(t, srv, "decide_job_approval_gate", map[string]any{
		"job_id":          gateID,
		"decision":        "approve",
		"if_match":        "rev-3",
		"idempotency_key": "mcp-gate-1",
		"dry_run":         true,
	})
	decRes := decResp["result"].(map[string]any)
	if decRes["isError"] != false {
		t.Fatalf("decide_job_approval_gate error: %v", decRes)
	}
	last := seen[len(seen)-1]
	if last.Method != http.MethodPost || last.Path != "/v1/control/approvals/"+aprID+"/approve?dry_run=true" || last.Headers.Get("If-Match") != `"rev-3"` || last.Headers.Get("Idempotency-Key") != "mcp-gate-1" {
		t.Fatalf("unexpected decision request: %+v", last)
	}
}

func TestApprovalGateToolsLegacyFallbackAndErrors(t *testing.T) {
	const (
		gateID = "job_01J00000000000000000000070"
		aprID  = "apr_01J00000000000000000000070"
	)
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			switch {
			case req.Method == http.MethodGet && req.Path == "/v1/control/jobs/"+gateID:
				return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"id":"` + gateID + `","tenant_id":"t-legacy","kind":"approval_gate","state":"awaiting_approval"}`)}, nil
			case req.Method == http.MethodGet && strings.HasPrefix(req.Path, "/v1/control/approvals?"):
				return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"items":[{"id":"` + aprID + `","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":1}]}`)}, nil
			case req.Method == http.MethodGet && req.Path == "/v1/control/approvals/"+aprID:
				return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"id":"` + aprID + `","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":1}`)}, nil
			case req.Method == http.MethodGet && strings.HasPrefix(req.Path, "/v1/control/jobs?"):
				return APIResponse{StatusCode: http.StatusInternalServerError, Headers: make(http.Header), Body: []byte(`{"title":"boom"}`)}, nil
			case req.Method == http.MethodPost && req.Path == "/v1/control/approvals/"+aprID+"/reject":
				return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(`{"id":"` + aprID + `","status":"rejected","revision":2}`)}, nil
			default:
				return APIResponse{StatusCode: http.StatusNotFound, Headers: make(http.Header), Body: []byte(`{}`)}, nil
			}
		},
	})

	// Legacy fallback resolves approval_id and derives ETag from revision while surfacing downstream warning.
	resp := callToolForTest(t, srv, "inspect_approval_gate", map[string]any{"job_id": gateID})
	sc := resp["result"].(map[string]any)["structuredContent"].(map[string]any)
	if sc["approval_id"] != aprID || sc["etag"] != `"rev-1"` {
		t.Fatalf("legacy inspect_approval_gate got %v", sc)
	}
	if warnings, ok := sc["warnings"].([]any); !ok || len(warnings) == 0 {
		t.Fatalf("expected downstream warning, got %v", sc)
	}

	// Legacy decide_job_approval_gate resolves approval_id and submits reject.
	dec := callToolForTest(t, srv, "decide_job_approval_gate", map[string]any{
		"job_id":   gateID,
		"decision": "reject",
		"if_match": "rev-1",
	})
	if dec["result"].(map[string]any)["isError"] != false {
		t.Fatalf("legacy decide_job_approval_gate failed: %v", dec)
	}

	// Invalid decision and missing if_match return JSON-RPC invalid params.
	badDecision := callToolForTest(t, srv, "decide_job_approval_gate", map[string]any{
		"job_id":   gateID,
		"decision": "skip",
		"if_match": "rev-1",
	})
	if badDecision["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
		t.Fatalf("expected invalid params for bad decision, got %v", badDecision)
	}
	missingMatch := callToolForTest(t, srv, "decide_job_approval_gate", map[string]any{
		"job_id":   gateID,
		"decision": "approve",
	})
	if missingMatch["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
		t.Fatalf("expected invalid params for missing if_match, got %v", missingMatch)
	}

	// Read-only server exposes inspect_approval_gate but hides decide_job_approval_gate.
	roSrv := NewServer(ServerConfig{Version: "test", ReadOnly: true})
	listPayload, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
	raw, _ := roSrv.HandleHTTPMessage(context.Background(), listPayload, nil)
	listResp := decodeJSONMap(t, raw)
	tools := listResp["result"].(map[string]any)["tools"].([]any)
	var hasInspect, hasDecide bool
	for _, item := range tools {
		name := item.(map[string]any)["name"].(string)
		if name == "inspect_approval_gate" {
			hasInspect = true
		}
		if name == "decide_job_approval_gate" {
			hasDecide = true
		}
	}
	if !hasInspect || hasDecide {
		t.Fatalf("read-only tool list: hasInspect=%t hasDecide=%t", hasInspect, hasDecide)
	}
}

func TestResolveApprovalIDForJobScopesFallbackToJobTenant(t *testing.T) {
	const (
		gateID     = "job_01J00000000000000000000080"
		wrongAprID = "apr_01J00000000000000000000081"
		rightAprID = "apr_01J00000000000000000000082"
	)
	var seenPaths []string
	do := func(_ context.Context, req APIRequest) (APIResponse, error) {
		seenPaths = append(seenPaths, req.Path)
		body := `{"items":[` +
			`{"id":"` + wrongAprID + `","tenant_id":"t-other","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":1},` +
			`{"id":"` + rightAprID + `","tenant_id":"t-alpha","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":1}` +
			`]}`
		return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(body)}, nil
	}

	got, truncated, err := resolveApprovalIDForJob(context.Background(), do, approvalGateJobRecord{
		ID:       gateID,
		TenantID: "t-alpha",
		State:    "awaiting_approval",
	})
	if err != nil || truncated {
		t.Fatalf("resolveApprovalIDForJob err=%v truncated=%t", err, truncated)
	}
	if got != rightAprID {
		t.Fatalf("resolved approval_id = %q, want %q (must skip cross-tenant approval)", got, rightAprID)
	}
	if len(seenPaths) != 1 || !strings.Contains(seenPaths[0], "tenant_id=t-alpha") {
		t.Fatalf("expected fallback scan path to include tenant_id=t-alpha, got %v", seenPaths)
	}

	onlyOtherDo := func(_ context.Context, _ APIRequest) (APIResponse, error) {
		body := `{"items":[{"id":"` + wrongAprID + `","tenant_id":"t-other","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":1}]}`
		return APIResponse{StatusCode: http.StatusOK, Headers: make(http.Header), Body: []byte(body)}, nil
	}
	gotOther, _, err := resolveApprovalIDForJob(context.Background(), onlyOtherDo, approvalGateJobRecord{
		ID:       gateID,
		TenantID: "t-alpha",
		State:    "awaiting_approval",
	})
	if err != nil {
		t.Fatalf("resolveApprovalIDForJob(onlyOther) err=%v", err)
	}
	if gotOther != "" {
		t.Fatalf("expected empty approval_id when only cross-tenant record exists, got %q", gotOther)
	}
}
