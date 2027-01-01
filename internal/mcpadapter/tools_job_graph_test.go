package mcpadapter

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

func TestJobGraphAndRetrySubgraphTools(t *testing.T) {
	var seen []APIRequest
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, req APIRequest) (APIResponse, error) {
			seen = append(seen, req)
			switch req.Path {
			case "/v1/control/jobs/job_mid/graph":
				return APIResponse{
					StatusCode: http.StatusOK,
					Headers:    make(http.Header),
					Body: []byte(`{
						"root_job_id": "job_mid",
						"direction": "both",
						"max_depth": 4,
						"max_nodes": 100,
						"include_terminal": true,
						"nodes": [
							{"id":"job_up","tenant_id":"t1","kind":"approval_gate","state":"succeeded","depth":-1},
							{"id":"job_mid","tenant_id":"t1","kind":"workload","state":"queued","depth":0,"trigger_context":{"source":"webhook","event_type":"push"}},
							{"id":"job_down_1","tenant_id":"t1","kind":"workload","state":"queued","depth":1},
							{"id":"job_down_2","tenant_id":"t1","kind":"workload","state":"cancelled","depth":2}
						],
						"edges": [
							{"from_job_id":"job_up","to_job_id":"job_mid","allow_failure":false,"status":"satisfied","artifact_inputs":[{"path":"dist/**"}]},
							{"from_job_id":"job_mid","to_job_id":"job_down_1","allow_failure":false,"status":"waiting"},
							{"from_job_id":"job_down_1","to_job_id":"job_down_2","allow_failure":true,"status":"waiting"}
						],
						"truncated": true,
						"truncation_reason": "max_depth"
					}`),
				}, nil
			case "/v1/control/jobs/job_mid/graph?direction=downstream&include_terminal=false&max_depth=3&max_nodes=50":
				return APIResponse{
					StatusCode: http.StatusOK,
					Headers:    make(http.Header),
					Body:       []byte(`{"root_job_id":"job_mid","direction":"downstream","max_depth":3,"max_nodes":50,"include_terminal":false,"nodes":[],"edges":[],"truncated":false}`),
				}, nil
			case "/v1/control/jobs/job_root/retry-subgraph?dry_run=true&expected_dispatch_mode=live":
				return APIResponse{
					StatusCode: http.StatusCreated,
					Headers:    make(http.Header),
					Body:       []byte(`{"root_source_job_id":"job_root","root_job_id":"job_new","items":[]}`),
				}, nil
			default:
				return APIResponse{StatusCode: http.StatusNotFound, Headers: make(http.Header)}, nil
			}
		},
	})

	t.Run("get_job_dependencies uses single graph request without page-1 scan", func(t *testing.T) {
		seen = nil
		resp := callToolForTest(t, srv, "get_job_dependencies", map[string]any{"job_id": "job_mid"})
		result := resp["result"].(map[string]any)
		if result["isError"] != false {
			t.Fatalf("expected isError=false, got %v", result)
		}
		if len(seen) != 1 || seen[0].Path != "/v1/control/jobs/job_mid/graph" {
			t.Fatalf("requests = %+v, want single GET /v1/control/jobs/job_mid/graph", seen)
		}
		sc := result["structuredContent"].(map[string]any)
		if sc["truncated"] != true || sc["truncation_reason"] != "max_depth" {
			t.Fatalf("expected truncation metadata, got %v", sc)
		}
		if len(sc["nodes"].([]any)) != 4 || len(sc["edges"].([]any)) != 3 {
			t.Fatalf("expected full multi-hop nodes/edges, got nodes=%v edges=%v", sc["nodes"], sc["edges"])
		}
		upstream := sc["upstream"].([]any)
		if len(upstream) != 1 || upstream[0].(map[string]any)["kind"] != "approval_gate" {
			t.Fatalf("unexpected upstream: %v", upstream)
		}
	})

	t.Run("get_job_graph forwards depth, nodes, direction, and include_terminal", func(t *testing.T) {
		seen = nil
		resp := callToolForTest(t, srv, "get_job_graph", map[string]any{
			"job_id":           "job_mid",
			"direction":        "downstream",
			"max_depth":        3,
			"max_nodes":        50,
			"include_terminal": false,
		})
		result := resp["result"].(map[string]any)
		if result["isError"] != false {
			t.Fatalf("expected isError=false, got %v", result)
		}
		if len(seen) != 1 || seen[0].Method != http.MethodGet || seen[0].Path != "/v1/control/jobs/job_mid/graph?direction=downstream&include_terminal=false&max_depth=3&max_nodes=50" {
			t.Fatalf("unexpected request: %+v", seen)
		}
	})

	t.Run("get_job_graph rejects invalid parameters", func(t *testing.T) {
		for _, args := range []map[string]any{
			{"job_id": "job_mid", "direction": "sideways"},
			{"job_id": "job_mid", "max_depth": 0},
			{"job_id": "job_mid", "max_nodes": 0},
			{"job_id": "job_mid", "include_terminal": "yes"},
		} {
			bad := callToolForTest(t, srv, "get_job_graph", args)
			if bad["error"] == nil || bad["error"].(map[string]any)["code"] != float64(codeInvalidParams) {
				t.Fatalf("args %v = %v, want invalid params", args, bad)
			}
		}
	})

	t.Run("retry_job_subgraph forwards overrides, idempotency_key, dry_run, and expected_dispatch_mode", func(t *testing.T) {
		seen = nil
		resp := callToolForTest(t, srv, "retry_job_subgraph", map[string]any{
			"job_id":                 "job_root",
			"idempotency_key":        "subgraph-k1",
			"expected_dispatch_mode": "live",
			"dry_run":                true,
			"body":                   map[string]any{"priority": 10},
		})
		result := resp["result"].(map[string]any)
		if result["isError"] != false {
			t.Fatalf("expected isError=false, got %v", result)
		}
		if len(seen) != 1 {
			t.Fatalf("requests = %d, want 1", len(seen))
		}
		got := seen[0]
		if got.Method != http.MethodPost || got.Path != "/v1/control/jobs/job_root/retry-subgraph?dry_run=true&expected_dispatch_mode=live" {
			t.Fatalf("got %s %s", got.Method, got.Path)
		}
		if got.Headers.Get("Idempotency-Key") != "subgraph-k1" {
			t.Fatalf("Idempotency-Key = %q, want subgraph-k1", got.Headers.Get("Idempotency-Key"))
		}
		var sentBody map[string]any
		if err := json.Unmarshal(got.Body, &sentBody); err != nil || sentBody["priority"] != float64(10) {
			t.Fatalf("body = %s, want priority=10", string(got.Body))
		}
	})
}

func TestGetJobDependenciesMissingNeighborNode(t *testing.T) {
	truncSrv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    make(http.Header),
				Body: []byte(`{
					"root_job_id": "job_mid",
					"direction": "both",
					"max_depth": 4,
					"max_nodes": 2,
					"include_terminal": true,
					"nodes": [
						{"id":"job_mid","tenant_id":"t1","kind":"workload","state":"queued","depth":0},
						{"id":"job_up_ok","tenant_id":"t1","kind":"workload","state":"succeeded","depth":-1}
					],
					"edges": [
						{"from_job_id":"job_up_ok","to_job_id":"job_mid","allow_failure":false,"status":"satisfied"},
						{"from_job_id":"job_up_missing","to_job_id":"job_mid","allow_failure":false,"status":"waiting"},
						{"from_job_id":"job_mid","to_job_id":"job_down_missing","allow_failure":false,"status":"waiting"}
					],
					"truncated": false
				}`),
			}, nil
		},
	})
	resp := callToolForTest(t, truncSrv, "get_job_dependencies", map[string]any{"job_id": "job_mid"})
	result := resp["result"].(map[string]any)
	if result["isError"] != false {
		t.Fatalf("expected isError=false, got %v", result)
	}
	sc := result["structuredContent"].(map[string]any)
	upstream := sc["upstream"].([]any)
	downstream := sc["downstream"].([]any)
	if len(upstream) != 1 || upstream[0].(map[string]any)["job_id"] != "job_up_ok" {
		t.Fatalf("expected only present upstream node, got %v", upstream)
	}
	if len(downstream) != 0 {
		t.Fatalf("expected missing downstream node omitted, got %v", downstream)
	}
	if sc["truncated"] != true || sc["truncation_reason"] != "missing_node" {
		t.Fatalf("expected truncated=true reason=missing_node, got %v", sc)
	}
}

func TestGetJobDependenciesMissingRootNode(t *testing.T) {
	srv := NewServer(ServerConfig{
		Version: "test",
		DefaultRequestFn: func(_ context.Context, _ APIRequest) (APIResponse, error) {
			return APIResponse{
				StatusCode: http.StatusOK,
				Headers:    make(http.Header),
				Body: []byte(`{
					"root_job_id": "job_missing_root",
					"direction": "both",
					"max_depth": 4,
					"max_nodes": 100,
					"include_terminal": true,
					"nodes": [],
					"edges": [],
					"truncated": false
				}`),
			}, nil
		},
	})
	resp := callToolForTest(t, srv, "get_job_dependencies", map[string]any{"job_id": "job_missing_root"})
	result := resp["result"].(map[string]any)
	if result["isError"] != false {
		t.Fatalf("expected isError=false, got %v", result)
	}
	sc := result["structuredContent"].(map[string]any)
	if sc["truncated"] != true || sc["truncation_reason"] != "missing_node" {
		t.Fatalf("expected truncated=true reason=missing_node for missing root, got %v", sc)
	}
}
