package insight

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestLinearTrackerCreateAndDedupeSync(t *testing.T) {
	t.Parallel()
	var (
		createdCount   int
		commentedCount int
		storedTitle    string
		storedBody     string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer lin-secret-tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode graphql: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(req.Query, "team(id: $teamId)"):
			nodes := []map[string]any{}
			if storedTitle != "" {
				nodes = append(nodes, map[string]any{
					"id":          "lin-issue-uuid-1",
					"number":      42,
					"identifier":  "TEAM-42",
					"title":       storedTitle,
					"description": storedBody,
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"team": map[string]any{
						"issues": map[string]any{
							"nodes":    nodes,
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
					},
				},
			})
		case strings.Contains(req.Query, "issueCreate"):
			createdCount++
			input := req.Variables["input"].(map[string]any)
			storedTitle = input["title"].(string)
			storedBody = input["description"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issueCreate": map[string]any{
						"success": true,
						"issue":   map[string]any{"id": "lin-issue-uuid-1", "number": 42, "identifier": "TEAM-42"},
					},
				},
			})
		case strings.Contains(req.Query, "comments(first: 100)"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"comments": map[string]any{"nodes": []any{}},
					},
				},
			})
		case strings.Contains(req.Query, "commentCreate"):
			commentedCount++
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"commentCreate": map[string]any{
						"success": true,
						"comment": map[string]any{"id": "lin-comment-1"},
					},
				},
			})
		default:
			t.Errorf("unexpected query: %s", req.Query)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	tracker, err := NewTrackerConnector(ConnectorConfig{
		Kind:     ConnectorLinear,
		Endpoint: srv.URL,
		Token:    "lin-secret-tok",
		TeamID:   "team-dynamic-1",
		Timeout:  2 * time.Second,
		Version:  "test",
	})
	if err != nil {
		t.Fatalf("NewTrackerConnector(linear): %v", err)
	}

	first := sampleInsight()
	res, err := Sync(context.Background(), tracker, []Insight{first}, SyncOptions{})
	if err != nil || res.Created != 1 || createdCount != 1 {
		t.Fatalf("first sync failed: res=%+v created=%d err=%v", res, createdCount, err)
	}

	// Second sync with same evidence skips; third sync with new evidence comments.
	res, err = Sync(context.Background(), tracker, []Insight{first}, SyncOptions{})
	if err != nil || res.Skipped != 1 {
		t.Fatalf("dedupe skip failed: res=%+v err=%v", res, err)
	}
	second := sampleInsight()
	second.Evidence = append(append([]string(nil), first.Evidence...), "workflow-run:2:job:9")
	res, err = Sync(context.Background(), tracker, []Insight{second}, SyncOptions{})
	if err != nil || res.Commented != 1 || commentedCount != 1 {
		t.Fatalf("recurrence comment failed: res=%+v commented=%d err=%v", res, commentedCount, err)
	}
}

func TestComposioTrackerCreateAndDedupeSync(t *testing.T) {
	t.Parallel()
	var (
		storedTitle string
		storedBody  string
		comments    []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "comp-secret-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req struct {
			Action string         `json:"action"`
			Input  map[string]any `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode composio req: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Action {
		case "tracker_list_issues":
			issues := []map[string]any{}
			if storedTitle != "" {
				issues = append(issues, map[string]any{"id": "ext-100", "title": storedTitle, "body": storedBody})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"issues": issues}})
		case "tracker_create_issue":
			storedTitle = req.Input["title"].(string)
			storedBody = req.Input["body"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"id": "ext-100"}})
		case "tracker_list_comments":
			_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"comments": comments}})
		case "tracker_create_comment":
			comments = append(comments, map[string]any{"body": req.Input["body"].(string)})
			_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"id": "cmt-1"}})
		default:
			t.Errorf("unexpected action %q", req.Action)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	tracker, err := NewTrackerConnector(ConnectorConfig{
		Kind:               ConnectorComposio,
		Endpoint:           srv.URL,
		Token:              "comp-secret-key",
		AuthHeader:         "X-API-Key",
		AuthScheme:         "none",
		ConnectedAccountID: "acct-dynamic-1",
		ListAction:         "tracker_list_issues",
		ListCommentsAction: "tracker_list_comments",
		CreateAction:       "tracker_create_issue",
		CommentAction:      "tracker_create_comment",
		Timeout:            2 * time.Second,
		Version:            "test",
	})
	if err != nil {
		t.Fatalf("NewTrackerConnector(composio): %v", err)
	}

	first := sampleInsight()
	res, err := Sync(context.Background(), tracker, []Insight{first}, SyncOptions{})
	if err != nil || res.Created != 1 {
		t.Fatalf("composio create failed: res=%+v err=%v", res, err)
	}
	second := sampleInsight()
	second.Evidence = append(append([]string(nil), first.Evidence...), "workflow-run:9:job:1")
	res, err = Sync(context.Background(), tracker, []Insight{second}, SyncOptions{})
	if err != nil || res.Commented != 1 {
		t.Fatalf("composio comment failed: res=%+v err=%v", res, err)
	}
	res, err = Sync(context.Background(), tracker, []Insight{second}, SyncOptions{})
	if err != nil || res.Skipped != 1 {
		t.Fatalf("composio dedupe skip failed: res=%+v err=%v", res, err)
	}
}

func TestTrackerConnectorValidation(t *testing.T) {
	t.Parallel()
	cases := []ConnectorConfig{
		{Kind: "unknown", Token: "t", Endpoint: "https://example.invalid", Timeout: time.Second},
		{Kind: ConnectorLinear, Token: "t", Endpoint: "https://example.invalid", Timeout: time.Second},
		{Kind: ConnectorLinear, Token: "t", Endpoint: "http://remote.example", TeamID: "team-1", Timeout: time.Second},
		{Kind: ConnectorComposio, Token: "t", Endpoint: "https://example.invalid", Timeout: time.Second},
	}
	for _, cfg := range cases {
		if _, err := NewTrackerConnector(cfg); err == nil {
			t.Fatalf("expected validation error for %+v", cfg)
		}
	}
}
