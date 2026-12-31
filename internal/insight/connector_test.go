package insight

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
		case strings.Contains(req.Query, "comments(first: 100"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"comments": map[string]any{
							"nodes":    []any{},
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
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

func TestLinearTrackerListCommentsPagination(t *testing.T) {
	t.Parallel()
	var commentPages int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"team": map[string]any{
						"issues": map[string]any{
							"nodes": []map[string]any{
								{"id": "lin-issue-1", "number": 7, "identifier": "TEAM-7", "title": "t", "description": "d"},
							},
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
					},
				},
			})
		case strings.Contains(req.Query, "comments(first: 100"):
			commentPages++
			if req.Variables["after"] == nil {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"issue": map[string]any{
							"comments": map[string]any{
								"nodes":    []map[string]any{{"body": "comment-page-1"}},
								"pageInfo": map[string]any{"hasNextPage": true, "endCursor": "cursor-2"},
							},
						},
					},
				})
				return
			}
			if req.Variables["after"] != "cursor-2" {
				t.Errorf("unexpected after cursor: %v", req.Variables["after"])
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"issue": map[string]any{
						"comments": map[string]any{
							"nodes":    []map[string]any{{"body": "comment-page-2"}},
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
					},
				},
			})
		default:
			t.Errorf("unexpected query: %s", req.Query)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	tracker, err := NewLinearTracker(ConnectorConfig{
		Endpoint: srv.URL,
		Token:    "tok",
		TeamID:   "team-1",
		Timeout:  2 * time.Second,
		Version:  "test",
	})
	if err != nil {
		t.Fatalf("NewLinearTracker: %v", err)
	}
	if _, err := tracker.ListOpen(context.Background(), ""); err != nil {
		t.Fatalf("ListOpen: %v", err)
	}
	comments, err := tracker.ListComments(context.Background(), 7)
	if err != nil {
		t.Fatalf("ListComments: %v", err)
	}
	if commentPages != 2 || len(comments) != 2 || comments[0] != "comment-page-1" || comments[1] != "comment-page-2" {
		t.Fatalf("expected 2 paginated comments across 2 pages, got pages=%d comments=%v", commentPages, comments)
	}
}

func TestComposioTrackerRegisterDedupeAndCommentID(t *testing.T) {
	t.Parallel()
	var (
		listCall    int
		commentCall int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Action string `json:"action"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Action {
		case "list":
			listCall++
			issues := []map[string]any{{"id": "ext-no-num", "title": "t", "body": "b"}}
			if listCall == 3 {
				issues = []map[string]any{{"id": "ext-no-num", "number": 99, "title": "t", "body": "b"}}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"issues": issues}})
		case "comment":
			commentCall++
			switch commentCall {
			case 1:
				_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"id": "98765"}})
			case 2:
				_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"id": 4321}})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"successful": true, "data": map[string]any{"id": "cmt-uuid"}})
			}
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	tracker, err := NewComposioTracker(ConnectorConfig{
		Endpoint:           srv.URL,
		Token:              "tok",
		ListAction:         "list",
		ListCommentsAction: "list_comments",
		CreateAction:       "create",
		CommentAction:      "comment",
		Timeout:            2 * time.Second,
		Version:            "test",
	})
	if err != nil {
		t.Fatalf("NewComposioTracker: %v", err)
	}
	first, err := tracker.ListOpen(context.Background(), "")
	if err != nil || len(first) != 1 {
		t.Fatalf("first ListOpen: %v %v", first, err)
	}
	second, err := tracker.ListOpen(context.Background(), "")
	if err != nil || len(second) != 1 || second[0].Number != first[0].Number {
		t.Fatalf("expected stable number on repeat ListOpen, first=%+v second=%+v err=%v", first, second, err)
	}
	third, err := tracker.ListOpen(context.Background(), "")
	if err != nil || len(third) != 1 || third[0].Number != first[0].Number {
		t.Fatalf("expected existing number reused when upstream number appears later, first=%+v third=%+v err=%v", first, third, err)
	}
	if len(tracker.idByNumber) != 1 || len(tracker.numberByID) != 1 {
		t.Fatalf("expected single registered entry, got idByNumber=%v numberByID=%v", tracker.idByNumber, tracker.numberByID)
	}

	id1, err := tracker.CreateComment(context.Background(), first[0].Number, "body1")
	if err != nil || id1 != 98765 {
		t.Fatalf("expected numeric string comment ID 98765, got %d err=%v", id1, err)
	}
	id2, err := tracker.CreateComment(context.Background(), first[0].Number, "body2")
	if err != nil || id2 != 4321 {
		t.Fatalf("expected numeric json comment ID 4321, got %d err=%v", id2, err)
	}
	id3, err := tracker.CreateComment(context.Background(), first[0].Number, "body3")
	if err != nil || id3 != 1 {
		t.Fatalf("expected opaque uuid comment ID fallback 1, got %d err=%v", id3, err)
	}
}

func TestLoadConnectorConfigCaseAndTokenPrecedence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "connector.json")
	if err := os.WriteFile(cfgPath, []byte(`{"kind":"GitHub","token_file":"/tmp/ignored-token"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConnectorConfig(cfgPath, ConnectorOverrides{
		Kind:     "github",
		Endpoint: "https://api.github.com",
		TokenEnv: "CUSTOM_GH_TOKEN",
		Repo:     "org/repo",
		Timeout:  2 * time.Second,
		Explicit: map[string]bool{"token-env": true},
	})
	if err != nil {
		t.Fatalf("LoadConnectorConfig: %v", err)
	}
	if cfg.Kind != ConnectorGitHub || cfg.Endpoint != "https://api.github.com" || cfg.Owner != "org" || cfg.Repo != "repo" {
		t.Fatalf("expected GitHub defaults applied for mixed-case kind, got %+v", cfg)
	}
	if cfg.TokenEnv != "CUSTOM_GH_TOKEN" || cfg.TokenFile != "" {
		t.Fatalf("expected explicit --token-env to override config token_file, got env=%q file=%q", cfg.TokenEnv, cfg.TokenFile)
	}
}
