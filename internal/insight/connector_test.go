package insight

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLinearTrackerSyncAndDedupe(t *testing.T) {
	t.Parallel()
	var calls []string
	var authHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		_ = json.Unmarshal(body, &req)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(req.Query, "ListOpenInsightIssues"):
			calls = append(calls, "list_open")
			if req.Variables["teamId"] != "team-dynamic-1" {
				t.Errorf("unexpected teamId: %v", req.Variables["teamId"])
			}
			_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[]}}}`))
		case strings.Contains(req.Query, "CreateInsightIssue"):
			calls = append(calls, "create_issue")
			_, _ = w.Write([]byte(`{"data":{"issueCreate":{"success":true,"issue":{"id":"lin-uuid-1","identifier":"OPS-42"}}}}`))
		default:
			t.Errorf("unexpected GraphQL query: %s", req.Query)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	tracker, err := NewTracker(TrackerConfig{
		Type:     ConnectorLinear,
		Endpoint: srv.URL,
		Token:    "oauth-linear-token",
		AuthMode: AuthModeOAuth2Bearer,
		TeamID:   "team-dynamic-1",
		Version:  "test",
		Timeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewTracker(linear): %v", err)
	}
	res, err := Sync(context.Background(), tracker, []Insight{sampleInsight()}, SyncOptions{Label: "insight:auto"})
	if err != nil {
		t.Fatalf("Sync(linear): %v", err)
	}
	if res.Created != 1 || len(res.Items) != 1 || res.Items[0].ExternalID != "OPS-42" {
		t.Fatalf("unexpected sync result: %+v", res)
	}
	if len(authHeaders) != 2 || authHeaders[0] != "Bearer oauth-linear-token" {
		t.Fatalf("expected oauth2 bearer header, got %v", authHeaders)
	}
	if strings.Join(calls, ",") != "list_open,create_issue" {
		t.Fatalf("unexpected call sequence: %v", calls)
	}
}

func TestLinearTrackerFailsClosedOnUnauthorized(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"secret-token-must-not-leak"}`))
	}))
	defer srv.Close()

	tracker, err := NewTracker(TrackerConfig{
		Type:     ConnectorLinear,
		Endpoint: srv.URL,
		Token:    "lin_secret_value",
		TeamID:   "team-1",
		Version:  "test",
		Timeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewTracker: %v", err)
	}
	_, err = tracker.ListOpen(context.Background(), "insight:auto")
	if err == nil || !strings.Contains(err.Error(), "linear_auth_failed") {
		t.Fatalf("expected linear_auth_failed error, got %v", err)
	}
	if strings.Contains(err.Error(), "lin_secret_value") || strings.Contains(err.Error(), "secret-token-must-not-leak") {
		t.Fatalf("error leaked secret material: %v", err)
	}
}

func TestComposioTrackerSyncAndConfigFile(t *testing.T) {
	t.Parallel()
	var seenPath string
	var seenAPIKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		seenAPIKey = r.Header.Get("x-api-key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"successful":true,"data":{"id":"cmp-exec-99"}}`))
	}))
	defer srv.Close()

	cfgPath := filepath.Join(t.TempDir(), "connector.json")
	raw := `{"type":"composio","endpoint":"` + srv.URL + `","auth_mode":"api_key","toolkit":"linear","action":"LINEAR_CREATE_ISSUE","entity_id":"ent-1"}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := LoadTrackerConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadTrackerConfig: %v", err)
	}
	cfg.Token = "cmp-secret"
	cfg.Version = "test"
	cfg.Timeout = 5 * time.Second

	tracker, err := NewTracker(cfg)
	if err != nil {
		t.Fatalf("NewTracker(composio): %v", err)
	}
	res, err := Sync(context.Background(), tracker, []Insight{sampleInsight()}, SyncOptions{Label: "insight:auto"})
	if err != nil {
		t.Fatalf("Sync(composio): %v", err)
	}
	if res.Created != 1 || len(res.Items) != 1 || res.Items[0].ExternalID != "cmp-exec-99" {
		t.Fatalf("unexpected composio sync result: %+v", res)
	}
	if seenPath != "/LINEAR_CREATE_ISSUE/execute" || seenAPIKey != "cmp-secret" {
		t.Fatalf("unexpected composio request path=%q apiKey=%q", seenPath, seenAPIKey)
	}
}

func TestLinearTrackerPaginationAndCommentIDs(t *testing.T) {
	t.Parallel()
	var commentSeq int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		_ = json.Unmarshal(body, &req)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(req.Query, "ListOpenInsightIssues"):
			if req.Variables["after"] == nil {
				_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"id":"lin-1","identifier":"OPS-1","title":"t1","description":"b1"}],"pageInfo":{"hasNextPage":true,"endCursor":"cur-1"}}}}`))
			} else {
				_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"id":"lin-2","identifier":"OPS-2","title":"t2","description":"b2"}],"pageInfo":{"hasNextPage":false,"endCursor":""}}}}`))
			}
		case strings.Contains(req.Query, "ListIssueComments"):
			if req.Variables["after"] == nil {
				_, _ = w.Write([]byte(`{"data":{"issue":{"comments":{"nodes":[{"body":"c1"}],"pageInfo":{"hasNextPage":true,"endCursor":"cc-1"}}}}}`))
			} else {
				_, _ = w.Write([]byte(`{"data":{"issue":{"comments":{"nodes":[{"body":"c2"}],"pageInfo":{"hasNextPage":false,"endCursor":""}}}}}`))
			}
		case strings.Contains(req.Query, "CreateInsightComment"):
			commentSeq++
			_, _ = w.Write([]byte(`{"data":{"commentCreate":{"success":true,"comment":{"id":"lin-cmt-` + string(rune('a'+commentSeq)) + `"}}}}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	tracker, err := NewLinearTracker(TrackerConfig{
		Endpoint: srv.URL,
		Token:    "tok",
		TeamID:   "team-1",
		Version:  "test",
		Timeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewLinearTracker: %v", err)
	}
	issues, err := tracker.ListOpen(context.Background(), "insight:auto")
	if err != nil {
		t.Fatalf("ListOpen: %v", err)
	}
	if len(issues) != 2 || issues[0].ExternalID != "OPS-1" || issues[1].ExternalID != "OPS-2" {
		t.Fatalf("expected 2 paginated issues, got %+v", issues)
	}
	comments, err := tracker.ListComments(context.Background(), issues[1].Number)
	if err != nil {
		t.Fatalf("ListComments: %v", err)
	}
	if strings.Join(comments, ",") != "c1,c2" {
		t.Fatalf("expected paginated comments [c1 c2], got %v", comments)
	}
	id1, err := tracker.CreateComment(context.Background(), issues[1].Number, "first")
	if err != nil {
		t.Fatalf("CreateComment #1: %v", err)
	}
	id2, err := tracker.CreateComment(context.Background(), issues[1].Number, "second")
	if err != nil {
		t.Fatalf("CreateComment #2: %v", err)
	}
	if id1 == 0 || id2 == 0 || id1 == id2 {
		t.Fatalf("expected distinct non-zero comment IDs, got %d and %d", id1, id2)
	}
}

func TestComposioTrackerConcurrentCreateWithoutReturnedID(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"successful":true}`))
	}))
	defer srv.Close()

	tracker, err := NewComposioTracker(TrackerConfig{
		Endpoint: srv.URL,
		Token:    "tok",
		Action:   "CREATE_ITEM",
		Version:  "test",
		Timeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewComposioTracker: %v", err)
	}
	const workers = 12
	nums := make(chan int, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			n, createErr := tracker.CreateIssue(context.Background(), "title", "body", nil)
			if createErr != nil {
				errs <- createErr
				return
			}
			nums <- n
		})
	}
	wg.Wait()
	close(nums)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent CreateIssue failed: %v", err)
	}
	seen := make(map[int]bool, workers)
	for n := range nums {
		if seen[n] {
			t.Fatalf("duplicate local issue number %d assigned under concurrency", n)
		}
		seen[n] = true
	}
	if len(seen) != workers {
		t.Fatalf("expected %d unique numbers, got %d", workers, len(seen))
	}
}

func TestResolveTrackerConfigExplicitOverrides(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "gh-tok")
	cfgPath := filepath.Join(t.TempDir(), "gh.json")
	if err := os.WriteFile(cfgPath, []byte(`{"type":"github","repo":"org/from-config"}`), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// Implicit repo (from env) must not override config file repo.
	cfg, err := ResolveTrackerConfig(TrackerConfigOverrides{
		ConfigPath: cfgPath,
		Repo:       "org/from-env",
	})
	if err != nil {
		t.Fatalf("ResolveTrackerConfig(implicit repo): %v", err)
	}
	if cfg.Repo != "org/from-config" {
		t.Fatalf("expected config repo org/from-config, got %q", cfg.Repo)
	}

	// Explicit --repo flag must override config file repo.
	cfg, err = ResolveTrackerConfig(TrackerConfigOverrides{
		ConfigPath:   cfgPath,
		Repo:         "org/from-flag",
		RepoExplicit: true,
	})
	if err != nil {
		t.Fatalf("ResolveTrackerConfig(explicit repo): %v", err)
	}
	if cfg.Repo != "org/from-flag" {
		t.Fatalf("expected explicit flag repo org/from-flag, got %q", cfg.Repo)
	}

	// Explicit --connector conflicting with config file must error.
	if _, err := ResolveTrackerConfig(TrackerConfigOverrides{
		ConfigPath:        cfgPath,
		Connector:         "linear",
		ConnectorExplicit: true,
	}); err == nil || !strings.Contains(err.Error(), "conflicts with connector config type") {
		t.Fatalf("expected connector conflict error, got %v", err)
	}
}
