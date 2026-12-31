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
