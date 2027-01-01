package offline

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInsightCLIAppliesWithLinearConnectorWithoutGitHubToken(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GITHUB_REPOSITORY", "")
	t.Setenv("TEST_LINEAR_TOKEN", "lin-cli-token")

	var created bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query string `json:"query"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(req.Query, "team(id: $teamId)") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"team": map[string]any{
						"issues": map[string]any{
							"nodes":    []any{},
							"pageInfo": map[string]any{"hasNextPage": false, "endCursor": ""},
						},
					},
				},
			})
			return
		}
		created = true
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"issueCreate": map[string]any{
					"success": true,
					"issue":   map[string]any{"id": "lin-id-1", "number": 7, "identifier": "OPS-7"},
				},
			},
		})
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "connector.json")
	cfgJSON, err := json.Marshal(map[string]any{
		"kind":      "linear",
		"endpoint":  srv.URL,
		"token_env": "TEST_LINEAR_TOKEN",
		"team_id":   "team-ops-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgJSON, 0o600); err != nil {
		t.Fatal(err)
	}

	input := `{"event_id":"evt-1","level":"error","message":"boom","tags":{"component":"control"}}`
	var stdout, stderr bytes.Buffer
	err = insightCmd(
		context.Background(),
		[]string{"--apply", "--connector-config", cfgPath},
		strings.NewReader(input),
		&stdout,
		&stderr,
	)
	if err != nil {
		t.Fatalf("insightCmd with linear connector failed: %v (stderr=%s)", err, stderr.String())
	}
	if !created {
		t.Fatalf("expected linear issue creation; stdout=%s", stdout.String())
	}
}
