package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestInsightCmdLinearConnectorWithoutGitHubToken(t *testing.T) {
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GITHUB_REPOSITORY", "")
	t.Setenv("LINEAR_API_TOKEN", "lin-oauth-test-token")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), "ListOpenInsightIssues") {
			_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[]}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"issueCreate":{"success":true,"issue":{"id":"lin-1","identifier":"OPS-99"}}}}`))
	}))
	defer srv.Close()

	samplePayload := `{"workflow_run":{"id":101,"name":"CI","conclusion":"failure","html_url":"https://github.com/o/r/actions/runs/101"},"jobs":[{"id":202,"name":"verify","conclusion":"failure","html_url":"https://github.com/o/r/actions/runs/101/job/202"}]}`
	var stdout, stderr bytes.Buffer
	err := insightCmd(
		context.Background(),
		[]string{
			"--connector=linear",
			"--endpoint=" + srv.URL,
			"--linear-team-id=team-ops",
			"--apply",
		},
		strings.NewReader(samplePayload),
		&stdout,
		&stderr,
	)
	if err != nil {
		t.Fatalf("insightCmd(linear): %v (stderr=%s)", err, stderr.String())
	}
	var res summary
	if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if res.Connector != "linear" || res.Created != 1 || len(res.Items) != 1 || res.Items[0].ExternalID != "OPS-99" {
		t.Fatalf("unexpected summary: %+v", res)
	}
}
