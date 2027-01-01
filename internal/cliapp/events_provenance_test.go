package cliapp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEventsCLIProvenanceFilterAndColumn(t *testing.T) {
	isolateEnv(t)
	var gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		if r.URL.Path == "/v1/telemetry/events/stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "id: evt_01W\nevent: spoor.alert\ndata: {\"id\":\"evt_01W\",\"created_at\":\"2026-06-01T12:00:00Z\",\"type\":\"spoor.alert\",\"provenance\":\"webhook\",\"shard\":0,\"data\":{\"job_id\":\"job_1\"}}\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[{"id":"evt_01W","created_at":"2026-06-01T12:00:00Z","type":"spoor.alert","provenance":"webhook","shard":0,"data":{"job_id":"job_1"}}]}`)
	}))
	defer server.Close()

	// Table mode with --provenance webhook
	out, _, err := runCLI(t, []string{"events", "--provenance", "webhook", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("events --provenance webhook: %v", err)
	}
	if !strings.Contains(gotQuery, "provenance=webhook") {
		t.Fatalf("expected provenance=webhook query, got %q", gotQuery)
	}
	if !strings.Contains(out, "PROVENANCE") || !strings.Contains(out, "webhook") {
		t.Fatalf("expected PROVENANCE column in table output:\n%s", out)
	}

	// Stream mode with --follow --limit 1 --provenance webhook
	out, _, err = runCLI(t, []string{"events", "--follow", "--limit", "1", "--provenance", "webhook", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("events --follow --provenance webhook: %v", err)
	}
	if !strings.Contains(out, "PROVENANCE") || !strings.Contains(out, "webhook") {
		t.Fatalf("expected PROVENANCE column in stream output:\n%s", out)
	}

	// Invalid --provenance rejected locally
	if _, _, err := runCLI(t, []string{"events", "--provenance", "invalid", "--endpoint", server.URL}, ""); err == nil {
		t.Fatal("expected error for invalid --provenance")
	}
}
