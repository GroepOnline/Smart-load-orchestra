package controlcmd

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newTestRunner(t *testing.T, srv *httptest.Server) *Runner {
	t.Helper()
	resolve := func(flagVal string) (string, error) {
		if strings.TrimSpace(flagVal) != "" {
			return strings.TrimRight(flagVal, "/"), nil
		}
		return srv.URL, nil
	}
	do := func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, _ bool) (*http.Response, error) {
		var rdr io.Reader
		if len(body) > 0 {
			rdr = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, rawurl, rdr)
		if err != nil {
			return nil, err
		}
		for k, vals := range headers {
			for _, v := range vals {
				req.Header.Set(k, v)
			}
		}
		return srv.Client().Do(req)
	}
	return NewRunner(resolve, do)
}

func newEventTriggerMockServer(t *testing.T, trgID string, lastMethod, lastURI, lastIfMatch, lastIdem *string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*lastMethod = r.Method
		*lastURI = r.URL.RequestURI()
		*lastIfMatch = r.Header.Get("If-Match")
		*lastIdem = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/event-triggers":
			_, _ = w.Write([]byte(`{"items":[{"id":"` + trgID + `"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/event-triggers/"+trgID:
			w.Header().Set("ETag", `"rev-3"`)
			_, _ = w.Write([]byte(`{"id":"` + trgID + `","revision":3}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/event-triggers":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"` + trgID + `","revision":1}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/event-triggers/"+trgID:
			_, _ = w.Write([]byte(`{"id":"` + trgID + `","revision":4}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/control/event-triggers/"+trgID:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
}

func TestEventTriggerCRUDCommands(t *testing.T) {
	const trgID = "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	var lastMethod, lastURI, lastIfMatch, lastIdem string
	srv := newEventTriggerMockServer(t, trgID, &lastMethod, &lastURI, &lastIfMatch, &lastIdem)
	defer srv.Close()

	runner := newTestRunner(t, srv)
	cmd := runner.EventTriggerCommand()
	var stdout, stderr bytes.Buffer

	if err := cmd(context.Background(), []string{"list", "--cursor", "c1"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("list: %v", err)
	}
	if lastMethod != http.MethodGet || lastURI != "/v1/control/event-triggers?cursor=c1" {
		t.Fatalf("list req = %s %s", lastMethod, lastURI)
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{"get", trgID}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("get: %v", err)
	}
	if !strings.Contains(stdout.String(), trgID) {
		t.Fatalf("get stdout = %s", stdout.String())
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{"create", "-f", "-", "--dry-run", "--idempotency-key", "k1"}, strings.NewReader(`{"event_source":"webhook"}`), &stdout, &stderr); err != nil {
		t.Fatalf("create: %v", err)
	}
	if lastMethod != http.MethodPost || lastURI != "/v1/control/event-triggers?dry_run=true" || lastIdem != "k1" {
		t.Fatalf("create req = %s %s idem=%q", lastMethod, lastURI, lastIdem)
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{"update", trgID, "-f", "-", "--if-match", "rev-3", "--dry-run"}, strings.NewReader(`{"enabled":false}`), &stdout, &stderr); err != nil {
		t.Fatalf("update with --if-match: %v", err)
	}
	if lastMethod != http.MethodPut || lastIfMatch != `"rev-3"` || lastURI != "/v1/control/event-triggers/"+trgID+"?dry_run=true" {
		t.Fatalf("update req = %s %s if-match=%q", lastMethod, lastURI, lastIfMatch)
	}
	if err := cmd(context.Background(), []string{"update", trgID, "-f", "-"}, strings.NewReader(`{"enabled":false}`), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "requires --if-match") {
		t.Fatalf("expected --if-match required error, got %v", err)
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{"delete", trgID, "--dry-run"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("delete dry-run: %v", err)
	}
	if !strings.Contains(stdout.String(), "dry-run: would delete event-trigger") {
		t.Fatalf("delete dry-run stdout = %s", stdout.String())
	}

	stdout.Reset()
	if err := cmd(context.Background(), []string{"delete", trgID, "--yes", "--if-match", "rev-3"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("delete --yes: %v", err)
	}
	if lastMethod != http.MethodDelete || lastIfMatch != `"rev-3"` {
		t.Fatalf("delete req = %s if-match=%q", lastMethod, lastIfMatch)
	}

	if err := cmd(context.Background(), []string{"delete", trgID}, nil, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "--yes or --dry-run") {
		t.Fatalf("expected --yes or --dry-run error, got %v", err)
	}
}

func TestWebhookCRUDAndTestCommands(t *testing.T) {
	const whID = "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	var lastMethod, lastURI, lastIfMatch, lastIdem string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastURI = r.URL.RequestURI()
		lastIfMatch = r.Header.Get("If-Match")
		lastIdem = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/webhooks/out":
			_, _ = w.Write([]byte(`{"items":[{"id":"` + whID + `"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/webhooks/out/"+whID:
			w.Header().Set("ETag", `"rev-2"`)
			_, _ = w.Write([]byte(`{"id":"` + whID + `","revision":2}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/webhooks/out":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"` + whID + `","revision":1}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/webhooks/out/"+whID:
			_, _ = w.Write([]byte(`{"id":"` + whID + `","revision":3}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/control/webhooks/out/"+whID:
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/webhooks/out/"+whID+"/test":
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	cmd := runner.WebhookCommand()
	var stdout, stderr bytes.Buffer

	if err := cmd(context.Background(), []string{"list"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("webhook list: %v", err)
	}
	if err := cmd(context.Background(), []string{"get", whID}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("webhook get: %v", err)
	}
	if err := cmd(context.Background(), []string{"create", "-f", "-", "--dry-run"}, strings.NewReader(`{"endpoint":"https://example.test/wh"}`), &stdout, &stderr); err != nil {
		t.Fatalf("webhook create: %v", err)
	}
	if err := cmd(context.Background(), []string{"update", whID, "-f", "-", "--if-match", "2"}, strings.NewReader(`{"endpoint":"https://example.test/v2"}`), &stdout, &stderr); err != nil {
		t.Fatalf("webhook update: %v", err)
	}
	if lastMethod != http.MethodPut || lastIfMatch != `"rev-2"` {
		t.Fatalf("webhook update req = %s if-match=%q", lastMethod, lastIfMatch)
	}
	stdout.Reset()
	if err := cmd(context.Background(), []string{"delete", whID, "--dry-run"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("webhook delete dry-run: %v", err)
	}
	if !strings.Contains(stdout.String(), "dry-run: would delete webhook") {
		t.Fatalf("delete dry-run stdout = %s", stdout.String())
	}
	if err := cmd(context.Background(), []string{"delete", whID, "--yes"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("webhook delete --yes: %v", err)
	}
	if lastMethod != http.MethodDelete || lastIfMatch != `"rev-2"` {
		t.Fatalf("webhook delete req = %s if-match=%q", lastMethod, lastIfMatch)
	}
	if err := cmd(context.Background(), []string{"test", whID, "--idempotency-key", "wt-1"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("webhook test: %v", err)
	}
	if lastURI != "/v1/control/webhooks/out/"+whID+"/test" || lastIdem != "wt-1" {
		t.Fatalf("webhook test req = %s idem=%q", lastURI, lastIdem)
	}
}

func TestScheduleUpdateAndJobDAGCommands(t *testing.T) {
	const schID = "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const jobID = "job_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	var lastMethod, lastURI, lastIfMatch, lastIdem string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastURI = r.URL.RequestURI()
		lastIfMatch = r.Header.Get("If-Match")
		lastIdem = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/schedules/"+schID:
			w.Header().Set("ETag", `"rev-3"`)
			_, _ = w.Write([]byte(`{"id":"` + schID + `","revision":3}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/schedules/"+schID:
			_, _ = w.Write([]byte(`{"id":"` + schID + `","revision":4}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/jobs/batch":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"items":[{"key":"a"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/jobs/"+jobID+"/retry-subgraph":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"root_source_job_id":"` + jobID + `","items":[]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer

	specPath := filepath.Join(t.TempDir(), "spec.json")
	if err := os.WriteFile(specPath, []byte(`{"cron_expression":"*/10 * * * *","timezone":"UTC"}`), 0o600); err != nil {
		t.Fatalf("write spec: %v", err)
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{schID, "--file", specPath, "--if-match", "rev-3", "--dry-run"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule update: %v", err)
	}
	if lastMethod != http.MethodPut || lastIfMatch != `"rev-3"` || lastURI != "/v1/control/schedules/"+schID+"?dry_run=true" {
		t.Fatalf("schedule update req = %s %s if-match=%q", lastMethod, lastURI, lastIfMatch)
	}

	// Omitting --if-match on schedule update must fail without issuing a silent GET/PUT.
	lastMethod = ""
	if err := runner.ScheduleUpdate(context.Background(), []string{schID, "--file", specPath}, nil, &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "requires --if-match") {
		t.Fatalf("schedule update without --if-match = %v, want requires --if-match", err)
	}
	if lastMethod != "" {
		t.Fatalf("schedule update without --if-match sent unexpected HTTP %s request", lastMethod)
	}

	// job batch
	if err := runner.JobBatch(context.Background(), []string{"-f", "-", "--dry-run", "--expected-dispatch-mode", "live", "--idempotency-key", "jb-1"}, strings.NewReader(`{"items":[{"key":"a","job":{}}]}`), &stdout, &stderr); err != nil {
		t.Fatalf("job batch: %v", err)
	}
	if lastMethod != http.MethodPost || lastIdem != "jb-1" || !strings.Contains(lastURI, "dry_run=true") || !strings.Contains(lastURI, "expected_dispatch_mode=live") {
		t.Fatalf("job batch req = %s %s idem=%q", lastMethod, lastURI, lastIdem)
	}

	// job retry-subgraph without body + dry-run
	if err := runner.JobRetrySubgraph(context.Background(), []string{jobID, "--dry-run", "--expected-dispatch-mode", "canary", "--idempotency-key", "rs-1"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("job retry-subgraph: %v", err)
	}
	if lastMethod != http.MethodPost || lastIdem != "rs-1" || !strings.Contains(lastURI, "/retry-subgraph?") || !strings.Contains(lastURI, "dry_run=true") || !strings.Contains(lastURI, "expected_dispatch_mode=canary") {
		t.Fatalf("job retry-subgraph req = %s %s idem=%q", lastMethod, lastURI, lastIdem)
	}

	// job retry-subgraph with override file
	if err := runner.JobRetrySubgraph(context.Background(), []string{jobID, "-f", "-"}, strings.NewReader(`{"priority":10}`), &stdout, &stderr); err != nil {
		t.Fatalf("job retry-subgraph with body: %v", err)
	}
}
