package controlcmd

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestControlCmdValidationAndErrorPaths(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/event-triggers/trg_rev":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"trg_rev","revision":5}`))
		case "/v1/control/webhooks/out/sub_rev":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"sub_rev","revision":6}`))
		case "/v1/control/schedules/sch_rev":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"sch_rev","revision":7}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"title":"Internal Error","status":500}`))
		}
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer

	// Help and usage paths
	for _, args := range [][]string{{"--help"}, {"list", "--help"}, {"get", "--help"}, {"create", "--help"}, {"update", "--help"}, {"delete", "--help"}} {
		if err := runner.EventTriggerCommand()(context.Background(), args, nil, &stdout, &stderr); err != nil {
			t.Fatalf("event-trigger %v: %v", args, err)
		}
	}
	for _, args := range [][]string{{"--help"}, {"list", "--help"}, {"get", "--help"}, {"create", "--help"}, {"update", "--help"}, {"delete", "--help"}, {"test", "--help"}} {
		if err := runner.WebhookCommand()(context.Background(), args, nil, &stdout, &stderr); err != nil {
			t.Fatalf("webhook %v: %v", args, err)
		}
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule update --help: %v", err)
	}
	if err := runner.JobBatch(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("job batch --help: %v", err)
	}
	if err := runner.JobRetrySubgraph(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("job retry-subgraph --help: %v", err)
	}

	// Missing / unknown subcommands & arg validation
	etErrCases := [][]string{
		{},
		{"nope"},
		{"list", "extra"},
		{"list", "--cursor", "  "},
		{"get"},
		{"get", "../bad"},
		{"create", "extra"},
		{"create"},
		{"create", "-f", "-", "--idempotency-key", " "},
		{"update"},
		{"update", "../bad", "-f", "-"},
		{"update", "trg_1"},
		{"delete"},
		{"delete", "../bad", "--yes"},
		{"delete", "trg_rev", "--dry-run", "--if-match", "rev-99"},
		{"delete", "trg_rev", "--dry-run", "--if-match", "bad-etag"},
	}
	for _, args := range etErrCases {
		if err := runner.EventTriggerCommand()(context.Background(), args, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
			t.Errorf("event-trigger %v: expected error", args)
		}
	}

	whErrCases := [][]string{
		{},
		{"nope"},
		{"--endpoint", srv.URL},
		{"list", "extra"},
		{"list", "--cursor", " "},
		{"get"},
		{"get", "../bad"},
		{"create", "extra"},
		{"create"},
		{"update"},
		{"update", "sub_1"},
		{"delete"},
		{"delete", "sub_1"},
		{"delete", "sub_rev", "--dry-run", "--if-match", "rev-99"},
		{"delete", "sub_rev", "--dry-run", "--if-match", "bad"},
		{"test"},
		{"test", "../bad"},
		{"test", "sub_1", "--idempotency-key", " "},
	}
	for _, args := range whErrCases {
		if err := runner.WebhookCommand()(context.Background(), args, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
			t.Errorf("webhook %v: expected error", args)
		}
	}

	// ScheduleUpdate & JobDAG validation errors
	if err := runner.ScheduleUpdate(context.Background(), []string{}, nil, &stdout, &stderr); err == nil {
		t.Error("schedule update missing id: expected error")
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"sch_1"}, nil, &stdout, &stderr); err == nil {
		t.Error("schedule update missing --file: expected error")
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"sch_rev", "-f", "-", "--if-match", "bad"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Error("schedule update bad --if-match: expected error")
	}
	if err := runner.JobBatch(context.Background(), []string{"extra"}, nil, &stdout, &stderr); err == nil {
		t.Error("job batch positional arg: expected error")
	}
	if err := runner.JobBatch(context.Background(), []string{"-f", "-", "--expected-dispatch-mode", "bogus"}, strings.NewReader(`{"items":[{}]}`), &stdout, &stderr); err == nil {
		t.Error("job batch invalid dispatch mode: expected error")
	}
	if err := runner.JobRetrySubgraph(context.Background(), []string{}, nil, &stdout, &stderr); err == nil {
		t.Error("job retry-subgraph missing id: expected error")
	}
	if err := runner.JobRetrySubgraph(context.Background(), []string{"job_1", "--expected-dispatch-mode", "bogus"}, nil, &stdout, &stderr); err == nil {
		t.Error("job retry-subgraph invalid dispatch mode: expected error")
	}
}

func TestControlCmdServerErrorsAndHelpers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"title":"Unavailable","status":503}`))
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer

	// 503 should include replay hint on generated key
	err := runner.EventTriggerCommand()(context.Background(), []string{"create", "-f", "-"}, strings.NewReader(`{"event_source":"webhook"}`), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("event-trigger create 503 err = %v, want replay hint", err)
	}
	err = runner.WebhookCommand()(context.Background(), []string{"create", "-f", "-"}, strings.NewReader(`{"endpoint":"https://example.test"}`), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("webhook create 503 err = %v, want replay hint", err)
	}
	err = runner.JobBatch(context.Background(), []string{"-f", "-"}, strings.NewReader(`{"items":[{}]}`), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("job batch 503 err = %v, want replay hint", err)
	}
	err = runner.JobRetrySubgraph(context.Background(), []string{"job_1"}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("job retry-subgraph 503 err = %v, want replay hint", err)
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("event-trigger list 503: expected error")
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"get", "trg_1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("event-trigger get 503: expected error")
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"update", "trg_1", "-f", "-", "--if-match", "rev-1"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Fatal("event-trigger update 503: expected error")
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"delete", "trg_1", "--yes", "--if-match", "rev-1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("event-trigger delete 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("webhook list 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"get", "sub_1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("webhook get 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"update", "sub_1", "-f", "-", "--if-match", "rev-1"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Fatal("webhook update 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"delete", "sub_1", "--yes", "--if-match", "rev-1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("webhook delete 503: expected error")
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"sch_1", "-f", "-", "--if-match", "rev-1"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Fatal("schedule update 503: expected error")
	}

	// File reading errors (missing file, invalid JSON)
	badFile := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badFile, []byte(`{not-json`), 0o600); err != nil {
		t.Fatalf("write bad.json: %v", err)
	}
	if _, err := readJSONPayload(badFile, "test", nil); err == nil || !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("readJSONPayload invalid json = %v", err)
	}
	if _, err := readJSONPayload(filepath.Join(t.TempDir(), "missing.json"), "test", nil); err == nil {
		t.Fatal("readJSONPayload missing file: expected error")
	}
	if err := withCommittedWriteKeyHint(errors.New("write failed"), "k-1", true, false); err == nil || !strings.Contains(err.Error(), "k-1") {
		t.Fatalf("withCommittedWriteKeyHint = %v", err)
	}
}
