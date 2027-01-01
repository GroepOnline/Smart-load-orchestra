package cliapp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestEventTriggerCLIWorkflow(t *testing.T) {
	isolateEnv(t)
	var (
		mu       sync.Mutex
		requests []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI()+" "+string(body))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/event-triggers":
			_, _ = io.WriteString(w, `{"items":[{"id":"trg_01ARZ3NDEKTSV4RRFFQ69G5FAV","name":"on-alert","tenant_id":"tenant-a","event_source":"webhook","enabled":true,"event_types":["spoor.alert.*"],"revision":2}]}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/event-triggers/trg_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			_, _ = io.WriteString(w, `{"id":"trg_01ARZ3NDEKTSV4RRFFQ69G5FAV","name":"on-alert","tenant_id":"tenant-a","event_source":"webhook","enabled":true,"event_types":["spoor.alert.*"],"revision":2}`)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/event-triggers":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"trg_01ARZ3NDEKTSV4RRFFQ69G5FAV","revision":1}`)
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/event-triggers/trg_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			_, _ = io.WriteString(w, `{"id":"trg_01ARZ3NDEKTSV4RRFFQ69G5FAV","revision":3}`)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/control/event-triggers/trg_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/event-triggers/evaluate":
			_, _ = io.WriteString(w, `{"event_id":"evt_1","provenance":"webhook","tenant_id":"tenant-a","event_type":"spoor.alert.fired","evaluated_count":1,"matched_count":1,"skipped_count":0,"decisions":[{"trigger_id":"trg_01ARZ3NDEKTSV4RRFFQ69G5FAV","trigger_name":"on-alert","event_source":"webhook","enabled":true,"matched":true,"candidate":{"kind":"job","idempotency_key":"trg:trg_1:evt_1","pool_id":"pool_1"}}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	// list --table
	out, _, err := runCLI(t, []string{"event-trigger", "list", "--table", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("list --table: %v", err)
	}
	if !strings.Contains(out, "EVENT_TYPES") || !strings.Contains(out, "on-alert") || !strings.Contains(out, "rev-2") {
		t.Fatalf("unexpected list table output:\n%s", out)
	}

	// get
	out, _, err = runCLI(t, []string{"event-trigger", "get", "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err != nil || !strings.Contains(out, "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV") {
		t.Fatalf("get: err=%v out=%q", err, out)
	}

	// create
	out, _, err = runCLI(t, []string{"event-trigger", "create", "--file", "-", "--endpoint", server.URL}, `{"tenant_id":"tenant-a","event_source":"webhook","event_types":["spoor.alert.*"]}`)
	if err != nil || !strings.Contains(out, `"revision":1`) {
		t.Fatalf("create: err=%v out=%q", err, out)
	}

	// update (auto-fetches ETag)
	out, _, err = runCLI(t, []string{"event-trigger", "update", "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--file", "-", "--endpoint", server.URL}, `{"tenant_id":"tenant-a","event_source":"webhook","event_types":["spoor.alert.*"]}`)
	if err != nil || !strings.Contains(out, `"revision":3`) {
		t.Fatalf("update: err=%v out=%q", err, out)
	}

	// delete --dry-run and --yes
	out, _, err = runCLI(t, []string{"event-trigger", "delete", "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--dry-run", "--endpoint", server.URL}, "")
	if err != nil || !strings.Contains(out, "would delete event-trigger") {
		t.Fatalf("delete --dry-run: err=%v out=%q", err, out)
	}
	out, _, err = runCLI(t, []string{"event-trigger", "delete", "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--yes", "--endpoint", server.URL}, "")
	if err != nil || !strings.Contains(out, "deleted trg_01ARZ3NDEKTSV4RRFFQ69G5FAV") {
		t.Fatalf("delete --yes: err=%v out=%q", err, out)
	}

	// evaluate with flags + --table
	out, _, err = runCLI(t, []string{
		"event-trigger", "evaluate",
		"--provenance", "webhook",
		"--tenant-id", "tenant-a",
		"--event-type", "spoor.alert.fired",
		"--label-kv", "env=prod",
		"--table",
		"--endpoint", server.URL,
	}, "")
	if err != nil {
		t.Fatalf("evaluate --table: %v", err)
	}
	if !strings.Contains(out, "SKIP_REASON") || !strings.Contains(out, "job(pool_1)") {
		t.Fatalf("unexpected evaluate table:\n%s", out)
	}
}

func TestEventTriggerCLIHelpAndValidation(t *testing.T) {
	isolateEnv(t)
	out, _, err := runCLI(t, []string{"event-trigger", "--help"}, "")
	if err != nil || !strings.Contains(out, "chef-cli event-trigger evaluate") {
		t.Fatalf("help: err=%v out=%q", err, out)
	}
	if _, _, err := runCLI(t, []string{"event-trigger", "evaluate", "--provenance", "bogus", "--tenant-id", "t", "--event-type", "x"}, ""); err == nil {
		t.Fatal("expected error for invalid provenance")
	}
	if _, _, err := runCLI(t, []string{"event-trigger", "delete", "trg_01ARZ3NDEKTSV4RRFFQ69G5FAV"}, ""); err == nil {
		t.Fatal("expected error when neither --yes nor --dry-run is set")
	}
}
