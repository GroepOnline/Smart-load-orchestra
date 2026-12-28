package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestScheduleCLICommands(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	const schedID = "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"

	var lastMethod, lastPath, lastIfMatch, lastIdem string
	var lastBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastMethod = r.Method
		lastPath = r.URL.RequestURI()
		lastIfMatch = r.Header.Get("If-Match")
		lastIdem = r.Header.Get("Idempotency-Key")
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		lastBody = buf.Bytes()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/schedules":
			_, _ = w.Write([]byte(`{"items":[{"id":"` + schedID + `","revision":2,"cron_expression":"*/5 * * * *","timezone":"UTC","paused":false,"overlap_policy":"SKIP","next_run_at":"2026-06-01T00:05:00Z"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/schedules/"+schedID:
			w.Header().Set("ETag", `"rev-2"`)
			_, _ = w.Write([]byte(`{"id":"` + schedID + `","revision":2,"cron_expression":"*/5 * * * *","timezone":"UTC","paused":false,"overlap_policy":"SKIP"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/schedules":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"` + schedID + `","revision":1}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/pause"):
			_, _ = w.Write([]byte(`{"id":"` + schedID + `","revision":3,"paused":true}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/resume"):
			_, _ = w.Write([]byte(`{"id":"` + schedID + `","revision":4,"paused":false}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/trigger"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"schedule_id":"` + schedID + `","outcome":"fired"}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/backfill"):
			_, _ = w.Write([]byte(`{"schedule_id":"` + schedID + `","fired_count":2,"skipped_count":0,"job_ids":["job_1","job_2"]}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/control/schedules/"+schedID:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// list --table
	var stdout, stderr bytes.Buffer
	if err := run([]string{"schedule", "list", "--table", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule list --table: %v (stderr=%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), schedID) || !strings.Contains(stdout.String(), "*/5 * * * *") {
		t.Fatalf("unexpected table output: %s", stdout.String())
	}

	// get
	stdout.Reset()
	if err := run([]string{"schedule", "get", schedID, "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule get: %v", err)
	}
	if !strings.Contains(stdout.String(), schedID) {
		t.Fatalf("unexpected get output: %s", stdout.String())
	}

	// create from stdin
	stdout.Reset()
	stdin := bytes.NewBufferString(`{"id":"` + schedID + `","cron_expression":"*/5 * * * *","timezone":"UTC"}`)
	if err := run([]string{"schedule", "create", "--file", "-", "--idempotency-key", "k-create", "--endpoint", srv.URL}, stdin, &stdout, &stderr); err != nil {
		t.Fatalf("schedule create: %v", err)
	}
	if lastMethod != http.MethodPost || lastPath != "/v1/control/schedules" || lastIdem != "k-create" {
		t.Fatalf("create request = %s %s idem=%q", lastMethod, lastPath, lastIdem)
	}

	// pause (auto-fetches ETag rev-2)
	stdout.Reset()
	if err := run([]string{"schedule", "pause", schedID, "--idempotency-key", "k-pause", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule pause: %v", err)
	}
	if lastIfMatch != `"rev-2"` || lastIdem != "k-pause" || lastPath != "/v1/control/schedules/"+schedID+"/pause" {
		t.Fatalf("pause headers/path = %q %q %q", lastIfMatch, lastIdem, lastPath)
	}

	// resume with explicit --if-match
	stdout.Reset()
	if err := run([]string{"schedule", "resume", schedID, "--if-match", "rev-3", "--idempotency-key", "k-resume", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule resume: %v", err)
	}
	if lastIfMatch != `"rev-3"` || lastPath != "/v1/control/schedules/"+schedID+"/resume" {
		t.Fatalf("resume headers/path = %q %q", lastIfMatch, lastPath)
	}

	// trigger
	stdout.Reset()
	if err := run([]string{"schedule", "trigger", schedID, "--if-match", "4", "--idempotency-key", "k-trig", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule trigger: %v", err)
	}
	if lastIfMatch != `"rev-4"` || lastPath != "/v1/control/schedules/"+schedID+"/trigger" {
		t.Fatalf("trigger headers/path = %q %q", lastIfMatch, lastPath)
	}

	// backfill
	stdout.Reset()
	if err := run([]string{"schedule", "backfill", schedID, "--start", "2026-06-01T00:00:00Z", "--end", "2026-06-01T00:10:00Z", "--overlap-policy", "ALLOW", "--if-match", "rev-4", "--idempotency-key", "k-bf", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule backfill: %v", err)
	}
	var bfReq map[string]string
	if err := json.Unmarshal(lastBody, &bfReq); err != nil {
		t.Fatalf("unmarshal backfill body: %v", err)
	}
	if bfReq["overlap_policy"] != "ALLOW" || bfReq["start_at"] != "2026-06-01T00:00:00Z" {
		t.Fatalf("backfill body = %#v", bfReq)
	}

	// delete
	stdout.Reset()
	if err := run([]string{"schedule", "delete", schedID, "--if-match", "rev-4", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule delete: %v", err)
	}
	if lastMethod != http.MethodDelete || lastIfMatch != `"rev-4"` || !strings.Contains(stdout.String(), "deleted "+schedID) {
		t.Fatalf("delete = %s %q out=%q", lastMethod, lastIfMatch, stdout.String())
	}

	// dryRunPUTPaths allows /v1/control/schedules/{id}
	if !dryRunPUTPaths.MatchString("/v1/control/schedules/" + schedID) {
		t.Fatalf("dryRunPUTPaths did not match schedule PUT path")
	}
}
