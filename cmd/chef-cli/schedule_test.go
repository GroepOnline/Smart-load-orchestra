package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

	// delete with --yes
	stdout.Reset()
	if err := run([]string{"schedule", "delete", schedID, "--if-match", "rev-4", "--yes", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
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

func TestScheduleMutationReplayHints(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	const schedID = "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	createPayload := `{"id":"` + schedID + `","cron_expression":"*/5 * * * *","timezone":"UTC"}`

	type opCase struct {
		name      string
		args      func(ep string) []string
		stdin     string
		keyPrefix string
	}
	cases := []opCase{
		{
			name:      "create",
			args:      func(ep string) []string { return []string{"schedule", "create", "--file", "-", "--endpoint", ep} },
			stdin:     createPayload,
			keyPrefix: "cli-schedule-create-",
		},
		{
			name: "pause",
			args: func(ep string) []string {
				return []string{"schedule", "pause", schedID, "--if-match", "rev-2", "--endpoint", ep}
			},
			keyPrefix: "cli-schedule-pause-",
		},
		{
			name: "resume",
			args: func(ep string) []string {
				return []string{"schedule", "resume", schedID, "--if-match", "rev-2", "--endpoint", ep}
			},
			keyPrefix: "cli-schedule-resume-",
		},
		{
			name: "trigger",
			args: func(ep string) []string {
				return []string{"schedule", "trigger", schedID, "--if-match", "rev-2", "--endpoint", ep}
			},
			keyPrefix: "cli-schedule-trigger-",
		},
		{
			name: "backfill",
			args: func(ep string) []string {
				return []string{
					"schedule", "backfill", schedID,
					"--start", "2026-06-01T00:00:00Z",
					"--end", "2026-06-01T00:10:00Z",
					"--if-match", "rev-2",
					"--endpoint", ep,
				}
			},
			keyPrefix: "cli-schedule-backfill-",
		},
	}

	var (
		mu         sync.Mutex
		statusCode int
		lastKey    string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		code := statusCode
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"id":"` + schedID + `"}`))
	}))
	defer srv.Close()

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// 503 with generated key surfaces replay hint.
			mu.Lock()
			statusCode = http.StatusServiceUnavailable
			mu.Unlock()
			var stdout, stderr bytes.Buffer
			err := run(tc.args(srv.URL), strings.NewReader(tc.stdin), &stdout, &stderr)
			mu.Lock()
			gotKey := lastKey
			mu.Unlock()
			wantHint := "retry safely with --idempotency-key " + gotKey
			if err == nil || !strings.Contains(err.Error(), "503") || !strings.Contains(err.Error(), wantHint) {
				t.Fatalf("503 err = %v; want 503 with %q", err, wantHint)
			}

			// 503 with --dry-run omits replay hint.
			stdout.Reset()
			stderr.Reset()
			err = run(append(tc.args(srv.URL), "--dry-run"), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "503") || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("dry-run 503 err = %v; want 503 without replay hint", err)
			}

			// 503 with explicit --idempotency-key omits replay hint.
			stdout.Reset()
			stderr.Reset()
			err = run(append(tc.args(srv.URL), "--idempotency-key", "explicit-k1"), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "503") || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("explicit-key 503 err = %v; want 503 without replay hint", err)
			}

			// Transport failure with generated key surfaces replay hint.
			stdout.Reset()
			stderr.Reset()
			err = run(tc.args(closedURL), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "retry safely with --idempotency-key "+tc.keyPrefix) {
				t.Fatalf("transport err = %v; want replay hint with prefix %q", err, tc.keyPrefix)
			}

			// Transport failure with explicit key omits replay hint.
			stdout.Reset()
			stderr.Reset()
			err = run(append(tc.args(closedURL), "--idempotency-key", "explicit-k2"), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("explicit-key transport err = %v; want error without replay hint", err)
			}

			// Stdout write failure on 200 with generated key surfaces replay hint.
			mu.Lock()
			statusCode = http.StatusOK
			mu.Unlock()
			errWrite := errors.New("stdout broken pipe")
			stderr.Reset()
			err = run(tc.args(srv.URL), strings.NewReader(tc.stdin), failingWriter{err: errWrite}, &stderr)
			mu.Lock()
			gotKey = lastKey
			mu.Unlock()
			wantHint = "retry safely with --idempotency-key " + gotKey
			if !errors.Is(err, errWrite) || !strings.Contains(err.Error(), wantHint) {
				t.Fatalf("stdout write err = %v; want wrapped %v with %q", err, errWrite, wantHint)
			}

			// Stdout write failure with --dry-run omits replay hint.
			stderr.Reset()
			err = run(append(tc.args(srv.URL), "--dry-run"), strings.NewReader(tc.stdin), failingWriter{err: errWrite}, &stderr)
			if !errors.Is(err, errWrite) || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("dry-run stdout write err = %v; want wrapped %v without replay hint", err, errWrite)
			}
		})
	}
}

func TestScheduleDeleteConfirmationAndDryRun(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	const schedID = "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"

	var (
		mu          sync.Mutex
		deleteCalls int
		lastIfMatch string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/schedules/"+schedID:
			w.Header().Set("ETag", `"rev-2"`)
			_, _ = w.Write([]byte(`{"id":"` + schedID + `","revision":2,"cron_expression":"*/5 * * * *","timezone":"UTC","paused":false,"overlap_policy":"SKIP"}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/control/schedules/"+schedID:
			mu.Lock()
			deleteCalls++
			lastIfMatch = r.Header.Get("If-Match")
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	getDeleteCalls := func() int {
		mu.Lock()
		defer mu.Unlock()
		return deleteCalls
	}

	// --dry-run fetches schedule and prints preview without sending DELETE.
	var stdout, stderr bytes.Buffer
	if err := run([]string{"schedule", "delete", schedID, "--dry-run", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule delete --dry-run: %v", err)
	}
	if getDeleteCalls() != 0 {
		t.Fatalf("expected 0 DELETE calls on --dry-run, got %d", getDeleteCalls())
	}
	for _, want := range []string{schedID, `"rev-2"`, "*/5 * * * *", "UTC", "SKIP"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("dry-run stdout missing %q:\n%s", want, stdout.String())
		}
	}

	// Leading --dry-run flag before subcommand also works.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"schedule", "--dry-run", "delete", schedID, "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule --dry-run delete: %v", err)
	}
	if getDeleteCalls() != 0 {
		t.Fatalf("expected 0 DELETE calls on leading --dry-run, got %d", getDeleteCalls())
	}

	// Non-interactive EOF without --yes rejects with guidance.
	stdout.Reset()
	stderr.Reset()
	err := run([]string{"schedule", "delete", schedID, "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--yes") || !strings.Contains(err.Error(), "--dry-run") {
		t.Fatalf("EOF err = %v; want guidance mentioning --yes and --dry-run", err)
	}
	if getDeleteCalls() != 0 {
		t.Fatalf("expected 0 DELETE calls on EOF, got %d", getDeleteCalls())
	}

	// Interactive "n" aborts without sending DELETE.
	stdout.Reset()
	stderr.Reset()
	err = run([]string{"schedule", "delete", schedID, "--endpoint", srv.URL}, strings.NewReader("n\n"), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("interactive n err = %v; want aborted error", err)
	}
	if !strings.Contains(stderr.String(), "Delete schedule "+schedID) {
		t.Fatalf("expected prompt on stderr, got %q", stderr.String())
	}
	if getDeleteCalls() != 0 {
		t.Fatalf("expected 0 DELETE calls on interactive n, got %d", getDeleteCalls())
	}

	// Interactive "y" confirms and sends DELETE.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"schedule", "delete", schedID, "--endpoint", srv.URL}, strings.NewReader("y\n"), &stdout, &stderr); err != nil {
		t.Fatalf("interactive y delete: %v", err)
	}
	if getDeleteCalls() != 1 || lastIfMatch != `"rev-2"` {
		t.Fatalf("after interactive y: deleteCalls=%d ifMatch=%q", getDeleteCalls(), lastIfMatch)
	}

	// --yes deletes non-interactively without prompting.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"schedule", "--yes", "delete", schedID, "--if-match", "rev-5", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("--yes delete: %v", err)
	}
	if getDeleteCalls() != 2 || lastIfMatch != `"rev-5"` {
		t.Fatalf("after --yes: deleteCalls=%d ifMatch=%q", getDeleteCalls(), lastIfMatch)
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected no stderr prompt with --yes, got %q", stderr.String())
	}

	// Help output documents --yes and --dry-run on schedule delete.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"schedule", "--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule --help: %v", err)
	}
	if !strings.Contains(stdout.String(), "schedule delete <scheduleId> [--if-match <rev>] [--yes] [--dry-run]") {
		t.Fatalf("schedule --help missing --yes/--dry-run on delete:\n%s", stdout.String())
	}
}

func TestScheduleCreateOversizedStdin(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	oversized := bytes.NewReader(bytes.Repeat([]byte("{"), maxResponseBytes+1))
	var stdout, stderr bytes.Buffer
	err := run([]string{"schedule", "create", "--file", "-", "--endpoint", "http://127.0.0.1:1"}, oversized, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected size-limit error for oversized stdin, got nil")
	}
	if !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("oversized stdin err = %v; want size-limit error", err)
	}
	if strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("oversized stdin reported invalid JSON instead of size limit: %v", err)
	}
}

func TestDoMutatingRequestNon2xxBodyReadFailurePreservesStatus(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	oversized := bytes.Repeat([]byte("x"), maxResponseBytes+1)
	var (
		mu         sync.Mutex
		statusCode int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		code := statusCode
		mu.Unlock()
		w.WriteHeader(code)
		_, _ = w.Write(oversized)
	}))
	defer srv.Close()

	// Retryable 503 with unreadable/oversized body preserves 503 status and replay hint.
	mu.Lock()
	statusCode = http.StatusServiceUnavailable
	mu.Unlock()
	var stdout bytes.Buffer
	err := doMutatingRequest(t.Context(), mutatingRequest{
		method:         http.MethodPost,
		rawURL:         srv.URL + "/v1/control/schedules",
		apiPath:        "/v1/control/schedules",
		payload:        []byte(`{}`),
		headers:        http.Header{"Idempotency-Key": {"cli-gen-503"}},
		idempotencyKey: "cli-gen-503",
		generatedKey:   true,
	}, &stdout)
	var statusErr *httpStatusError
	if !errors.As(err, &statusErr) || statusErr.statusCode != http.StatusServiceUnavailable {
		t.Fatalf("503 body-read failure err = %v; want *httpStatusError with 503", err)
	}
	if !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-gen-503") {
		t.Fatalf("503 body-read failure err = %v; want replay hint", err)
	}

	// Non-retryable 400 with unreadable/oversized body preserves 400 status and omits replay hint.
	mu.Lock()
	statusCode = http.StatusBadRequest
	mu.Unlock()
	err = doMutatingRequest(t.Context(), mutatingRequest{
		method:         http.MethodPost,
		rawURL:         srv.URL + "/v1/control/schedules",
		apiPath:        "/v1/control/schedules",
		payload:        []byte(`{}`),
		headers:        http.Header{"Idempotency-Key": {"cli-gen-400"}},
		idempotencyKey: "cli-gen-400",
		generatedKey:   true,
	}, &stdout)
	statusErr = nil
	if !errors.As(err, &statusErr) || statusErr.statusCode != http.StatusBadRequest {
		t.Fatalf("400 body-read failure err = %v; want *httpStatusError with 400", err)
	}
	if strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("400 body-read failure err = %v; want no replay hint for non-retryable status", err)
	}
}
