package cliapp

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

	// delete
	stdout.Reset()
	if err := run([]string{"schedule", "delete", schedID, "--yes", "--if-match", "rev-4", "--endpoint", srv.URL}, nil, &stdout, &stderr); err != nil {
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

func TestScheduleReplayHintsOnErrorsAndStdoutWriteFailure(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	const schedID = "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const createJSON = `{"id":"` + schedID + `","cron_expression":"*/5 * * * *","timezone":"UTC"}`

	var (
		mu         sync.Mutex
		postStatus int
		lastKey    string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"id":"`+schedID+`","revision":2}`)
			return
		}
		mu.Lock()
		code := postStatus
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.WriteHeader(code)
		if code >= 200 && code < 300 {
			_, _ = io.WriteString(w, `{"id":"`+schedID+`","revision":3}`)
			return
		}
		_, _ = io.WriteString(w, `{"title":"Error","detail":"injected"}`)
	}))
	defer srv.Close()

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()

	cmds := []struct {
		name  string
		args  func(ep string) []string
		stdin string
	}{
		{"create", func(ep string) []string { return []string{"schedule", "create", "--file", "-", "--endpoint", ep} }, createJSON},
		{"pause", func(ep string) []string {
			return []string{"schedule", "pause", schedID, "--if-match", "rev-2", "--endpoint", ep}
		}, ""},
		{"resume", func(ep string) []string {
			return []string{"schedule", "resume", schedID, "--if-match", "rev-2", "--endpoint", ep}
		}, ""},
		{"trigger", func(ep string) []string {
			return []string{"schedule", "trigger", schedID, "--if-match", "rev-2", "--endpoint", ep}
		}, ""},
		{"backfill", func(ep string) []string {
			return []string{"schedule", "backfill", schedID, "--start", "2026-06-01T00:00:00Z", "--end", "2026-06-01T00:10:00Z", "--if-match", "rev-2", "--endpoint", ep}
		}, ""},
	}

	for _, tc := range cmds {
		t.Run(tc.name+"/500-generated-key", func(t *testing.T) {
			mu.Lock()
			postStatus = http.StatusInternalServerError
			mu.Unlock()
			var stdout, stderr bytes.Buffer
			err := run(tc.args(srv.URL), strings.NewReader(tc.stdin), &stdout, &stderr)
			mu.Lock()
			key := lastKey
			mu.Unlock()
			wantHint := "retry safely with --idempotency-key " + key
			if err == nil || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), wantHint) {
				t.Fatalf("got err=%v, want 500 with %q", err, wantHint)
			}
		})

		t.Run(tc.name+"/500-dry-run-no-hint", func(t *testing.T) {
			mu.Lock()
			postStatus = http.StatusInternalServerError
			mu.Unlock()
			var stdout, stderr bytes.Buffer
			err := run(append(tc.args(srv.URL), "--dry-run"), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("dry-run err=%v, want error without replay hint", err)
			}
		})

		t.Run(tc.name+"/500-explicit-key-no-hint", func(t *testing.T) {
			mu.Lock()
			postStatus = http.StatusInternalServerError
			mu.Unlock()
			var stdout, stderr bytes.Buffer
			err := run(append(tc.args(srv.URL), "--idempotency-key", "explicit-"+tc.name), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("explicit-key err=%v, want error without replay hint", err)
			}
		})

		t.Run(tc.name+"/412-non-retryable-no-hint", func(t *testing.T) {
			mu.Lock()
			postStatus = http.StatusPreconditionFailed
			mu.Unlock()
			var stdout, stderr bytes.Buffer
			err := run(tc.args(srv.URL), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "412") || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("412 err=%v, want 412 without replay hint", err)
			}
		})

		t.Run(tc.name+"/transport-generated-and-explicit", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(tc.args(closedURL), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-schedule-"+tc.name+"-") {
				t.Fatalf("transport generated err=%v, want replay hint", err)
			}
			err = run(append(tc.args(closedURL), "--idempotency-key", "explicit-tx-"+tc.name), strings.NewReader(tc.stdin), &stdout, &stderr)
			if err == nil || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("transport explicit err=%v, want error without replay hint", err)
			}
		})

		t.Run(tc.name+"/stdout-write-failure", func(t *testing.T) {
			mu.Lock()
			postStatus = http.StatusOK
			mu.Unlock()
			errWrite := errors.New("broken pipe")
			var stderr bytes.Buffer
			err := run(tc.args(srv.URL), strings.NewReader(tc.stdin), failingWriter{err: errWrite}, &stderr)
			mu.Lock()
			key := lastKey
			mu.Unlock()
			wantHint := "retry safely with --idempotency-key " + key
			if !errors.Is(err, errWrite) || !strings.Contains(err.Error(), wantHint) {
				t.Fatalf("stdout write err=%v, want wrapped %v with %q", err, errWrite, wantHint)
			}
			err = run(append(tc.args(srv.URL), "--dry-run"), strings.NewReader(tc.stdin), failingWriter{err: errWrite}, &stderr)
			if !errors.Is(err, errWrite) || strings.Contains(err.Error(), "retry safely") {
				t.Fatalf("dry-run stdout write err=%v, want wrapped %v without replay hint", err, errWrite)
			}
		})
	}
}

func TestScheduleDeleteSafetyFlags(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	const schedID = "sch_01ARZ3NDEKTSV4RRFFQ69G5FAV"

	var (
		mu      sync.Mutex
		methods []string
	)
	getMethods := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), methods...)
	}
	resetMethods := func() {
		mu.Lock()
		methods = nil
		mu.Unlock()
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		methods = append(methods, r.Method)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			_, _ = io.WriteString(w, `{"id":"`+schedID+`","revision":7}`)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	cases := []struct {
		name        string
		args        []string
		stdin       io.Reader
		wantErrSubs []string
		wantMethods []string
		wantOutSubs []string
	}{
		{
			name:        "no-flags-nil-stdin-fails-fast",
			args:        []string{"schedule", "delete", schedID, "--endpoint", srv.URL},
			wantErrSubs: []string{"schedule delete requires --yes or --dry-run"},
		},
		{
			name:        "no-flags-eof-stdin-fails-fast",
			args:        []string{"schedule", "delete", schedID, "--endpoint", srv.URL},
			stdin:       strings.NewReader(""),
			wantErrSubs: []string{"schedule delete requires --yes or --dry-run"},
		},
		{
			name:        "dry-run-previews-via-get",
			args:        []string{"schedule", "delete", schedID, "--dry-run", "--endpoint", srv.URL},
			wantMethods: []string{http.MethodGet},
			wantOutSubs: []string{schedID, `"rev-7"`},
		},
		{
			name:        "leading-dry-run-previews-via-get",
			args:        []string{"schedule", "--dry-run", "delete", schedID, "--endpoint", srv.URL},
			wantMethods: []string{http.MethodGet},
			wantOutSubs: []string{schedID, `"rev-7"`},
		},
		{
			name:        "dry-run-matching-if-match",
			args:        []string{"schedule", "delete", schedID, "--dry-run", "--if-match", "rev-7", "--endpoint", srv.URL},
			wantMethods: []string{http.MethodGet},
			wantOutSubs: []string{schedID, `"rev-7"`},
		},
		{
			name:        "dry-run-stale-if-match-fails",
			args:        []string{"schedule", "delete", schedID, "--dry-run", "--if-match", "rev-2", "--endpoint", srv.URL},
			wantErrSubs: []string{"revision mismatch", `"rev-7"`, `"rev-2"`},
			wantMethods: []string{http.MethodGet},
		},
		{
			name:        "yes-sends-delete",
			args:        []string{"schedule", "delete", schedID, "--yes", "--if-match", "rev-7", "--endpoint", srv.URL},
			wantMethods: []string{http.MethodDelete},
			wantOutSubs: []string{"deleted " + schedID},
		},
		{
			name:        "leading-yes-sends-delete",
			args:        []string{"schedule", "--yes", "delete", schedID, "--if-match", "rev-7", "--endpoint", srv.URL},
			wantMethods: []string{http.MethodDelete},
			wantOutSubs: []string{"deleted " + schedID},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetMethods()
			var stdout, stderr bytes.Buffer
			err := run(tc.args, tc.stdin, &stdout, &stderr)
			if len(tc.wantErrSubs) > 0 {
				if err == nil {
					t.Fatalf("got nil error, want substrings %v", tc.wantErrSubs)
				}
				for _, sub := range tc.wantErrSubs {
					if !strings.Contains(err.Error(), sub) {
						t.Fatalf("err=%q, want substring %q", err.Error(), sub)
					}
				}
			} else if err != nil {
				t.Fatalf("unexpected err=%v (stderr=%s)", err, stderr.String())
			}
			gotMethods := getMethods()
			if len(gotMethods) != len(tc.wantMethods) {
				t.Fatalf("methods=%v, want %v", gotMethods, tc.wantMethods)
			}
			for i := range gotMethods {
				if gotMethods[i] != tc.wantMethods[i] {
					t.Fatalf("methods=%v, want %v", gotMethods, tc.wantMethods)
				}
			}
			out := stdout.String()
			for _, sub := range tc.wantOutSubs {
				if !strings.Contains(out, sub) {
					t.Fatalf("stdout=%q, want substring %q", out, sub)
				}
			}
		})
	}
}

func TestScheduleCreateOversizedPayloadReturnsSizeLimitError(t *testing.T) {
	t.Setenv(envAuthToken, "test-token")
	oversized := strings.Repeat("a", maxResponseBytes+1)
	oversizedFile := filepath.Join(t.TempDir(), "oversized.json")
	if err := os.WriteFile(oversizedFile, []byte(oversized), 0o600); err != nil {
		t.Fatalf("write oversized fixture: %v", err)
	}

	for _, tc := range []struct {
		name     string
		fileFlag string
		stdin    io.Reader
	}{
		{"stdin", "-", strings.NewReader(oversized)},
		{"file", oversizedFile, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(
				[]string{"schedule", "create", "--file", tc.fileFlag, "--endpoint", "http://127.0.0.1:1"},
				tc.stdin,
				&stdout,
				&stderr,
			)
			if err == nil {
				t.Fatal("expected size-limit error, got nil")
			}
			if !strings.Contains(err.Error(), "exceeds") || strings.Contains(err.Error(), "not valid JSON") {
				t.Fatalf("oversized %s err=%v, want explicit byte-limit error instead of JSON validation error", tc.name, err)
			}
		})
	}
}
