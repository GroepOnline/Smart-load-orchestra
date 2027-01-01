package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEventsFollowLastEventIDEOFFlushAndNonStickyIDs(t *testing.T) {
	isolateEnv(t)

	ev1 := makeTestEvent("evt_eof_1", "2026-12-22T12:00:00Z", "job.queued", 1, "job_S")
	ev2 := makeTestEvent("", "2026-12-22T12:00:01Z", "job.queued", 1, "job_S")
	raw1, _ := json.Marshal(ev1)
	raw2, _ := json.Marshal(ev2)

	var (
		mu         sync.Mutex
		cursors    []string
		lastIDs    []string
		attemptNum int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != telemetryEventsStreamPath {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		attemptNum++
		cur := attemptNum
		cursors = append(cursors, r.URL.Query().Get("cursor"))
		lastIDs = append(lastIDs, r.Header.Get("Last-Event-ID"))
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if cur == 1 {
			// Trailing frame at EOF without a final blank line must be flushed.
			_, _ = fmt.Fprintf(w, "retry: 5\n\nid: evt_eof_1\nevent: job.queued\ndata: %s", raw1)
			return
		}
		// Second frame omits id: and has empty JSON id; must NOT inherit evt_eof_1.
		_, _ = fmt.Fprintf(w, "event: job.queued\ndata: %s\n\n", raw2)
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := followEvents(ctx, eventsRequest{
		endpoint:   srv.URL,
		follow:     true,
		asJSON:     true,
		hasLimit:   true,
		limit:      2,
		retryDelay: 5 * time.Millisecond,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("followEvents failed: %v (stderr=%s)", err, stderr.String())
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d NDJSON lines, want 2:\n%s", len(lines), stdout.String())
	}
	var got1, got2 telemetryEvent
	if err := json.Unmarshal([]byte(lines[0]), &got1); err != nil {
		t.Fatalf("unmarshal line 1: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &got2); err != nil {
		t.Fatalf("unmarshal line 2: %v", err)
	}
	if got1.ID != "evt_eof_1" {
		t.Fatalf("first event ID = %q, want evt_eof_1", got1.ID)
	}
	if got2.ID != "" {
		t.Fatalf("second event ID = %q, want empty (must not leak previous frame id)", got2.ID)
	}

	mu.Lock()
	gotCursors := append([]string(nil), cursors...)
	gotLastIDs := append([]string(nil), lastIDs...)
	mu.Unlock()
	if len(gotCursors) != 2 || gotCursors[0] != "" || gotCursors[1] != "evt_eof_1" {
		t.Fatalf("cursors = %v, want [\"\" \"evt_eof_1\"]", gotCursors)
	}
	if len(gotLastIDs) != 2 || gotLastIDs[0] != "" || gotLastIDs[1] != "evt_eof_1" {
		t.Fatalf("Last-Event-ID = %v, want [\"\" \"evt_eof_1\"]", gotLastIDs)
	}
	if !strings.Contains(stderr.String(), "cursor=evt_eof_1") {
		t.Fatalf("stderr missing reconnect notice with cursor=evt_eof_1: %q", stderr.String())
	}
}

func TestEventsFollowRejectsNonSSEContentType(t *testing.T) {
	isolateEnv(t)

	for _, tc := range []struct {
		name        string
		contentType string
		body        string
	}{
		{name: "html_proxy_page", contentType: "text/html; charset=utf-8", body: "<html><body>bad gateway</body></html>"},
		{name: "json_response", contentType: "application/json", body: `{"items":[]}`},
		{name: "missing_content_type", contentType: "", body: "plain text"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				}
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			var stdout, stderr bytes.Buffer
			err := followEvents(context.Background(), eventsRequest{
				endpoint:   srv.URL,
				follow:     true,
				retryDelay: 5 * time.Millisecond,
			}, &stdout, &stderr)
			if err == nil {
				t.Fatal("followEvents succeeded on non-SSE Content-Type, want error")
			}
			if !strings.Contains(err.Error(), "text/event-stream") {
				t.Fatalf("err = %v, want clear text/event-stream Content-Type error", err)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("calls = %d, want 1 (fail fast without retrying)", got)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

type cancelOnWriteWriter struct {
	buf    bytes.Buffer
	cancel context.CancelFunc
}

func (w *cancelOnWriteWriter) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	w.cancel()
	return n, err
}

func TestEventsFollowRetryBoundsAndOverflow(t *testing.T) {
	isolateEnv(t)

	cases := []struct {
		name string
		line string
		want time.Duration
	}{
		{name: "valid_within_cap", line: "retry: 250", want: 250 * time.Millisecond},
		{name: "exact_cap", line: "retry: 5000", want: maxFollowBackoff},
		{name: "above_cap", line: "retry: 60000", want: maxFollowBackoff},
		{name: "int64_max_no_overflow", line: "retry: 9223372036854775807", want: defaultEventsRetryDelay},
		{name: "zero_ignored", line: "retry: 0", want: defaultEventsRetryDelay},
		{name: "negative_ignored", line: "retry: -50", want: defaultEventsRetryDelay},
		{name: "non_numeric_ignored", line: "retry: abc", want: defaultEventsRetryDelay},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, tc.line+"\n\n")
			}))
			defer srv.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			var stdout bytes.Buffer
			stderr := &cancelOnWriteWriter{cancel: cancel}
			err := followEvents(ctx, eventsRequest{
				endpoint: srv.URL,
				follow:   true,
			}, &stdout, stderr)
			if err != nil {
				t.Fatalf("followEvents failed: %v (stderr=%q)", err, stderr.buf.String())
			}
			wantNotice := fmt.Sprintf("reconnecting (1/%d) in %s ", maxFollowRetries, tc.want)
			if !strings.Contains(stderr.buf.String(), wantNotice) {
				t.Fatalf("stderr = %q, want substring %q", stderr.buf.String(), wantNotice)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("calls = %d, want 1", got)
			}
		})
	}
}

func TestEventsFollowClearsResumeCursorOnEmptySSEID(t *testing.T) {
	isolateEnv(t)

	ev1 := makeTestEvent("evt_1", "2026-12-22T12:00:00Z", "job.queued", 1, "job_S")
	ev2 := makeTestEvent("", "2026-12-22T12:00:01Z", "job.queued", 1, "job_S")
	raw1, _ := json.Marshal(ev1)
	raw2, _ := json.Marshal(ev2)

	var (
		mu         sync.Mutex
		cursors    []string
		lastIDs    []string
		attemptNum int
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attemptNum++
		cur := attemptNum
		cursors = append(cursors, r.URL.Query().Get("cursor"))
		lastIDs = append(lastIDs, r.Header.Get("Last-Event-ID"))
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if cur == 1 {
			_, _ = fmt.Fprintf(w, "id: evt_1\nevent: job.queued\ndata: %s\n\nid:\n\n", raw1)
			return
		}
		_, _ = fmt.Fprintf(w, "event: job.queued\ndata: %s\n\n", raw2)
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := followEvents(ctx, eventsRequest{
		endpoint:   srv.URL,
		follow:     true,
		asJSON:     true,
		hasLimit:   true,
		limit:      2,
		retryDelay: 5 * time.Millisecond,
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("followEvents failed: %v (stderr=%s)", err, stderr.String())
	}

	mu.Lock()
	gotCursors := append([]string(nil), cursors...)
	gotLastIDs := append([]string(nil), lastIDs...)
	mu.Unlock()
	if len(gotCursors) != 2 || gotCursors[0] != "" || gotCursors[1] != "" {
		t.Fatalf("cursors = %v, want [\"\" \"\"] after empty id reset", gotCursors)
	}
	if len(gotLastIDs) != 2 || gotLastIDs[0] != "" || gotLastIDs[1] != "" {
		t.Fatalf("Last-Event-ID = %v, want [\"\" \"\"] after empty id reset", gotLastIDs)
	}
}
