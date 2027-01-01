package cliapp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLogsFollowUsesSSEWithReconnectResumeAndFallback(t *testing.T) {
	isolateEnv(t)

	t.Run("SSE stream resumes via Last-Event-ID and exits on terminal without polling", func(t *testing.T) {
		var (
			streamCalls atomic.Int32
			pollCalls   atomic.Int32
			lastSeenID  atomic.Value
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/telemetry/attempts/att_sse/logs" {
				pollCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if r.URL.Path != "/v1/telemetry/attempts/att_sse/logs/stream" {
				http.NotFound(w, r)
				return
			}
			call := streamCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			if call == 1 {
				_, _ = io.WriteString(w, "retry: 10\n\nid: 0\nevent: log\ndata: {\"offset\":0,\"message\":\"first\"}\n\n")
				if flusher != nil {
					flusher.Flush()
				}
				// Simulate abrupt disconnect after offset 0.
				return
			}
			lastSeenID.Store(r.Header.Get("Last-Event-ID"))
			_, _ = fmt.Fprint(w, "id: 1\nevent: log\ndata: {\"offset\":1,\"message\":\"second\"}\n\nevent: terminal\ndata: {\"state\":\"succeeded\"}\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		}))
		defer srv.Close()

		var stdout bytes.Buffer
		err := followAttemptLogs(context.Background(), logsRequest{
			endpoint:     srv.URL,
			attemptID:    "att_sse",
			follow:       true,
			pollInterval: 10 * time.Millisecond,
		}, &stdout)
		if err != nil {
			t.Fatalf("followAttemptLogs SSE failed: %v", err)
		}
		if got, want := stdout.String(), "first\nsecond\n"; got != want {
			t.Fatalf("stdout = %q, want %q", got, want)
		}
		if pollCalls.Load() != 0 {
			t.Fatalf("pollCalls = %d, want 0 when SSE succeeds", pollCalls.Load())
		}
		if got, _ := lastSeenID.Load().(string); got != "0" {
			t.Fatalf("Last-Event-ID on reconnect = %q, want %q", got, "0")
		}
	})

	for _, status := range []int{http.StatusNotFound, http.StatusNotImplemented} {
		t.Run(fmt.Sprintf("falls back to HTTP polling on %d", status), func(t *testing.T) {
			var pollCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/telemetry/attempts/att_fb/logs/stream":
					w.WriteHeader(status)
					_, _ = io.WriteString(w, `{"title":"unsupported"}`)
				case "/v1/telemetry/attempts/att_fb/logs":
					if pollCalls.Add(1) == 1 {
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, `{"items":[{"offset":0,"message":"polled-line"}]}`)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"items":[]}`)
				case "/v1/telemetry/attempts/att_fb":
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"id":"att_fb","state":"succeeded"}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			var stdout bytes.Buffer
			err := followAttemptLogs(context.Background(), logsRequest{
				endpoint:     srv.URL,
				attemptID:    "att_fb",
				follow:       true,
				pollInterval: 10 * time.Millisecond,
			}, &stdout)
			if err != nil {
				t.Fatalf("fallback on %d failed: %v", status, err)
			}
			if !strings.Contains(stdout.String(), "polled-line") || pollCalls.Load() == 0 {
				t.Fatalf("stdout=%q pollCalls=%d; want polled-line via HTTP fallback", stdout.String(), pollCalls.Load())
			}
		})
	}
}
