package telemetry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestFollowSSEStreamReconnectLastEventIDRetryAndEOF(t *testing.T) {
	t.Parallel()

	var (
		seenAccept []string
		seenLastID []string
		seenPaths  []string
		sleeps     []time.Duration
		notices    []int
		received   []SSEEvent
		calls      int
	)
	streams := []string{
		"retry: 40\n\nid: cur_1\nevent: job.queued\ndata: first", // no trailing blank line (EOF flush)
		"event: job.queued\ndata: second-without-id\n\n",
	}

	fallback, finalCursor, err := FollowSSEStream(context.Background(), SSEFollowOptions{
		StreamName: "event",
		RetryDelay: 10 * time.Millisecond,
		MaxRetries: 3,
		BuildPath: func(cursor string) string {
			if cursor == "" {
				return "/v1/telemetry/events/stream"
			}
			return "/v1/telemetry/events/stream?cursor=" + cursor
		},
		Open: func(_ context.Context, path string, hdr http.Header) (*http.Response, error) {
			seenPaths = append(seenPaths, path)
			seenAccept = append(seenAccept, hdr.Get("Accept"))
			seenLastID = append(seenLastID, hdr.Get("Last-Event-ID"))
			body := streams[calls]
			calls++
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream; charset=utf-8"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		},
		IsTransient: func(error) bool { return true },
		Backoff:     func(base time.Duration, attempt int) time.Duration { return base * time.Duration(attempt) },
		Sleep: func(_ context.Context, d time.Duration) bool {
			sleeps = append(sleeps, d)
			return true
		},
		OnReconnect: func(attempt, _ int, _ time.Duration, _ string, _ error) {
			notices = append(notices, attempt)
		},
		OnEvent: func(_ string, cursor string, ev SSEEvent) (SSEEventOutcome, error) {
			received = append(received, ev)
			if ev.ID != "" {
				cursor = ev.ID
			}
			return SSEEventOutcome{
				Cursor:     cursor,
				Done:       len(received) == 2,
				Progressed: true,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("FollowSSEStream err = %v, want nil", err)
	}
	if fallback {
		t.Fatal("fallback = true, want false")
	}
	if finalCursor != "cur_1" {
		t.Fatalf("finalCursor = %q, want cur_1", finalCursor)
	}
	if calls != 2 || len(received) != 2 {
		t.Fatalf("calls=%d received=%d, want 2 and 2", calls, len(received))
	}
	if seenAccept[0] != "text/event-stream" || seenAccept[1] != "text/event-stream" {
		t.Fatalf("Accept headers = %v, want text/event-stream", seenAccept)
	}
	if seenLastID[0] != "" || seenLastID[1] != "cur_1" {
		t.Fatalf("Last-Event-ID headers = %v, want [\"\" \"cur_1\"]", seenLastID)
	}
	if seenPaths[1] != "/v1/telemetry/events/stream?cursor=cur_1" {
		t.Fatalf("reconnect path = %q, want cursor=cur_1", seenPaths[1])
	}
	if string(received[0].Data) != "first" || received[0].ID != "cur_1" {
		t.Fatalf("first event = %+v, want EOF-flushed frame with id=cur_1", received[0])
	}
	if string(received[1].Data) != "second-without-id" || received[1].ID != "" {
		t.Fatalf("second event = %+v, want non-sticky empty ID", received[1])
	}
	if len(sleeps) != 1 || sleeps[0] != 40*time.Millisecond {
		t.Fatalf("sleeps = %v, want [40ms]", sleeps)
	}
	if len(notices) != 1 || notices[0] != 1 {
		t.Fatalf("notices = %v, want [1]", notices)
	}
}

func TestFollowSSEStreamRejectsNonSSEByDefaultAndSupportsFallback(t *testing.T) {
	t.Parallel()

	t.Run("default error without HandleNonSSE", func(t *testing.T) {
		var calls int
		fallback, _, err := FollowSSEStream(context.Background(), SSEFollowOptions{
			StreamName: "event",
			MaxRetries: 3,
			BuildPath:  func(string) string { return "/v1/telemetry/events/stream" },
			Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
				calls++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
					Body:       io.NopCloser(strings.NewReader("<html>proxy error</html>")),
				}, nil
			},
			IsTransient: func(error) bool { return false },
			OnEvent: func(_ string, cursor string, _ SSEEvent) (SSEEventOutcome, error) {
				return SSEEventOutcome{Cursor: cursor}, nil
			},
		})
		if fallback {
			t.Fatal("fallback = true, want false")
		}
		if err == nil || !strings.Contains(err.Error(), "text/event-stream") || !strings.Contains(err.Error(), "text/html") {
			t.Fatalf("err = %v, want Content-Type mismatch error", err)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1 (fail fast)", calls)
		}
	})

	t.Run("HandleNonSSE triggers fallback", func(t *testing.T) {
		fallback, cursor, err := FollowSSEStream(context.Background(), SSEFollowOptions{
			StreamName:    "attempt log",
			InitialCursor: "7",
			MaxRetries:    2,
			BuildPath:     func(string) string { return "/v1/telemetry/attempts/att_1/logs/stream" },
			Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"items":[]}`)),
				}, nil
			},
			HandleNonSSE: func(_, _ string) (bool, error) { return true, nil },
			OnEvent: func(_ string, cursor string, _ SSEEvent) (SSEEventOutcome, error) {
				return SSEEventOutcome{Cursor: cursor}, nil
			},
		})
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if !fallback || cursor != "7" {
			t.Fatalf("fallback=%v cursor=%q, want true and 7", fallback, cursor)
		}
	})
}

func TestFollowSSEStreamBoundedRetriesProgressResetAndImmediateStatusRetry(t *testing.T) {
	t.Parallel()

	t.Run("immediate HandleStatus retry does not consume reconnect budget", func(t *testing.T) {
		var calls int
		_, _, err := FollowSSEStream(context.Background(), SSEFollowOptions{
			StreamName: "event",
			MaxRetries: 0,
			BuildPath:  func(string) string { return "/v1/telemetry/events/stream" },
			Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
				calls++
				if calls == 1 {
					return &http.Response{
						StatusCode: http.StatusBadRequest,
						Header:     http.Header{"Content-Type": []string{"application/problem+json"}},
						Body:       io.NopCloser(strings.NewReader(`{"detail":"limit too high"}`)),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader("id: ok_1\ndata: done\n\n")),
				}, nil
			},
			HandleStatus: func(_ string, res *http.Response, _ []byte) (bool, bool, error) {
				if res.StatusCode == http.StatusBadRequest {
					return true, false, nil
				}
				return false, false, errors.New("unexpected status")
			},
			OnEvent: func(_ string, cursor string, ev SSEEvent) (SSEEventOutcome, error) {
				return SSEEventOutcome{Cursor: ev.ID, Done: true, Progressed: true}, nil
			},
		})
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if calls != 2 {
			t.Fatalf("calls = %d, want 2", calls)
		}
	})

	t.Run("exhausts MaxRetries on empty EOF streams", func(t *testing.T) {
		var calls int
		_, _, err := FollowSSEStream(context.Background(), SSEFollowOptions{
			StreamName: "event",
			RetryDelay: time.Millisecond,
			MaxRetries: 2,
			BuildPath:  func(string) string { return "/v1/telemetry/events/stream" },
			Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
				calls++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			},
			Sleep: func(context.Context, time.Duration) bool { return true },
			OnEvent: func(_ string, cursor string, _ SSEEvent) (SSEEventOutcome, error) {
				return SSEEventOutcome{Cursor: cursor}, nil
			},
		})
		if err == nil || !strings.Contains(err.Error(), "event stream closed unexpectedly after 2 retries") {
			t.Fatalf("err = %v, want unexpected close after 2 retries", err)
		}
		if calls != 3 {
			t.Fatalf("calls = %d, want 3 (1 initial + 2 retries)", calls)
		}
	})
}

func TestFollowAttemptLogStreamEOFFlushNonSSEFallbackAndNonStickyID(t *testing.T) {
	t.Parallel()

	t.Run("flushes trailing frame at EOF and keeps IDs non-sticky", func(t *testing.T) {
		var (
			calls      int
			seenLastID []string
			records    []AttemptLogRecord
		)
		streams := []string{
			"id: 3\nevent: log\ndata: {\"offset\":3,\"message\":\"tail-without-blank-line\"}",
			"event: log\ndata: {\"message\":\"no-id-frame\"}\n\nevent: terminal\ndata: {\"state\":\"succeeded\"}\n\n",
		}
		fallback, finalCursor, err := FollowAttemptLogStream(context.Background(), LogStreamClientOptions{
			AttemptID:  "att_eof",
			RetryDelay: time.Millisecond,
			MaxRetries: 2,
			Open: func(_ context.Context, _ string, hdr http.Header) (*http.Response, error) {
				seenLastID = append(seenLastID, hdr.Get("Last-Event-ID"))
				body := streams[calls]
				calls++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader(body)),
				}, nil
			},
			ReadBody:      func(res *http.Response) ([]byte, error) { return io.ReadAll(res.Body) },
			HandleError:   func(_ string, _ *http.Response, _ []byte) error { return errors.New("unexpected") },
			IsTransient:   func(error) bool { return true },
			WrapReadError: func(_ string, err error) error { return err },
			Backoff:       func(base time.Duration, _ int) time.Duration { return base },
			Sleep:         func(context.Context, time.Duration) bool { return true },
			OnRecord: func(rec AttemptLogRecord) error {
				records = append(records, rec)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("FollowAttemptLogStream err = %v, want nil", err)
		}
		if fallback {
			t.Fatal("fallback = true, want false")
		}
		if finalCursor != "3" {
			t.Fatalf("finalCursor = %q, want 3", finalCursor)
		}
		if len(seenLastID) != 2 || seenLastID[0] != "" || seenLastID[1] != "3" {
			t.Fatalf("seenLastID = %v, want [\"\" \"3\"]", seenLastID)
		}
		if len(records) != 2 || records[0].Message != "tail-without-blank-line" || records[1].Message != "no-id-frame" || records[1].Offset != 0 {
			t.Fatalf("records = %+v, want EOF-flushed record and second record with offset 0", records)
		}
	})

	t.Run("falls back on non-SSE Content-Type", func(t *testing.T) {
		fallback, cursor, err := FollowAttemptLogStream(context.Background(), LogStreamClientOptions{
			AttemptID:     "att_html",
			InitialCursor: "9",
			RetryDelay:    time.Millisecond,
			MaxRetries:    2,
			Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/html"}},
					Body:       io.NopCloser(strings.NewReader("<html>not sse</html>")),
				}, nil
			},
			ReadBody:      func(res *http.Response) ([]byte, error) { return io.ReadAll(res.Body) },
			HandleError:   func(_ string, _ *http.Response, _ []byte) error { return errors.New("unexpected") },
			IsTransient:   func(error) bool { return false },
			WrapReadError: func(_ string, err error) error { return err },
			Backoff:       func(base time.Duration, _ int) time.Duration { return base },
			Sleep:         func(context.Context, time.Duration) bool { return true },
			OnRecord:      func(AttemptLogRecord) error { return nil },
		})
		if err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if !fallback || cursor != "9" {
			t.Fatalf("fallback=%v cursor=%q, want true and 9", fallback, cursor)
		}
	})
}

type unreadCloseOnlyBody struct {
	readCalled bool
	closed     bool
}

func (b *unreadCloseOnlyBody) Read(_ []byte) (int, error) {
	b.readCalled = true
	return 0, io.EOF
}

func (b *unreadCloseOnlyBody) Close() error {
	b.closed = true
	return nil
}

func TestFollowSSEStreamBoundsImmediateStatusRetries(t *testing.T) {
	t.Parallel()

	var calls int
	_, _, err := FollowSSEStream(context.Background(), SSEFollowOptions{
		StreamName: "event",
		MaxRetries: 0,
		BuildPath:  func(string) string { return "/v1/telemetry/events/stream" },
		Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
			calls++
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Header:     http.Header{"Content-Type": []string{"application/problem+json"}},
				Body:       io.NopCloser(strings.NewReader(`{"detail":"limit invalid"}`)),
			}, nil
		},
		HandleStatus: func(_ string, _ *http.Response, _ []byte) (bool, bool, error) {
			return true, false, nil
		},
		OnEvent: func(_ string, cursor string, _ SSEEvent) (SSEEventOutcome, error) {
			return SSEEventOutcome{Cursor: cursor}, nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "exceeded immediate status retry limit") {
		t.Fatalf("err = %v, want exceeded immediate status retry limit error", err)
	}
	if calls != minImmediateStatusRetries+1 {
		t.Fatalf("calls = %d, want %d", calls, minImmediateStatusRetries+1)
	}
}

func TestFollowSSEStreamNonSSEClosesBodyWithoutReading(t *testing.T) {
	t.Parallel()

	body := &unreadCloseOnlyBody{}
	fallback, _, err := FollowSSEStream(context.Background(), SSEFollowOptions{
		StreamName: "event",
		MaxRetries: 1,
		BuildPath:  func(string) string { return "/v1/telemetry/events/stream" },
		Open: func(_ context.Context, _ string, _ http.Header) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/html"}},
				Body:       body,
			}, nil
		},
		OnEvent: func(_ string, cursor string, _ SSEEvent) (SSEEventOutcome, error) {
			return SSEEventOutcome{Cursor: cursor}, nil
		},
	})
	if fallback {
		t.Fatal("fallback = true, want false")
	}
	if err == nil || !strings.Contains(err.Error(), "text/event-stream") {
		t.Fatalf("err = %v, want non-SSE error", err)
	}
	if body.readCalled {
		t.Fatal("non-SSE response body was read; want immediate Close without draining")
	}
	if !body.closed {
		t.Fatal("non-SSE response body was not closed")
	}
}

func TestFollowSSEStreamClearsCursorOnExplicitEmptyID(t *testing.T) {
	t.Parallel()

	var (
		calls      int
		seenLastID []string
		seenPaths  []string
	)
	streams := []string{
		"id: cur_1\ndata: first\n\nid:\ndata: reset\n\n",
		"data: after-reset\n\n",
	}
	_, finalCursor, err := FollowSSEStream(context.Background(), SSEFollowOptions{
		StreamName: "event",
		RetryDelay: time.Millisecond,
		MaxRetries: 2,
		BuildPath: func(cursor string) string {
			if cursor == "" {
				return "/v1/telemetry/events/stream"
			}
			return "/v1/telemetry/events/stream?cursor=" + cursor
		},
		Open: func(_ context.Context, path string, hdr http.Header) (*http.Response, error) {
			seenPaths = append(seenPaths, path)
			seenLastID = append(seenLastID, hdr.Get("Last-Event-ID"))
			body := streams[calls]
			calls++
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		},
		Sleep: func(context.Context, time.Duration) bool { return true },
		OnEvent: func(_ string, cursor string, ev SSEEvent) (SSEEventOutcome, error) {
			cursorSet := false
			if ev.HasID {
				cursor = ev.ID
				cursorSet = true
			}
			return SSEEventOutcome{
				Cursor:     cursor,
				CursorSet:  cursorSet,
				Done:       string(ev.Data) == "after-reset",
				Progressed: true,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("FollowSSEStream err = %v, want nil", err)
	}
	if finalCursor != "" {
		t.Fatalf("finalCursor = %q, want empty after explicit empty id reset", finalCursor)
	}
	if len(seenLastID) != 2 || seenLastID[1] != "" {
		t.Fatalf("seenLastID = %v, want empty Last-Event-ID on reconnect", seenLastID)
	}
	if len(seenPaths) != 2 || seenPaths[1] != "/v1/telemetry/events/stream" {
		t.Fatalf("seenPaths = %v, want path without cursor on reconnect", seenPaths)
	}
}
