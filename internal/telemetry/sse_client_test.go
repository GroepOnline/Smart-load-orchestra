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

func TestSSEReaderParsesFramesCommentsAndRetry(t *testing.T) {
	t.Parallel()

	stream := strings.Join([]string{
		"retry: 250",
		"",
		": keepalive",
		"",
		"id: 1",
		"event: log",
		"data: {\"offset\":1,\"message\":\"line one\"}",
		"",
		"id: 2\r",
		"event: log\r",
		"data: first\r",
		"data: second\r",
		"\r",
		"event: terminal",
		"data: {\"state\":\"succeeded\"}",
		"",
	}, "\n")

	reader := NewSSEReader(strings.NewReader(stream))

	ev1, err := reader.Next()
	if err != nil {
		t.Fatalf("first event: %v", err)
	}
	if ev1.ID != "1" || ev1.Event != "log" || string(ev1.Data) != `{"offset":1,"message":"line one"}` || ev1.Retry != 250*time.Millisecond {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}

	ev2, err := reader.Next()
	if err != nil {
		t.Fatalf("second event: %v", err)
	}
	if ev2.ID != "2" || ev2.Event != "log" || string(ev2.Data) != "first\nsecond" {
		t.Fatalf("unexpected ev2: %+v", ev2)
	}

	ev3, err := reader.Next()
	if err != nil {
		t.Fatalf("third event: %v", err)
	}
	if ev3.Event != "terminal" || string(ev3.Data) != `{"state":"succeeded"}` {
		t.Fatalf("unexpected ev3: %+v", ev3)
	}

	_, err = reader.Next()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("final Next() err = %v, want io.EOF", err)
	}
}

func TestSSEReaderIgnoresOverflowingRetry(t *testing.T) {
	t.Parallel()

	stream := strings.Join([]string{
		"retry: 500",
		"retry: 9223372036854775807",
		"event: log",
		"data: ok",
		"",
	}, "\n")

	reader := NewSSEReader(strings.NewReader(stream))
	ev, err := reader.Next()
	if err != nil {
		t.Fatalf("Next(): %v", err)
	}
	if ev.Retry != 500*time.Millisecond {
		t.Fatalf("Retry = %v, want 500ms", ev.Retry)
	}
}

func TestSSEReaderPersistsLastEventIDAndRespectsEmptyReset(t *testing.T) {
	t.Parallel()

	stream := strings.Join([]string{
		"data: before-id",
		"",
		"id: evt_1",
		"data: first",
		"",
		"data: inherits-evt-1",
		"",
		"id: bad\x00id",
		"data: nul-ignored-keeps-evt-1",
		"",
		"id:",
		"data: cleared",
		"",
		"data: stays-cleared",
		"",
	}, "\n")

	reader := NewSSEReader(strings.NewReader(stream))

	want := []struct {
		data  string
		id    string
		hasID bool
	}{
		{data: "before-id", id: "", hasID: false},
		{data: "first", id: "evt_1", hasID: true},
		{data: "inherits-evt-1", id: "evt_1", hasID: true},
		{data: "nul-ignored-keeps-evt-1", id: "evt_1", hasID: true},
		{data: "cleared", id: "", hasID: true},
		{data: "stays-cleared", id: "", hasID: true},
	}

	for i, tc := range want {
		ev, err := reader.Next()
		if err != nil {
			t.Fatalf("event %d (%s): Next() err = %v", i, tc.data, err)
		}
		if string(ev.Data) != tc.data || ev.ID != tc.id || ev.HasID != tc.hasID {
			t.Fatalf("event %d = {Data:%q ID:%q HasID:%v}, want {Data:%q ID:%q HasID:%v}",
				i, string(ev.Data), ev.ID, ev.HasID, tc.data, tc.id, tc.hasID)
		}
	}

	if _, err := reader.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("final Next() err = %v, want io.EOF", err)
	}
}

func TestFollowAttemptLogStreamPreservesCursorOnMissingOrInvalidID(t *testing.T) {
	t.Parallel()

	var (
		seenPaths  []string
		seenLastID []string
		records    []AttemptLogRecord
		calls      int
	)
	streams := []string{
		strings.Join([]string{
			"id: 5",
			"event: log",
			`data: {"offset":5,"message":"five"}`,
			"",
			"event: log",
			`data: {"message":"no-id-no-offset"}`,
			"",
			"id: not-a-number",
			"event: log",
			`data: {"message":"invalid-id-no-offset"}`,
			"",
			"id: 2",
			"event: log",
			`data: {"offset":2,"message":"older-offset"}`,
			"",
		}, "\n"),
		strings.Join([]string{
			"id: 6",
			"event: log",
			`data: {"offset":6,"message":"six"}`,
			"",
			"event: terminal",
			`data: {"attempt_id":"att_1","state":"succeeded"}`,
			"",
		}, "\n"),
	}

	fallback, finalCursor, err := FollowAttemptLogStream(context.Background(), LogStreamClientOptions{
		AttemptID:  "att_1",
		RetryDelay: time.Millisecond,
		MaxRetries: 3,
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
		ReadBody:      func(res *http.Response) ([]byte, error) { return io.ReadAll(res.Body) },
		HandleError:   func(_ string, _ *http.Response, _ []byte) error { return errors.New("unexpected http error") },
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
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
	if seenLastID[1] != "5" {
		t.Fatalf("reconnect Last-Event-ID = %q, want %q (must stay monotonic)", seenLastID[1], "5")
	}
	if !strings.Contains(seenPaths[1], "cursor=5") {
		t.Fatalf("reconnect path = %q, want cursor=5", seenPaths[1])
	}
	if finalCursor != "6" {
		t.Fatalf("finalCursor = %q, want %q", finalCursor, "6")
	}
	if len(records) != 5 {
		t.Fatalf("len(records) = %d, want 5", len(records))
	}
}
