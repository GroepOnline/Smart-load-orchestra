package telemetry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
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

func TestSSEReaderHandlesBareCRLineEndings(t *testing.T) {
	t.Parallel()

	stream := "id: 1\revent: log\rdata: alpha\rdata: beta\r\rid: 2\r\nevent: log\r\ndata: gamma\r\n\r\n"
	reader := NewSSEReader(iotest.OneByteReader(strings.NewReader(stream)))

	ev1, err := reader.Next()
	if err != nil {
		t.Fatalf("ev1: %v", err)
	}
	if ev1.ID != "1" || ev1.Event != "log" || string(ev1.Data) != "alpha\nbeta" {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}

	ev2, err := reader.Next()
	if err != nil {
		t.Fatalf("ev2: %v", err)
	}
	if ev2.ID != "2" || ev2.Event != "log" || string(ev2.Data) != "gamma" {
		t.Fatalf("unexpected ev2: %+v", ev2)
	}
}

func TestSSEReaderRejectsOversizedEventData(t *testing.T) {
	t.Parallel()

	chunk := "data: " + strings.Repeat("a", 64<<10) + "\n"
	stream := strings.Repeat(chunk, 20) + "\n"
	reader := NewSSEReader(strings.NewReader(stream))
	_, err := reader.Next()
	if !errors.Is(err, ErrSSEEventTooLarge) {
		t.Fatalf("Next() err = %v, want ErrSSEEventTooLarge", err)
	}
}

func TestFollowAttemptLogStreamPreservesCursorWithoutIDOrOffset(t *testing.T) {
	t.Parallel()

	var seenLastEventID []string
	call := 0
	fallback, cursor, err := FollowAttemptLogStream(context.Background(), LogStreamClientOptions{
		AttemptID:     "att_1",
		InitialCursor: "42",
		RetryDelay:    time.Millisecond,
		MaxRetries:    2,
		Open: func(_ context.Context, _ string, hdr http.Header) (*http.Response, error) {
			seenLastEventID = append(seenLastEventID, hdr.Get("Last-Event-ID"))
			call++
			var body string
			if call == 1 {
				body = "event: log\ndata: {\"message\":\"no-id-or-offset\"}\n\n"
			} else {
				body = "event: terminal\ndata: {\"state\":\"succeeded\"}\n\n"
			}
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
		OnRecord:      func(AttemptLogRecord) error { return nil },
	})
	if err != nil || fallback {
		t.Fatalf("FollowAttemptLogStream fallback=%v err=%v", fallback, err)
	}
	if cursor != "42" {
		t.Fatalf("cursor = %q, want 42", cursor)
	}
	if len(seenLastEventID) != 2 || seenLastEventID[1] != "42" {
		t.Fatalf("Last-Event-ID headers = %v, want [42 42]", seenLastEventID)
	}
}
