package telemetry

import (
	"errors"
	"io"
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
