package telemetry

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func newFormatter(t *testing.T, cfg Config) *SSEFormatter {
	t.Helper()
	f, err := NewSSEFormatter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestAppendFrameGolden(t *testing.T) {
	f := newFormatter(t, Config{})
	raw, err := f.AppendFrame(nil, Frame{ID: "evt_001", Event: "job.done", Data: []byte(`{"a":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	want := "id: evt_001\nevent: job.done\ndata: {\"a\":1}\n\n"
	if string(raw) != want {
		t.Fatalf("frame = %q, want %q", raw, want)
	}
}

func TestAppendFrameMultilineData(t *testing.T) {
	f := newFormatter(t, Config{})
	raw, err := f.AppendFrame(nil, Frame{ID: "e1", Data: []byte("l1\nl2\r\nl3\rl4\n")})
	if err != nil {
		t.Fatal(err)
	}
	want := "id: e1\ndata: l1\ndata: l2\ndata: l3\ndata: l4\ndata: \n\n"
	if string(raw) != want {
		t.Fatalf("frame = %q, want %q", raw, want)
	}
}

func TestAppendFrameEmptyFields(t *testing.T) {
	f := newFormatter(t, Config{})
	raw, err := f.AppendFrame(nil, Frame{})
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "data: \n\n" {
		t.Fatalf("empty frame = %q", raw)
	}
	raw, err = f.AppendFrame(nil, Frame{Event: "only.type", Data: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "id:") {
		t.Fatalf("frame without ID emitted id field: %q", raw)
	}
}

func TestAppendFrameRejectsInjection(t *testing.T) {
	f := newFormatter(t, Config{})
	for _, frame := range []Frame{
		{ID: "evt_1\nretry: 1", Event: "x", Data: []byte("d")},
		{ID: "evt_1\revent: forged", Event: "x", Data: []byte("d")},
		{ID: "evt_1", Event: "x\nid: forged", Data: []byte("d")},
		{ID: "evt_1", Event: "x\r\n\r\nforged", Data: []byte("d")},
	} {
		if _, err := f.AppendFrame(nil, frame); err == nil {
			t.Errorf("AppendFrame(%q) should reject forged frame", frame)
		}
	}
}

type failWriter struct{ err error }

func (w failWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestWriteFramePropagatesWriterError(t *testing.T) {
	f := newFormatter(t, Config{})
	want := fmt.Errorf("closed")
	if err := f.WriteFrame(failWriter{err: want}, Frame{Data: []byte("x")}); err == nil || err.Error() != want.Error() {
		t.Fatalf("WriteFrame err = %v, want %v", err, want)
	}
	if err := f.WriteFrame(failWriter{err: want}, Frame{ID: "bad\nid"}); err == nil || err.Error() == want.Error() {
		t.Fatalf("injection should surface before writer error: %v", err)
	}
	var buf bytes.Buffer
	if err := f.WriteFrame(&buf, Frame{ID: "e", Data: []byte("d")}); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "id: e\ndata: d\n\n" {
		t.Fatalf("written frame = %q", buf.String())
	}
}

func TestWriteRetryAndComment(t *testing.T) {
	f := newFormatter(t, Config{RetryDelay: 1500 * time.Millisecond})
	var buf bytes.Buffer
	if err := f.WriteRetry(&buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "retry: 1500\n\n" {
		t.Fatalf("retry = %q", buf.String())
	}
	buf.Reset()
	if err := f.WriteComment(&buf, "keepalive"); err != nil {
		t.Fatal(err)
	}
	if buf.String() != ": keepalive\n\n" {
		t.Fatalf("comment = %q", buf.String())
	}
	if err := f.WriteComment(&buf, "x\n: forged"); err == nil {
		t.Error("comment with newline should fail")
	}
	if _, err := NewSSEFormatter(Config{RetryDelay: -time.Millisecond}); err == nil {
		t.Error("negative retry should fail")
	}
}

func TestWritePageEmitsResumeCursors(t *testing.T) {
	store := newStore(t, Config{})
	appendAt(t, store, 2, 10, "a")
	appendAt(t, store, 7, 20, "b")
	m := newMerger(t, store, Config{})
	page, err := m.Merge(context.Background(), NewCursor(16), 0)
	if err != nil {
		t.Fatal(err)
	}
	f := newFormatter(t, Config{})
	var buf bytes.Buffer
	if err := f.WritePage(&buf, page); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for i, ev := range page.Events {
		id := page.Resume[i].Encode()
		if !strings.Contains(out, "id: "+id+"\n") {
			t.Fatalf("page output missing resume cursor for %v: %q", ev.ID, out)
		}
	}
	if !strings.Contains(out, "event: test.event\n") || !strings.Contains(out, "data: 10\n") {
		t.Fatalf("page output missing fields: %q", out)
	}
	if err := f.WritePage(failWriter{err: fmt.Errorf("closed")}, page); err == nil {
		t.Error("WritePage should propagate writer errors")
	}
}

func TestSSEReplayContracts(t *testing.T) {
	f := newFormatter(t, Config{})
	var out bytes.Buffer
	if err := f.WriteRetry(&out); err != nil || out.Len() != 0 {
		t.Fatalf("unconfigured retry wrote %q: %v", out.String(), err)
	}
	if _, err := NewSSEFormatter(Config{RetryDelay: time.Microsecond}); err == nil {
		t.Error("accepted sub-millisecond retry")
	}
	if err := f.WriteFrame(&out, Frame{ID: "invalid\x00id"}); err == nil {
		t.Error("accepted unusable event ID")
	}
	if err := f.WritePage(&out, ReplayPage{Events: []StreamEvent{{}}}); err == nil || out.Len() != 0 {
		t.Fatalf("invalid page wrote %q: %v", out.String(), err)
	}
}
