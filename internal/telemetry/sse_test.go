package telemetry

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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

func TestConfigValidation(t *testing.T) {
	for _, tt := range []struct {
		cfg  Config
		fail bool
	}{
		{Config{}, false},
		{Config{ShardCount: -1}, true},
		{Config{ShardCount: domain.EventShardCount + 1}, true},
		{Config{PageSize: -5}, true},
		{Config{ReadBatch: -1}, true},
		{Config{RingCapacity: -2}, true},
		{Config{SubscriberQueueSize: -1}, true},
		{Config{RetryDelay: -time.Second}, true},
	} {
		if err := tt.cfg.normalized().validate(); (err != nil) != tt.fail {
			t.Errorf("validate(%+v) err = %v, want fail %v", tt.cfg, err, tt.fail)
		}
	}
	f := newFormatter(t, Config{RingCapacity: 128, SubscriberQueueSize: 32})
	if f.RingCapacity() != 128 || f.SubscriberQueueSize() != 32 {
		t.Fatalf("formatter limits = (%d, %d), want (128, 32)", f.RingCapacity(), f.SubscriberQueueSize())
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
}
