package otlpgateway

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func sampleEventWorkItem(name string) workItem {
	return workItem{
		Kind:    workKindEvent,
		Service: "spoor",
		Event: &normalizedEvent{
			Service:     "spoor",
			Environment: "production",
			Event:       name,
			Timestamp:   time.Now().UTC(),
		},
	}
}

func TestSpilloverEnforcesMaxBytesAcrossRotatedSegments(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	item := sampleEventWorkItem("segment_rotation_test")
	raw, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	lineBytes := int64(len(raw) + 1)
	segMax := lineBytes * 2
	maxBytes := lineBytes * 5

	buf, err := newSegmentedSpilloverBuffer(dir, maxBytes, segMax, nil)
	if err != nil {
		t.Fatalf("newSegmentedSpilloverBuffer: %v", err)
	}
	defer buf.Close()

	for i := range 5 {
		if !buf.Append(item) {
			t.Fatalf("Append %d failed unexpectedly (bytes=%d max=%d)", i, buf.Bytes(), maxBytes)
		}
	}
	if buf.Append(item) {
		t.Fatal("expected 6th Append to be rejected due to SpilloverMaxBytes")
	}
	if buf.Bytes() > maxBytes {
		t.Fatalf("Bytes() = %d; exceeds maxBytes %d", buf.Bytes(), maxBytes)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	segCount := 0
	for _, e := range entries {
		if _, ok := parseSegmentSeq(e.Name()); ok {
			segCount++
		}
	}
	if segCount < 2 {
		t.Fatalf("expected rotated segments >= 2, got %d", segCount)
	}

	// Draining 2 items completes the first segment and frees budget for new appends.
	drained := buf.Drain(2)
	if len(drained) != 2 {
		t.Fatalf("Drain(2) = %d; want 2", len(drained))
	}
	if !buf.Append(item) {
		t.Fatal("expected Append to succeed after draining first segment")
	}

	rest := buf.Drain(10)
	if len(rest) != 4 {
		t.Fatalf("Drain(10) = %d; want 4", len(rest))
	}
	if buf.Bytes() != 0 {
		t.Fatalf("expected 0 bytes after full drain, got %d", buf.Bytes())
	}
}

func TestSpilloverConcurrentAppendDoesNotStallDuringDrain(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	buf, err := newSegmentedSpilloverBuffer(dir, 8<<20, 4*1024, nil)
	if err != nil {
		t.Fatalf("newSegmentedSpilloverBuffer: %v", err)
	}
	defer buf.Close()

	const initialCount = 120
	for range initialCount {
		if !buf.Append(sampleEventWorkItem("seed")) {
			t.Fatal("seed Append failed")
		}
	}

	const concurrentAppends = 80
	var appended atomic.Int64
	var drained atomic.Int64
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range concurrentAppends {
			if buf.Append(sampleEventWorkItem("concurrent")) {
				appended.Add(1)
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 40 {
			batch := buf.Drain(8)
			drained.Add(int64(len(batch)))
		}
	}()

	wg.Wait()

	for buf.Bytes() > 0 {
		batch := buf.Drain(64)
		if len(batch) == 0 {
			break
		}
		drained.Add(int64(len(batch)))
	}

	if appended.Load() != concurrentAppends {
		t.Fatalf("concurrent appends = %d; want %d", appended.Load(), concurrentAppends)
	}
	wantTotal := int64(initialCount + concurrentAppends)
	if drained.Load() != wantTotal {
		t.Fatalf("total drained = %d; want %d", drained.Load(), wantTotal)
	}
	if buf.Bytes() != 0 {
		t.Fatalf("expected 0 bytes remaining, got %d", buf.Bytes())
	}
}

func TestSpilloverDiscardsMalformedJSONWithoutLooping(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	valid1, _ := json.Marshal(sampleEventWorkItem("valid_1"))
	valid2, _ := json.Marshal(sampleEventWorkItem("valid_2"))

	segContent := strings.Join([]string{
		"{not-valid-json",
		`{"kind":"unknown"}`,
		string(valid1),
		"truncated-corrupt-line",
		string(valid2),
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(dir, formatSegmentName(1)), []byte(segContent), 0o600); err != nil {
		t.Fatalf("write segment: %v", err)
	}

	var callbackCount atomic.Int64
	buf, err := newSegmentedSpilloverBuffer(dir, 1<<20, 64*1024, func() {
		callbackCount.Add(1)
	})
	if err != nil {
		t.Fatalf("newSegmentedSpilloverBuffer: %v", err)
	}
	defer buf.Close()

	items := buf.Drain(10)
	if len(items) != 2 {
		t.Fatalf("Drain returned %d valid items; want 2", len(items))
	}
	if items[0].Event.Event != "valid_1" || items[1].Event.Event != "valid_2" {
		t.Fatalf("unexpected events: %q, %q", items[0].Event.Event, items[1].Event.Event)
	}
	if buf.CorruptCount() != 3 || callbackCount.Load() != 3 {
		t.Fatalf("corrupt count = %d (cb=%d); want 3", buf.CorruptCount(), callbackCount.Load())
	}
	if buf.Bytes() != 0 {
		t.Fatalf("expected 0 bytes after draining segment, got %d", buf.Bytes())
	}
	if again := buf.Drain(10); len(again) != 0 {
		t.Fatalf("expected empty subsequent drain, got %d items", len(again))
	}
}

func TestSpilloverDiscardsOversizedLineWithoutTruncatingSubsequentRecords(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	validBefore, _ := json.Marshal(sampleEventWorkItem("before_oversized"))
	validAfter, _ := json.Marshal(sampleEventWorkItem("after_oversized"))
	oversized := `{"kind":"event","service":"spoor","pad":"` + strings.Repeat("A", maxSpilloverLineBytes+1024) + `"}`

	segPath := filepath.Join(dir, formatSegmentName(1))
	f, err := os.Create(segPath)
	if err != nil {
		t.Fatalf("create segment: %v", err)
	}
	for _, line := range []string{string(validBefore), oversized, string(validAfter)} {
		if _, err := f.WriteString(line + "\n"); err != nil {
			_ = f.Close()
			t.Fatalf("write line: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close segment: %v", err)
	}

	buf, err := newSegmentedSpilloverBuffer(dir, 16<<20, 8<<20, nil)
	if err != nil {
		t.Fatalf("newSegmentedSpilloverBuffer: %v", err)
	}
	defer buf.Close()

	items := buf.Drain(10)
	if len(items) != 2 {
		t.Fatalf("Drain returned %d items; want 2 (before and after oversized line)", len(items))
	}
	if items[0].Event.Event != "before_oversized" || items[1].Event.Event != "after_oversized" {
		t.Fatalf("unexpected events: %q, %q", items[0].Event.Event, items[1].Event.Event)
	}
	if buf.CorruptCount() != 1 {
		t.Fatalf("CorruptCount = %d; want 1", buf.CorruptCount())
	}
	if buf.Bytes() != 0 {
		t.Fatalf("expected 0 bytes after full drain, got %d", buf.Bytes())
	}
}

func TestSpilloverPersistsAtomicOffsetAcrossRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	buf1, err := newSegmentedSpilloverBuffer(dir, 1<<20, 64*1024, nil)
	if err != nil {
		t.Fatalf("buf1: %v", err)
	}
	names := []string{"e1", "e2", "e3", "e4", "e5"}
	for _, n := range names {
		if !buf1.Append(sampleEventWorkItem(n)) {
			t.Fatalf("Append %s failed", n)
		}
	}
	first := buf1.Drain(2)
	if len(first) != 2 || first[0].Event.Event != "e1" || first[1].Event.Event != "e2" {
		t.Fatalf("unexpected first drain: %+v", first)
	}
	buf1.Close()

	// Re-open spillover buffer from the same directory; offset must resume at e3.
	buf2, err := newSegmentedSpilloverBuffer(dir, 1<<20, 64*1024, nil)
	if err != nil {
		t.Fatalf("buf2: %v", err)
	}
	defer buf2.Close()

	rest := buf2.Drain(10)
	if len(rest) != 3 {
		t.Fatalf("rest drain = %d; want 3", len(rest))
	}
	if rest[0].Event.Event != "e3" || rest[1].Event.Event != "e4" || rest[2].Event.Event != "e5" {
		t.Fatalf("unexpected resumed events: %q, %q, %q", rest[0].Event.Event, rest[1].Event.Event, rest[2].Event.Event)
	}
	if buf2.Bytes() != 0 {
		t.Fatalf("expected 0 bytes after resumed drain, got %d", buf2.Bytes())
	}
}
