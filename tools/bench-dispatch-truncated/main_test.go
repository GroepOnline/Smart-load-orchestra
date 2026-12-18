package main

import (
	"bytes"
	"strconv"
	"strings"
	"testing"
)

func TestRunBenchmarkSuccessAndFailure(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := runBenchmark([]string{"true"}, 3, &out, &errOut); code != 0 {
		t.Fatalf("expected 0, got %d (%s)", code, errOut.String())
	}
	if _, err := strconv.ParseFloat(strings.TrimSpace(out.String()), 64); err != nil {
		t.Fatalf("expected float seconds, got %q: %v", out.String(), err)
	}

	out.Reset()
	errOut.Reset()
	if code := runBenchmark([]string{"false"}, 1, &out, &errOut); code != 1 {
		t.Fatalf("expected 1 for failing command, got %d", code)
	}

	if code := runBenchmark(nil, 1, &out, &errOut); code != 1 {
		t.Fatalf("expected 1 for empty command, got %d", code)
	}
}
