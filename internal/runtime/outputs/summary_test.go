package outputs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func TestPrepareAndCollectSummary(t *testing.T) {
	ws := t.TempDir()
	path, err := PrepareSummaryFile(ws)
	if err != nil {
		t.Fatalf("PrepareSummaryFile: %v", err)
	}
	if path != SummaryFilePath(ws) {
		t.Fatalf("path = %q, want %q", path, SummaryFilePath(ws))
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o, want 0600", info.Mode().Perm())
	}

	secret := "super-secret-token-value-12345"
	content := "## Benchmark Summary\nLeaked: " + secret + "\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := CollectSummary(ws, path, [][]byte{[]byte(secret)})
	if err != nil {
		t.Fatalf("CollectSummary: %v", err)
	}
	if strings.Contains(got, secret) {
		t.Fatalf("summary leaked secret: %q", got)
	}
	if !strings.Contains(got, redact.RedactedValue) || !strings.Contains(got, "## Benchmark Summary") {
		t.Fatalf("unexpected summary: %q", got)
	}
}

func TestCollectSummaryBoundsAndContainment(t *testing.T) {
	ws := t.TempDir()
	path, err := PrepareSummaryFile(ws)
	if err != nil {
		t.Fatalf("PrepareSummaryFile: %v", err)
	}
	// Oversized multi-byte UTF-8 summary is capped cleanly at 64 KiB on rune boundary.
	oversized := strings.Repeat("é", domain.MaxAttemptSummaryBytes)
	if err := os.WriteFile(path, []byte(oversized), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := CollectSummary(ws, path, nil)
	if err != nil {
		t.Fatalf("CollectSummary oversized: %v", err)
	}
	if len(got) > domain.MaxAttemptSummaryBytes || len(got) == 0 {
		t.Fatalf("len(got) = %d, want (0, %d]", len(got), domain.MaxAttemptSummaryBytes)
	}

	// Symlink replacement must be rejected fail-closed.
	outside := filepath.Join(t.TempDir(), "outside.md")
	if err := os.WriteFile(outside, []byte("escaped"), 0o600); err != nil {
		t.Fatalf("WriteFile outside: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := os.Symlink(outside, path); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := CollectSummary(ws, path, nil); err == nil {
		t.Fatal("expected symlink summary file to be rejected")
	}
}
