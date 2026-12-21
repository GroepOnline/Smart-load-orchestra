package release

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func makePassingRuns(sha string) []map[string]any {
	names := append(append([]string(nil), VerifyChecks...), "Structural hygiene")
	runs := make([]map[string]any, 0, len(names))
	for i, name := range names {
		runs = append(runs, map[string]any{
			"id":         i + 1,
			"name":       name,
			"status":     "completed",
			"conclusion": "success",
			"app":        map[string]any{"slug": "github-actions"},
			"head_sha":   sha,
		})
	}
	return runs
}

func encodeJSONL(t *testing.T, items []map[string]any) string {
	t.Helper()
	var buf strings.Builder
	for _, item := range items {
		b, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.String()
}

func TestCheckRunsRequiresEveryJobAndLatestOverridesSuccess(t *testing.T) {
	t.Parallel()
	runs := makePassingRuns("candidate")
	var stdout, stderr bytes.Buffer
	if rc := CheckRuns("candidate", strings.NewReader(encodeJSONL(t, runs)), &stdout, &stderr); rc != 0 {
		t.Fatalf("passing runs rc=%d, stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "required checks are green") {
		t.Errorf("unexpected stdout: %s", stdout.String())
	}

	// Missing one required check or mismatched head_sha/app slug fails.
	for i, dropped := range runs {
		others := append(append([]map[string]any(nil), runs[:i]...), runs[i+1:]...)
		wrongSHA := map[string]any{
			"id": 100, "name": dropped["name"], "status": "completed", "conclusion": "success",
			"app": map[string]any{"slug": "github-actions"}, "head_sha": "old",
		}
		wrongApp := map[string]any{
			"id": 101, "name": dropped["name"], "status": "completed", "conclusion": "success",
			"app": map[string]any{"slug": "other"}, "head_sha": "candidate",
		}
		stdout.Reset()
		stderr.Reset()
		rc := CheckRuns("candidate", strings.NewReader(encodeJSONL(t, append(others, wrongSHA, wrongApp))), &stdout, &stderr)
		if rc != 1 || !strings.Contains(stderr.String(), dropped["name"].(string)) {
			t.Errorf("dropped %v: rc=%d stderr=%s", dropped["name"], rc, stderr.String())
		}
	}

	// Newer queued, failed, or skipped run overrides earlier success.
	for _, tc := range []struct {
		status     string
		conclusion any
	}{
		{"queued", nil},
		{"completed", "failure"},
		{"completed", "skipped"},
	} {
		latest := map[string]any{
			"id": 999, "name": runs[0]["name"], "status": tc.status, "conclusion": tc.conclusion,
			"app": map[string]any{"slug": "github-actions"}, "head_sha": "candidate",
		}
		stdout.Reset()
		stderr.Reset()
		if rc := CheckRuns("candidate", strings.NewReader(encodeJSONL(t, append([]map[string]any{latest}, runs...))), &stdout, &stderr); rc != 1 {
			t.Errorf("override (%s/%v) rc=%d, want 1", tc.status, tc.conclusion, rc)
		}
	}

	// Invalid JSON returns 1.
	stderr.Reset()
	if rc := CheckRuns("candidate", strings.NewReader("{bad json\n"), &stdout, &stderr); rc != 1 {
		t.Errorf("invalid json rc=%d, want 1", rc)
	}
}

func TestCheckRunsPending(t *testing.T) {
	t.Parallel()
	runs := makePassingRuns("candidate")
	var stderr bytes.Buffer
	if rc := CheckRunsPending("candidate", strings.NewReader(encodeJSONL(t, runs)), &stderr); rc != 0 {
		t.Fatalf("all green pending check rc=%d, want 0", rc)
	}
	queued := map[string]any{
		"id": 999, "name": "verify", "status": "queued", "conclusion": nil,
		"app": map[string]any{"slug": "github-actions"}, "head_sha": "candidate",
	}
	if rc := CheckRunsPending("candidate", strings.NewReader(encodeJSONL(t, append(runs, queued))), &stderr); rc != 0 {
		t.Fatalf("queued check rc=%d, want 0", rc)
	}
	failed := map[string]any{
		"id": 1000, "name": "verify", "status": "completed", "conclusion": "failure",
		"app": map[string]any{"slug": "github-actions"}, "head_sha": "candidate",
	}
	if rc := CheckRunsPending("candidate", strings.NewReader(encodeJSONL(t, append(runs, failed))), &stderr); rc != 1 {
		t.Fatalf("failed check rc=%d, want 1", rc)
	}
}

func TestValidateAndWriteMilestoneEvidence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "milestone-evidence.json")
	if err := WriteMilestoneEvidence(path, "m4", "candidate", 7, 1, "https://github.com/o/r/actions/runs/7"); err != nil {
		t.Fatalf("WriteMilestoneEvidence: %v", err)
	}
	writtenBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read written evidence: %v", err)
	}
	written := string(writtenBytes)
	if strings.Index(written, `"schema_version"`) >= strings.Index(written, `"sha"`) {
		t.Errorf("expected schema_version before sha in canonical JSON:\n%s", written)
	}

	var stdout, stderr bytes.Buffer
	if rc := ValidateEvidence(path, "candidate", 7, "m4", &stdout, &stderr); rc != 0 {
		t.Fatalf("ValidateEvidence rc=%d, stderr=%s", rc, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != "m4" {
		t.Errorf("stdout=%q, want m4", stdout.String())
	}

	// Lower profile fails against expected m4.
	for _, profile := range []string{"m3", "m0"} {
		if err := WriteMilestoneEvidence(path, profile, "candidate", 7, 1, "https://example.com"); err != nil {
			t.Fatal(err)
		}
		stdout.Reset()
		stderr.Reset()
		if rc := ValidateEvidence(path, "candidate", 7, "m4", &stdout, &stderr); rc != 1 {
			t.Errorf("profile %s vs expected m4: rc=%d, want 1", profile, rc)
		}
	}

	// Invalid profile rejected on write and validate.
	if err := WriteMilestoneEvidence(path, "m5", "candidate", 7, 1, "https://example.com"); err == nil {
		t.Error("expected WriteMilestoneEvidence to reject m5")
	}
	badJSON := `{"schema_version":2,"sha":"other","run_id":99,"profile":"m9","required_checks":["verify"]}`
	if err := os.WriteFile(path, []byte(badJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	stderr.Reset()
	if rc := ValidateEvidence(path, "candidate", 7, "m4", &stdout, &stderr); rc != 1 {
		t.Errorf("bad evidence rc=%d, want 1", rc)
	}
	if rc := ValidateEvidence(filepath.Join(dir, "missing.json"), "candidate", 7, "", &stdout, &stderr); rc != 1 {
		t.Errorf("missing file rc=%d, want 1", rc)
	}
}

func TestSortWorkflowRunsAndExtractImageDigest(t *testing.T) {
	t.Parallel()
	input := strings.Join([]string{
		`{"id":10,"created_at":"2026-01-01T00:00:00Z"}`,
		`{"id":30,"created_at":"2026-01-02T00:00:00Z"}`,
		`{"id":20,"created_at":"2026-01-02T00:00:00Z"}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := SortWorkflowRuns(strings.NewReader(input), &out); err != nil {
		t.Fatalf("SortWorkflowRuns: %v", err)
	}
	if got, want := out.String(), "30\n20\n10\n"; got != want {
		t.Errorf("SortWorkflowRuns = %q, want %q", got, want)
	}

	dir := t.TempDir()
	meta := filepath.Join(dir, "meta.json")
	if err := os.WriteFile(meta, []byte(`{"containerimage.digest":"sha256:abc123"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := ExtractImageDigest(meta, &out); err != nil {
		t.Fatalf("ExtractImageDigest: %v", err)
	}
	if strings.TrimSpace(out.String()) != "sha256:abc123" {
		t.Errorf("digest = %q, want sha256:abc123", out.String())
	}

	if err := os.WriteFile(meta, []byte(`{"containerimage.digest":"invalid"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ExtractImageDigest(meta, &out); err == nil {
		t.Error("expected error for non-sha256 digest")
	}
}
