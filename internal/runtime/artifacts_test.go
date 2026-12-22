package runtime

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type artifactNodePlane struct {
	fakeNodePlane
	uploadMu     sync.Mutex
	uploads      map[string][]byte
	uploadOrder  []string
	uploadErr    error
	uploadHook   func(ctx context.Context, path string) error
	completeSeen bool
}

func newArtifactNodePlane(attemptID string) *artifactNodePlane {
	return &artifactNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt: Attempt{
				ID:               attemptID,
				JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				SystemID:         "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				FenceToken:       1,
				LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
				State:            "running",
			},
		},
		uploads: map[string][]byte{},
	}
}

func (a *artifactNodePlane) UploadArtifact(ctx context.Context, _ string, _ int64, artifactPath string, body io.Reader) error {
	if a.uploadHook != nil {
		if err := a.uploadHook(ctx, artifactPath); err != nil {
			return err
		}
	}
	if a.uploadErr != nil {
		return a.uploadErr
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	a.uploadMu.Lock()
	defer a.uploadMu.Unlock()
	a.mu.Lock()
	if a.completed != nil {
		a.completeSeen = true
	}
	a.mu.Unlock()
	a.uploads[artifactPath] = data
	a.uploadOrder = append(a.uploadOrder, artifactPath)
	return nil
}

func newArtifactTestRunner(t *testing.T, node NodePlane, prepare PrepareCommand, limits ArtifactUploadLimits) *AttemptRunner {
	t.Helper()
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Prepare:        prepare,
		ArtifactLimits: limits,
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func prepareWorkspaceCommand(t *testing.T, script string, paths []string, policy domain.ArtifactFailurePolicy) (PrepareCommand, *bool) {
	t.Helper()
	cleaned := false
	return func(_ context.Context, _ Attempt) (PreparedCommand, error) {
		ws := t.TempDir()
		workDir := filepath.Join(ws, "repo")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			return PreparedCommand{}, err
		}
		env, err := executableEnv(ws, []string{"PATH"})
		if err != nil {
			return PreparedCommand{}, err
		}
		return PreparedCommand{
			Argv:                  []string{"sh", "-c", script},
			Dir:                   workDir,
			Env:                   env,
			ArtifactDir:           filepath.Join(ws, "artifacts"),
			ArtifactPaths:         paths,
			ArtifactFailurePolicy: policy,
			Cleanup: func() error {
				cleaned = true
				return os.RemoveAll(ws)
			},
		}, nil
	}, &cleaned
}

func TestAttemptRunnerUploadsConventionDirAndDeclarativePaths(t *testing.T) {
	node := newArtifactNodePlane("att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	script := `
mkdir -p "$CHEF_ARTIFACT_DIR/nested" dist reports/unit
printf 'from-env' > "$CHEF_ARTIFACT_DIR/summary.txt"
printf 'nested-env' > "$CHEF_ARTIFACT_DIR/nested/info.txt"
printf 'binary-data' > dist/app.bin
printf 'xml-report' > reports/unit/junit.xml
printf 'ignored' > dist/ignored.tmp
printf 'duplicate-from-work' > summary.txt
`
	prepare, cleaned := prepareWorkspaceCommand(t, script, []string{"dist/*.bin", "reports/**/*.xml", "summary.txt"}, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, prepare, ArtifactUploadLimits{})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 0 {
		t.Fatalf("Run() = (%d, %v), want (0, nil)", code, err)
	}
	if !*cleaned {
		t.Fatal("expected workspace cleanup after completion")
	}
	if node.completeSeen {
		t.Fatal("UploadArtifact was called after CompleteAttempt")
	}
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("unexpected completion: %+v", node.completed)
	}
	want := map[string]string{
		"summary.txt":            "from-env",
		"nested/info.txt":        "nested-env",
		"dist/app.bin":           "binary-data",
		"reports/unit/junit.xml": "xml-report",
	}
	if len(node.uploads) != len(want) {
		t.Fatalf("uploaded %d files (%v), want %d", len(node.uploads), node.uploadOrder, len(want))
	}
	for k, v := range want {
		if got := string(node.uploads[k]); got != v {
			t.Fatalf("artifact %q = %q, want %q", k, got, v)
		}
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "[artifacts] uploaded=4 skipped=0 failed=0") {
		t.Fatalf("missing artifact summary in logs: %s", joinedLogs)
	}
}

func TestAttemptRunnerRejectsSymlinksAndTraversal(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	node := newArtifactNodePlane("att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	script := `
ln -s "` + outside + `" "$CHEF_ARTIFACT_DIR/leak.txt"
ln -s "` + outside + `" escape.txt
printf 'safe' > "$CHEF_ARTIFACT_DIR/safe.txt"
`
	prepare, _ := prepareWorkspaceCommand(t, script, []string{"../secret.txt", "/etc/passwd", "escape.txt"}, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, prepare, ArtifactUploadLimits{})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 0 {
		t.Fatalf("Run() = (%d, %v), want (0, nil)", code, err)
	}
	if len(node.uploads) != 1 || string(node.uploads["safe.txt"]) != "safe" {
		t.Fatalf("unexpected uploads: %v", node.uploads)
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "symlink is not allowed") || !strings.Contains(joinedLogs, "forbidden segment") {
		t.Fatalf("expected symlink and traversal skip messages in logs: %s", joinedLogs)
	}
}

func TestAttemptRunnerArtifactLimitsAndFailurePolicy(t *testing.T) {
	node := newArtifactNodePlane("att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	script := `
printf '12345' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '1234567890' > "$CHEF_ARTIFACT_DIR/b.txt"
printf '12345' > "$CHEF_ARTIFACT_DIR/c.txt"
printf '12345' > "$CHEF_ARTIFACT_DIR/d.txt"
`
	prepare, _ := prepareWorkspaceCommand(t, script, nil, domain.ArtifactFailurePolicyFail)
	limits := ArtifactUploadLimits{MaxFiles: 2, MaxFileBytes: 6, MaxTotalBytes: 8}
	runner := newArtifactTestRunner(t, node, prepare, limits)

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 1 {
		t.Fatalf("Run() = (%d, %v), want (1, nil) under fail policy", code, err)
	}
	if len(node.uploads) != 1 || string(node.uploads["a.txt"]) != "12345" {
		t.Fatalf("expected only a.txt uploaded under total/file limits, got %v", node.uploads)
	}
	if node.completed == nil || node.completed.ExitCode != 1 {
		t.Fatalf("expected failed completion exit code 1, got %+v", node.completed)
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "exceeds max single-file bytes") || !strings.Contains(joinedLogs, "exceeds max total bytes") {
		t.Fatalf("expected limit skip messages in logs: %s", joinedLogs)
	}
}

func TestAttemptRunnerArtifactPresign501NonFatalAndStrict(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   domain.ArtifactFailurePolicy
		wantCode int
	}{
		{"default warn", domain.ArtifactFailurePolicyWarn, 0},
		{"strict fail", domain.ArtifactFailurePolicyFail, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := newArtifactNodePlane("att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			node.uploadErr = &APIError{Status: http.StatusNotImplemented, Problem: Problem{Title: "not implemented"}}
			prepare, _ := prepareWorkspaceCommand(t, `printf 'ok' > "$CHEF_ARTIFACT_DIR/a.txt"; printf 'ok' > "$CHEF_ARTIFACT_DIR/b.txt"`, nil, tc.policy)
			runner := newArtifactTestRunner(t, node, prepare, ArtifactUploadLimits{})

			code, err := runner.Run(context.Background(), node.attempt.ID)
			if err != nil || code != tc.wantCode {
				t.Fatalf("Run() = (%d, %v), want (%d, nil)", code, err, tc.wantCode)
			}
			joinedLogs := strings.Join(node.logs, "\n")
			if !strings.Contains(joinedLogs, "HTTP 501") {
				t.Fatalf("expected HTTP 501 warning in logs: %s", joinedLogs)
			}
		})
	}
}

func TestAttemptRunnerSelfFenceDuringArtifactUpload(t *testing.T) {
	node := newArtifactNodePlane("att_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	node.attempt.LeaseExpiresAtMs = time.Now().Add(80 * time.Millisecond).UnixMilli()
	node.disableRenew = true
	node.uploadHook = func(ctx context.Context, _ string) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			return errors.New("expected fence cancellation")
		}
	}
	prepare, _ := prepareWorkspaceCommand(t, `printf 'ok' > "$CHEF_ARTIFACT_DIR/a.txt"`, nil, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, prepare, ArtifactUploadLimits{})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 125 {
		t.Fatalf("Run() = (%d, %v), want (125, nil) on self-fence", code, err)
	}
	if node.completed != nil {
		t.Fatalf("CompleteAttempt should be skipped after self-fence, got %+v", node.completed)
	}
}

func TestArtifactUploadLimitsValidation(t *testing.T) {
	if err := (ArtifactUploadLimits{MaxFiles: -1}).validate(); err == nil {
		t.Fatal("expected error for negative MaxFiles")
	}
	if err := (ArtifactUploadLimits{MaxFileBytes: -1}).validate(); err == nil {
		t.Fatal("expected error for negative MaxFileBytes")
	}
	if err := (ArtifactUploadLimits{MaxTotalBytes: -1}).validate(); err == nil {
		t.Fatal("expected error for negative MaxTotalBytes")
	}
	if err := validateEnvAllowlist([]string{"PATH", "CHEF_ARTIFACT_DIR"}); err == nil {
		t.Fatal("expected CHEF_ARTIFACT_DIR to be rejected in exec-env-allow")
	}
}
