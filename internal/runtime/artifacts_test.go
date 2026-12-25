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
	"syscall"
	"testing"
	"time"
)

type artifactFakeNodePlane struct {
	fakeNodePlane
	uploadMu             sync.Mutex
	uploads              map[string][]byte
	uploadOrder          []string
	uploadedBeforeFinish bool
	uploadHook           func(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body []byte) error
}

func newArtifactFakeNodePlane(attempt Attempt) *artifactFakeNodePlane {
	return &artifactFakeNodePlane{
		fakeNodePlane: fakeNodePlane{attempt: attempt},
		uploads:       make(map[string][]byte),
	}
}

func (f *artifactFakeNodePlane) UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error {
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	f.uploadMu.Lock()
	f.mu.Lock()
	completedAlready := f.completed != nil
	f.mu.Unlock()
	if !completedAlready {
		f.uploadedBeforeFinish = true
	}
	hook := f.uploadHook
	f.uploadOrder = append(f.uploadOrder, artifactPath)
	f.uploadMu.Unlock()

	if hook != nil {
		if err := hook(ctx, attemptID, fenceToken, artifactPath, data); err != nil {
			return err
		}
	}
	f.uploadMu.Lock()
	f.uploads[artifactPath] = data
	f.uploadMu.Unlock()
	return nil
}

func newArtifactTestRunner(t *testing.T, node NodePlane, cfg RunnerConfig) *AttemptRunner {
	t.Helper()
	if cfg.Policy == (RuntimePolicy{}) {
		cfg.Policy = runnerTestPolicy()
	}
	if cfg.Capacity == (Capacity{}) {
		cfg.Capacity = Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20}
	}
	if cfg.AvailableSlots == 0 {
		cfg.AvailableSlots = 1
	}
	fence, err := NewSelfFence(cfg.Policy, realClock{}, func(FenceEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := NewLogBuffer(cfg.Policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewAttemptRunner(node, cfg, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestArtifactConfigValidation(t *testing.T) {
	validDir := t.TempDir()
	cases := []struct {
		name    string
		cfg     ArtifactConfig
		wantErr string
	}{
		{name: "disabled", cfg: ArtifactConfig{}},
		{name: "enabled no limits", cfg: ArtifactConfig{Dir: validDir}},
		{name: "enabled with limits", cfg: ArtifactConfig{Dir: validDir, MaxFiles: 10, MaxBytes: 1024}},
		{name: "negative max files", cfg: ArtifactConfig{Dir: validDir, MaxFiles: -1}, wantErr: "max files"},
		{name: "negative max bytes", cfg: ArtifactConfig{Dir: validDir, MaxBytes: -1}, wantErr: "max bytes"},
		{name: "max files without dir", cfg: ArtifactConfig{MaxFiles: 5}, wantErr: "require artifact dir"},
		{name: "max bytes without dir", cfg: ArtifactConfig{MaxBytes: 5}, wantErr: "require artifact dir"},
		{name: "relative dir", cfg: ArtifactConfig{Dir: "relative/artifacts"}, wantErr: "absolute path"},
		{name: "control char in dir", cfg: ArtifactConfig{Dir: validDir + "\nfoo"}, wantErr: "control character"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.validate()
			if tc.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestAttemptRunnerUploadsArtifactsBeforeComplete(t *testing.T) {
	stageRoot := t.TempDir()
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_art_1",
		JobID:            "job_1",
		FenceToken:       9,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Command: []string{"sh", "-c", `
set -eu
test -n "$CHEF_ARTIFACT_DIR"
printf 'hello-root' > "$CHEF_ARTIFACT_DIR/report.txt"
mkdir -p "$CHEF_ARTIFACT_DIR/nested/dir"
printf '{"ok":true}' > "$CHEF_ARTIFACT_DIR/nested/dir/result.json"
echo "$CHEF_ARTIFACT_DIR"
`},
		Artifacts: ArtifactConfig{Dir: stageRoot, MaxFiles: 10, MaxBytes: 4096},
	})

	code, err := runner.Run(context.Background(), "att_art_1")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if node.completed == nil || node.completed.ExitCode != 0 {
		t.Fatalf("completed = %+v, want exit code 0", node.completed)
	}
	if !node.uploadedBeforeFinish {
		t.Fatal("expected uploads to happen before CompleteAttempt")
	}
	if got := string(node.uploads["report.txt"]); got != "hello-root" {
		t.Fatalf("report.txt = %q, want hello-root", got)
	}
	if got := string(node.uploads["nested/dir/result.json"]); got != `{"ok":true}` {
		t.Fatalf("nested/dir/result.json = %q, want {\"ok\":true}", got)
	}
	if len(node.uploads) != 2 {
		t.Fatalf("uploaded %d files, want 2: %v", len(node.uploads), node.uploadOrder)
	}

	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "artifacts: uploaded 2 file(s)") {
		t.Fatalf("expected upload summary in logs, got:\n%s", joinedLogs)
	}

	// Per-attempt staging directory must be cleaned up after Run returns.
	entries, err := os.ReadDir(stageRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected staging root to be empty after cleanup, found %d entries", len(entries))
	}
}

func TestAttemptRunnerDeriveJobCommandExportsArtifactDir(t *testing.T) {
	stageRoot := t.TempDir()
	workDir := t.TempDir()
	workspaceCleaned := false

	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_art_derive",
		JobID:            "job_derive",
		FenceToken:       3,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Prepare: func(_ context.Context, _ Attempt) (PreparedCommand, error) {
			return PreparedCommand{
				Argv: []string{"sh", "-c", `printf 'derived-out' > "$CHEF_ARTIFACT_DIR/build.log"`},
				Dir:  workDir,
				Env:  []string{"PATH=" + os.Getenv("PATH"), "CHEF_ARTIFACT_DIR=/should/be/overwritten"},
				Cleanup: func() error {
					workspaceCleaned = true
					return nil
				},
			}, nil
		},
		Artifacts: ArtifactConfig{Dir: stageRoot},
	})

	code, err := runner.Run(context.Background(), "att_art_derive")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if !workspaceCleaned {
		t.Fatal("expected prepared workspace cleanup to run")
	}
	if got := string(node.uploads["build.log"]); got != "derived-out" {
		t.Fatalf("build.log = %q, want derived-out", got)
	}
	entries, err := os.ReadDir(stageRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected artifact staging root cleaned, found %d entries", len(entries))
	}
}

func TestAttemptRunnerArtifactsEmptyAndDisabledNoOp(t *testing.T) {
	t.Run("empty dir", func(t *testing.T) {
		node := newArtifactFakeNodePlane(Attempt{
			ID:               "att_empty",
			FenceToken:       2,
			LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		})
		runner := newArtifactTestRunner(t, node, RunnerConfig{
			Command:   []string{"sh", "-c", `test -d "$CHEF_ARTIFACT_DIR"`},
			Artifacts: ArtifactConfig{Dir: t.TempDir()},
		})

		code, err := runner.Run(context.Background(), "att_empty")
		if err != nil || code != 0 {
			t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
		}
		if len(node.uploadOrder) != 0 {
			t.Fatalf("expected 0 upload calls for empty dir, got %v", node.uploadOrder)
		}
	})

	t.Run("disabled", func(t *testing.T) {
		t.Setenv(ArtifactDirEnvVar, "")
		node := newArtifactFakeNodePlane(Attempt{
			ID:               "att_disabled",
			FenceToken:       2,
			LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		})
		runner := newArtifactTestRunner(t, node, RunnerConfig{
			Command: []string{"sh", "-c", `test -z "${CHEF_ARTIFACT_DIR:-}"`},
		})

		code, err := runner.Run(context.Background(), "att_disabled")
		if err != nil || code != 0 {
			t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
		}
		if len(node.uploadOrder) != 0 {
			t.Fatalf("expected 0 upload calls when disabled, got %v", node.uploadOrder)
		}
	})
}

func TestAttemptRunnerArtifactsSkipsSymlinksAndSpecialFiles(t *testing.T) {
	stageRoot := t.TempDir()
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsideDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(outsideDir, "escaped.txt"), []byte("escaped"), 0o600); err != nil {
		t.Fatal(err)
	}

	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_special",
		FenceToken:       4,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Prepare: func(_ context.Context, _ Attempt) (PreparedCommand, error) {
			return PreparedCommand{
				Argv: []string{"sh", "-c", `
set -eu
printf 'good' > "$CHEF_ARTIFACT_DIR/good.txt"
ln -s "$OUTSIDE_FILE" "$CHEF_ARTIFACT_DIR/link-file.txt"
ln -s "$OUTSIDE_DIR" "$CHEF_ARTIFACT_DIR/link-dir"
mkfifo "$CHEF_ARTIFACT_DIR/pipe.fifo"
`},
				Env: []string{
					"PATH=" + os.Getenv("PATH"),
					"OUTSIDE_FILE=" + outsideFile,
					"OUTSIDE_DIR=" + outsideDir,
				},
			}, nil
		},
		Artifacts: ArtifactConfig{Dir: stageRoot},
	})

	// Verify mkfifo is supported in this environment.
	testPipe := filepath.Join(t.TempDir(), "probe.fifo")
	if err := syscall.Mkfifo(testPipe, 0o600); err != nil {
		t.Skipf("mkfifo unsupported: %v", err)
	}

	code, err := runner.Run(context.Background(), "att_special")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if len(node.uploads) != 1 || string(node.uploads["good.txt"]) != "good" {
		t.Fatalf("uploads = %v, want only good.txt", node.uploads)
	}
	joinedLogs := strings.Join(node.logs, "\n")
	for _, want := range []string{
		"skipped (symlink): link-file.txt",
		"skipped (symlink): link-dir",
		"skipped (not a regular file): pipe.fifo",
		"skipped 3",
	} {
		if !strings.Contains(joinedLogs, want) {
			t.Fatalf("missing %q in logs:\n%s", want, joinedLogs)
		}
	}
}

func TestAttemptRunnerArtifactsEnforcesLimits(t *testing.T) {
	stageRoot := t.TempDir()
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_limits",
		FenceToken:       5,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Command: []string{"sh", "-c", `
set -eu
printf '1234' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '12345678901' > "$CHEF_ARTIFACT_DIR/b_too_big.txt"
printf '5678' > "$CHEF_ARTIFACT_DIR/c.txt"
printf '9' > "$CHEF_ARTIFACT_DIR/d_over_count.txt"
`},
		Artifacts: ArtifactConfig{Dir: stageRoot, MaxFiles: 2, MaxBytes: 10},
	})

	code, err := runner.Run(context.Background(), "att_limits")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if len(node.uploads) != 2 {
		t.Fatalf("uploaded %d files, want 2: %v", len(node.uploads), node.uploadOrder)
	}
	if string(node.uploads["a.txt"]) != "1234" || string(node.uploads["c.txt"]) != "5678" {
		t.Fatalf("unexpected uploads: %v", node.uploads)
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "max bytes limit 10 exceeded") {
		t.Fatalf("expected max bytes skip log, got:\n%s", joinedLogs)
	}
	if !strings.Contains(joinedLogs, "max files limit 2 reached") {
		t.Fatalf("expected max files skip log, got:\n%s", joinedLogs)
	}
}

func TestAttemptRunnerArtifactsHTTP501AndUploadErrorNonFatal(t *testing.T) {
	t.Run("HTTP 501 stops remaining uploads", func(t *testing.T) {
		node := newArtifactFakeNodePlane(Attempt{
			ID:               "att_501",
			FenceToken:       6,
			LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		})
		node.uploadHook = func(context.Context, string, int64, string, []byte) error {
			return &APIError{Status: http.StatusNotImplemented, Problem: Problem{Title: "Not Implemented"}}
		}
		runner := newArtifactTestRunner(t, node, RunnerConfig{
			Command: []string{"sh", "-c", `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
printf '3' > "$CHEF_ARTIFACT_DIR/c.txt"
`},
			Artifacts: ArtifactConfig{Dir: t.TempDir()},
		})

		code, err := runner.Run(context.Background(), "att_501")
		if err != nil || code != 0 {
			t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
		}
		if len(node.uploadOrder) != 1 {
			t.Fatalf("expected upload loop to stop after first 501, got %d calls", len(node.uploadOrder))
		}
		if node.completed == nil || node.completed.ExitCode != 0 {
			t.Fatalf("expected attempt to complete normally, got %+v", node.completed)
		}
		joinedLogs := strings.Join(node.logs, "\n")
		if !strings.Contains(joinedLogs, "HTTP 501") {
			t.Fatalf("expected HTTP 501 log message, got:\n%s", joinedLogs)
		}
	})

	t.Run("non-501 upload error is non-fatal", func(t *testing.T) {
		node := newArtifactFakeNodePlane(Attempt{
			ID:               "att_err",
			FenceToken:       6,
			LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		})
		node.uploadHook = func(_ context.Context, _ string, _ int64, path string, _ []byte) error {
			if path == "a.txt" {
				return errors.New("transient object store error")
			}
			return nil
		}
		runner := newArtifactTestRunner(t, node, RunnerConfig{
			Command: []string{"sh", "-c", `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
`},
			Artifacts: ArtifactConfig{Dir: t.TempDir()},
		})

		code, err := runner.Run(context.Background(), "att_err")
		if err != nil || code != 0 {
			t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
		}
		if string(node.uploads["b.txt"]) != "2" {
			t.Fatalf("expected b.txt to upload despite a.txt failure, uploads=%v", node.uploads)
		}
		joinedLogs := strings.Join(node.logs, "\n")
		if !strings.Contains(joinedLogs, "upload failed for a.txt") || !strings.Contains(joinedLogs, "failed 1") {
			t.Fatalf("expected upload error log, got:\n%s", joinedLogs)
		}
	})
}

func TestAttemptRunnerArtifactsSelfFenceAbortsUpload(t *testing.T) {
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_fenced",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	node.uploadHook = func(_ context.Context, _ string, _ int64, _ string, _ []byte) error {
		// Simulate self-fence firing during the first upload by returning 409 conflict.
		return &APIError{Status: http.StatusConflict, Problem: Problem{Title: "Fence mismatch", Code: "ERR_FENCE_MISMATCH"}}
	}
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Command: []string{"sh", "-c", `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
`},
		Artifacts: ArtifactConfig{Dir: t.TempDir()},
	})

	code, err := runner.Run(context.Background(), "att_fenced")
	if err != nil || code != 125 {
		t.Fatalf("Run = (%d, %v), want (125, nil)", code, err)
	}
	if node.completed != nil {
		t.Fatalf("CompleteAttempt must not be called after self-fence, got %+v", node.completed)
	}
	if len(node.uploadOrder) != 1 {
		t.Fatalf("expected remaining uploads to abort immediately, got %v", node.uploadOrder)
	}

	// Direct fenceEpoch firing must also abort immediately without calling UploadArtifact.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pending.txt"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	closedEpoch := make(chan struct{})
	close(closedEpoch)
	if !runner.uploadAttemptArtifacts(context.Background(), "att_fenced", 7, dir, closedEpoch) {
		t.Fatal("expected uploadAttemptArtifacts to report fenced when fenceEpoch is closed")
	}
}

func TestAttemptRunnerArtifactsNodeWithoutUploaderCompletes(t *testing.T) {
	node := &fakeNodePlane{
		attempt: Attempt{
			ID:               "att_no_uploader",
			FenceToken:       1,
			LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		},
	}
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Command:   []string{"sh", "-c", `printf 'x' > "$CHEF_ARTIFACT_DIR/x.txt"`},
		Artifacts: ArtifactConfig{Dir: t.TempDir()},
	})

	code, err := runner.Run(context.Background(), "att_no_uploader")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if node.completed == nil {
		t.Fatal("expected attempt to complete")
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "does not support artifact uploads") {
		t.Fatalf("expected unsupported uploader log, got:\n%s", joinedLogs)
	}
}
