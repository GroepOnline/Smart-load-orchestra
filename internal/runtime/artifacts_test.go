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
	"sync/atomic"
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
		{name: "enabled with limits", cfg: ArtifactConfig{Dir: validDir, MaxFiles: 10, MaxBytes: 1024, UploadTimeout: time.Second}},
		{name: "negative max files", cfg: ArtifactConfig{Dir: validDir, MaxFiles: -1}, wantErr: "max files"},
		{name: "negative max bytes", cfg: ArtifactConfig{Dir: validDir, MaxBytes: -1}, wantErr: "max bytes"},
		{name: "negative upload timeout", cfg: ArtifactConfig{Dir: validDir, UploadTimeout: -time.Second}, wantErr: "upload timeout"},
		{name: "max files without dir", cfg: ArtifactConfig{MaxFiles: 5}, wantErr: "require artifact dir"},
		{name: "max bytes without dir", cfg: ArtifactConfig{MaxBytes: 5}, wantErr: "require artifact dir"},
		{name: "upload timeout without dir", cfg: ArtifactConfig{UploadTimeout: time.Second}, wantErr: "require artifact dir"},
		{name: "relative dir", cfg: ArtifactConfig{Dir: "relative/artifacts"}, wantErr: "absolute path"},
		{name: "control char in dir", cfg: ArtifactConfig{Dir: validDir + "\nfoo"}, wantErr: "control character"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.validateForMode(false)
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
	fencedSup := &attemptLeaseSupervisor{
		leaseLostCh:       make(chan struct{}),
		cancelRequestedCh: make(chan struct{}),
		state:             leaseSupervisorState{fenceEpoch: closedEpoch},
	}
	outcome := runner.runArtifactUploadPhase(context.Background(), "att_fenced", 7, PreparedCommand{ArtifactDir: dir}, fencedSup)
	if !outcome.fenced && !fencedSup.LeaseLost() {
		t.Fatal("expected runArtifactUploadPhase to report fenced when fenceEpoch is closed")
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

type leaseTTLArtifactNodePlane struct {
	leaseTTLNodePlane
	initialLeaseTTL time.Duration
	initialLeaseExp atomic.Int64
	onRenew         func(renews int)
	uploadMu        sync.Mutex
	uploads         map[string][]byte
	uploadOrder     []string
	logOffsets      []int64
	uploadHook      func(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body []byte) error
}

func newLeaseTTLArtifactNodePlane(attempt Attempt, leaseTTL time.Duration) *leaseTTLArtifactNodePlane {
	return &leaseTTLArtifactNodePlane{
		leaseTTLNodePlane: leaseTTLNodePlane{
			fakeNodePlane: fakeNodePlane{attempt: attempt},
			leaseTTL:      leaseTTL,
		},
		uploads: make(map[string][]byte),
	}
}

func (n *leaseTTLArtifactNodePlane) ClaimLease(ctx context.Context, attemptID string) (Attempt, error) {
	att, err := n.leaseTTLNodePlane.ClaimLease(ctx, attemptID)
	if err != nil {
		return Attempt{}, err
	}
	if n.initialLeaseTTL > 0 {
		att.LeaseExpiresAtMs = time.Now().Add(n.initialLeaseTTL).UnixMilli()
	}
	n.initialLeaseExp.Store(att.LeaseExpiresAtMs)
	return att, nil
}

func (n *leaseTTLArtifactNodePlane) RenewLease(ctx context.Context, attemptID string, fence int64) (Attempt, error) {
	att, err := n.leaseTTLNodePlane.RenewLease(ctx, attemptID, fence)
	if err == nil && n.onRenew != nil {
		n.mu.Lock()
		count := n.renews
		n.mu.Unlock()
		n.onRenew(count)
	}
	return att, err
}

func (n *leaseTTLArtifactNodePlane) AppendLogs(ctx context.Context, attemptID string, fence int64, offset int64, messages []string) error {
	n.uploadMu.Lock()
	n.logOffsets = append(n.logOffsets, offset)
	n.uploadMu.Unlock()
	return n.leaseTTLNodePlane.AppendLogs(ctx, attemptID, fence, offset, messages)
}

func (n *leaseTTLArtifactNodePlane) UploadArtifact(ctx context.Context, attemptID string, fenceToken int64, artifactPath string, body io.Reader) error {
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	n.uploadMu.Lock()
	hook := n.uploadHook
	n.uploadOrder = append(n.uploadOrder, artifactPath)
	n.uploadMu.Unlock()

	if hook != nil {
		if err := hook(ctx, attemptID, fenceToken, artifactPath, data); err != nil {
			return err
		}
	}
	n.uploadMu.Lock()
	n.uploads[artifactPath] = data
	n.uploadMu.Unlock()
	return nil
}

func newArtifactPolicyRunner(t *testing.T, node NodePlane, cfg RunnerConfig, onFence func(FenceEvent)) *AttemptRunner {
	t.Helper()
	if cfg.Capacity == (Capacity{}) {
		cfg.Capacity = Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20}
	}
	if cfg.AvailableSlots == 0 {
		cfg.AvailableSlots = 1
	}
	if onFence == nil {
		onFence = func(FenceEvent) {}
	}
	fence, err := NewSelfFence(cfg.Policy, realClock{}, onFence)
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

func TestAttemptRunnerSlowArtifactUploadRenewsLeaseAndCompletes(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   25,
		AcceptTTLMs:           300,
		RunningLeaseTTLMs:     1500,
		ReaperIntervalMs:      15,
		FailoverBudgetMs:      15,
		SelfFenceMarginMs:     50,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 8192,
		NodeMaxResponseBytes:  65536,
	}
	node := newLeaseTTLArtifactNodePlane(Attempt{
		ID:         "att-slow-upload",
		FenceToken: 11,
	}, time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond)
	// Initial claim lease is short (300ms) so upload must span beyond it and rely
	// on active renewals, while each renewal grants 1500ms (60x heartbeat) so
	// CPU contention under -coverpkg=./... cannot starve renewals.
	node.initialLeaseTTL = 300 * time.Millisecond

	renewCh := make(chan int, 128)
	node.onRenew = func(count int) {
		select {
		case renewCh <- count:
		default:
		}
	}

	var renewsAtUploadStart atomic.Int64
	var renewsAtUploadEnd atomic.Int64
	var uploadStarted atomic.Bool
	node.uploadHook = func(ctx context.Context, _ string, _ int64, artifactPath string, _ []byte) error {
		node.mu.Lock()
		beforeThisFile := int64(node.renews)
		node.mu.Unlock()
		if uploadStarted.CompareAndSwap(false, true) {
			renewsAtUploadStart.Store(beforeThisFile)
		}
		// Wait deterministically for at least one renewal while this file is in flight.
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		for {
			node.mu.Lock()
			current := int64(node.renews)
			node.mu.Unlock()
			if current > beforeThisFile {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline.C:
				return errors.New("timed out waiting for lease renewal during artifact upload")
			case <-renewCh:
			}
		}
		// On the second file, also ensure upload finishes past the initial claim
		// lease expiry so the test proves renewals prevented self-fencing.
		if artifactPath == "b.txt" {
			if wait := time.Until(time.UnixMilli(node.initialLeaseExp.Load())) + 25*time.Millisecond; wait > 0 {
				timer := time.NewTimer(wait)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
				}
			}
		}
		node.mu.Lock()
		renewsAtUploadEnd.Store(int64(node.renews))
		node.mu.Unlock()
		return nil
	}

	var fenced atomic.Bool
	runner := newArtifactPolicyRunner(t, node, RunnerConfig{
		Policy: policy,
		Command: []string{"sh", "-c", `
set -eu
echo "workload-finished"
printf 'alpha' > "$CHEF_ARTIFACT_DIR/a.txt"
printf 'beta' > "$CHEF_ARTIFACT_DIR/b.txt"
`},
		Artifacts: ArtifactConfig{Dir: t.TempDir()},
	}, func(FenceEvent) { fenced.Store(true) })

	code, err := runner.Run(context.Background(), "att-slow-upload")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if fenced.Load() {
		t.Fatal("self-fence fired during healthy slow artifact upload")
	}
	if node.renewAfterComplete.Load() {
		t.Fatal("RenewLease was called after CompleteAttempt started")
	}
	if got := renewsAtUploadEnd.Load() - renewsAtUploadStart.Load(); got < 1 {
		t.Fatalf("lease renewals during upload = %d, want >= 1", got)
	}
	if string(node.uploads["a.txt"]) != "alpha" || string(node.uploads["b.txt"]) != "beta" {
		t.Fatalf("uploads = %v, want a.txt and b.txt", node.uploads)
	}
	node.mu.Lock()
	completed := node.completed
	logs := append([]string(nil), node.logs...)
	node.mu.Unlock()
	if completed == nil || completed.ExitCode != 0 {
		t.Fatalf("completed = %+v, want exit code 0", completed)
	}
	joinedLogs := strings.Join(logs, "\n")
	if !strings.Contains(joinedLogs, "workload-finished") || !strings.Contains(joinedLogs, "artifacts: uploaded 2 file(s)") {
		t.Fatalf("expected workload and artifact summary logs, got:\n%s", joinedLogs)
	}
	node.uploadMu.Lock()
	offsets := append([]int64(nil), node.logOffsets...)
	node.uploadMu.Unlock()
	for i := 1; i < len(offsets); i++ {
		if offsets[i] <= offsets[i-1] {
			t.Fatalf("log offsets must strictly advance across upload flushes and final flush, got %v", offsets)
		}
	}
}

func TestAttemptRunnerArtifactUploadLeaseLossCancelsAndFences(t *testing.T) {
	t.Run("renew 409 conflict cancels in-flight upload", func(t *testing.T) {
		policy := RuntimePolicy{
			HeartbeatIntervalMs:   20,
			AcceptTTLMs:           100,
			RunningLeaseTTLMs:     300,
			ReaperIntervalMs:      15,
			FailoverBudgetMs:      15,
			SelfFenceMarginMs:     25,
			OutputDrainTimeoutMs:  100,
			OfflineLogBufferBytes: 4096,
			NodeMaxResponseBytes:  65536,
		}
		node := newLeaseTTLArtifactNodePlane(Attempt{
			ID:         "att-upload-409",
			FenceToken: 12,
		}, time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond)

		var uploadCtxCancelled atomic.Bool
		node.uploadHook = func(ctx context.Context, _ string, _ int64, _ string, _ []byte) error {
			node.mu.Lock()
			node.renewErr = &APIError{Status: http.StatusConflict, Problem: Problem{Code: "ERR_FENCE_MISMATCH"}}
			node.mu.Unlock()
			select {
			case <-ctx.Done():
				uploadCtxCancelled.Store(true)
				return ctx.Err()
			case <-time.After(2 * time.Second):
				return errors.New("timed out waiting for lease loss cancellation")
			}
		}

		runner := newArtifactPolicyRunner(t, node, RunnerConfig{
			Policy: policy,
			Command: []string{"sh", "-c", `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
`},
			Artifacts: ArtifactConfig{Dir: t.TempDir()},
		}, nil)

		code, err := runner.Run(context.Background(), "att-upload-409")
		if err != nil || code != 125 {
			t.Fatalf("Run = (%d, %v), want (125, nil)", code, err)
		}
		if !uploadCtxCancelled.Load() {
			t.Fatal("expected in-flight upload context to be cancelled on lease conflict")
		}
		if len(node.uploadOrder) != 1 {
			t.Fatalf("expected walk to abort after first file, got %v", node.uploadOrder)
		}
		node.mu.Lock()
		completed := node.completed
		renewsAtExit := node.renews
		node.mu.Unlock()
		if completed != nil {
			t.Fatalf("CompleteAttempt must not be called after lease loss, got %+v", completed)
		}
		time.Sleep(60 * time.Millisecond)
		node.mu.Lock()
		renewsAfterExit := node.renews
		node.mu.Unlock()
		if renewsAfterExit != renewsAtExit {
			t.Fatalf("supervisor continued renewing after Run returned: %d -> %d", renewsAtExit, renewsAfterExit)
		}
	})

	t.Run("self-fence expiry during upload cancels in-flight upload", func(t *testing.T) {
		policy := RuntimePolicy{
			HeartbeatIntervalMs:   20,
			AcceptTTLMs:           200,
			RunningLeaseTTLMs:     250,
			ReaperIntervalMs:      15,
			FailoverBudgetMs:      15,
			SelfFenceMarginMs:     30,
			OutputDrainTimeoutMs:  100,
			OfflineLogBufferBytes: 4096,
			NodeMaxResponseBytes:  65536,
		}
		node := newLeaseTTLArtifactNodePlane(Attempt{
			ID:         "att-upload-fence",
			FenceToken: 13,
		}, time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond)

		var uploadCtxCancelled atomic.Bool
		node.uploadHook = func(ctx context.Context, _ string, _ int64, _ string, _ []byte) error {
			node.mu.Lock()
			node.disableRenew = true
			node.mu.Unlock()
			select {
			case <-ctx.Done():
				uploadCtxCancelled.Store(true)
				return ctx.Err()
			case <-time.After(2 * time.Second):
				return errors.New("timed out waiting for self-fence cancellation")
			}
		}

		var fenced atomic.Bool
		runner := newArtifactPolicyRunner(t, node, RunnerConfig{
			Policy:    policy,
			Command:   []string{"sh", "-c", `printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"`},
			Artifacts: ArtifactConfig{Dir: t.TempDir()},
		}, func(FenceEvent) { fenced.Store(true) })

		code, err := runner.Run(context.Background(), "att-upload-fence")
		if err != nil || code != 125 {
			t.Fatalf("Run = (%d, %v), want (125, nil)", code, err)
		}
		if !fenced.Load() || !uploadCtxCancelled.Load() {
			t.Fatalf("expected fenced=%v and uploadCtxCancelled=%v to both be true", fenced.Load(), uploadCtxCancelled.Load())
		}
		node.mu.Lock()
		completed := node.completed
		node.mu.Unlock()
		if completed != nil {
			t.Fatalf("CompleteAttempt must not be called after self-fence, got %+v", completed)
		}
	})
}

func TestAttemptRunnerArtifactUploadBoundedTimeoutCompletes(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   25,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     500,
		ReaperIntervalMs:      15,
		FailoverBudgetMs:      15,
		SelfFenceMarginMs:     25,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 8192,
		NodeMaxResponseBytes:  65536,
	}
	node := newLeaseTTLArtifactNodePlane(Attempt{
		ID:         "att-upload-timeout",
		FenceToken: 14,
	}, time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond)

	node.uploadHook = func(ctx context.Context, _ string, _ int64, path string, _ []byte) error {
		if path == "a.txt" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			return errors.New("upload timeout did not fire")
		}
	}

	runner := newArtifactPolicyRunner(t, node, RunnerConfig{
		Policy: policy,
		Command: []string{"sh", "-c", `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
printf '3' > "$CHEF_ARTIFACT_DIR/c.txt"
`},
		Artifacts: ArtifactConfig{
			Dir:           t.TempDir(),
			UploadTimeout: 80 * time.Millisecond,
		},
	}, nil)

	code, err := runner.Run(context.Background(), "att-upload-timeout")
	if err != nil || code != 0 {
		t.Fatalf("Run = (%d, %v), want (0, nil)", code, err)
	}
	if len(node.uploadOrder) != 2 || node.uploadOrder[0] != "a.txt" || node.uploadOrder[1] != "b.txt" {
		t.Fatalf("uploadOrder = %v, want [a.txt b.txt] (c.txt must not start after timeout)", node.uploadOrder)
	}
	if string(node.uploads["a.txt"]) != "1" {
		t.Fatalf("expected a.txt to succeed before timeout, uploads=%v", node.uploads)
	}
	node.mu.Lock()
	completed := node.completed
	logs := append([]string(nil), node.logs...)
	node.mu.Unlock()
	if completed == nil || completed.ExitCode != 0 {
		t.Fatalf("completed = %+v, want exit code 0", completed)
	}
	joinedLogs := strings.Join(logs, "\n")
	if !strings.Contains(joinedLogs, "artifacts: upload timed out after") || !strings.Contains(joinedLogs, "uploaded 1 file(s)") {
		t.Fatalf("expected timeout summary with partial counts in logs, got:\n%s", joinedLogs)
	}
}

func TestAttemptRunnerArtifactUploadCancelRequestedStopsRemainingWithoutDroppingLease(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   25,
		AcceptTTLMs:           300,
		RunningLeaseTTLMs:     400,
		ReaperIntervalMs:      15,
		FailoverBudgetMs:      15,
		SelfFenceMarginMs:     40,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 8192,
		NodeMaxResponseBytes:  65536,
	}
	node := newLeaseTTLArtifactNodePlane(Attempt{
		ID:         "att-upload-post-exit-cancel",
		FenceToken: 15,
	}, time.Duration(policy.RunningLeaseTTLMs)*time.Millisecond)

	node.uploadHook = func(ctx context.Context, _ string, _ int64, _ string, _ []byte) error {
		node.mu.Lock()
		node.cancelAfterRenew = 1
		node.mu.Unlock()
		// Wait longer than RunningLeaseTTLMs (400ms) to prove lease renewal continues
		// after CancelRequested arrives during post-exit upload.
		timer := time.NewTimer(480 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}

	var fenced atomic.Bool
	runner := newArtifactPolicyRunner(t, node, RunnerConfig{
		Policy: policy,
		Command: []string{"sh", "-c", `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
`},
		Artifacts: ArtifactConfig{Dir: t.TempDir()},
	}, func(FenceEvent) { fenced.Store(true) })

	code, err := runner.Run(context.Background(), "att-upload-post-exit-cancel")
	if err != nil || code != 125 {
		t.Fatalf("Run = (%d, %v), want (125, nil)", code, err)
	}
	if fenced.Load() {
		t.Fatal("self-fence fired after post-exit CancelRequested during artifact upload")
	}
	if len(node.uploadOrder) != 1 || node.uploadOrder[0] != "a.txt" {
		t.Fatalf("uploadOrder = %v, want [a.txt] (b.txt must not start after CancelRequested)", node.uploadOrder)
	}
	node.mu.Lock()
	completed := node.completed
	node.mu.Unlock()
	if completed == nil || completed.ExitCode != 125 || completed.OutcomeClass == nil || *completed.OutcomeClass != "cancelled" {
		t.Fatalf("completed = %+v, want exit code 125 with outcome_class=cancelled", completed)
	}
}

func TestAttemptRunnerTickLeaseDoesNotResurrectFencedEpoch(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     150,
		ReaperIntervalMs:      15,
		FailoverBudgetMs:      15,
		SelfFenceMarginMs:     20,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	fenceCh, onFence := fenceChan()
	fence, err := NewSelfFence(policy, realClock{}, onFence)
	if err != nil {
		t.Fatal(err)
	}
	defer fence.Disarm()
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate RenewLease succeeding right after the fence fires while in flight:
	// tickLease must observe the fired epoch via SelfFence.Rearm and refuse to
	// resurrect a fresh epoch.
	var epoch <-chan struct{}
	node := &blockingRenewNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt: Attempt{
				ID:         "att-fence-race",
				FenceToken: 19,
			},
		},
		onRenew: func() (Attempt, error) {
			// Force the armed epoch to expire and fire before returning a fresh lease.
			select {
			case <-epoch:
			case <-time.After(2 * time.Second):
				t.Error("timed out waiting for fence epoch to fire during renew")
			}
			return Attempt{
				ID:               "att-fence-race",
				FenceToken:       19,
				LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
			}, nil
		},
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Command:        []string{"sh", "-c", "true"},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	epoch = fence.Arm(time.Now().Add(40 * time.Millisecond).UnixMilli())
	nextEpoch, _, fenced, _ := runner.tickLease(context.Background(), "att-fence-race", 19, Heartbeat{
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
	}, epoch, 0)
	if !fenced {
		t.Fatal("tickLease did not report fenced when epoch fired during RenewLease")
	}
	if nextEpoch != epoch {
		t.Fatal("tickLease resurrected a new fence epoch after fence fired")
	}
	if _, _, armed := fence.Deadlines(); armed {
		t.Fatal("SelfFence remained armed after fenced renewal race")
	}
	select {
	case <-fenceCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected fence callback")
	}
}

type blockingRenewNodePlane struct {
	fakeNodePlane
	onRenew func() (Attempt, error)
}

func (n *blockingRenewNodePlane) RenewLease(_ context.Context, _ string, _ int64) (Attempt, error) {
	return n.onRenew()
}

type hookedClock struct {
	mu    sync.Mutex
	t     time.Time
	onNow func()
}

func (c *hookedClock) Now() time.Time {
	c.mu.Lock()
	t := c.t
	hook := c.onNow
	c.onNow = nil
	c.mu.Unlock()
	if hook != nil {
		hook()
	}
	return t
}

func TestAttemptRunnerTickLeaseInterleavedFireDuringRearm(t *testing.T) {
	policy := RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     150,
		ReaperIntervalMs:      15,
		FailoverBudgetMs:      15,
		SelfFenceMarginMs:     20,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: 4096,
		NodeMaxResponseBytes:  65536,
	}
	now := time.Date(2026, 12, 27, 7, 30, 0, 0, time.UTC)
	clk := &hookedClock{t: now}
	fenceCh, onFence := fenceChan()
	fence, err := NewSelfFence(policy, clk, onFence)
	if err != nil {
		t.Fatal(err)
	}
	defer fence.Disarm()
	buf, err := NewLogBuffer(policy.OfflineLogBufferBytes)
	if err != nil {
		t.Fatal(err)
	}

	node := &blockingRenewNodePlane{
		fakeNodePlane: fakeNodePlane{
			attempt: Attempt{
				ID:         "att-fence-interleave",
				FenceToken: 23,
			},
		},
		onRenew: func() (Attempt, error) {
			return Attempt{
				ID:               "att-fence-interleave",
				FenceToken:       23,
				LeaseExpiresAtMs: now.Add(2 * time.Hour).UnixMilli(),
			}, nil
		},
	}
	runner, err := NewAttemptRunner(node, RunnerConfig{
		Policy:         policy,
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
		Command:        []string{"sh", "-c", "true"},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}

	epoch := fence.Arm(now.Add(time.Hour).UnixMilli())
	fence.mu.Lock()
	gen := fence.gen
	fence.mu.Unlock()

	// Fire the active watchdog generation inside Clock.Now(), right after
	// tickLease's RenewLease returns (and after any pre-Arm fenceFired check)
	// and before Rearm acquires SelfFence.mu.
	clk.mu.Lock()
	clk.onNow = func() {
		fence.fire(gen)
	}
	clk.mu.Unlock()

	nextEpoch, _, fenced, _ := runner.tickLease(context.Background(), "att-fence-interleave", 23, Heartbeat{
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20, DiskBytes: 1 << 20},
		AvailableSlots: 1,
	}, epoch, 0)
	if !fenced {
		t.Fatal("tickLease did not report fenced when fire(gen) interleaved before Rearm mutex")
	}
	if nextEpoch != epoch {
		t.Fatal("tickLease resurrected a new fence epoch instead of preserving the closed epoch")
	}
	select {
	case <-nextEpoch:
	default:
		t.Fatal("returned fence epoch is not closed")
	}
	if _, _, armed := fence.Deadlines(); armed {
		t.Fatal("SelfFence remained armed after interleaved fire(gen) during Rearm")
	}
	select {
	case <-fenceCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected fence callback")
	}
}
