package runtime

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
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
	runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 0 {
		t.Fatalf("Run() = (%d, %v), want (0, nil)", code, err)
	}
	if !*cleaned {
		t.Fatal("expected workspace cleanup after completion")
	}
	if !node.uploadedBeforeFinish {
		t.Fatal("UploadArtifact was not called before CompleteAttempt")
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
	if !strings.Contains(joinedLogs, "skipped (duplicate artifact path): summary.txt") {
		t.Fatalf("expected duplicate artifact path skip log for workspace collision, got:\n%s", joinedLogs)
	}
	if !strings.Contains(joinedLogs, "artifacts: uploaded 4 file(s)") || !strings.Contains(joinedLogs, "skipped 1, failed 0") {
		t.Fatalf("missing artifact summary in logs:\n%s", joinedLogs)
	}
}

func TestAttemptRunnerRejectsSymlinksAndTraversal(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	script := `
ln -s "` + outside + `" "$CHEF_ARTIFACT_DIR/leak.txt"
ln -s "` + outside + `" escape.txt
printf 'safe' > "$CHEF_ARTIFACT_DIR/safe.txt"
`
	prepare, _ := prepareWorkspaceCommand(t, script, []string{"../secret.txt", "/etc/passwd", "escape.txt"}, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 0 {
		t.Fatalf("Run() = (%d, %v), want (0, nil)", code, err)
	}
	if len(node.uploads) != 1 || string(node.uploads["safe.txt"]) != "safe" {
		t.Fatalf("unexpected uploads: %v", node.uploads)
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "skipped (symlink)") || !strings.Contains(joinedLogs, "forbidden segment") {
		t.Fatalf("expected symlink and traversal skip messages in logs: %s", joinedLogs)
	}
}

func TestAttemptRunnerArtifactLimitsAndFailurePolicy(t *testing.T) {
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	script := `
printf '12345' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '1234567890' > "$CHEF_ARTIFACT_DIR/b.txt"
printf '12345' > "$CHEF_ARTIFACT_DIR/c.txt"
printf '12345' > "$CHEF_ARTIFACT_DIR/d.txt"
`
	prepare, _ := prepareWorkspaceCommand(t, script, nil, domain.ArtifactFailurePolicyFail)
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Prepare:   prepare,
		Artifacts: ArtifactConfig{MaxFiles: 2, MaxFileBytes: 6, MaxBytes: 8},
	})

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
	if !strings.Contains(joinedLogs, "max single-file bytes limit") || !strings.Contains(joinedLogs, "max bytes limit") {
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
			node := newArtifactFakeNodePlane(Attempt{
				ID:               "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
				FenceToken:       7,
				LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
			})
			node.uploadHook = func(_ context.Context, _ string, _ int64, _ string, _ []byte) error {
				return &APIError{Status: http.StatusNotImplemented, Problem: Problem{Title: "not implemented"}}
			}
			prepare, _ := prepareWorkspaceCommand(t, `printf 'ok' > "$CHEF_ARTIFACT_DIR/a.txt"; printf 'ok' > "$CHEF_ARTIFACT_DIR/b.txt"; printf 'ok' > "$CHEF_ARTIFACT_DIR/c.txt"`, nil, tc.policy)
			runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

			code, err := runner.Run(context.Background(), node.attempt.ID)
			if err != nil || code != tc.wantCode {
				t.Fatalf("Run() = (%d, %v), want (%d, nil)", code, err, tc.wantCode)
			}
			joinedLogs := strings.Join(node.logs, "\n")
			if !strings.Contains(joinedLogs, "HTTP 501") {
				t.Fatalf("expected HTTP 501 warning in logs: %s", joinedLogs)
			}
			if !strings.Contains(joinedLogs, "uploaded 0 file(s) (0 bytes), skipped 2, failed 1") {
				t.Fatalf("expected remaining 2 candidates counted as skipped after 501, got:\n%s", joinedLogs)
			}
		})
	}
}

func TestAttemptRunnerSelfFenceDuringArtifactUpload(t *testing.T) {
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		JobID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(80 * time.Millisecond).UnixMilli(),
	})
	node.renewErr = errors.New("renew unavailable")
	node.uploadHook = func(ctx context.Context, _ string, _ int64, _ string, _ []byte) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			return errors.New("expected fence cancellation")
		}
	}
	prepare, _ := prepareWorkspaceCommand(t, `printf 'ok' > "$CHEF_ARTIFACT_DIR/a.txt"`, nil, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 125 {
		t.Fatalf("Run() = (%d, %v), want (125, nil) on self-fence", code, err)
	}
	if node.completed != nil {
		t.Fatalf("CompleteAttempt should be skipped after self-fence, got %+v", node.completed)
	}
}

func TestAttemptRunnerGrowingFileRespectsMaxBytes(t *testing.T) {
	ws := t.TempDir()
	artDir := filepath.Join(ws, "artifacts")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	fileA := filepath.Join(artDir, "a.txt")
	fileB := filepath.Join(artDir, "b.txt")
	if err := os.WriteFile(fileA, []byte("1234"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("5678"), 0o600); err != nil {
		t.Fatal(err)
	}

	clk := newFakeTimerClock(time.Time{})
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_grow",
		JobID:            "job_grow",
		FenceToken:       7,
		LeaseExpiresAtMs: clk.Now().Add(time.Minute).UnixMilli(),
	})
	// While uploading a.txt (4 bytes), grow b.txt from 4 bytes to 10 bytes so total (14) exceeds MaxBytes (10).
	node.uploadHook = func(_ context.Context, _ string, _ int64, artifactPath string, _ []byte) error {
		if artifactPath == "a.txt" {
			return os.WriteFile(fileB, []byte("0123456789"), 0o600)
		}
		return nil
	}
	prepare := func(_ context.Context, _ Attempt) (PreparedCommand, error) {
		return PreparedCommand{
			Argv:        []string{"/bin/true"},
			Dir:         ws,
			ArtifactDir: artDir,
		}, nil
	}
	runner := newArtifactTestRunner(t, node, RunnerConfig{
		Prepare:   prepare,
		Artifacts: ArtifactConfig{MaxBytes: 10},
		Clock:     clk,
	})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil || code != 0 {
		t.Fatalf("Run() = (%d, %v), want (0, nil)", code, err)
	}
	if _, uploadedB := node.uploads["b.txt"]; uploadedB {
		t.Fatal("expected grown b.txt to be skipped instead of exceeding MaxBytes")
	}
	if string(node.uploads["a.txt"]) != "1234" {
		t.Fatalf("expected a.txt uploaded, got %v", node.uploads)
	}
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "artifacts: uploaded 1 file(s) (4 bytes), skipped 1, failed 0") {
		t.Fatalf("unexpected summary log:\n%s", joinedLogs)
	}
}

func TestAttemptRunnerArtifactContextCancelCountsAllRemaining(t *testing.T) {
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_cancel_count",
		JobID:            "job_cancel_count",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	node.uploadHook = func(_ context.Context, _ string, _ int64, _ string, _ []byte) error {
		if calls.Add(1) == 1 {
			cancel()
		}
		return nil
	}
	prepare, _ := prepareWorkspaceCommand(t, `
printf '1' > "$CHEF_ARTIFACT_DIR/a.txt"
printf '2' > "$CHEF_ARTIFACT_DIR/b.txt"
printf '3' > "$CHEF_ARTIFACT_DIR/c.txt"
`, nil, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

	// Run uses ctx; upload of a.txt cancels ctx before b.txt and c.txt are attempted.
	_, _ = runner.Run(ctx, node.attempt.ID)
	joinedLogs := strings.Join(node.logs, "\n")
	if !strings.Contains(joinedLogs, "artifacts: uploaded 1 file(s) (1 bytes), skipped 0, failed 2") {
		t.Fatalf("expected both remaining candidates counted as failed on ctx cancel, got:\n%s", joinedLogs)
	}
}

func TestAttemptRunnerCancellationDuringArtifactUploadReportsCancelled(t *testing.T) {
	node := newArtifactFakeNodePlane(Attempt{
		ID:               "att_cancel_upload",
		JobID:            "job_cancel_upload",
		FenceToken:       7,
		LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	node.cancelAfterRenew = 1
	node.uploadHook = func(_ context.Context, _ string, _ int64, _ string, _ []byte) error {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			node.mu.Lock()
			cancelled := node.attempt.CancelRequested
			node.mu.Unlock()
			if cancelled {
				// Give the supervisor loop a brief moment to record cancelRequested.
				time.Sleep(25 * time.Millisecond)
				return nil
			}
			time.Sleep(10 * time.Millisecond)
		}
		return errors.New("timed out waiting for supervisor renewal cancellation")
	}
	prepare, _ := prepareWorkspaceCommand(t, `printf 'ok' > "$CHEF_ARTIFACT_DIR/a.txt"`, nil, domain.ArtifactFailurePolicyWarn)
	runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

	code, err := runner.Run(context.Background(), node.attempt.ID)
	if err != nil {
		t.Fatalf("Run() err = %v", err)
	}
	if code == 0 {
		t.Fatalf("expected non-zero exit code when cancelled during artifact upload, got 0")
	}
	if node.completed == nil || node.completed.OutcomeClass == nil || *node.completed.OutcomeClass != string(domain.OutcomeClassCancelled) {
		t.Fatalf("expected OutcomeClass=%q, got %+v", domain.OutcomeClassCancelled, node.completed)
	}
}

func TestLeaseContextCancelsWhenFenceEpochFiresAfterSupervisorCancel(t *testing.T) {
	fenceCh := make(chan struct{})
	s := &attemptLeaseSupervisor{
		leaseLostCh:       make(chan struct{}),
		cancelRequestedCh: make(chan struct{}),
		state: leaseSupervisorState{
			fenceEpoch:      fenceCh,
			cancelRequested: true,
		},
	}
	ctx, cancel := s.LeaseContext(context.Background())
	defer cancel()

	close(fenceCh)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("expected LeaseContext to cancel when fenceEpoch closes")
	}
}

func TestArtifactConfigMaxFileBytesAndEnvAllowlistValidation(t *testing.T) {
	if err := (ArtifactConfig{MaxFileBytes: -1}).validateForMode(false); err == nil {
		t.Fatal("expected error for negative MaxFileBytes")
	}
	if err := (ArtifactConfig{MaxWalkEntries: -1}).validateForMode(false); err == nil {
		t.Fatal("expected error for negative MaxWalkEntries")
	}
	if err := (ArtifactConfig{MaxFileBytes: 100}).validateForMode(false); err == nil {
		t.Fatal("expected error for MaxFileBytes without Dir")
	}
	if err := (ArtifactConfig{MaxFileBytes: 100}).validateForMode(true); err != nil {
		t.Fatalf("expected MaxFileBytes without Dir allowed in derived mode, got %v", err)
	}
	if err := validateEnvAllowlist([]string{"PATH", "CHEF_ARTIFACT_DIR"}); err == nil {
		t.Fatal("expected CHEF_ARTIFACT_DIR to be rejected in exec-env-allow")
	}
}

func TestMatchGlobSegmentsBoundedRepeatedGlobstars(t *testing.T) {
	t.Parallel()
	repeated := strings.Split(strings.Repeat("**/", 40)+"x", "/")
	pathSegs := strings.Split("a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p/q/r/s/t/y", "/")

	start := time.Now()
	if matchGlobSegments(repeated, pathSegs) {
		t.Fatal("expected repeated globstars not to match mismatched tail")
	}
	pathMatch := append(append([]string(nil), pathSegs[:len(pathSegs)-1]...), "x")
	if !matchGlobSegments(repeated, pathMatch) {
		t.Fatal("expected repeated globstars to match tail x")
	}
	alternating := strings.Split("**/a/**/b/**/c/**/d/**/e/**/x", "/")
	deepMiss := strings.Split("a/b/a/b/c/a/b/c/d/a/b/c/d/e/a/b/c/d/e/z", "/")
	if matchGlobSegments(alternating, deepMiss) {
		t.Fatal("expected alternating globstars not to match mismatched tail")
	}
	deepHit := append(append([]string(nil), deepMiss[:len(deepMiss)-1]...), "x")
	if !matchGlobSegments(alternating, deepHit) {
		t.Fatal("expected alternating globstars to match tail x")
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("matchGlobSegments took %s; expected bounded polynomial time", elapsed)
	}
}

func TestArtifactCollectionWalkEntryCapAndBoundedContext(t *testing.T) {
	t.Run("walk entry cap bounds collection and fails under fail policy", func(t *testing.T) {
		node := newArtifactFakeNodePlane(Attempt{
			ID:               "att_walk_cap",
			JobID:            "job_walk_cap",
			FenceToken:       7,
			LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
		})
		script := `
mkdir -p out
for i in 1 2 3 4 5 6 7 8; do
  printf 'x' > "out/f${i}.txt"
done
`
		prepare, _ := prepareWorkspaceCommand(t, script, []string{"out/*.txt"}, domain.ArtifactFailurePolicyFail)
		runner := newArtifactTestRunner(t, node, RunnerConfig{
			Prepare:   prepare,
			Artifacts: ArtifactConfig{MaxWalkEntries: 4},
		})

		code, err := runner.Run(context.Background(), node.attempt.ID)
		if err != nil || code != 1 {
			t.Fatalf("Run() = (%d, %v), want (1, nil) when walk entry cap exceeded under fail policy", code, err)
		}
		joinedLogs := strings.Join(node.logs, "\n")
		if !strings.Contains(joinedLogs, "walk entry limit 4 exceeded") {
			t.Fatalf("expected walk entry limit log, got:\n%s", joinedLogs)
		}
	})

	t.Run("expired context aborts collection immediately", func(t *testing.T) {
		ws := t.TempDir()
		if err := os.WriteFile(filepath.Join(ws, "a.txt"), []byte("ok"), 0o600); err != nil {
			t.Fatal(err)
		}
		expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()

		c := newArtifactCollector(0)
		c.collectConventionDir(expiredCtx, ws)
		if !c.timedOut || len(c.candidates) != 0 {
			t.Fatalf("expected timedOut=true and 0 candidates on expired ctx, got timedOut=%v candidates=%d", c.timedOut, len(c.candidates))
		}

		c2 := newArtifactCollector(0)
		c2.collectDeclarativePaths(expiredCtx, ws, []string{"*.txt"})
		if !c2.timedOut || len(c2.candidates) != 0 {
			t.Fatalf("expected declarative timedOut=true and 0 candidates on expired ctx, got timedOut=%v candidates=%d", c2.timedOut, len(c2.candidates))
		}
	})
}

func TestAttemptRunnerZeroCollectedArtifactsUnderFailPolicy(t *testing.T) {
	cases := []struct {
		name     string
		paths    []string
		policy   domain.ArtifactFailurePolicy
		wantCode int
		wantLog  string
	}{
		{
			name:     "unmatched declarative paths under fail policy fails attempt",
			paths:    []string{"dist/*.bin"},
			policy:   domain.ArtifactFailurePolicyFail,
			wantCode: 1,
			wantLog:  "collection found 0 matching files under artifact_failure_policy=fail",
		},
		{
			name:     "empty convention dir under fail policy fails attempt",
			paths:    nil,
			policy:   domain.ArtifactFailurePolicyFail,
			wantCode: 1,
			wantLog:  "collection found 0 matching files under artifact_failure_policy=fail",
		},
		{
			name:     "unmatched declarative paths under warn policy succeeds",
			paths:    []string{"dist/*.bin"},
			policy:   domain.ArtifactFailurePolicyWarn,
			wantCode: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := newArtifactFakeNodePlane(Attempt{
				ID:               "att_zero_match",
				JobID:            "job_zero_match",
				FenceToken:       7,
				LeaseExpiresAtMs: time.Now().Add(time.Minute).UnixMilli(),
			})
			prepare, _ := prepareWorkspaceCommand(t, `mkdir -p "$CHEF_ARTIFACT_DIR"`, tc.paths, tc.policy)
			runner := newArtifactTestRunner(t, node, RunnerConfig{Prepare: prepare})

			code, err := runner.Run(context.Background(), node.attempt.ID)
			if err != nil || code != tc.wantCode {
				t.Fatalf("Run() = (%d, %v), want (%d, nil)", code, err, tc.wantCode)
			}
			if tc.wantLog != "" {
				joinedLogs := strings.Join(node.logs, "\n")
				if !strings.Contains(joinedLogs, tc.wantLog) {
					t.Fatalf("expected log %q, got:\n%s", tc.wantLog, joinedLogs)
				}
			}
		})
	}
}

func TestArtifactUploadTimeoutPrecedenceAndDerivedBound(t *testing.T) {
	t.Parallel()
	basePolicy := runnerTestPolicy()
	basePolicy.RunningLeaseTTLMs = 30000

	rDerived := &AttemptRunner{cfg: RunnerConfig{Policy: basePolicy}}
	if got := rDerived.artifactUploadTimeout(); got != 120*time.Second {
		t.Fatalf("derived timeout = %s, want 120s (4x running_lease_ttl_ms)", got)
	}

	policyWithTimeout := basePolicy
	policyWithTimeout.ArtifactUploadTimeoutMs = 45000
	rPolicy := &AttemptRunner{cfg: RunnerConfig{Policy: policyWithTimeout}}
	if got := rPolicy.artifactUploadTimeout(); got != 45*time.Second {
		t.Fatalf("policy timeout = %s, want 45s", got)
	}

	rExplicit := &AttemptRunner{cfg: RunnerConfig{
		Policy:    policyWithTimeout,
		Artifacts: ArtifactConfig{UploadTimeout: 15 * time.Second},
	}}
	if got := rExplicit.artifactUploadTimeout(); got != 15*time.Second {
		t.Fatalf("explicit timeout = %s, want 15s", got)
	}
}
