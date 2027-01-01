package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cache"
)

func executableEnv(workspace string, allow []string) ([]string, error) {
	return cache.ExecutableEnv(workspace, allow, nil)
}

type fakeAttemptJobPlane struct {
	job       AttemptJob
	err       error
	attemptID string
	calls     int
	secondJob *AttemptJob
}

func (f *fakeAttemptJobPlane) GetAttemptJob(_ context.Context, attemptID string) (AttemptJob, error) {
	f.attemptID = attemptID
	f.calls++
	if f.calls > 1 && f.secondJob != nil {
		return *f.secondJob, f.err
	}
	return f.job, f.err
}

func validPrepareImpact(headSHA, treeSHA, command string) domain.JobImpact {
	return domain.JobImpact{
		WorkloadID:       "workload-test",
		WorkloadVersion:  "v1",
		Repo:             "org/repo",
		HeadSHA:          headSHA,
		TreeSHA:          treeSHA,
		Command:          command,
		LockfileDigest:   "sha256:3333333333333333333333333333333333333333333333333333333333333333",
		Platform:         goruntime.GOOS + "/" + goruntime.GOARCH,
		PolicyDigest:     "sha256:4444444444444444444444444444444444444444444444444444444444444444",
		ScanFreshnessSec: 60,
		ScannedAt:        time.Unix(1700000000, 0).UTC(),
		DependencyClosure: []domain.ImpactDependency{
			{Name: "dep", Digest: "sha256:5555555555555555555555555555555555555555555555555555555555555555"},
		},
		UnknownChanges: true,
	}
}

func newTestJobImpactPrepare(t *testing.T, remoteBase string, job AttemptJob) (PrepareCommand, string) {
	t.Helper()
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      workspaceRoot,
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := NewJobImpactPrepareCommand(&fakeAttemptJobPlane{job: job}, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return prepare, workspaceRoot
}

func TestJobImpactPrepareMaterializesExactTreeAndSanitizesEnvironment(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	impact := validPrepareImpact(sha, tree, "cat checked.txt")
	impact.FreshnessRef = "refs/heads/main"
	job := AttemptJob{JobID: "job_test", Impact: impact}
	prepare, workspaceRoot := newTestJobImpactPrepare(t, remoteBase, job)

	beforePrepare := time.Now()
	prepared, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	afterPrepare := time.Now()
	if err != nil {
		t.Fatal(err)
	}
	if prepared.WallClockUsageStartedAt.IsZero() || prepared.WallClockUsageStartedAt.Before(beforePrepare) || prepared.WallClockUsageStartedAt.After(afterPrepare) {
		t.Fatalf("wall-clock usage start=%s outside prepare window %s..%s", prepared.WallClockUsageStartedAt, beforePrepare, afterPrepare)
	}
	if len(prepared.Argv) != 3 || prepared.Argv[0] != "sh" || prepared.Argv[1] != "-c" || prepared.Argv[2] != "cat checked.txt" {
		t.Fatalf("argv=%v", prepared.Argv)
	}
	if _, err := os.Stat(filepath.Join(prepared.Dir, "checked.txt")); err != nil {
		t.Fatal(err)
	}
	joinedEnv := strings.Join(prepared.Env, "\n")
	workspace := filepath.Dir(prepared.Dir)
	if !strings.Contains(joinedEnv, "HOME="+workspace+"/home") || !strings.Contains(joinedEnv, "XDG_CACHE_HOME="+workspace+"/cache") {
		t.Fatalf("environment missing ephemeral home/cache: %q", joinedEnv)
	}
	if strings.Contains(joinedEnv, "GOPATH=") {
		t.Fatalf("environment carries GOPATH: %q", joinedEnv)
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("workspace entries after cleanup=%v", entries)
	}
}

func TestJobImpactPrepareFailsClosedOnIdentityOrPlatformMismatch(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	job := AttemptJob{JobID: "job_test", Impact: validPrepareImpact(sha, tree, "true")}
	prepare, workspaceRoot := newTestJobImpactPrepare(t, remoteBase, job)
	if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_other", IsolationClass: "process"}); err == nil {
		t.Fatal("job identity mismatch accepted")
	}

	job.Impact.Platform = "other/os"
	prepare, _ = newTestJobImpactPrepare(t, remoteBase, job)
	if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"}); err == nil {
		t.Fatal("platform mismatch accepted")
	}
	entries, err := os.ReadDir(workspaceRoot)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("mismatch materialized workspace entries=%v", entries)
	}
}

func TestJobImpactPreparePropagatesReadFailure(t *testing.T) {
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      t.TempDir(),
		RemoteBase:         "file:///tmp",
		MaterializeTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("read failed")
	prepare, err := NewJobImpactPrepareCommand(&fakeAttemptJobPlane{err: want}, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	beforePrepare := time.Now()
	_, err = prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if !errors.Is(err, want) {
		t.Fatalf("err=%v, want read failure", err)
	}
	var measured *measuredPreparationError
	if !errors.As(err, &measured) || measured.startedAt.IsZero() || measured.startedAt.Before(beforePrepare) || measured.startedAt.After(time.Now()) {
		t.Fatalf("preparation error missing bounded usage start: %v", err)
	}
}

func TestAttemptRunnerExecutesDerivedImpactCommandInExactTree(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	job := AttemptJob{JobID: "job_test", Impact: validPrepareImpact(sha, tree, "test \"$(cat checked.txt)\" = exact-content")}
	prepare, workspaceRoot := newTestJobImpactPrepare(t, remoteBase, job)
	node := &fakeNodePlane{attempt: Attempt{JobID: "job_test", FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), EstimatedUnits: 900}}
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
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	code, err := runner.Run(context.Background(), "att_test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("exit=%d", code)
	}
	node.mu.Lock()
	completed := node.completed
	node.mu.Unlock()
	if completed == nil || completed.MeasuredUsage == nil || *completed.MeasuredUsage < 1 || *completed.MeasuredUsage > 10 || *completed.MeasuredUsage == 900 {
		t.Fatalf("impact completion measured usage=%v, want positive wall-clock seconds distinct from estimate fallback", completed)
	}
	if completed.MeasuredDurationMS == nil || *completed.MeasuredDurationMS < 1 || *completed.MeasuredDurationMS > 10000 {
		t.Fatalf("impact completion measured duration=%v ms, want bounded positive wall-clock milliseconds", completed.MeasuredDurationMS)
	}
	entries, readErr := os.ReadDir(workspaceRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("derived workspace leaked entries=%v", entries)
	}
}

func TestAttemptRunnerCancelsPreparationAtSelfFence(t *testing.T) {
	node := &fakeNodePlane{disableRenew: true, attempt: Attempt{JobID: "job_test", FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(30 * time.Millisecond).UnixMilli()}}
	prepare := func(ctx context.Context, attempt Attempt) (PreparedCommand, error) {
		<-ctx.Done()
		return PreparedCommand{}, ctx.Err()
	}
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
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	code, err := runner.Run(context.Background(), "att_test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 125 {
		t.Fatalf("exit=%d, want self-fence cancellation 125", code)
	}
	node.mu.Lock()
	completed := node.completed
	node.mu.Unlock()
	if completed != nil {
		t.Fatalf("fenced preparation completed attempt: %+v", completed)
	}
}

func TestAttemptRunnerDoesNotStartAfterFenceEvenIfPrepareReturnsSuccess(t *testing.T) {
	node := &fakeNodePlane{disableRenew: true, attempt: Attempt{JobID: "job_test", FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(30 * time.Millisecond).UnixMilli()}}
	marker := filepath.Join(t.TempDir(), "started")
	prepare := func(ctx context.Context, attempt Attempt) (PreparedCommand, error) {
		<-ctx.Done()
		return PreparedCommand{Argv: []string{"sh", "-c", "printf started > \"$1\"", "sh", marker}}, nil
	}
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
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	code, err := runner.Run(context.Background(), "att_test")
	if err != nil {
		t.Fatal(err)
	}
	if code != 125 {
		t.Fatalf("exit=%d, want self-fence cancellation 125", code)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("command started after self-fence stat err=%v", err)
	}
}

func TestJobImpactPrepareCarriesExactExecutionTimeout(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	impact := validPrepareImpact(sha, tree, "true")
	// Allow the real Git checkout to finish even on a busy runner.
	timeoutSec := int64(60)
	impact.ExecutionTimeoutSec = &timeoutSec
	job := AttemptJob{JobID: "job_test", Impact: impact}
	prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)

	prepared, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = prepared.Cleanup() }()
	budget := time.Duration(timeoutSec) * time.Second
	wantDeadline := prepared.WallClockUsageStartedAt.Add(budget)
	if !prepared.TimeoutDeadline.Equal(wantDeadline) {
		t.Fatalf("deadline=%s, want %s", prepared.TimeoutDeadline, wantDeadline)
	}
	// The remaining budget was measured during prepare, before it returned.
	if left := time.Until(wantDeadline); left <= 0 || prepared.Timeout < left || prepared.Timeout >= budget {
		t.Fatalf("prepared timeout=%s, want at least %s and less than %s", prepared.Timeout, left, budget)
	}
}

func TestJobImpactPrepareRejectsInvalidExecutionTimeout(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	for _, timeoutSec := range []int64{0, -1, 9223372037} {
		impact := validPrepareImpact(sha, tree, "true")
		impact.ExecutionTimeoutSec = &timeoutSec
		job := AttemptJob{JobID: "job_test", Impact: impact}
		prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)
		if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"}); err == nil {
			t.Fatalf("execution timeout %d accepted", timeoutSec)
		}
	}
}

func TestJobImpactPrepareProbesExactToolchainReadback(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	bin := t.TempDir()
	probe := "#!/bin/sh\nprintf 'v22.23.2\\n'\n"
	if err := os.WriteFile(filepath.Join(bin, "node"), []byte(probe), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	impact := validPrepareImpact(sha, tree, "true")
	impact.ToolchainRequirements = []domain.ImpactToolchainRequirement{{Toolchain: domain.ToolchainNode, VersionSpec: "22", Action: "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"}}
	job := AttemptJob{JobID: "job_test", Impact: impact, ToolchainBindings: []domain.ToolchainBinding{{Toolchain: domain.ToolchainNode, VersionSpec: "22", Version: "22.23.2", ProbeOutput: "v22.23.2", ProbedAt: time.Unix(1700000000, 0).UTC()}}}
	prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)
	prepared, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}

	job.ToolchainBindings[0].Version = "24.22.3"
	job.ToolchainBindings[0].ProbeOutput = "v24.22.3"
	prepare, _ = newTestJobImpactPrepare(t, remoteBase, job)
	if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"}); err == nil {
		t.Fatal("mismatched toolchain probe readback accepted")
	}
}

func TestJobImpactPrepareProbesExactUVToolchainReadback(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	bin := t.TempDir()
	probe := "#!/bin/sh\nprintf 'uv 0.13.15 (x86_64-unknown-linux-gnu)\\n'\n"
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte(probe), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	impact := validPrepareImpact(sha, tree, "true")
	impact.ToolchainRequirements = []domain.ImpactToolchainRequirement{{Toolchain: domain.ToolchainUV, VersionSpec: "0.13.15", Action: "astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951"}}
	job := AttemptJob{JobID: "job_test", Impact: impact, ToolchainBindings: []domain.ToolchainBinding{{Toolchain: domain.ToolchainUV, VersionSpec: "0.13.15", Version: "0.13.15", ProbeOutput: "uv 0.13.15 (x86_64-unknown-linux-gnu)", ProbedAt: time.Unix(1700000000, 0).UTC()}}}
	prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)
	prepared, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}

	job.ToolchainBindings[0].ProbeOutput = "uv 0.13.14 (x86_64-unknown-linux-gnu)"
	prepare, _ = newTestJobImpactPrepare(t, remoteBase, job)
	if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"}); err == nil {
		t.Fatal("mismatched uv toolchain probe readback accepted")
	}
}

func TestJobImpactPrepareRejectsMissingOrExtraToolchainBindings(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	impact := validPrepareImpact(sha, tree, "true")
	impact.ToolchainRequirements = []domain.ImpactToolchainRequirement{{Toolchain: domain.ToolchainNode, VersionSpec: "22", Action: "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"}}
	job := AttemptJob{JobID: "job_test", Impact: impact}
	prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)
	if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"}); err == nil {
		t.Fatal("missing toolchain binding accepted")
	}
}

func TestAttemptRunnerMeasuresImpactPreparationFailure(t *testing.T) {
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      t.TempDir(),
		RemoteBase:         "file:///tmp",
		MaterializeTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	readErr := errors.New("read failed")
	prepare, err := NewJobImpactPrepareCommand(&fakeAttemptJobPlane{err: readErr}, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	node := &fakeNodePlane{attempt: Attempt{JobID: "job_test", FenceToken: 7, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), EstimatedUnits: 900}}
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
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	code, err := runner.Run(context.Background(), "att_test")
	if !errors.Is(err, readErr) {
		t.Fatalf("err=%v, want preparation read failure", err)
	}
	if code != 126 {
		t.Fatalf("exit=%d, want start failure 126", code)
	}
	node.mu.Lock()
	completed := node.completed
	node.mu.Unlock()
	if completed == nil || completed.MeasuredUsage == nil || *completed.MeasuredUsage < 0 || *completed.MeasuredUsage > 5 || *completed.MeasuredUsage == 900 {
		t.Fatalf("preparation failure measured usage=%v, want bounded impact preparation seconds distinct from estimate fallback", completed)
	}
	if completed.MeasuredDurationMS == nil || *completed.MeasuredDurationMS < 0 || *completed.MeasuredDurationMS > 5000 {
		t.Fatalf("preparation failure measured duration=%v ms, want bounded impact preparation milliseconds", completed.MeasuredDurationMS)
	}
	if completed.OutcomeClass == nil || *completed.OutcomeClass != string(domain.OutcomeClassInfraError) {
		t.Fatalf("preparation failure outcome=%v, want infra_error", completed.OutcomeClass)
	}
}

func TestJobImpactPrepareStopsBeforeStartWhenCancellationArrives(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	impact := validPrepareImpact(sha, tree, "printf started")
	first := AttemptJob{JobID: "job_test", Impact: impact}
	second := first
	second.CancelRequested = true
	plane := &fakeAttemptJobPlane{job: first, secondJob: &second}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: workspaceRoot, RemoteBase: remoteBase, MaterializeTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := NewJobImpactPrepareCommand(plane, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if !errors.Is(err, errCancellationRequested) {
		t.Fatalf("prepare err=%v, want cancellation requested", err)
	}
	if len(prepared.Argv) != 0 {
		t.Fatalf("cancelled preparation returned argv=%v", prepared.Argv)
	}
	if wallClockUsageStartedAtFromError(err).IsZero() {
		t.Fatalf("cancellation error lacks preparation measurement start: %v", err)
	}
	entries, readErr := os.ReadDir(workspaceRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("cancelled preparation leaked workspace entries=%v", entries)
	}
}

func TestJobImpactPrepareRejectsCancellationBeforeMaterialization(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	job := AttemptJob{JobID: "job_test", Impact: validPrepareImpact(sha, tree, "printf started"), CancelRequested: true}
	plane := &fakeAttemptJobPlane{job: job}
	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: workspaceRoot, RemoteBase: remoteBase, MaterializeTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := NewJobImpactPrepareCommand(plane, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if !errors.Is(err, errCancellationRequested) {
		t.Fatalf("prepare err=%v, want cancellation requested", err)
	}
	entries, readErr := os.ReadDir(workspaceRoot)
	if readErr != nil && !os.IsNotExist(readErr) {
		t.Fatal(readErr)
	}
	if readErr == nil && len(entries) != 0 {
		t.Fatalf("pre-cancelled preparation materialized workspace entries=%v", entries)
	}
}

func TestJobImpactPrepareProbesExactRustComponentReadback(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	bin := t.TempDir()
	probes := map[string]string{
		"rustc":   "#!/bin/sh\nprintf 'rustc 1.98.0 (012345678 2026-01-01)\\n'\n",
		"rustfmt": "#!/bin/sh\nprintf 'rustfmt 1.8.0-stable (0123456789 2026-01-01)\\n'\n",
		"cargo":   "#!/bin/sh\nif [ \"$1 $2\" = 'clippy --version' ]; then printf 'clippy 0.1.98 (0123456789 2026-01-01)\\n'; else exit 64; fi\n",
	}
	for name, probe := range probes {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(probe), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	impact := validPrepareImpact(sha, tree, "true")
	impact.ToolchainRequirements = []domain.ImpactToolchainRequirement{{Toolchain: domain.ToolchainRust, VersionSpec: "1.98.0", Action: "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca", Components: []string{domain.ToolchainComponentClippy, domain.ToolchainComponentRustfmt}}}
	job := AttemptJob{JobID: "job_test", Impact: impact, ToolchainBindings: []domain.ToolchainBinding{{
		Toolchain: domain.ToolchainRust, VersionSpec: "1.98.0", Version: "1.98.0", ProbeOutput: "rustc 1.98.0 (012345678 2026-01-01)", ProbedAt: time.Unix(1700000000, 0).UTC(),
		ComponentProbes: []domain.ToolchainComponentProbe{{Component: domain.ToolchainComponentClippy, ProbeOutput: "clippy 0.1.98 (0123456789 2026-01-01)"}, {Component: domain.ToolchainComponentRustfmt, ProbeOutput: "rustfmt 1.8.0-stable (0123456789 2026-01-01)"}},
	}}}
	prepare, _ := newTestJobImpactPrepare(t, remoteBase, job)
	prepared, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"})
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Cleanup(); err != nil {
		t.Fatal(err)
	}

	job.ToolchainBindings[0].ComponentProbes[1].ProbeOutput = "rustfmt 1.9.0-stable (0123456789 2026-01-01)"
	prepare, _ = newTestJobImpactPrepare(t, remoteBase, job)
	if _, err := prepare(context.Background(), Attempt{ID: "att_test", JobID: "job_test", IsolationClass: "process"}); err == nil {
		t.Fatal("mismatched rustfmt component probe readback accepted")
	}
}

func TestProbeToolchainsCancellationKillsProcessGroup(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("requires Unix process groups")
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	bin := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "probe-child.pid")
	script := "#!/bin/sh\nsleep 30 &\nprintf '%s\\n' \"$!\" > '" + pidFile + "'\nwait\n"
	if err := os.WriteFile(filepath.Join(bin, "go"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	preparer := &jobImpactPreparer{probeTimeout: 10 * time.Second}
	bindings := []domain.ToolchainBinding{{
		Toolchain:   domain.ToolchainGo,
		VersionSpec: "1.27",
		Version:     "1.27.0",
		ProbeOutput: "go version go1.27.0 linux/amd64",
		ProbedAt:    time.Unix(1700000000, 0).UTC(),
	}}
	env := []string{"PATH=" + os.Getenv("PATH")}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		errCh <- preparer.probeToolchains(ctx, bindings, env)
	}()

	childPID := waitForPIDFile(t, pidFile, 3*time.Second)
	t.Cleanup(func() { _ = syscall.Kill(childPID, syscall.SIGKILL) })
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("probeToolchains succeeded despite cancellation")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cancelled probeToolchains to return")
	}
	assertProcessGone(t, childPID)
}

func TestRunProbeCommandWaitDelayBoundsSurvivingDescendantWhenGroupKillFails(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("requires Unix process groups")
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	bin := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "probe-descendant.pid")
	script := "#!/bin/sh\nsleep 30 &\nprintf '%s\\n' \"$!\" > '" + pidFile + "'\nwait\n"
	probePath := filepath.Join(bin, "probe")
	if err := os.WriteFile(probePath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	origKill := killProcessGroupSignal
	killProcessGroupSignal = func(pid int, sig syscall.Signal) error {
		return syscall.EPERM
	}
	t.Cleanup(func() { killProcessGroupSignal = origKill })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, err := runProbeCommand(ctx, 150*time.Millisecond, []string{probePath}, os.Environ())
		errCh <- err
	}()

	childPID := waitForPIDFile(t, pidFile, 3*time.Second)
	t.Cleanup(func() { _ = syscall.Kill(childPID, syscall.SIGKILL) })
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("runProbeCommand succeeded despite cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runProbeCommand hung waiting on surviving descendant holding stdout")
	}
}

func envValuesForKey(env []string, key string) []string {
	prefix := key + "="
	var values []string
	for _, entry := range env {
		if after, ok := strings.CutPrefix(entry, prefix); ok {
			values = append(values, after)
		}
	}
	return values
}

func TestExecutableEnvSetsAndPreservesModCacheRWInGOFLAGS(t *testing.T) {
	t.Run("sets -modcacherw without leaking unallowlisted host GOFLAGS", func(t *testing.T) {
		t.Setenv("GOFLAGS", "-tags=hostonly")
		workspace := t.TempDir()
		env, err := executableEnv(workspace, []string{"PATH"})
		if err != nil {
			t.Fatal(err)
		}
		got := envValuesForKey(env, "GOFLAGS")
		if len(got) != 1 || got[0] != "-modcacherw" {
			t.Fatalf("GOFLAGS=%v, want [-modcacherw]", got)
		}
	})

	t.Run("preserves allowlisted GOFLAGS tokens and appends -modcacherw once", func(t *testing.T) {
		t.Setenv("GOFLAGS", "-trimpath -tags=netgo")
		workspace := t.TempDir()
		env, err := executableEnv(workspace, []string{"PATH", "GOFLAGS"})
		if err != nil {
			t.Fatal(err)
		}
		got := envValuesForKey(env, "GOFLAGS")
		if len(got) != 1 || got[0] != "-trimpath -tags=netgo -modcacherw" {
			t.Fatalf("GOFLAGS=%v, want [-trimpath -tags=netgo -modcacherw]", got)
		}
	})

	t.Run("does not duplicate -modcacherw when already present", func(t *testing.T) {
		for _, existing := range []string{"-modcacherw", "-trimpath -modcacherw -race", "--modcacherw", "-modcacherw=true"} {
			t.Setenv("GOFLAGS", existing)
			workspace := t.TempDir()
			env, err := executableEnv(workspace, []string{"PATH", "GOFLAGS"})
			if err != nil {
				t.Fatal(err)
			}
			got := envValuesForKey(env, "GOFLAGS")
			if len(got) != 1 || got[0] != existing {
				t.Fatalf("existing=%q: GOFLAGS=%v, want [%q]", existing, got, existing)
			}
		}
	})

	t.Run("still rejects GOMODCACHE override in env allowlist", func(t *testing.T) {
		if err := validateEnvAllowlist([]string{"PATH", "GOMODCACHE"}); err == nil {
			t.Fatal("GOMODCACHE allowlist override unexpectedly accepted")
		}
	})
}
