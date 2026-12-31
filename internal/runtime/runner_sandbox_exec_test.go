package runtime

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubProberDriver struct {
	name     string
	probeErr error
	probed   *int
}

func (s stubProberDriver) Name() string         { return s.name }
func (s stubProberDriver) Supports(string) bool { return false }
func (s stubProberDriver) Prepare(context.Context, SandboxRequest) (*SandboxSpec, error) {
	return nil, ErrUnsupportedIsolationClass
}
func (s stubProberDriver) Probe(context.Context) error {
	if s.probed != nil {
		*s.probed++
	}
	return s.probeErr
}

func TestSandboxRegistryProbe(t *testing.T) {
	t.Parallel()

	var nilReg *SandboxRegistry
	if err := nilReg.Probe(context.Background()); err != nil {
		t.Fatalf("nil registry Probe: %v", err)
	}

	var calls int
	okReg, err := NewSandboxRegistry(
		stubWarmImageDriver{name: "non-prober"},
		stubProberDriver{name: "prober-ok", probed: &calls},
	)
	if err != nil {
		t.Fatalf("NewSandboxRegistry: %v", err)
	}
	if err := okReg.Probe(context.Background()); err != nil {
		t.Fatalf("okReg.Probe: %v", err)
	}
	if calls != 1 {
		t.Fatalf("probe calls = %d, want 1", calls)
	}

	errWant := errors.New("daemon unavailable")
	failReg, err := NewSandboxRegistry(
		stubProberDriver{name: "prober-fail", probeErr: errWant},
	)
	if err != nil {
		t.Fatalf("NewSandboxRegistry: %v", err)
	}
	err = failReg.Probe(context.Background())
	if !errors.Is(err, errWant) {
		t.Fatalf("failReg.Probe err = %v, want %v", err, errWant)
	}
}

func TestBuildSandboxRegistryValidation(t *testing.T) {
	t.Parallel()

	reg, ok, err := BuildSandboxRegistry(SandboxRegistryConfig{})
	if err != nil || ok || reg != nil {
		t.Fatalf("empty config = (%v, %v, %v), want (nil, false, nil)", reg, ok, err)
	}

	if _, _, err := BuildSandboxRegistry(SandboxRegistryConfig{
		Classes: []string{"unknown-class"},
	}); err == nil || !strings.Contains(err.Error(), "unsupported --sandbox-isolation") {
		t.Fatalf("unknown class err = %v, want unsupported isolation error", err)
	}

	if _, _, err := BuildSandboxRegistry(SandboxRegistryConfig{
		Classes:    []string{string(domain.AdapterLinuxSandbox)},
		CgroupRoot: "relative/cgroup",
	}); err == nil || !strings.Contains(err.Error(), "cgroup v2 manager") {
		t.Fatalf("invalid cgroup root err = %v, want cgroup v2 manager error", err)
	}

	if _, _, err := BuildSandboxRegistry(SandboxRegistryConfig{
		Classes:  []string{string(domain.AdapterMobyRootless)},
		MobyHost: "tcp://127.0.0.1:2375",
	}); err == nil || !strings.Contains(err.Error(), "moby-rootless driver") {
		t.Fatalf("invalid moby host err = %v, want moby-rootless driver error", err)
	}

	reg, ok, err = BuildSandboxRegistry(SandboxRegistryConfig{
		Classes:         []string{string(domain.AdapterLinuxSandbox)},
		PidsMax:         64,
		NetworkIsolated: true,
	})
	if err != nil || !ok || reg == nil {
		t.Fatalf("linux-sandbox BuildSandboxRegistry = (%v, %v, %v), want valid registry", reg, ok, err)
	}
	if !reg.Supports(string(domain.AdapterLinuxSandbox)) {
		t.Fatal("expected registry to support linux-sandbox")
	}
}

func TestContainerExitError(t *testing.T) {
	t.Parallel()

	errInner := errors.New("oom killed")
	wrapped := &containerExitError{code: 137, err: errInner}
	if wrapped.Error() != errInner.Error() {
		t.Fatalf("wrapped.Error() = %q, want %q", wrapped.Error(), errInner.Error())
	}
	if !errors.Is(wrapped, errInner) {
		t.Fatal("expected errors.Is(wrapped, errInner) to be true")
	}

	plain := &containerExitError{code: 42}
	if !strings.Contains(plain.Error(), "42") {
		t.Fatalf("plain.Error() = %q, want exit code 42", plain.Error())
	}
	if plain.Unwrap() != nil {
		t.Fatalf("plain.Unwrap() = %v, want nil", plain.Unwrap())
	}
}

func newDirectSandboxTestRunner(t *testing.T, clock *fakeTimerClock, node *fakeNodePlane, extCancel <-chan struct{}, spec *SandboxSpec) *AttemptRunner {
	t.Helper()
	policy := runnerTestPolicy()
	fence, err := NewSelfFence(policy, clock, func(FenceEvent) {})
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
		ExternalCancel: extCancel,
		Prepare: func(context.Context, Attempt) (PreparedCommand, error) {
			return PreparedCommand{
				Argv:    spec.Argv,
				Dir:     spec.Dir,
				Sandbox: spec,
				Cleanup: spec.Cleanup,
			}, nil
		},
	}, fence, buf)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestAttemptRunnerDirectSandboxSuccessAndNonZero(t *testing.T) {
	t.Parallel()

	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	digestCopy := digest
	clock := newFakeTimerClock(time.Time{})

	var cleanups atomic.Int32
	node := &fakeNodePlane{
		attempt: Attempt{
			FenceToken:       1,
			LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(),
		},
	}
	spec := &SandboxSpec{
		Argv:           []string{"/bin/true"},
		Dir:            t.TempDir(),
		ExecutorDigest: &digestCopy,
		Execute: func(_ context.Context, stdout, stderr io.Writer) (int, error) {
			_, _ = io.WriteString(stdout, "hello-stdout\n")
			_, _ = io.WriteString(stderr, "hello-stderr\n")
			return 0, nil
		},
		Cleanup: func() error {
			cleanups.Add(1)
			return nil
		},
	}
	runner := newDirectSandboxTestRunner(t, clock, node, nil, spec)
	code, err := runner.Run(context.Background(), "att-direct-ok")
	if err != nil || code != 0 {
		t.Fatalf("runner.Run success path = (%d, %v), want (0, nil)", code, err)
	}
	if cleanups.Load() != 1 {
		t.Fatalf("cleanup calls = %d, want 1", cleanups.Load())
	}
	node.mu.Lock()
	comp := node.completed
	logs := append([]string(nil), node.logs...)
	node.mu.Unlock()
	if comp == nil || comp.ExitCode != 0 || comp.ExecutorDigest == nil || *comp.ExecutorDigest != digest {
		t.Fatalf("unexpected completion: %+v", comp)
	}
	joined := strings.Join(logs, "\n")
	if !strings.Contains(joined, "hello-stdout") || !strings.Contains(joined, "hello-stderr") {
		t.Fatalf("expected stdout and stderr in logs, got %q", joined)
	}

	failNode := &fakeNodePlane{
		attempt: Attempt{
			FenceToken:       2,
			LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(),
		},
	}
	failSpec := &SandboxSpec{
		Argv: []string{"/bin/false"},
		Dir:  t.TempDir(),
		Execute: func(_ context.Context, _, _ io.Writer) (int, error) {
			return 23, errors.New("workload failed")
		},
	}
	failRunner := newDirectSandboxTestRunner(t, clock, failNode, nil, failSpec)
	failCode, err := failRunner.Run(context.Background(), "att-direct-fail")
	if err != nil || failCode != 23 {
		t.Fatalf("runner.Run non-zero path = (%d, %v), want (23, nil)", failCode, err)
	}
	failNode.mu.Lock()
	failComp := failNode.completed
	failNode.mu.Unlock()
	if failComp == nil || failComp.ExitCode != 23 {
		t.Fatalf("expected failed completion with exit code 23, got %+v", failComp)
	}
}

func TestAttemptRunnerDirectSandboxExternalCancel(t *testing.T) {
	t.Parallel()

	clock := newFakeTimerClock(time.Time{})
	extCancel := make(chan struct{})
	started := make(chan struct{})
	var cleanups atomic.Int32
	node := &fakeNodePlane{
		attempt: Attempt{
			FenceToken:       3,
			LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(),
		},
	}
	spec := &SandboxSpec{
		Argv: []string{"/bin/sleep", "60"},
		Dir:  t.TempDir(),
		Execute: func(ctx context.Context, _, _ io.Writer) (int, error) {
			close(started)
			<-ctx.Done()
			return 137, ctx.Err()
		},
		Cleanup: func() error {
			cleanups.Add(1)
			return nil
		},
	}
	runner := newDirectSandboxTestRunner(t, clock, node, extCancel, spec)
	type runResult struct {
		code int
		err  error
	}
	resCh := make(chan runResult, 1)
	go func() {
		code, err := runner.Run(context.Background(), "att-direct-cancel")
		resCh <- runResult{code: code, err: err}
	}()
	<-started
	close(extCancel)
	res := <-resCh
	if res.err != nil {
		t.Fatalf("runner.Run external cancel: %v", res.err)
	}
	if cleanups.Load() != 1 {
		t.Fatalf("cleanup calls = %d, want 1", cleanups.Load())
	}
	node.mu.Lock()
	comp := node.completed
	node.mu.Unlock()
	if comp == nil || comp.ExitCode != 125 || comp.OutcomeClass == nil || *comp.OutcomeClass != "cancelled" {
		t.Fatalf("expected cancelled completion (exit 125, outcome cancelled), got %+v", comp)
	}
}
