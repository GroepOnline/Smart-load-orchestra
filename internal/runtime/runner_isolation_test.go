package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestAttemptRunnerRefusesUnsandboxedNonHostIsolation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name                   string
		isolationClass         string
		preserveEmptyIsolation bool
	}{
		{name: "moby-rootless", isolationClass: string(domain.AdapterMobyRootless)},
		{name: "linux-sandbox", isolationClass: string(domain.AdapterLinuxSandbox)},
		{name: "empty", isolationClass: "", preserveEmptyIsolation: true},
		{name: "unknown", isolationClass: "custom-sandbox"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			marker := filepath.Join(t.TempDir(), "should-not-exist")
			node := &fakeNodePlane{
				preserveEmptyIsolation: tc.preserveEmptyIsolation,
				attempt: Attempt{
					ID:               "att_guard_" + tc.name,
					JobID:            "job_guard",
					FenceToken:       9,
					IsolationClass:   tc.isolationClass,
					LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
				},
			}
			prepare := func(context.Context, Attempt) (PreparedCommand, error) {
				return PreparedCommand{
					Argv: []string{"sh", "-c", "touch " + marker},
				}, nil
			}
			runner := newPrepareTestRunner(t, node, runnerTestPolicy(), prepare, nil)
			code, err := runner.Run(context.Background(), node.attempt.ID)
			if !errors.Is(err, ErrUnsupportedIsolationClass) {
				t.Fatalf("Run(%q) err=%v, want ErrUnsupportedIsolationClass", tc.isolationClass, err)
			}
			if code == 0 {
				t.Fatalf("Run(%q) exit code=%d, want non-zero", tc.isolationClass, code)
			}
			if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("host process executed despite missing SandboxSpec for %q", tc.isolationClass)
			}
			node.mu.Lock()
			comp := node.completed
			node.mu.Unlock()
			if comp == nil || comp.ExitCode == 0 {
				t.Fatalf("expected failed completion recorded via handlePreStartFailure, got %+v", comp)
			}
		})
	}
}

func TestAttemptRunnerAllowsExplicitHostModeWithoutSandbox(t *testing.T) {
	t.Parallel()

	for _, class := range []string{"process", string(domain.AdapterNodeDaemon)} {
		t.Run(class, func(t *testing.T) {
			t.Parallel()
			node := &fakeNodePlane{
				attempt: Attempt{
					ID:               "att_host_" + class,
					JobID:            "job_host",
					FenceToken:       11,
					IsolationClass:   class,
					LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(),
				},
			}
			prepare := func(context.Context, Attempt) (PreparedCommand, error) {
				return PreparedCommand{
					Argv: []string{"sh", "-c", "exit 0"},
				}, nil
			}
			runner := newPrepareTestRunner(t, node, runnerTestPolicy(), prepare, nil)
			code, err := runner.Run(context.Background(), node.attempt.ID)
			if err != nil || code != 0 {
				t.Fatalf("Run(%q) = (%d, %v), want (0, nil)", class, code, err)
			}
		})
	}
}

func TestPrepareSandboxSpecNeverReturnsNilForNonHostClass(t *testing.T) {
	t.Parallel()

	nilSpecDriver := &fakeSandboxDriver{
		name:      "nil-spec",
		supported: string(domain.AdapterMobyRootless),
		spec:      nil,
	}
	reg, err := NewSandboxRegistry(nilSpecDriver)
	if err != nil {
		t.Fatal(err)
	}
	p := &jobImpactPreparer{
		sandbox:        reg,
		requireSandbox: true,
	}
	checkout := &ExactRepoCheckout{Dir: t.TempDir(), Workspace: t.TempDir()}
	_, err = p.prepareSandboxSpec(
		context.Background(),
		Attempt{ID: "att_nil_spec", IsolationClass: string(domain.AdapterMobyRootless)},
		AttemptJob{JobID: "job_nil_spec"},
		checkout,
		nil,
		nil,
		[]string{"/bin/true"},
		nil,
		"",
	)
	if !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("prepareSandboxSpec with nil driver spec err=%v, want ErrUnsupportedIsolationClass", err)
	}

	hostOnly := &jobImpactPreparer{}
	_, err = hostOnly.prepareSandboxSpec(
		context.Background(),
		Attempt{ID: "att_host_moby", IsolationClass: string(domain.AdapterMobyRootless)},
		AttemptJob{JobID: "job_host_moby"},
		checkout,
		nil,
		nil,
		[]string{"/bin/true"},
		nil,
		"",
	)
	if !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("host-only prepareSandboxSpec for moby-rootless err=%v, want ErrUnsupportedIsolationClass", err)
	}
}
