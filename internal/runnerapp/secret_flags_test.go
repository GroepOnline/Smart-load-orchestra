package runnerapp

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func TestSecretFlagsAndEnvBindingsPopulatePrepareOptions(t *testing.T) {
	dir := t.TempDir()
	wsRoot := filepath.Join(dir, "ws")
	gitBase := filepath.Join(dir, "git")
	tmpfsEnv := filepath.Join(dir, "tmpfs-env")
	tmpfsCLI := filepath.Join(dir, "tmpfs-cli")

	// 1. Environment variables bind automatically via ApplyRunnerEnvBindings.
	t.Setenv("CHEF_RUNNER_SECRET_DELIVERY", "env")
	t.Setenv("CHEF_RUNNER_SECRET_TMPFS_ROOT", tmpfsEnv)

	var stderr bytes.Buffer
	fs, flags := newRunnerFlagSet(&stderr)
	if err := fs.Parse([]string{
		"--derive-job-command",
		"--workspace-root", wsRoot,
		"--git-base-url", gitBase,
		"--exec-env-allow", "PATH",
		"--repo-materialize-timeout-ms", "5000",
		"--toolchain-probe-timeout-ms", "1000",
	}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	state, err := runtime.ApplyRunnerEnvBindings(fs)
	if err != nil {
		t.Fatalf("ApplyRunnerEnvBindings: %v", err)
	}
	if !state.EnvApplied["secret-delivery"] || !state.EnvApplied["secret-tmpfs-root"] {
		t.Fatalf("expected env bindings for secret flags, got state=%+v", state)
	}
	deriv := flags.derivationInput()
	if deriv.secretDelivery != "env" || deriv.secretTmpfsRoot != tmpfsEnv {
		t.Fatalf("derivationInput from env = (%q, %q), want (env, %q)", deriv.secretDelivery, deriv.secretTmpfsRoot, tmpfsEnv)
	}

	// Non-sandboxed configuration preserves SecretDelivery and SecretTmpfsRoot.
	nonSandboxIn := attemptCLIInput{derivation: deriv}
	nonSandboxOpts := jobImpactPrepareOptionsFromCLI(nil, nil, nil, false, nil, nonSandboxIn)
	if nonSandboxOpts.SecretDelivery != "env" || nonSandboxOpts.SecretTmpfsRoot != tmpfsEnv {
		t.Fatalf("non-sandbox JobImpactPrepareOptions = (%q, %q), want (env, %q)", nonSandboxOpts.SecretDelivery, nonSandboxOpts.SecretTmpfsRoot, tmpfsEnv)
	}
	if violations := validateDerivationViolations(deriv); len(violations) != 0 {
		t.Fatalf("expected valid derivation with env secret flags, got %v", violations)
	}

	// 2. Explicit CLI flags override env vars and populate sandboxed configuration.
	fs2, flags2 := newRunnerFlagSet(&stderr)
	if err := fs2.Parse([]string{
		"--derive-job-command",
		"--workspace-root", wsRoot,
		"--git-base-url", gitBase,
		"--exec-env-allow", "PATH",
		"--repo-materialize-timeout-ms", "5000",
		"--toolchain-probe-timeout-ms", "1000",
		"--sandbox-isolation", "linux-sandbox",
		"--secret-delivery", "file",
		"--secret-tmpfs-root", tmpfsCLI,
	}); err != nil {
		t.Fatalf("parse explicit flags: %v", err)
	}
	if _, err := runtime.ApplyRunnerEnvBindings(fs2); err != nil {
		t.Fatalf("ApplyRunnerEnvBindings explicit: %v", err)
	}
	deriv2 := flags2.derivationInput()
	if deriv2.secretDelivery != "file" || deriv2.secretTmpfsRoot != tmpfsCLI {
		t.Fatalf("explicit CLI override = (%q, %q), want (file, %q)", deriv2.secretDelivery, deriv2.secretTmpfsRoot, tmpfsCLI)
	}
	sandboxIn := attemptCLIInput{derivation: deriv2}
	sandboxOpts := jobImpactPrepareOptionsFromCLI(nil, nil, nil, true, nil, sandboxIn)
	if sandboxOpts.SecretDelivery != "file" || sandboxOpts.SecretTmpfsRoot != tmpfsCLI {
		t.Fatalf("sandbox JobImpactPrepareOptions = (%q, %q), want (file, %q)", sandboxOpts.SecretDelivery, sandboxOpts.SecretTmpfsRoot, tmpfsCLI)
	}
}

func TestSecretDeliveryValidationRejectsUnsupportedModes(t *testing.T) {
	dir := t.TempDir()
	base := derivationCLIInput{
		enabled:           true,
		workspaceRoot:     filepath.Join(dir, "ws"),
		gitBaseURL:        filepath.Join(dir, "git"),
		execEnvAllow:      "PATH",
		repoMaterializeMS: 5000,
		toolchainProbeMS:  1000,
	}

	for _, okMode := range []string{"", "file", "env", " file ", " env "} {
		in := base
		in.secretDelivery = okMode
		if violations := validateDerivationViolations(in); len(violations) != 0 {
			t.Fatalf("mode %q should be valid, got violations: %v", okMode, violations)
		}
	}

	for _, badMode := range []string{"disk", "FILE", "ENV", "tmpfs"} {
		in := base
		in.secretDelivery = badMode
		violations := validateDerivationViolations(in)
		if len(violations) == 0 || !strings.Contains(strings.Join(violations, "; "), "--secret-delivery") {
			t.Fatalf("mode %q should fail --secret-delivery validation, got: %v", badMode, violations)
		}
	}

	// Secret flags without --derive-job-command must fail closed.
	if err := validateDerivationMode(derivationCLIInput{secretDelivery: "env"}); err == nil {
		t.Fatal("expected --secret-delivery without --derive-job-command to fail")
	}
	if err := validateDerivationMode(derivationCLIInput{secretTmpfsRoot: filepath.Join(dir, "shm")}); err == nil {
		t.Fatal("expected --secret-tmpfs-root without --derive-job-command to fail")
	}

	// Non-sandbox jobImpactPrepareFromAttemptCLI must not drop invalid secret delivery via shortcut.
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints:        []string{"http://127.0.0.1:18080"},
		SystemID:         "sys_01TESTSYSTEM000000000000",
		Token:            "tok",
		Version:          "0.1.0",
		RequestTimeout:   time.Second,
		MaxResponseBytes: 65536,
	})
	if err != nil {
		t.Fatal(err)
	}
	badIn := attemptCLIInput{derivation: base}
	badIn.derivation.secretDelivery = "unsupported"
	if _, _, _, err := jobImpactPrepareFromAttemptCLI(client, badIn); err == nil {
		t.Fatal("expected non-sandbox jobImpactPrepareFromAttemptCLI to reject unsupported secret delivery")
	}
}
