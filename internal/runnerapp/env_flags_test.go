package runnerapp

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func writeTestEd25519KeyPEM(t *testing.T, dir, name string) string {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, name)
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	if err := os.WriteFile(p, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRunnerDaemonEnvBindingWithOAuthDPoPNoTokenFile(t *testing.T) {
	isolateRunnerAuthEnv(t)
	dir := t.TempDir()
	clientKey := writeTestEd25519KeyPEM(t, dir, "client-assertion.pem")
	dpopKey := writeTestEd25519KeyPEM(t, dir, "dpop-signing.pem")
	policyPath := filepath.Join("..", "..", "configs", "bootstrap", "platform-policy.json")

	t.Setenv("CHEF_RUNNER_TOKEN_FILE", "")
	t.Setenv("CHEF_RUNNER_TIMERS_FILE", policyPath)
	t.Setenv("CHEF_RUNNER_NODE_ENDPOINTS", "https://node.example.internal:8080")
	t.Setenv("CHEF_RUNNER_SYSTEM_ID", "sys_01J00000000000000000000000")
	t.Setenv("CHEF_RUNNER_CPU_MILLIS", "8000")
	t.Setenv("CHEF_RUNNER_MEMORY_BYTES", "17179869184")
	t.Setenv("CHEF_RUNNER_DISK_BYTES", "107374182400")
	t.Setenv("CHEF_RUNNER_AVAILABLE_SLOTS", "2")
	t.Setenv("CHEF_RUNNER_WORKSPACE_ROOT", filepath.Join(dir, "workspaces"))
	t.Setenv("CHEF_RUNNER_GIT_BASE_URL", "https://git.example.internal")
	t.Setenv("CHEF_RUNNER_REPO_MATERIALIZE_TIMEOUT_MS", "120000")
	t.Setenv("CHEF_RUNNER_TOOLCHAIN_PROBE_TIMEOUT_MS", "10000")
	t.Setenv("CHEF_RUNNER_EXEC_ENV_ALLOW", "PATH")

	t.Setenv(auth.EnvAuthTokenURL, "https://auth.example.internal/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "chef-runner-host-1")
	t.Setenv(auth.EnvAuthMethod, "private_key_jwt")
	t.Setenv(auth.EnvAuthPrivateKeyFile, clientKey)
	t.Setenv(auth.EnvAuthDPoPKeyFile, dpopKey)

	var stderr bytes.Buffer
	fs, flags := newRunnerFlagSet(&stderr)
	if err := fs.Parse([]string{"--daemon", "--derive-job-command"}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	if _, err := runtime.ApplyRunnerEnvBindings(fs); err != nil {
		t.Fatalf("ApplyRunnerEnvBindings: %v", err)
	}
	if code, done := validateRunnerInvocation(fs, *flags.actions.runAttempt, *flags.actions.runNext, *flags.actions.daemonMode, *flags.actions.showVersion, *flags.actions.checkPSI, *flags.actions.validateTimers, *flags.enroll.enabled, &stderr); done {
		t.Fatalf("validateRunnerInvocation failed: code=%d stderr=%q", code, stderr.String())
	}

	tFlags := flags.timers
	nFlags := flags.node
	cFlags := flags.capacity
	in, err := loadAttemptCLIInput(fs, strings.NewReader(""), "",
		*nFlags.endpoints, *nFlags.systemID, *nFlags.tokenFile, flags.oauthInput(),
		*cFlags.cpuMillis, *cFlags.memoryBytes, *cFlags.diskBytes, *cFlags.availableSlots,
		*tFlags.timersJSON, *tFlags.timersFile,
		*tFlags.hbMS, *tFlags.acceptMS, *tFlags.runningMS, *tFlags.reaperMS, *tFlags.failoverMS,
		*tFlags.marginMS, *tFlags.outputDrainMS, *tFlags.bufferBytes, *tFlags.nodeResponseBytes,
		flags.derivationInput(), flags.artifacts.input(), fs.Args())
	if err != nil {
		t.Fatalf("loadAttemptCLIInput with OAuth+DPoP env and no CHEF_RUNNER_TOKEN_FILE failed: %v", err)
	}
	if in.tokenFile != "" {
		t.Errorf("tokenFile = %q; want empty", in.tokenFile)
	}
	if in.systemID != "sys_01J00000000000000000000000" || in.cpuMillis != 8000 || in.memoryBytes != 17179869184 || in.availableSlots != 2 {
		t.Errorf("unexpected env-bound input: %+v", in)
	}
	ts, err := buildRunnerTokenSource(in)
	if err != nil {
		t.Fatalf("buildRunnerTokenSource: %v", err)
	}
	if _, err := buildDaemon(in, ts, &bytes.Buffer{}, &stderr); err != nil {
		t.Fatalf("buildDaemon: %v", err)
	}
}

func TestRunnerEnvBindingCLIOverridesEnv(t *testing.T) {
	isolateRunnerAuthEnv(t)
	t.Setenv("CHEF_RUNNER_NODE_ENDPOINTS", "https://env.example.internal:8080")
	t.Setenv("CHEF_RUNNER_CPU_MILLIS", "4000")
	t.Setenv("CHEF_RUNNER_ARTIFACT_MAX_FILES", "10")
	t.Setenv("CHEF_RUNNER_REQUEST_TIMEOUT", "15s")
	t.Setenv("CHEF_RUNNER_DERIVE_JOB_COMMAND", "true")

	fs, flags := newRunnerFlagSet(&bytes.Buffer{})
	if err := fs.Parse([]string{
		"--node-endpoints", "https://cli.example.internal:9443",
		"--cpu-millis", "12000",
		"--artifact-max-files", "25",
		"--request-timeout", "3s",
		"--derive-job-command=false",
	}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	if _, err := runtime.ApplyRunnerEnvBindings(fs); err != nil {
		t.Fatalf("ApplyRunnerEnvBindings: %v", err)
	}
	if *flags.node.endpoints != "https://cli.example.internal:9443" {
		t.Errorf("nodeEndpoints = %q; want CLI override", *flags.node.endpoints)
	}
	if *flags.capacity.cpuMillis != 12000 {
		t.Errorf("cpuMillis = %d; want 12000", *flags.capacity.cpuMillis)
	}
	if *flags.artifacts.maxFiles != 25 {
		t.Errorf("artifact-max-files = %d; want 25", *flags.artifacts.maxFiles)
	}
	if *flags.enroll.requestTimeout != 3*time.Second {
		t.Errorf("request-timeout = %v; want 3s", *flags.enroll.requestTimeout)
	}
	if *flags.derivation.enabled {
		t.Errorf("deriveJobCommand = true; want false from CLI override")
	}
}

func TestRunnerEnvBindingInvalidValuesFailFast(t *testing.T) {
	isolateRunnerAuthEnv(t)

	cases := []struct {
		name   string
		envKey string
		envVal string
	}{
		{name: "invalid int64", envKey: "CHEF_RUNNER_CPU_MILLIS", envVal: "not-an-int"},
		{name: "invalid int", envKey: "CHEF_RUNNER_ARTIFACT_MAX_FILES", envVal: "twelve"},
		{name: "invalid duration", envKey: "CHEF_RUNNER_REQUEST_TIMEOUT", envVal: "forever"},
		{name: "invalid bool", envKey: "CHEF_RUNNER_DERIVE_JOB_COMMAND", envVal: "maybe"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.envKey, tc.envVal)
			code, _, errOut := runCLI(t, "--daemon")
			if code != 2 {
				t.Fatalf("code=%d; want 2 (stderr=%q)", code, errOut)
			}
			if !strings.Contains(errOut, tc.envKey) {
				t.Fatalf("stderr = %q; want error naming %s", errOut, tc.envKey)
			}
		})
	}
}

func TestRunnerValidateTimersUsesTimersFileEnv(t *testing.T) {
	policyPath := filepath.Join("..", "..", "configs", "bootstrap", "platform-policy.json")
	t.Setenv("CHEF_RUNNER_TIMERS_FILE", policyPath)

	code, out, errOut := runCLI(t, "--validate-timers")
	if code != 0 {
		t.Fatalf("code=%d out=%q err=%q; want 0", code, out, errOut)
	}
	if !strings.Contains(out, `"valid": true`) {
		t.Fatalf("unexpected output: %s", out)
	}
}

func TestSystemdUnitHasNoEnvExpansionsInExecStart(t *testing.T) {
	unitPath := filepath.Join("..", "..", "configs", "systemd", "chef-runner.service")
	raw, err := os.ReadFile(unitPath)
	if err != nil {
		t.Fatalf("read %s: %v", unitPath, err)
	}
	content := string(raw)
	if strings.Contains(content, "${CHEF_RUNNER_") {
		t.Fatalf("chef-runner.service must not contain ${CHEF_RUNNER_*} shell expansions:\n%s", content)
	}
	wantExec := "ExecStart=/usr/local/bin/chef-runner --daemon --derive-job-command"
	if !strings.Contains(content, wantExec) {
		t.Fatalf("chef-runner.service missing %q:\n%s", wantExec, content)
	}
}
