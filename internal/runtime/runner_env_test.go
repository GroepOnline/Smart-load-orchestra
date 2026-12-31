package runtime

import (
	"errors"
	"flag"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestApplyRunnerEnvBindingsPrecedenceAndErrors(t *testing.T) {
	t.Setenv("CHEF_RUNNER_CPU_MILLIS", "6000")
	t.Setenv("CHEF_RUNNER_REQUEST_TIMEOUT", "7s")
	t.Setenv("CHEF_RUNNER_DERIVE_JOB_COMMAND", "true")
	t.Setenv("CHEF_RUNNER_TIMERS_FILE", "/etc/chef-runner/platform-policy.json")

	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	cpu := fs.Int64("cpu-millis", 0, "")
	reqTO := fs.Duration("request-timeout", 0, "")
	derive := fs.Bool("derive-job-command", false, "")
	timersFile := fs.String("timers-file", "", "")
	timersJSON := fs.String("timers-json", "", "")
	if err := fs.Parse([]string{"--timers-json", `{"heartbeat_interval_ms":1000}`}); err != nil {
		t.Fatal(err)
	}

	state, err := ApplyRunnerEnvBindings(fs)
	if err != nil {
		t.Fatalf("ApplyRunnerEnvBindings: %v", err)
	}
	if *cpu != 6000 || !state.IsProvided("cpu-millis") {
		t.Errorf("cpu = %d (provided=%v); want 6000", *cpu, state.IsProvided("cpu-millis"))
	}
	if *reqTO != 7*time.Second {
		t.Errorf("request-timeout = %v; want 7s", *reqTO)
	}
	if !*derive {
		t.Errorf("derive-job-command = false; want true")
	}
	if *timersFile != "" || *timersJSON == "" {
		t.Errorf("timersFile=%q timersJSON=%q; explicit --timers-json must suppress CHEF_RUNNER_TIMERS_FILE", *timersFile, *timersJSON)
	}

	// Invalid duration env fails fast naming the variable.
	t.Setenv("CHEF_RUNNER_REQUEST_TIMEOUT", "not-a-duration")
	fs2 := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	_ = fs2.Duration("request-timeout", 0, "")
	if err := fs2.Parse(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyRunnerEnvBindings(fs2); err == nil || !strings.Contains(err.Error(), "CHEF_RUNNER_REQUEST_TIMEOUT") {
		t.Fatalf("err = %v; want error naming CHEF_RUNNER_REQUEST_TIMEOUT", err)
	}
}

func TestWriteEnrollEnvFilePermissionsAndSecretRedaction(t *testing.T) {
	t.Setenv(auth.EnvAuthClientSecret, "top-secret-must-not-leak")
	t.Setenv(auth.EnvAuthToken, "bearer-secret-must-not-leak")

	dir := t.TempDir()
	outPath := filepath.Join(dir, "chef-runner.env")
	err := WriteEnrollEnvFile(outPath, EnrollEnvFileSpec{
		Endpoints:         []string{"https://node1.example.internal", "https://node2.example.internal"},
		SystemID:          "sys_01JTEST",
		Capacity:          Capacity{CPUMillis: 4000, MemoryBytes: 8589934592, DiskBytes: 42949672960},
		AvailableSlots:    2,
		OAuthTokenURL:     "https://auth.example.internal/oauth/token",
		OAuthClientID:     "runner-1",
		OAuthMethod:       "client_credentials",
		OAuthSecretFile:   "/etc/chef-runner/client-secret",
		GitBaseURL:        "https://git.example.internal",
		RepoMaterializeMS: 120000,
		ToolchainProbeMS:  10000,
	})
	if err != nil {
		t.Fatalf("WriteEnrollEnvFile: %v", err)
	}

	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o640 {
		t.Fatalf("mode = %04o; want 0640", info.Mode().Perm())
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, want := range []string{
		"CHEF_RUNNER_SYSTEM_ID=sys_01JTEST",
		"CHEF_RUNNER_NODE_ENDPOINTS=https://node1.example.internal,https://node2.example.internal",
		"CHEF_AUTH_CLIENT_SECRET_FILE=/etc/chef-runner/client-secret",
		"CHEF_RUNNER_GIT_BASE_URL=https://git.example.internal",
		"CHEF_RUNNER_REPO_MATERIALIZE_TIMEOUT_MS=120000",
		"CHEF_RUNNER_TOOLCHAIN_PROBE_TIMEOUT_MS=10000",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	for _, forbidden := range []string{"top-secret-must-not-leak", "bearer-secret-must-not-leak"} {
		if strings.Contains(text, forbidden) {
			t.Errorf("leaked secret %q in:\n%s", forbidden, text)
		}
	}

	if err := ValidateEnvFilePath("bad\npath"); err == nil {
		t.Fatal("expected control character path validation error")
	}
	if err := WriteEnrollEnvFile(outPath, EnrollEnvFileSpec{}); err == nil {
		t.Fatal("expected error when SystemID is empty")
	}
}

func TestApplyRunnerEnvBindingsConflictingTimerEnvVarsFailClosed(t *testing.T) {
	t.Setenv("CHEF_RUNNER_CPU_MILLIS", "6000")
	t.Setenv("CHEF_RUNNER_TIMERS_FILE", "/etc/chef-runner/platform-policy.json")
	t.Setenv("CHEF_RUNNER_TIMERS_JSON", `{"heartbeat_interval_ms":1000}`)

	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	cpu := fs.Int64("cpu-millis", 1000, "")
	timersFile := fs.String("timers-file", "", "")
	timersJSON := fs.String("timers-json", "", "")
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}

	state, err := ApplyRunnerEnvBindings(fs)
	if err == nil || !strings.Contains(err.Error(), "CHEF_RUNNER_TIMERS_FILE") || !strings.Contains(err.Error(), "CHEF_RUNNER_TIMERS_JSON") {
		t.Fatalf("err = %v; want explicit conflict naming both CHEF_RUNNER_TIMERS_FILE and CHEF_RUNNER_TIMERS_JSON", err)
	}
	if *cpu != 1000 || *timersFile != "" || *timersJSON != "" || len(state.EnvApplied) != 0 {
		t.Fatalf("expected rollback on conflict: cpu=%d timersFile=%q timersJSON=%q envApplied=%v", *cpu, *timersFile, *timersJSON, state.EnvApplied)
	}

	// Explicit CLI --timers-json overrides both env vars without conflict.
	fsCLI := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	cliFile := fsCLI.String("timers-file", "", "")
	cliJSON := fsCLI.String("timers-json", "", "")
	if err := fsCLI.Parse([]string{"--timers-json", `{"heartbeat_interval_ms":2000}`}); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyRunnerEnvBindings(fsCLI); err != nil {
		t.Fatalf("ApplyRunnerEnvBindings with explicit CLI override: %v", err)
	}
	if *cliFile != "" || *cliJSON != `{"heartbeat_interval_ms":2000}` {
		t.Fatalf("cliFile=%q cliJSON=%q; explicit CLI flag must override conflicting timer env vars", *cliFile, *cliJSON)
	}
}

func TestApplyRunnerEnvBindingsTimerTuningSuppressesTimersFileAndJSON(t *testing.T) {
	t.Setenv("CHEF_RUNNER_HEARTBEAT_INTERVAL_MS", "2500")
	t.Setenv("CHEF_RUNNER_TIMERS_FILE", "/etc/chef-runner/platform-policy.json")
	t.Setenv("CHEF_RUNNER_TIMERS_JSON", `{"heartbeat_interval_ms":1000}`)

	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	hbMS := fs.Int64("heartbeat-interval-ms", 0, "")
	timersFile := fs.String("timers-file", "", "")
	timersJSON := fs.String("timers-json", "", "")
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}

	state, err := ApplyRunnerEnvBindings(fs)
	if err != nil {
		t.Fatalf("ApplyRunnerEnvBindings: %v", err)
	}
	if *hbMS != 2500 || !state.EnvApplied["heartbeat-interval-ms"] {
		t.Fatalf("heartbeat-interval-ms = %d (envApplied=%v); want 2500", *hbMS, state.EnvApplied["heartbeat-interval-ms"])
	}
	if *timersFile != "" || *timersJSON != "" || state.IsProvided("timers-file") || state.IsProvided("timers-json") {
		t.Fatalf("timersFile=%q timersJSON=%q; env timer tuning must suppress timers-file and timers-json", *timersFile, *timersJSON)
	}
}

func TestApplyRunnerEnvBindingsRollsBackOnError(t *testing.T) {
	t.Setenv("CHEF_RUNNER_CPU_MILLIS", "6000")
	t.Setenv("CHEF_RUNNER_REQUEST_TIMEOUT", "not-a-duration")

	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	cpu := fs.Int64("cpu-millis", 1000, "")
	reqTO := fs.Duration("request-timeout", 5*time.Second, "")
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}

	state, err := ApplyRunnerEnvBindings(fs)
	if err == nil || !strings.Contains(err.Error(), "CHEF_RUNNER_REQUEST_TIMEOUT") {
		t.Fatalf("err = %v; want error naming CHEF_RUNNER_REQUEST_TIMEOUT", err)
	}
	if *cpu != 1000 {
		t.Fatalf("cpu = %d; want rolled back to 1000", *cpu)
	}
	if *reqTO != 5*time.Second {
		t.Fatalf("request-timeout = %v; want untouched 5s", *reqTO)
	}
	if len(state.EnvApplied) != 0 {
		t.Fatalf("EnvApplied = %v; want empty on error", state.EnvApplied)
	}
}

func TestRenderEnrollEnvFileIgnoresAmbientOAuthEnv(t *testing.T) {
	t.Setenv(auth.EnvAuthTokenURL, "https://ambient.example.internal/oauth/token")
	t.Setenv(auth.EnvAuthClientID, "ambient-client")
	t.Setenv(auth.EnvAuthPrivateKeyFile, "/tmp/ambient.pem")

	rendered := RenderEnrollEnvFile(EnrollEnvFileSpec{
		Endpoints: []string{"https://node1.example.internal"},
		SystemID:  "sys_01JAMBIENT",
		TokenFile: "/etc/chef-runner/node.jwt",
	})
	if !strings.Contains(rendered, "CHEF_RUNNER_TOKEN_FILE=/etc/chef-runner/node.jwt\n") {
		t.Fatalf("expected explicit TokenFile in rendered env file:\n%s", rendered)
	}
	for _, forbidden := range []string{
		"CHEF_AUTH_TOKEN_URL=https://ambient.example.internal/oauth/token",
		"CHEF_AUTH_CLIENT_ID=ambient-client",
		"CHEF_AUTH_PRIVATE_KEY_FILE=/tmp/ambient.pem",
	} {
		if strings.Contains(rendered, forbidden) {
			t.Errorf("ambient env leaked %q into rendered env file:\n%s", forbidden, rendered)
		}
	}
	if !strings.Contains(rendered, "chowned to root:chef-runner when run as root and group exists") {
		t.Errorf("expected accurate ownership documentation in header:\n%s", rendered)
	}
}

func TestWriteFileMode0640AtomicDurabilityAndChown(t *testing.T) {
	t.Run("syncs file before dir and chowns when root and group exist", func(t *testing.T) {
		dir := t.TempDir()
		outPath := filepath.Join(dir, "chef-runner.env")
		var order []string
		var chownedUID, chownedGID int

		hooks := atomicWriteHooks{
			syncFile: func(f *os.File) error {
				order = append(order, "syncFile")
				return f.Sync()
			},
			syncDir: func(d string) error {
				order = append(order, "syncDir")
				if d != dir {
					t.Errorf("syncDir(%q); want %q", d, dir)
				}
				return syncDirectory(d)
			},
			geteuid: func() int { return 0 },
			lookupGroup: func(name string) (*user.Group, error) {
				if name != "chef-runner" {
					t.Errorf("lookupGroup(%q); want chef-runner", name)
				}
				return &user.Group{Gid: "777", Name: name}, nil
			},
			chownFile: func(_ *os.File, uid, gid int) error {
				order = append(order, "chown")
				chownedUID, chownedGID = uid, gid
				return nil
			},
		}

		if err := writeFileMode0640AtomicWithHooks(outPath, []byte("KEY=val\n"), hooks); err != nil {
			t.Fatalf("writeFileMode0640AtomicWithHooks: %v", err)
		}
		if !slices.Equal(order, []string{"chown", "syncFile", "syncDir"}) {
			t.Fatalf("order = %v; want [chown syncFile syncDir]", order)
		}
		if chownedUID != 0 || chownedGID != 777 {
			t.Fatalf("chown = (%d, %d); want (0, 777)", chownedUID, chownedGID)
		}
	})

	t.Run("skips chown when non-root or group missing", func(t *testing.T) {
		dir := t.TempDir()
		chownCalled := false
		base := defaultAtomicWriteHooks()
		base.chownFile = func(*os.File, int, int) error {
			chownCalled = true
			return nil
		}
		base.geteuid = func() int { return 1000 }
		if err := writeFileMode0640AtomicWithHooks(filepath.Join(dir, "nonroot.env"), []byte("A=1\n"), base); err != nil {
			t.Fatalf("non-root write: %v", err)
		}
		base.geteuid = func() int { return 0 }
		base.lookupGroup = func(string) (*user.Group, error) { return nil, user.UnknownGroupError("chef-runner") }
		if err := writeFileMode0640AtomicWithHooks(filepath.Join(dir, "nogroup.env"), []byte("A=2\n"), base); err != nil {
			t.Fatalf("missing group write: %v", err)
		}
		if chownCalled {
			t.Fatal("chownFile should not be called when non-root or group is missing")
		}
	})

	t.Run("syncFile failure preserves existing file and cleans temp file", func(t *testing.T) {
		dir := t.TempDir()
		outPath := filepath.Join(dir, "chef-runner.env")
		if err := os.WriteFile(outPath, []byte("ORIGINAL=1\n"), 0o640); err != nil {
			t.Fatal(err)
		}
		hooks := defaultAtomicWriteHooks()
		hooks.syncFile = func(*os.File) error { return errors.New("fsync boom") }

		err := writeFileMode0640AtomicWithHooks(outPath, []byte("NEW=2\n"), hooks)
		if err == nil || !strings.Contains(err.Error(), "fsync boom") {
			t.Fatalf("err = %v; want fsync boom", err)
		}
		got, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "ORIGINAL=1\n" {
			t.Fatalf("existing file overwritten: got %q", string(got))
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 {
			t.Fatalf("expected temp file cleanup, found %d entries", len(entries))
		}
	})

	t.Run("syncDir failure removes newly created file and restores previous file", func(t *testing.T) {
		dir := t.TempDir()
		hooks := defaultAtomicWriteHooks()
		hooks.syncDir = func(string) error { return errors.New("dir sync boom") }

		// 1. When target did not exist before, syncDir failure removes the new file.
		newPath := filepath.Join(dir, "new.env")
		err := writeFileMode0640AtomicWithHooks(newPath, []byte("A=1\n"), hooks)
		if err == nil || !strings.Contains(err.Error(), "dir sync boom") {
			t.Fatalf("err = %v; want dir sync boom", err)
		}
		if _, statErr := os.Stat(newPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected newly created file to be removed on syncDir failure, stat err=%v", statErr)
		}

		// 2. When target already existed, syncDir failure restores the exact previous file.
		existingPath := filepath.Join(dir, "existing.env")
		if err := os.WriteFile(existingPath, []byte("ORIGINAL=1\n"), 0o640); err != nil {
			t.Fatal(err)
		}
		err = writeFileMode0640AtomicWithHooks(existingPath, []byte("NEW=2\n"), hooks)
		if err == nil || !strings.Contains(err.Error(), "dir sync boom") {
			t.Fatalf("err = %v; want dir sync boom", err)
		}
		got, err := os.ReadFile(existingPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "ORIGINAL=1\n" {
			t.Fatalf("expected previous file to be restored on syncDir failure, got %q", string(got))
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != "existing.env" {
			t.Fatalf("expected only existing.env after rollback, found %d entries", len(entries))
		}
	})
}
