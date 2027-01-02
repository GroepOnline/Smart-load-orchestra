package runnerapp

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func TestRunnerCredentialPathsAndSandboxCLIBinding(t *testing.T) {
	dir := t.TempDir()
	tok := filepath.Join(dir, "node.jwt")
	sec := filepath.Join(dir, "client.secret")
	key := filepath.Join(dir, "private.pem")
	dpopFlag := filepath.Join(dir, "dpop-flag.pem")
	dpopEnv := filepath.Join(dir, "dpop-env.pem")

	t.Setenv(auth.EnvAuthClientSecretFile, "")
	t.Setenv(auth.EnvAuthPrivateKeyFile, "")
	t.Setenv(auth.EnvAuthDPoPKeyFile, dpopEnv)

	in := attemptCLIInput{
		tokenFile: tok,
		oauth: oauthCLIInput{
			clientSecretFile: sec,
			privateKeyFile:   key,
			dpopKeyFile:      dpopFlag,
		},
		derivation: derivationCLIInput{
			enabled:                true,
			workspaceRoot:          filepath.Join(dir, "ws"),
			gitBaseURL:             filepath.Join(dir, "git"),
			gitMirrorRoot:          filepath.Join(dir, "mirrors"),
			execEnvAllow:           "PATH",
			repoMaterializeMS:      5000,
			toolchainProbeMS:       1000,
			sandboxIsolation:       "linux-sandbox",
			cgroupRoot:             "/sys/fs/cgroup/chef-runner-test",
			sandboxPidsMax:         64,
			sandboxNetworkIsolated: true,
			sandboxToolchainRoots:  filepath.Join(dir, "tc"),
			localCacheRoot:         filepath.Join(dir, "cache"),
			localCacheQuotaBytes:   1024 * 1024,
		},
	}

	creds := runnerCredentialPaths(in)
	for _, want := range []string{tok, sec, key, dpopFlag, dpopEnv} {
		if !slices.Contains(creds, want) {
			t.Fatalf("runnerCredentialPaths missing %q: %v", want, creds)
		}
	}

	// Deduplicate when multiple flags/env vars point to the same key file and
	// keep skipping empty or whitespace-only entries.
	t.Setenv(auth.EnvAuthPrivateKeyFile, "   ")
	t.Setenv(auth.EnvAuthDPoPKeyFile, filepath.Join(dir, "sub", "..", "private.pem"))
	dedupIn := attemptCLIInput{
		oauth: oauthCLIInput{
			privateKeyFile: key,
			dpopKeyFile:    key,
		},
	}
	dedupCreds := runnerCredentialPaths(dedupIn)
	if len(dedupCreds) != 1 || dedupCreds[0] != key {
		t.Fatalf("runnerCredentialPaths dedup = %v; want [%q]", dedupCreds, key)
	}

	reg, reqSandbox, err := buildSandboxRegistryFromCLI(in)
	if err != nil {
		t.Fatalf("buildSandboxRegistryFromCLI failed: %v", err)
	}
	if !reqSandbox || !reg.Supports("linux-sandbox") {
		t.Fatalf("expected linux-sandbox registry, req=%v", reqSandbox)
	}

	cacheMgr, err := buildLocalCacheFromCLI(in.derivation)
	if err != nil || cacheMgr == nil {
		t.Fatalf("buildLocalCacheFromCLI mgr=%v err=%v", cacheMgr, err)
	}

	bad := in
	bad.derivation.sandboxIsolation = "unknown-adapter"
	if _, _, err := buildSandboxRegistryFromCLI(bad); err == nil {
		t.Fatal("expected unsupported --sandbox-isolation to fail")
	}
	badCgroup := in
	badCgroup.derivation.cgroupRoot = filepath.Join(dir, "outside-cgroup")
	if _, _, err := buildSandboxRegistryFromCLI(badCgroup); err == nil {
		t.Fatal("expected --sandbox-cgroup-root outside /sys/fs/cgroup to fail")
	}

	// Derivation-mode check rejects sandbox flags without --derive-job-command.
	if err := validateDerivationMode(derivationCLIInput{sandboxIsolation: "linux-sandbox"}); err == nil {
		t.Fatal("expected sandbox flag without --derive-job-command to fail")
	}
}

func TestLinuxSandboxMasksDPoPKeyPaths(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("linux-sandbox requires Linux")
	}
	ctx := context.Background()
	probeDrv, err := runtime.NewLinuxSandboxDriver(runtime.LinuxSandboxConfig{})
	if err != nil {
		t.Fatalf("NewLinuxSandboxDriver: %v", err)
	}
	if err := probeDrv.Probe(ctx); err != nil {
		t.Skipf("kernel does not allow unprivileged namespaces: %v", err)
	}

	dir := t.TempDir()
	wsDir := filepath.Join(dir, "ws")
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		t.Fatal(err)
	}

	privFile := filepath.Join(dir, "oauth-private.pem")
	dpopFlagFile := filepath.Join(dir, "dpop-flag.pem")
	dpopEnvFile := filepath.Join(dir, "dpop-env.pem")

	const (
		privCanary     = "CANARY_PRIVATE_KEY_SECRET"
		dpopFlagCanary = "CANARY_DPOP_FLAG_SECRET"
		dpopEnvCanary  = "CANARY_DPOP_ENV_SECRET"
	)
	for path, body := range map[string]string{
		privFile:     privCanary,
		dpopFlagFile: dpopFlagCanary,
		dpopEnvFile:  dpopEnvCanary,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv(auth.EnvAuthDPoPKeyFile, dpopEnvFile)

	fs, flags := newRunnerFlagSet(&bytes.Buffer{})
	if err := fs.Parse([]string{
		"--oauth-private-key-file", privFile,
		"--oauth-dpop-key-file", dpopFlagFile,
		"--derive-job-command",
		"--sandbox-isolation", "linux-sandbox",
		"--workspace-root", wsDir,
	}); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	in := attemptCLIInput{
		oauth:      flags.oauthInput(),
		derivation: flags.derivationInput(),
	}

	reg, reqSandbox, err := buildSandboxRegistryFromCLI(in)
	if err != nil {
		t.Fatalf("buildSandboxRegistryFromCLI: %v", err)
	}
	if !reqSandbox {
		t.Fatal("expected requireSandbox=true")
	}

	spec, err := reg.Prepare(ctx, runtime.SandboxRequest{
		AttemptID:      "att_dpop_mask",
		IsolationClass: "linux-sandbox",
		Argv: []string{
			"/bin/sh", "-c",
			`printf "priv=%s\ndpop_flag=%s\ndpop_env=%s\n" "$(cat "$1")" "$(cat "$2")" "$(cat "$3")"`,
			"_", privFile, dpopFlagFile, dpopEnvFile,
		},
		Dir:       wsDir,
		Workspace: wsDir,
		Env:       []string{"PATH=/usr/bin:/bin"},
	})
	if err != nil {
		t.Fatalf("reg.Prepare: %v", err)
	}
	if spec.Cleanup != nil {
		defer func() { _ = spec.Cleanup() }()
	}

	cmd := exec.CommandContext(ctx, spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	if spec.ApplyCmd != nil {
		if err := spec.ApplyCmd(cmd); err != nil {
			t.Fatalf("spec.ApplyCmd: %v", err)
		}
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sandbox command failed: %v (output=%q)", err, string(out))
	}

	got := string(out)
	want := "priv=\ndpop_flag=\ndpop_env=\n"
	if got != want {
		t.Fatalf("sandbox output = %q; want %q", got, want)
	}
	for _, canary := range []string{privCanary, dpopFlagCanary, dpopEnvCanary} {
		if strings.Contains(got, canary) {
			t.Fatalf("sandbox leaked host credential %q in output %q", canary, got)
		}
	}

	// Host files must remain intact.
	for path, wantBody := range map[string]string{
		privFile:     privCanary,
		dpopFlagFile: dpopFlagCanary,
		dpopEnvFile:  dpopEnvCanary,
	} {
		raw, err := os.ReadFile(path)
		if err != nil || string(raw) != wantBody {
			t.Fatalf("host file %q modified: got %q err=%v; want %q", path, string(raw), err, wantBody)
		}
	}
}

func shortUnixSocketPath(t *testing.T, name string) string {
	t.Helper()
	sockDir, err := os.MkdirTemp("/tmp", "slo-sock-*")
	if err != nil {
		t.Fatalf("os.MkdirTemp /tmp: %v", err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(sockDir)
	})
	return filepath.Join(sockDir, name)
}

func writeTestSigstoreTrustedRoot(t *testing.T, dir string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate root key: %v", err)
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Fulcio Root", Organization: []string{"sigstore.dev"}},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create root cert: %v", err)
	}
	raw, err := json.Marshal(map[string]any{
		"mediaType": "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
		"tlogs":     []map[string]any{},
		"certificateAuthorities": []map[string]any{{
			"subject":   map[string]any{"organization": "sigstore.dev", "commonName": "sigstore"},
			"uri":       "https://fulcio.sigstore.dev",
			"certChain": map[string]any{"certificates": []map[string]any{{"rawBytes": base64.StdEncoding.EncodeToString(der)}}},
			"validFor":  map[string]any{"start": now.Add(-time.Hour).Format(time.RFC3339)},
		}},
		"ctlogs": []map[string]any{},
		"timestampAuthorities": []map[string]any{{
			"subject":   map[string]any{"organization": "sigstore.dev", "commonName": "sigstore-tsa"},
			"uri":       "https://timestamp.example.test",
			"certChain": map[string]any{"certificates": []map[string]any{{"rawBytes": base64.StdEncoding.EncodeToString(der)}}},
			"validFor":  map[string]any{"start": now.Add(-time.Hour).Format(time.RFC3339)},
		}},
	})
	if err != nil {
		t.Fatalf("marshal trusted root: %v", err)
	}
	path := filepath.Join(dir, "trusted_root.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write trusted_root.json: %v", err)
	}
	return path
}

func TestShortUnixSocketPathIgnoresLongTMPDIR(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("AF_UNIX sun_path regression test requires Linux")
	}
	longTmp := filepath.Join(t.TempDir(), "opt", "actions-runners", "lanes-slo-arm64-11", "_work", "_temp")
	if err := os.MkdirAll(longTmp, 0o700); err != nil {
		t.Fatalf("MkdirAll longTmp: %v", err)
	}
	t.Setenv("TMPDIR", longTmp)

	sockPath := shortUnixSocketPath(t, "rootless-docker.sock")
	// Linux AF_UNIX sockaddr_un.sun_path is 108 bytes including NUL terminator (107 usable bytes).
	const maxLinuxUnixSocketPathBytes = 107
	if len(sockPath) > maxLinuxUnixSocketPathBytes {
		t.Fatalf("shortUnixSocketPath length = %d > %d: %q", len(sockPath), maxLinuxUnixSocketPathBytes, sockPath)
	}
	dir := t.TempDir()
	if _, err := runtime.NewMobyRootlessDriver(runtime.MobyRootlessConfig{
		Host:            sockPath,
		TrustedRootFile: writeTestSigstoreTrustedRoot(t, dir),
		AttestationDir:  filepath.Join(dir, "attestations"),
		ExpectedIssuer:  "https://token.actions.githubusercontent.example",
		ExpectedRepo:    "GroepOnline/Smart-load-orchestra",
	}); err != nil {
		t.Fatalf("NewMobyRootlessDriver(%q) failed under long TMPDIR: %v", sockPath, err)
	}
}

func TestMobyRootlessCLIRegistrationAndStartupProbe(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("moby-rootless requires Linux")
	}
	dir := t.TempDir()
	sockPath := shortUnixSocketPath(t, "rootless-docker.sock")
	trustedRoot := writeTestSigstoreTrustedRoot(t, dir)
	attDir := filepath.Join(dir, "attestations")

	// 1. --moby-socket without --derive-job-command must fail validation.
	if err := validateDerivationMode(derivationCLIInput{moby: mobyCLIInput{socket: sockPath}}); err == nil {
		t.Fatal("expected --moby-socket without --derive-job-command to fail")
	}

	// 2. Rootful /var/run/docker.sock must be rejected.
	rootfulIn := attemptCLIInput{
		derivation: derivationCLIInput{
			enabled:          true,
			sandboxIsolation: "moby-rootless",
			moby:             mobyCLIInput{socket: "/var/run/docker.sock"},
		},
	}
	if _, _, err := buildSandboxRegistryFromCLI(rootfulIn); err == nil {
		t.Fatal("expected rootful docker socket to be rejected")
	}

	// 3. Valid rootless socket and pinned Sigstore policy register moby-rootless driver.
	validIn := attemptCLIInput{
		derivation: derivationCLIInput{
			enabled:           true,
			workspaceRoot:     filepath.Join(dir, "ws"),
			gitBaseURL:        filepath.Join(dir, "git"),
			execEnvAllow:      "PATH",
			repoMaterializeMS: 5000,
			toolchainProbeMS:  1000,
			sandboxIsolation:  "moby-rootless",
			moby: mobyCLIInput{
				socket:          sockPath,
				trustedRootFile: trustedRoot,
				attestationDir:  attDir,
				expectedIssuer:  "https://token.actions.githubusercontent.example",
				expectedRepo:    "GroepOnline/Smart-load-orchestra",
			},
		},
	}
	// Missing any required Sigstore policy flag must fail fast before accepting attempts.
	for name, mutate := range map[string]func(*derivationCLIInput){
		"missing trusted root":    func(d *derivationCLIInput) { d.moby.trustedRootFile = "" },
		"missing attestation dir": func(d *derivationCLIInput) { d.moby.attestationDir = "" },
		"missing expected issuer": func(d *derivationCLIInput) { d.moby.expectedIssuer = "" },
		"missing expected repo":   func(d *derivationCLIInput) { d.moby.expectedRepo = "" },
	} {
		badIn := validIn
		mutate(&badIn.derivation)
		if _, _, err := buildSandboxRegistryFromCLI(badIn); err == nil {
			t.Fatalf("%s: expected buildSandboxRegistryFromCLI to fail fast", name)
		}
	}

	reg, reqSandbox, err := buildSandboxRegistryFromCLI(validIn)
	if err != nil {
		t.Fatalf("buildSandboxRegistryFromCLI moby-rootless: %v", err)
	}
	if !reqSandbox || !reg.Supports("moby-rootless") {
		t.Fatalf("expected moby-rootless support, req=%v", reqSandbox)
	}

	// 4. buildRunnerConfig fails fast on startup Probe when socket is unreachable.
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints:        []string{"http://127.0.0.1:1"},
		SystemID:         "sys_moby_probe",
		Token:            "tok",
		Version:          "test",
		MaxResponseBytes: 65536,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatalf("NewNodeClient: %v", err)
	}
	if _, err := buildRunnerConfig(client, validIn); err == nil || !strings.Contains(err.Error(), "sandbox probe") {
		t.Fatalf("buildRunnerConfig err=%v, want startup sandbox probe failure", err)
	}
}
