package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestRunnerCredentialPathsAndSandboxCLIBinding(t *testing.T) {
	dir := t.TempDir()
	tok := filepath.Join(dir, "node.jwt")
	sec := filepath.Join(dir, "client.secret")
	key := filepath.Join(dir, "private.pem")

	in := attemptCLIInput{
		tokenFile: tok,
		oauth: oauthCLIInput{
			clientSecretFile: sec,
			privateKeyFile:   key,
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
	joined := strings.Join(creds, "\n")
	for _, want := range []string{tok, sec, key} {
		if !strings.Contains(joined, want) {
			t.Fatalf("runnerCredentialPaths missing %q: %v", want, creds)
		}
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
