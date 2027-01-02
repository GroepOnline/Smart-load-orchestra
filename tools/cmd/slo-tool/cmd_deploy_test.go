package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/deploy"
)

func TestDeployCLIHelpAndRenderACL(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	if rc := run([]string{"deploy", "--help"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("deploy --help rc=%d, stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "assemble-manifest") || !strings.Contains(stdout.String(), "promote") {
		t.Errorf("deploy usage missing expected actions:\n%s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	aclPath := filepath.Join(repoRoot(t), "configs", "valkey-acl.json")
	if rc := run([]string{"deploy", "render-acl", "--acl-config", aclPath}, strings.NewReader(""), &stdout, &stderr); rc == 0 {
		t.Fatalf("deploy render-acl without hashes or --allow-placeholders must fail closed, stdout=%s", stdout.String())
	}
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{
		"deploy", "render-acl",
		"--acl-config", aclPath,
		"--server-hash", strings.Repeat("a", 64),
		"--relay-hash", strings.Repeat("b", 64),
		"--health-hash", strings.Repeat("c", 64),
	}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("deploy render-acl rc=%d, stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "{tenant:exl}:lease:worker:node:*") {
		t.Errorf("deploy render-acl output missing acl_exec node-plane grant:\n%s", stdout.String())
	}
}

func TestDeployCLIAssembleManifestAndRenderEnv(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	digestsDir := filepath.Join(tmp, "digests")
	if err := os.MkdirAll(digestsDir, 0o750); err != nil {
		t.Fatal(err)
	}
	const (
		repo    = "GroepOnline/Smart-load-orchestra"
		tag     = "v0.40.0-m4"
		version = "0.40.0-m4"
		sha     = "2222222222222222222222222222222222222222"
	)
	for i, svc := range deploy.AllServices {
		rec := deploy.ServiceDigestRecord{
			Service:     svc,
			ImageName:   "ghcr.io/groeponline/" + svc,
			ImageDigest: "sha256:" + strings.Repeat(string(rune('a'+i)), 64),
			Built:       true,
			Tag:         tag,
			Version:     version,
			TargetSHA:   sha,
		}
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(digestsDir, svc+".json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	manifestPath := filepath.Join(tmp, "oci-images-manifest.json")
	var stdout, stderr bytes.Buffer
	rc := run([]string{
		"deploy", "assemble-manifest",
		"--input-dir", digestsDir,
		"--output", manifestPath,
		"--repo", repo,
		"--tag", tag,
		"--version", version,
		"--target-sha", sha,
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deploy assemble-manifest rc=%d, stderr=%s", rc, stderr.String())
	}

	bundleDir := filepath.Join(tmp, "staging-bundle")
	stdout.Reset()
	stderr.Reset()
	rc = run([]string{
		"deploy", "render-env",
		"--repo-root", repoRoot(t),
		"--manifest", manifestPath,
		"--output-dir", bundleDir,
		"--env", "staging",
		"--color", "green",
		"--dispatch-mode", "shadow",
		"--redis-addr", "valkey.staging.internal:6379",
		"--canary-policy", "chefgroep-status.json",
		"--server-hash", strings.Repeat("a", 64),
		"--relay-hash", strings.Repeat("b", 64),
		"--health-hash", strings.Repeat("c", 64),
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deploy render-env rc=%d, stderr=%s", rc, stderr.String())
	}
	envRaw, err := os.ReadFile(filepath.Join(bundleDir, ".env"))
	if err != nil {
		t.Fatalf("expected rendered .env: %v", err)
	}
	if !strings.Contains(string(envRaw), "ORCHESTRA_REDIS_ADDR=valkey.staging.internal:6379") {
		t.Errorf("rendered .env missing ORCHESTRA_REDIS_ADDR:\n%s", string(envRaw))
	}
	if _, err := os.Stat(filepath.Join(bundleDir, "configs", "canary", "chefgroep-status.json")); err != nil {
		t.Fatalf("expected staged canary policy: %v", err)
	}

	stderr.Reset()
	if rc := run([]string{
		"deploy", "render-env",
		"--repo-root", repoRoot(t),
		"--manifest", manifestPath,
		"--output-dir", filepath.Join(tmp, "prod-no-redis"),
		"--env", "production",
	}, strings.NewReader(""), &stdout, &stderr); rc != 1 || !strings.Contains(stderr.String(), "ORCHESTRA_REDIS_ADDR") {
		t.Fatalf("expected rc=1 requiring ORCHESTRA_REDIS_ADDR for production, got rc=%d stderr=%s", rc, stderr.String())
	}

	stderr.Reset()
	rc = run([]string{"deploy", "promote", "--manifest", manifestPath}, strings.NewReader(""), &stdout, &stderr)
	if rc != 2 || !strings.Contains(stderr.String(), "--staging-report is required") {
		t.Fatalf("expected rc=2 requiring --staging-report, got rc=%d stderr=%s", rc, stderr.String())
	}

	manifest, err := deploy.LoadManifest(manifestPath)
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	dryStagingPath := filepath.Join(tmp, "staging-dry.json")
	writeJSONReport(t, dryStagingPath, deploy.RolloutReport{
		SchemaVersion:       deploy.RolloutReportSchemaVersion,
		Kind:                deploy.RolloutReportKind,
		Environment:         deploy.EnvStaging,
		DispatchMode:        deploy.DispatchShadow,
		Repository:          manifest.Repository,
		Tag:                 manifest.Tag,
		Version:             manifest.Version,
		TargetSHA:           manifest.TargetSHA,
		Images:              manifest.Images,
		AttestationsChecked: true,
		DryRun:              true,
	})
	stderr.Reset()
	if rc := run([]string{"deploy", "verify-staging", "--manifest", manifestPath, "--staging-report", dryStagingPath}, strings.NewReader(""), &stdout, &stderr); rc != 1 || !strings.Contains(stderr.String(), "dry-run") {
		t.Fatalf("verify-staging must reject dry-run report, got rc=%d stderr=%s", rc, stderr.String())
	}

	liveStagingPath := filepath.Join(tmp, "staging-live.json")
	writeJSONReport(t, liveStagingPath, deploy.RolloutReport{
		SchemaVersion:       deploy.RolloutReportSchemaVersion,
		Kind:                deploy.RolloutReportKind,
		Environment:         deploy.EnvStaging,
		DispatchMode:        deploy.DispatchShadow,
		Repository:          manifest.Repository,
		Tag:                 manifest.Tag,
		Version:             manifest.Version,
		TargetSHA:           manifest.TargetSHA,
		PreviousColor:       deploy.ColorBlue,
		ActiveColor:         deploy.ColorGreen,
		Images:              manifest.Images,
		AttestationsChecked: true,
		ZeroDowntimeCutover: true,
		StandbyProbes: []deploy.ProbeResult{
			{Name: "chef-server-readyz", URL: "http://127.0.0.1:18801/readyz", StatusCode: 200, Passed: true},
			{Name: "chef-relay-readyz", URL: "http://127.0.0.1:18901/readyz", StatusCode: 200, Passed: true},
			{Name: "chef-bridge-readyz", URL: "http://127.0.0.1:19001/readyz", StatusCode: 200, Passed: true},
			{Name: "chef-otlp-gateway-readyz", URL: "http://127.0.0.1:19101/readyz", StatusCode: 200, Passed: true},
			{Name: "chef-runner-health", URL: "compose://orchestra-staging-green/chef-runner", StatusCode: 200, Passed: true},
		},
		PostCutoverProbes: []deploy.ProbeResult{{
			Name:              "live-cutover-readyz",
			URL:               "http://127.0.0.1:18799/readyz",
			StatusCode:        200,
			Passed:            true,
			VerifiedColor:     deploy.ColorGreen,
			VerifiedVersion:   manifest.Version,
			VerifiedTargetSHA: manifest.TargetSHA,
		}},
	})
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"deploy", "verify-staging", "--manifest", manifestPath, "--staging-report", liveStagingPath}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("verify-staging failed on live report: rc=%d stderr=%s", rc, stderr.String())
	}

	dryProdPath := filepath.Join(tmp, "prod-dry.json")
	writeJSONReport(t, dryProdPath, deploy.RolloutReport{
		SchemaVersion:       deploy.RolloutReportSchemaVersion,
		Kind:                deploy.RolloutReportKind,
		Environment:         deploy.EnvProduction,
		DispatchMode:        deploy.DispatchLive,
		Repository:          manifest.Repository,
		Tag:                 manifest.Tag,
		Version:             manifest.Version,
		TargetSHA:           manifest.TargetSHA,
		Images:              manifest.Images,
		AttestationsChecked: true,
		DryRun:              true,
	})
	stderr.Reset()
	if rc := run([]string{"deploy", "verify-production", "--manifest", manifestPath, "--report", dryProdPath}, strings.NewReader(""), &stdout, &stderr); rc != 1 || !strings.Contains(stderr.String(), "dry-run") {
		t.Fatalf("verify-production must reject dry-run report, got rc=%d stderr=%s", rc, stderr.String())
	}

	prodDefaultDir := filepath.Join(tmp, "prod-default")
	stdout.Reset()
	stderr.Reset()
	rc = run([]string{
		"deploy", "render-env",
		"--repo-root", repoRoot(t),
		"--manifest", manifestPath,
		"--output-dir", prodDefaultDir,
		"--env", "production",
		"--redis-addr", "valkey.prod.internal:6379",
		"--server-hash", strings.Repeat("a", 64),
		"--relay-hash", strings.Repeat("b", 64),
		"--health-hash", strings.Repeat("c", 64),
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deploy render-env --env production rc=%d, stderr=%s", rc, stderr.String())
	}
	prodEnvRaw, err := os.ReadFile(filepath.Join(prodDefaultDir, ".env"))
	if err != nil {
		t.Fatalf("read production .env: %v", err)
	}
	if !strings.Contains(string(prodEnvRaw), "ORCHESTRA_DISPATCH_MODE=live") {
		t.Errorf("production default .env missing ORCHESTRA_DISPATCH_MODE=live:\n%s", string(prodEnvRaw))
	}

	prodCanaryDir := filepath.Join(tmp, "prod-canary")
	stdout.Reset()
	stderr.Reset()
	rc = run([]string{
		"deploy", "render-env",
		"--repo-root", repoRoot(t),
		"--manifest", manifestPath,
		"--output-dir", prodCanaryDir,
		"--env", "production",
		"--dispatch-mode", "canary",
		"--redis-addr", "valkey.prod.internal:6379",
		"--server-hash", strings.Repeat("a", 64),
		"--relay-hash", strings.Repeat("b", 64),
		"--health-hash", strings.Repeat("c", 64),
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deploy render-env --env production --dispatch-mode canary rc=%d, stderr=%s", rc, stderr.String())
	}
	canaryEnvRaw, err := os.ReadFile(filepath.Join(prodCanaryDir, ".env"))
	if err != nil {
		t.Fatalf("read production canary .env: %v", err)
	}
	if !strings.Contains(string(canaryEnvRaw), "ORCHESTRA_DISPATCH_MODE=canary") {
		t.Errorf("production canary .env missing ORCHESTRA_DISPATCH_MODE=canary:\n%s", string(canaryEnvRaw))
	}

	prodActiveDir := filepath.Join(tmp, "prod-active")
	stdout.Reset()
	stderr.Reset()
	rc = run([]string{
		"deploy", "render-env",
		"--repo-root", repoRoot(t),
		"--manifest", manifestPath,
		"--output-dir", prodActiveDir,
		"--env", "production",
		"--dispatch-mode", "active",
		"--redis-addr", "valkey.prod.internal:6379",
		"--server-hash", strings.Repeat("a", 64),
		"--relay-hash", strings.Repeat("b", 64),
		"--health-hash", strings.Repeat("c", 64),
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 1 || !strings.Contains(stderr.String(), "shadow, canary, or live") {
		t.Fatalf("deploy render-env --dispatch-mode active must fail closed with canonical modes, got rc=%d stderr=%s", rc, stderr.String())
	}
	if _, err := os.Stat(prodActiveDir); !os.IsNotExist(err) {
		t.Fatalf("expected invalid --dispatch-mode active not to create bundle dir, stat err=%v", err)
	}
}

func writeJSONReport(t *testing.T, path string, report deploy.RolloutReport) {
	t.Helper()
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDeployCLIValidationAndOutputPaths(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer

	if rc := run([]string{"deploy"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy with no args rc=%d, want 2", rc)
	}
	if rc := run([]string{"deploy", "unknown-action"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy unknown-action rc=%d, want 2", rc)
	}
	if rc := run([]string{"deploy", "verify-images"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy verify-images missing --manifest rc=%d, want 2", rc)
	}
	if rc := run([]string{"deploy", "verify-images", "--manifest", filepath.Join(t.TempDir(), "missing.json")}, strings.NewReader(""), &stdout, &stderr); rc != 1 {
		t.Errorf("deploy verify-images missing file rc=%d, want 1", rc)
	}

	tmp := t.TempDir()
	aclOut := filepath.Join(tmp, "nested", "users.acl")
	aclPath := filepath.Join(repoRoot(t), "configs", "valkey-acl.json")
	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"deploy", "render-acl", "--acl-config", aclPath, "--allow-placeholders", "--output", aclOut}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("deploy render-acl --output rc=%d, stderr=%s", rc, stderr.String())
	}
	if _, err := os.Stat(aclOut); err != nil {
		t.Fatalf("expected rendered users.acl at %s: %v", aclOut, err)
	}

	if rc := run([]string{"deploy", "assemble-manifest"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy assemble-manifest missing flags rc=%d, want 2", rc)
	}
	if rc := run([]string{"deploy", "render-env"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy render-env missing flags rc=%d, want 2", rc)
	}
	if rc := run([]string{"deploy", "rollout"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy rollout missing --manifest rc=%d, want 2", rc)
	}
	if rc := run([]string{"deploy", "verify-staging"}, strings.NewReader(""), &stdout, &stderr); rc != 2 {
		t.Errorf("deploy verify-staging missing flags rc=%d, want 2", rc)
	}
}

func TestDeployCLIHelpDoesNotLeakValkeyHashEnv(t *testing.T) {
	serverHash := strings.Repeat("1", 64)
	relayHash := strings.Repeat("2", 64)
	healthHash := strings.Repeat("3", 64)
	t.Setenv("ORCHESTRA_VALKEY_SERVER_HASH", serverHash)
	t.Setenv("ORCHESTRA_VALKEY_RELAY_HASH", relayHash)
	t.Setenv("ORCHESTRA_VALKEY_HEALTH_HASH", healthHash)

	for _, action := range []string{"render-env", "rollout", "promote"} {
		var stdout, stderr bytes.Buffer
		_ = run([]string{"deploy", action, "-h"}, strings.NewReader(""), &stdout, &stderr)
		combined := stdout.String() + stderr.String()
		for _, secret := range []string{serverHash, relayHash, healthHash} {
			if strings.Contains(combined, secret) {
				t.Fatalf("deploy %s -h leaked env hash in usage output", action)
			}
		}
	}

	tmp := t.TempDir()
	manifestPath := filepath.Join(tmp, "manifest.json")
	m := deploy.ImageManifest{
		SchemaVersion: deploy.ImageManifestSchemaVersion,
		Kind:          deploy.ImageManifestKind,
		Repository:    "GroepOnline/Smart-load-orchestra",
		Tag:           "v0.40.0-m4",
		Version:       "0.40.0-m4",
		TargetSHA:     strings.Repeat("a", 40),
		Images: map[string]deploy.ImageRef{
			"chef-server":       {Image: "ghcr.io/groeponline/chef-server", Digest: "sha256:" + strings.Repeat("a", 64), Built: true},
			"chef-relay":        {Image: "ghcr.io/groeponline/chef-relay", Digest: "sha256:" + strings.Repeat("b", 64), Built: true},
			"chef-runner":       {Image: "ghcr.io/groeponline/chef-runner", Digest: "sha256:" + strings.Repeat("c", 64), Built: true},
			"chef-bridge":       {Image: "ghcr.io/groeponline/chef-bridge", Digest: "sha256:" + strings.Repeat("d", 64), Built: true},
			"chef-otlp-gateway": {Image: "ghcr.io/groeponline/chef-otlp-gateway", Digest: "sha256:" + strings.Repeat("e", 64), Built: true},
		},
	}
	if err := deploy.WriteManifest(manifestPath, m); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	bundleDir := filepath.Join(tmp, "bundle")
	var stdout, stderr bytes.Buffer
	rc := run([]string{
		"deploy", "render-env",
		"--repo-root", repoRoot(t),
		"--manifest", manifestPath,
		"--output-dir", bundleDir,
		"--env", "staging",
		"--color", "green",
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deploy render-env with env hash fallback rc=%d, stderr=%s", rc, stderr.String())
	}
	aclRaw, err := os.ReadFile(filepath.Join(bundleDir, "users.acl"))
	if err != nil {
		t.Fatalf("read rendered users.acl: %v", err)
	}
	if err := deploy.ValidateRenderedValkeyACL(string(aclRaw)); err != nil {
		t.Fatalf("rendered users.acl failed validation: %v", err)
	}
}

func TestDeployRolloutRejectsValkeyHashCLIFlags(t *testing.T) {
	t.Parallel()
	hash := strings.Repeat("a", 64)
	for _, action := range []string{"rollout", "promote"} {
		var helpOut, helpErr bytes.Buffer
		_ = run([]string{"deploy", action, "-h"}, strings.NewReader(""), &helpOut, &helpErr)
		helpText := helpOut.String() + helpErr.String()
		for _, flagName := range []string{"--valkey-server-hash", "--valkey-relay-hash", "--valkey-health-hash"} {
			if strings.Contains(helpText, flagName) {
				t.Errorf("deploy %s -h must not expose %s", action, flagName)
			}
			var stdout, stderr bytes.Buffer
			rc := run([]string{
				"deploy", action,
				"--manifest", filepath.Join(t.TempDir(), "missing.json"),
				"--staging-report", filepath.Join(t.TempDir(), "missing-report.json"),
				flagName, hash,
			}, strings.NewReader(""), &stdout, &stderr)
			if rc != 2 {
				t.Errorf("deploy %s %s rc=%d, want 2 (flag must not be accepted on argv; stderr=%q)", action, flagName, rc, stderr.String())
			}
		}
	}
}
