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
	if rc := run([]string{"deploy", "render-acl", "--acl-config", aclPath}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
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
	}, strings.NewReader(""), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("deploy render-env rc=%d, stderr=%s", rc, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(bundleDir, ".env")); err != nil {
		t.Fatalf("expected rendered .env: %v", err)
	}

	stderr.Reset()
	rc = run([]string{"deploy", "promote", "--manifest", manifestPath}, strings.NewReader(""), &stdout, &stderr)
	if rc != 2 || !strings.Contains(stderr.String(), "--staging-report is required") {
		t.Fatalf("expected rc=2 requiring --staging-report, got rc=%d stderr=%s", rc, stderr.String())
	}
}
