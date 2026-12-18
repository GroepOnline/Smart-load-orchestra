package ci03

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func classifyHelper(wfName, jobID, jobName, evidence string) (string, *string) {
	return Classify(ClassifyInput{
		Repo:         "GroepOnline/chefgroep-status",
		WorkflowName: wfName,
		JobID:        jobID,
		JobName:      jobName,
		RunsOn:       `{"group":"chefgroep-ci-ephemeral","labels":["chefgroep-ci-oci"]}`,
		EvidenceText: evidence,
	})
}

func TestWorkloadClassification(t *testing.T) {
	fit, gap := classifyHelper("ChefStatus CI", "migration-postgres", "migration-postgres-18",
		"STATUS_TEST_DATABASE_URL points at 127.0.0.1 and bash scripts/ci/pg18-rootless.sh")
	if fit != "go-candidate" || gap != nil {
		t.Fatalf("expected go-candidate/nil, got %s/%v", fit, gap)
	}

	fit, gap = classifyHelper("ChefStatus CI", "migration-postgres", "migration-postgres-18", "")
	if fit != "conditional" || gap == nil || !strings.Contains(*gap, "migration boundary") {
		t.Fatalf("expected conditional migration boundary, got %s/%v", fit, gap)
	}

	fit, gap = classifyHelper("Linear target-only migration", "migrate", "migrate", "")
	if fit != "no-go-excluded" || gap == nil || !strings.Contains(*gap, "mutation") {
		t.Fatalf("expected no-go-excluded, got %s/%v", fit, gap)
	}

	fit, gap = classifyHelper("Nightly operations", "database-migration", "database-migration", "")
	if fit != "no-go-excluded" || gap == nil || !strings.Contains(*gap, "mutation") {
		t.Fatalf("expected no-go-excluded, got %s/%v", fit, gap)
	}

	fit, gap = classifyHelper("CI", "compatibility", "Compatibility (${{ matrix.label }}, Node ${{ matrix.node }})", "")
	if fit != "go-candidate" || gap != nil {
		t.Fatalf("expected go-candidate for matrix label, got %s/%v", fit, gap)
	}

	fit, gap = classifyHelper("Repository automation", "label", "label", "")
	if fit != "no-go-excluded" || gap == nil || !strings.Contains(*gap, "mutation") {
		t.Fatalf("expected no-go-excluded for static label, got %s/%v", fit, gap)
	}

	caps := HostCapabilityHits(nil, []string{"docker build ."})
	fit, gap = Classify(ClassifyInput{
		Repo: "GroepOnline/spoor", WorkflowName: "CI", JobID: "image-build", JobName: "image-build",
		RunsOn: "ubuntu-latest", Runs: []string{"docker build ."}, HostCapabilities: caps,
	})
	if fit != "conditional" || gap == nil || !strings.Contains(*gap, "host/provenance capabilities") {
		t.Fatalf("expected conditional host capabilities, got %s/%v", fit, gap)
	}

	fit, gap = Classify(ClassifyInput{
		Repo: "GroepOnline/chef-hub", WorkflowName: "CI", JobID: "attest", JobName: "attest",
		RunsOn: "ubuntu-latest", WritePermissions: []string{"id-token", "attestations"},
	})
	if fit != "conditional" || gap == nil || !strings.Contains(*gap, "write permissions") {
		t.Fatalf("expected conditional write permissions, got %s/%v", fit, gap)
	}

	fit, gap = Classify(ClassifyInput{
		Repo: "GroepOnline/example", WorkflowName: "CI", JobID: "test", JobName: "test",
		RunsOn: "ubuntu-latest", Artifact: true, Cache: true,
	})
	if fit != "conditional" || gap == nil || !strings.Contains(*gap, "artifact contract") || !strings.Contains(*gap, "CacheStore isolation") {
		t.Fatalf("expected conditional artifact+cache, got %s/%v", fit, gap)
	}
}

func TestWritePermissionsAndBuildRow(t *testing.T) {
	got := WritePermissionScopes(map[string]any{"contents": "read", "id-token": "write"})
	if len(got) != 1 || got[0] != "id-token" {
		t.Fatalf("unexpected scopes: %v", got)
	}
	if len(WritePermissionScopes("read-all")) != 0 {
		t.Fatal("read-all should return empty")
	}
	if got := WritePermissionScopes("write-all"); len(got) != 1 || got[0] != "write-all" {
		t.Fatalf("write-all mismatch: %v", got)
	}

	job := map[string]any{
		"runs-on":     "chefgroep-ci-oci",
		"permissions": map[string]any{"contents": "read"},
		"steps": []any{
			map[string]any{"uses": "actions/upload-artifact@v4"},
			map[string]any{"uses": "actions/cache@v4"},
			map[string]any{"run": "go test ./..."},
		},
	}
	row := BuildWorkloadRow("GroepOnline/example", "origin/main", strings.Repeat("0", 40), strings.Repeat("1", 40),
		".github/workflows/ci.yml", "ci", "test", job, "", map[string]any{"attestations": "write"})
	if row["fit"] != "conditional" {
		t.Fatalf("expected conditional, got %v", row["fit"])
	}
	wp := row["write_permissions"].([]string)
	if len(wp) != 1 || wp[0] != "attestations" {
		t.Fatalf("unexpected write_permissions: %v", wp)
	}
	mapping := row["orchestrator_mapping"].(map[string]any)
	if mapping["artifact_mode"] != "artifact-contract-required" || mapping["cache_mode"] != "namespaced-cachestore-required" {
		t.Fatalf("unexpected mapping: %v", mapping)
	}
}

func TestCanonicalRepoFromRemote(t *testing.T) {
	cases := map[string]string{
		"https://github.com/GroepOnline/.github":                    "GroepOnline/.github",
		"https://github.com/GroepOnline/chefgroep.nl.git":           "GroepOnline/chefgroep.nl",
		"git@github.com:GroepOnline/ChefFactory.git":                "GroepOnline/ChefFactory",
		"ssh://git@github.com/GroepOnline/Smart-load-orchestra.git": "GroepOnline/Smart-load-orchestra",
		"file:///tmp/not-github":                                    "",
	}
	for url, want := range cases {
		if got := CanonicalRepoFromRemote(url); got != want {
			t.Errorf("CanonicalRepoFromRemote(%q) = %q, want %q", url, got, want)
		}
	}
}

func gitCmd(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
}

func TestGovernanceAndToolchain(t *testing.T) {
	tmp := t.TempDir()
	chefRepo := filepath.Join(tmp, "ChefFactory")
	if err := os.MkdirAll(filepath.Join(chefRepo, "catalog"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chefRepo, "catalog", "repository-targets.yaml"), []byte(
		"targets:\n- repository: GroepOnline/dsh-home\n- repository: GroepOnline/ci-runners\n",
	), 0o600); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, chefRepo, "init", "-q", "-b", "main")
	gitCmd(t, chefRepo, "config", "user.email", "ci@example.invalid")
	gitCmd(t, chefRepo, "config", "user.name", "CI")
	gitCmd(t, chefRepo, "add", "catalog/repository-targets.yaml")
	gitCmd(t, chefRepo, "commit", "-qm", "fixture")
	gitCmd(t, chefRepo, "update-ref", "refs/remotes/origin/main", "HEAD")

	inputs, scanErr, required := ScanInputs(tmp)
	if scanErr != nil {
		t.Fatalf("unexpected scanErr: %+v", scanErr)
	}
	if len(required) != 2 || required[0] != "GroepOnline/ci-runners" || required[1] != "GroepOnline/dsh-home" {
		t.Fatalf("unexpected required: %v", required)
	}
	if inputs["GroepOnline/dsh-home"].Checkout != "dsh-home" {
		t.Fatalf("unexpected checkout: %+v", inputs["GroepOnline/dsh-home"])
	}

	_, errMissing, reqEmpty := ScanInputs(t.TempDir())
	if errMissing == nil || len(reqEmpty) != 0 || !strings.Contains(errMissing.Error, "deployment governance coverage unreadable") {
		t.Fatalf("expected fail-closed governance error, got %+v %v", errMissing, reqEmpty)
	}

	if got := Language([]string{"oven-sh/setup-bun@v2"}, []string{"bun install"}); got != "bun" {
		t.Fatalf("expected bun, got %s", got)
	}

	webRepo := t.TempDir()
	if err := os.MkdirAll(filepath.Join(webRepo, "web"), 0o755); err != nil {
		t.Fatal(err)
	}
	pkgBytes, _ := json.Marshal(map[string]any{
		"scripts":         map[string]any{"check": "node scripts/verify.mjs && vite build"},
		"devDependencies": map[string]any{"vite": "^6.0.0"},
	})
	if err := os.WriteFile(filepath.Join(webRepo, "web", "package.json"), pkgBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, webRepo, "init", "-q")
	gitCmd(t, webRepo, "config", "user.email", "ci@example.invalid")
	gitCmd(t, webRepo, "config", "user.name", "CI")
	gitCmd(t, webRepo, "add", "web/package.json")
	gitCmd(t, webRepo, "commit", "-qm", "fixture")

	steps := []any{map[string]any{"run": "bun install\nbun run check", "working-directory": "web"}}
	tc := DetectToolchain([]string{"oven-sh/setup-bun@v2"}, []string{"bun install\nbun run check"}, steps, webRepo, "HEAD")
	if ToolchainLanguage(tc) != "node+bun" {
		t.Fatalf("expected node+bun, got %s", ToolchainLanguage(tc))
	}
	if tc[0].Runtime != "node" || tc[0].MinVersion != "20" {
		t.Fatalf("expected node min_version 20, got %+v", tc[0])
	}
}

func TestSecretClassAndShardedWrite(t *testing.T) {
	classes := map[string]string{
		"GITHUB_TOKEN":   "github-actions-token",
		"SLACK_WEBHOOK":  "notification-webhook",
		"NPM_TOKEN":      "package-publish",
		"R2_BUCKET":      "cloud-edge",
		"SSH_KEY":        "ssh-deploy",
		"DD_API_KEY":     "analytics",
		"LINEAR_API_KEY": "control-plane-automation",
		"TS_AUTHKEY":     "tailscale-control",
		"CLICKHOUSE_URL": "data-plane",
		"OTHER_TOKEN":    "external-service",
	}
	for name, want := range classes {
		if got := SecretClass(name); got != want {
			t.Errorf("SecretClass(%q) = %q, want %q", name, got, want)
		}
	}

	outPath := filepath.Join(t.TempDir(), "catalog.json")
	catalog := map[string]any{
		"catalog_version": "ci03-o1-o3/v3",
		"workloads":       []map[string]any{{"job_id": "test", "fit": "go-candidate"}},
	}
	if err := WriteShardedCatalog(catalog, outPath); err != nil {
		t.Fatalf("WriteShardedCatalog failed: %v", err)
	}
	if _, err := os.Stat(outPath); err != nil {
		t.Fatalf("expected manifest at %s: %v", outPath, err)
	}
}

func TestScanFullRepoAndSetupVersions(t *testing.T) {
	tmp := t.TempDir()
	// Create ChefFactory governance repo with a workflow too.
	chefRepo := filepath.Join(tmp, "ChefFactory")
	if err := os.MkdirAll(filepath.Join(chefRepo, "catalog"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(chefRepo, ".github", "workflows"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(chefRepo, "catalog", "repository-targets.yaml"), []byte(
		"targets:\n- repository: GroepOnline/ChefFactory\n",
	), 0o600)
	_ = os.WriteFile(filepath.Join(chefRepo, "go.mod"), []byte("module example.com/m\n\ngo 1.24.0\n"), 0o600)
	_ = os.WriteFile(filepath.Join(chefRepo, ".nvmrc"), []byte("v22.1.0\n"), 0o600)
	_ = os.WriteFile(filepath.Join(chefRepo, ".github", "workflows", "ci.yml"), []byte(`name: CI
on: push
jobs:
  build:
    runs-on: [self-hosted, arm64, heavy]
    timeout-minutes: 15
    needs: lint
    services:
      postgres:
        image: postgres:16
    steps:
      - uses: actions/setup-go@v5
        with:
          go-version-file: go.mod
      - uses: actions/setup-node@v4
        with:
          node-version: "20"
          node-version-file: .nvmrc
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - run: cargo test && echo ${{ secrets.GITHUB_TOKEN }}
  lint:
    runs-on: ubuntu-latest
    needs: [setup]
    steps:
      - run: echo ok
  dynamic:
    runs-on: ${{ matrix.os }}
    steps:
      - run: echo dyn
`), 0o600)
	gitCmd(t, chefRepo, "init", "-q", "-b", "main")
	gitCmd(t, chefRepo, "config", "user.email", "ci@example.invalid")
	gitCmd(t, chefRepo, "config", "user.name", "CI")
	gitCmd(t, chefRepo, "remote", "add", "origin", "https://github.com/GroepOnline/ChefFactory.git")
	gitCmd(t, chefRepo, "add", ".")
	gitCmd(t, chefRepo, "commit", "-qm", "init")
	gitCmd(t, chefRepo, "update-ref", "refs/remotes/origin/main", "HEAD")

	// Also add a wrong-remote repo to test remote mismatch path.
	wrongRepo := filepath.Join(tmp, "spoor")
	_ = os.MkdirAll(wrongRepo, 0o755)
	gitCmd(t, wrongRepo, "init", "-q", "-b", "main")
	gitCmd(t, wrongRepo, "remote", "add", "origin", "https://github.com/GroepOnline/other.git")

	rows, errs, sourceRepos, required := Scan(tmp)
	if len(required) != 1 || required[0] != "GroepOnline/ChefFactory" {
		t.Fatalf("unexpected required: %v", required)
	}
	if _, ok := sourceRepos["GroepOnline/ChefFactory"]; !ok {
		t.Fatalf("expected ChefFactory in sourceRepos")
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 workload rows, got %d", len(rows))
	}
	if len(errs) == 0 {
		t.Fatal("expected missing checkout errors for uncloned repos")
	}

	// Verify helper edge cases.
	if highestVersion("1.2", "1.10") != "1.10" || highestVersion("2.0", "1.9") != "2.0" || highestVersion("1.0", "") != "1.0" {
		t.Fatal("highestVersion edge case failed")
	}
	if compactValue([]any{"a", "b"}) != "a,b" || compactValue(map[string]any{"k": "v"}) != `{"k":"v"}` || compactValue(nil) != "" {
		t.Fatal("compactValue edge case failed")
	}
	if resourceSize("ubuntu-latest", "CI", "lint") != "small" || resourceSize("ubuntu-latest", "CI", "e2e") != "large" {
		t.Fatal("resourceSize edge case failed")
	}
	fit, _ := Classify(ClassifyInput{WorkflowName: "Release", JobID: "verify", JobName: "verify", RunsOn: "ubuntu-latest"})
	if fit != "conditional" {
		t.Fatalf("expected conditional for verify in release workflow, got %s", fit)
	}
	fit, _ = Classify(ClassifyInput{WorkflowName: "Release", JobID: "step", JobName: "step", RunsOn: "ubuntu-latest"})
	if fit != "no-go-excluded" {
		t.Fatalf("expected no-go-excluded for workflow mutation, got %s", fit)
	}
	fit, _ = Classify(ClassifyInput{WorkflowName: "CI", JobID: "svc", JobName: "svc", RunsOn: "ubuntu-latest", HasServices: true})
	if fit != "conditional" {
		t.Fatalf("expected conditional for services, got %s", fit)
	}
	fit, _ = Classify(ClassifyInput{WorkflowName: "CI", JobID: "sec", JobName: "sec", RunsOn: "ubuntu-latest", Secrets: []string{"TOKEN"}})
	if fit != "conditional" {
		t.Fatalf("expected conditional for secrets, got %s", fit)
	}
}
