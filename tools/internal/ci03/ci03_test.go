package ci03

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=CI",
		"GIT_AUTHOR_EMAIL=ci@example.invalid",
		"GIT_COMMITTER_NAME=CI",
		"GIT_COMMITTER_EMAIL=ci@example.invalid",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func classifyHelper(wfName, jobID, jobName, evidence string) (string, string) {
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
	t.Parallel()
	fit, gap := classifyHelper("ChefStatus CI", "migration-postgres", "migration-postgres-18",
		"STATUS_TEST_DATABASE_URL points at 127.0.0.1 and bash scripts/ci/pg18-rootless.sh")
	if fit != "go-candidate" || gap != "" {
		t.Fatalf("ephemeral migration: fit=%q gap=%q", fit, gap)
	}

	fit, gap = classifyHelper("ChefStatus CI", "migration-postgres", "migration-postgres-18", "")
	if fit != "conditional" || !strings.Contains(gap, "migration boundary") {
		t.Fatalf("unproven migration: fit=%q gap=%q", fit, gap)
	}

	fit, gap = classifyHelper("Linear target-only migration", "migrate", "migrate", "")
	if fit != "no-go-excluded" || !strings.Contains(gap, "mutation") {
		t.Fatalf("migration workflow: fit=%q gap=%q", fit, gap)
	}

	fit, gap = classifyHelper("Nightly operations", "database-migration", "database-migration", "")
	if fit != "no-go-excluded" || !strings.Contains(gap, "mutation") {
		t.Fatalf("non-verify migration: fit=%q gap=%q", fit, gap)
	}

	fit, gap = classifyHelper("CI", "compatibility", "Compatibility (${{ matrix.label }}, Node ${{ matrix.node }})", "")
	if fit != "go-candidate" || gap != "" {
		t.Fatalf("github expression label: fit=%q gap=%q", fit, gap)
	}

	fit, gap = classifyHelper("Repository automation", "label", "label", "")
	if fit != "no-go-excluded" || !strings.Contains(gap, "mutation") {
		t.Fatalf("static label job: fit=%q gap=%q", fit, gap)
	}

	caps := HostCapabilityHits(nil, []string{"docker build ."})
	fit, gap = Classify(ClassifyInput{
		Repo: "GroepOnline/spoor", WorkflowName: "CI", JobID: "image-build-validation",
		JobName: "image-build-validation", RunsOn: "ubuntu-latest", HostCapabilities: caps,
	})
	if fit != "conditional" || !strings.Contains(gap, "host/provenance capabilities") {
		t.Fatalf("host capability: fit=%q gap=%q", fit, gap)
	}

	fit, gap = Classify(ClassifyInput{
		Repo: "GroepOnline/chef-hub", WorkflowName: "CI", JobID: "attest",
		JobName: "attest", RunsOn: "ubuntu-latest", WritePermissions: []string{"id-token", "attestations"},
	})
	if fit != "conditional" || !strings.Contains(gap, "write permissions") {
		t.Fatalf("write permission: fit=%q gap=%q", fit, gap)
	}

	fit, gap = Classify(ClassifyInput{
		Repo: "GroepOnline/example", WorkflowName: "CI", JobID: "test",
		JobName: "test", RunsOn: "ubuntu-latest", Artifact: true, Cache: true,
	})
	if fit != "conditional" || !strings.Contains(gap, "artifact contract") || !strings.Contains(gap, "CacheStore isolation") {
		t.Fatalf("artifact+cache: fit=%q gap=%q", fit, gap)
	}

	if !slices.Equal(WritePermissionScopes(map[string]any{"contents": "read", "id-token": "write"}), []string{"id-token"}) {
		t.Error("WritePermissionScopes map mismatch")
	}
	if len(WritePermissionScopes("read-all")) != 0 {
		t.Error("WritePermissionScopes read-all should be empty")
	}
	if !slices.Equal(WritePermissionScopes("write-all"), []string{"write-all"}) {
		t.Error("WritePermissionScopes write-all mismatch")
	}

	row := BuildWorkloadRow("GroepOnline/example", "origin/main", strings.Repeat("0", 40), strings.Repeat("1", 40),
		".github/workflows/ci.yml", "ci", "test", map[string]any{
			"runs-on":     "chefgroep-ci-oci",
			"permissions": map[string]any{"contents": "read"},
			"steps":       []any{map[string]any{"run": "go test ./..."}},
		}, "", map[string]any{"attestations": "write"})
	if !slices.Equal(row["write_permissions"].([]string), []string{}) || row["fit"] != "go-candidate" {
		t.Fatalf("job permissions must replace workflow permissions: %v", row)
	}

	rowInherit := BuildWorkloadRow("GroepOnline/example", "origin/main", strings.Repeat("0", 40), strings.Repeat("1", 40),
		".github/workflows/ci.yml", "ci", "test", map[string]any{
			"runs-on": "chefgroep-ci-oci",
			"steps":   []any{map[string]any{"run": "go test ./..."}},
		}, "", map[string]any{"attestations": "write"})
	if !slices.Equal(rowInherit["write_permissions"].([]string), []string{"attestations"}) {
		t.Fatalf("workflow permissions should apply without a job override: %v", rowInherit)
	}

	row2 := BuildWorkloadRow("GroepOnline/example", "origin/main", strings.Repeat("0", 40), strings.Repeat("1", 40),
		".github/workflows/ci.yml", "ci", "test", map[string]any{
			"runs-on": "chefgroep-ci-oci",
			"steps": []any{
				map[string]any{"uses": "actions/upload-artifact@v4"},
				map[string]any{"uses": "actions/cache@v4"},
				map[string]any{"run": "make test"},
			},
		}, "", nil)
	mapping := row2["orchestrator_mapping"].(map[string]any)
	if row2["fit"] != "conditional" || mapping["artifact_mode"] != "artifact-contract-required" || mapping["cache_mode"] != "namespaced-cachestore-required" {
		t.Fatalf("artifact/cache mapping failed: %v", row2)
	}
	if row2["timeout_minutes"] != 30 {
		t.Fatalf("missing timeout-minutes should default to 30 consistently with budget, got %v", row2["timeout_minutes"])
	}
	budget := mapping["budget"].(map[string]any)
	if budget["estimated_units"] != 30*60 {
		t.Fatalf("budget estimated_units=%v, want %d", budget["estimated_units"], 30*60)
	}

	// ARM arch detection must respect token boundaries (e.g. gpu-farm -> x64, ubuntu-24.04-arm -> arm64).
	for _, tc := range []struct {
		runsOn   string
		wantArch string
	}{
		{"gpu-farm", "x64"},
		{"swarm-runner", "x64"},
		{"ubuntu-24.04-arm", "arm64"},
		{"chefgroep-ci-oci-arm64", "arm64"},
		{"aarch64", "arm64"},
	} {
		r := BuildWorkloadRow("GroepOnline/example", "origin/main", strings.Repeat("0", 40), strings.Repeat("1", 40),
			".github/workflows/ci.yml", "ci", "test", map[string]any{
				"runs-on":         tc.runsOn,
				"timeout-minutes": 15,
				"steps":           []any{map[string]any{"run": "go test ./..."}},
			}, "", nil)
		if r["arch"] != tc.wantArch {
			t.Errorf("runs-on %q: arch=%v, want %q", tc.runsOn, r["arch"], tc.wantArch)
		}
		if r["timeout_minutes"] != 15 {
			t.Errorf("runs-on %q: timeout_minutes=%v, want 15", tc.runsOn, r["timeout_minutes"])
		}
	}

	for url, want := range map[string]string{
		"https://github.com/GroepOnline/.github":                    "GroepOnline/.github",
		"https://github.com/GroepOnline/chefgroep.nl.git":           "GroepOnline/chefgroep.nl",
		"git@github.com:GroepOnline/ChefFactory.git":                "GroepOnline/ChefFactory",
		"ssh://git@github.com/GroepOnline/Smart-load-orchestra.git": "GroepOnline/Smart-load-orchestra",
		"file:///tmp/not-github":                                    "",
	} {
		if got := CanonicalRepoFromRemote(url); got != want {
			t.Errorf("CanonicalRepoFromRemote(%q)=%q, want %q", url, got, want)
		}
	}

	for _, name := range []string{"GITHUB_TOKEN", "SLACK_WEBHOOK", "NPM_TOKEN", "R2_KEY", "SSH_KEY", "POSTHOG_KEY", "LINEAR_KEY", "TS_AUTH", "CLICKHOUSE_PW", "OTHER"} {
		if SecretClass(name) == "" {
			t.Errorf("SecretClass(%q) empty", name)
		}
	}
}

func TestToolchainScanAndGovernance(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	chefRepo := filepath.Join(tmp, "ChefFactory")
	if err := os.MkdirAll(filepath.Join(chefRepo, "catalog"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chefRepo, "catalog", "repository-targets.yaml"), []byte(
		"targets:\n- repository: GroepOnline/dsh-home\n- repository: GroepOnline/ci-runners\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, chefRepo, "init", "-q", "-b", "main")
	runGit(t, chefRepo, "add", "catalog/repository-targets.yaml")
	runGit(t, chefRepo, "commit", "-qm", "fixture")
	runGit(t, chefRepo, "update-ref", "refs/remotes/origin/main", "HEAD")

	inputs, covErr, required := ScanInputs(tmp)
	if covErr != nil {
		t.Fatalf("unexpected coverage error: %v", covErr)
	}
	if !slices.Equal(required, []string{"GroepOnline/ci-runners", "GroepOnline/dsh-home"}) {
		t.Fatalf("required=%v", required)
	}
	if inputs["GroepOnline/dsh-home"].Checkout != "dsh-home" {
		t.Fatalf("unexpected dsh-home input: %+v", inputs["GroepOnline/dsh-home"])
	}

	inputs2, covErr2, req2 := ScanInputs(t.TempDir())
	if covErr2 == nil || len(req2) != 0 || inputs2["GroepOnline/spoor"].Checkout != "spoor" {
		t.Fatalf("expected fail-closed governance error: err=%v req=%v", covErr2, req2)
	}

	if Language([]string{"oven-sh/setup-bun@v2"}, []string{"bun install"}) != "bun" {
		t.Fatal("bun collapsed into node")
	}

	bunRepo := t.TempDir()
	if err := os.MkdirAll(filepath.Join(bunRepo, "web"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bunRepo, "web", "package.json"), []byte(
		`{"scripts":{"check":"node scripts/verify.mjs && vite build"},"devDependencies":{"vite":"^6.0.0"}}`,
	), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, bunRepo, "init", "-q")
	runGit(t, bunRepo, "add", "web/package.json")
	runGit(t, bunRepo, "commit", "-qm", "fixture")

	steps := []any{map[string]any{"run": "bun install\nbun run check", "working-directory": "web"}}
	tc := DetectToolchain([]string{"oven-sh/setup-bun@v2"}, []string{"bun install\nbun run check"}, steps, bunRepo, "HEAD")
	if ToolchainLanguage(tc) != "node+bun" {
		t.Fatalf("got language %q, want node+bun", ToolchainLanguage(tc))
	}
	var nodeMin string
	for _, e := range tc {
		if e.Runtime == "node" {
			nodeMin = e.MinVersion
		}
	}
	if nodeMin != "20" {
		t.Fatalf("node min_version=%q, want 20", nodeMin)
	}

	// Verify RunWorkloadScan writes sharded catalog (fails closed when checkouts missing).
	var stdout, stderr bytes.Buffer
	outCatalog := filepath.Join(t.TempDir(), "catalog.json")
	rc := RunWorkloadScan(tmp, outCatalog, &stdout, &stderr)
	if rc != 1 || !strings.Contains(stdout.String(), "workloads=") {
		t.Fatalf("RunWorkloadScan rc=%d out=%q err=%q", rc, stdout.String(), stderr.String())
	}
}

func TestCatalogValidation(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	catalogPath := filepath.Join(root, "docs", "ci03", "workload-catalog.json")
	samplePath := filepath.Join(root, "docs", "ci03", "workload-sample.json")
	schemaPath := filepath.Join(root, "docs", "ci03", "workload-catalog.schema.json")

	var stdout, stderr bytes.Buffer
	if rc := RunCheckCatalog(catalogPath, "", samplePath, &stdout, &stderr); rc != 0 {
		t.Fatalf("checked-in catalog/sample failed: rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ci03 catalog ok:") {
		t.Errorf("missing ok line: %s", stdout.String())
	}

	// Verify checked-in catalog shards stay under 524288 bytes.
	rawCat, err := os.ReadFile(catalogPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(rawCat) > 524288 {
		t.Errorf("catalog exceeds 524288 bytes: %d", len(rawCat))
	}
	var catObj map[string]any
	if err := json.Unmarshal(rawCat, &catObj); err != nil {
		t.Fatal(err)
	}
	shards, ok := catObj["workload_shards"].([]any)
	if !ok || len(shards) == 0 {
		t.Fatal("checked-in catalog must use bounded workload shards")
	}
	for _, s := range shards {
		sm := s.(map[string]any)
		info, err := os.Stat(filepath.Join(filepath.Dir(catalogPath), sm["path"].(string)))
		if err != nil || info.Size() > 524288 {
			t.Errorf("shard %v invalid or > 524288 bytes", sm["path"])
		}
	}

	// Mutation tests mirroring test_ci03_catalog.py.
	sampleRaw, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	runMutated := func(mutate func(map[string]any, string)) (int, string, string) {
		t.Helper()
		dir := t.TempDir()
		schemaBytes, _ := os.ReadFile(schemaPath)
		_ = os.WriteFile(filepath.Join(dir, "workload-catalog.schema.json"), schemaBytes, 0o644)
		var cat map[string]any
		_ = json.Unmarshal(sampleRaw, &cat)
		mutate(cat, dir)
		p := filepath.Join(dir, "catalog.json")
		b, _ := json.MarshalIndent(cat, "", "  ")
		_ = os.WriteFile(p, append(b, '\n'), 0o644)
		var out, errBuf bytes.Buffer
		rc := RunCheckCatalog(p, "", "", &out, &errBuf)
		return rc, out.String(), errBuf.String()
	}

	makeGo := func(cat map[string]any) map[string]any {
		row := cat["workloads"].([]any)[0].(map[string]any)
		row["fit"] = "go-candidate"
		row["gap"] = nil
		row["artifact"] = false
		row["cache"] = false
		m := row["orchestrator_mapping"].(map[string]any)
		m["artifact_mode"] = "logs-only"
		m["cache_mode"] = "no-cache"
		counts := cat["counts"].(map[string]any)
		counts["conditional"] = 0
		counts["go-candidate"] = 1
		return row
	}

	cases := []struct {
		name   string
		mutate func(map[string]any, string)
		want   string
	}{
		{
			name: "sharded hash mismatch",
			mutate: func(cat map[string]any, dir string) {
				rows := cat["workloads"].([]any)
				b, _ := json.MarshalIndent(rows, "", "  ")
				_ = os.WriteFile(filepath.Join(dir, "rows-0001.json"), append(b, '\n'), 0o644)
				delete(cat, "workloads")
				cat["workload_shards"] = []any{map[string]any{"path": "rows-0001.json", "workload_count": len(rows), "sha256": strings.Repeat("0", 64)}}
			},
			want: "sha256",
		},
		{
			name: "duplicate identity",
			mutate: func(cat map[string]any, _ string) {
				cat["workload_count"] = 2
				cat["counts"].(map[string]any)["go-candidate"] = 2
				ws := cat["workloads"].([]any)
				cat["workloads"] = append(ws, ws[0])
			},
			want: "duplicate canonical workload identity",
		},
		{
			name: "non-canonical repo",
			mutate: func(cat map[string]any, _ string) {
				row := cat["workloads"].([]any)[0].(map[string]any)
				canonical := row["repo"].(string)
				sr := cat["source_repositories"].(map[string]any)
				sr["-github"] = sr[canonical]
				delete(sr, canonical)
				row["repo"] = "-github"
			},
			want: "canonical GroepOnline/<repo> identity",
		},
		{
			name: "missing source_tree_sha",
			mutate: func(cat map[string]any, _ string) {
				delete(cat["workloads"].([]any)[0].(map[string]any), "source_tree_sha")
			},
			want: "source_tree_sha",
		},
		{
			name: "source metadata mismatch",
			mutate: func(cat map[string]any, _ string) {
				repo := cat["workloads"].([]any)[0].(map[string]any)["repo"].(string)
				cat["source_repositories"].(map[string]any)[repo].(map[string]any)["tree_sha"] = strings.Repeat("0", 40)
			},
			want: "source_tree_sha does not match",
		},
		{
			name: "counts mismatch",
			mutate: func(cat map[string]any, _ string) {
				cat["counts"].(map[string]any)["conditional"] = 0
			},
			want: "does not match observed workload tally",
		},
		{
			name: "long running go candidate",
			mutate: func(cat map[string]any, _ string) {
				row := makeGo(cat)
				row["orchestrator_mapping"].(map[string]any)["handoff_mode"] = "long-running"
			},
			want: "long-running service workload must be excluded",
		},
		{
			name: "language mismatch",
			mutate: func(cat map[string]any, _ string) {
				cat["workloads"].([]any)[0].(map[string]any)["language"] = "go"
			},
			want: "language does not match ordered toolchain runtimes",
		},
		{
			name: "duplicate toolchain runtime",
			mutate: func(cat map[string]any, _ string) {
				row := cat["workloads"].([]any)[0].(map[string]any)
				tc := row["toolchain"].([]any)
				row["toolchain"] = append(tc, tc[0])
			},
			want: "duplicate toolchain runtime",
		},
		{
			name: "profile mismatch",
			mutate: func(cat map[string]any, _ string) {
				cat["workloads"].([]any)[0].(map[string]any)["orchestrator_mapping"].(map[string]any)["profile_id"] = "profile-ci-go-standard-x64"
			},
			want: "profile_id does not encode",
		},
		{
			name: "missing required repo coverage",
			mutate: func(cat map[string]any, _ string) {
				delete(cat["source_repositories"].(map[string]any), "GroepOnline/spoor")
			},
			want: "required source repository coverage missing",
		},
		{
			name: "missing coverage regression repo",
			mutate: func(cat map[string]any, _ string) {
				var filtered []any
				for _, r := range cat["required_source_repositories"].([]any) {
					if r != "GroepOnline/spoor" {
						filtered = append(filtered, r)
					}
				}
				cat["required_source_repositories"] = filtered
			},
			want: "coverage regression repositories not declared required",
		},
		{
			name: "go candidate with write permission",
			mutate: func(cat map[string]any, _ string) {
				row := makeGo(cat)
				row["write_permissions"] = []any{"id-token"}
			},
			want: "write-permission or host-capability workload cannot be unconditional go",
		},
		{
			name: "go candidate with cache",
			mutate: func(cat map[string]any, _ string) {
				row := makeGo(cat)
				row["cache"] = true
				row["orchestrator_mapping"].(map[string]any)["cache_mode"] = "namespaced-cachestore-required"
			},
			want: "artifact or cache workload cannot be unconditional go",
		},
		{
			name: "cache mode mismatch",
			mutate: func(cat map[string]any, _ string) {
				cat["workloads"].([]any)[0].(map[string]any)["orchestrator_mapping"].(map[string]any)["cache_mode"] = "no-cache"
			},
			want: "cache_mode does not match cache evidence",
		},
		{
			name: "admission semantics boundary",
			mutate: func(cat map[string]any, _ string) {
				cat["admission_semantics"].(map[string]any)["event_semantics_duplicated"] = true
			},
			want: "event_semantics_duplicated",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rc, _, errOut := runMutated(tc.mutate)
			if rc == 0 || !strings.Contains(errOut, tc.want) {
				t.Errorf("rc=%d stderr=%q, want substring %q", rc, errOut, tc.want)
			}
		})
	}
}

func TestRunWorkloadScanAndVersionHelpers(t *testing.T) {
	t.Parallel()
	ws := t.TempDir()
	repoDir := filepath.Join(ws, "sample-repo")
	wfDir := filepath.Join(repoDir, ".github", "workflows")
	if err := os.MkdirAll(wfDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "go.mod"), []byte("module example.com/sample\n\ngo 1.24.2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, ".nvmrc"), []byte("v22.1.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	wfYAML := `name: Sample CI
on: [push]
permissions:
  contents: read
jobs:
  lint:
    name: Lint
    runs-on: ubuntu-latest
    steps:
      - uses: actions/setup-go@v5
        with:
          go-version-file: go.mod
      - run: go test ./...
  build-web:
    name: Build Web
    needs: [lint]
    runs-on: [ubuntu-latest, heavy]
    services:
      pg:
        image: postgres:16
    steps:
      - uses: actions/setup-node@v4
        with:
          node-version-file: .nvmrc
      - uses: actions/setup-node@v4
        with:
          node-version: "20.x"
      - run: echo "${{ secrets.API_KEY }}" && npm test
`
	if err := os.WriteFile(filepath.Join(wfDir, "ci.yml"), []byte(wfYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repoDir, "init")
	runGit(t, repoDir, "remote", "add", "origin", "https://github.com/GroepOnline/sample-repo.git")
	runGit(t, repoDir, "add", ".")
	runGit(t, repoDir, "commit", "-m", "initial")

	rows, scanErrs, meta := scanOneRepo(ws, "GroepOnline/sample-repo", RepoSource{Checkout: "sample-repo", RefInput: "HEAD"})
	if len(scanErrs) != 0 {
		t.Fatalf("scanOneRepo errors: %v", scanErrs)
	}
	if len(rows) != 2 || meta == nil {
		t.Fatalf("expected 2 rows and non-nil meta, got rows=%d meta=%v", len(rows), meta)
	}

	outDir := t.TempDir()
	outCatalog := filepath.Join(outDir, "catalog.json")
	catalog := map[string]any{
		"schema_version": "1.0.0",
		"workloads":      rows,
	}
	if err := WriteShardedCatalog(catalog, outCatalog); err != nil {
		t.Fatalf("WriteShardedCatalog: %v", err)
	}
	raw, err := os.ReadFile(outCatalog)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	shards, _ := payload["workload_shards"].([]any)
	if len(shards) != 1 {
		t.Fatalf("expected 1 shard, got %d", len(shards))
	}
	var stdout, stderr bytes.Buffer
	_ = RunWorkloadScan(ws, filepath.Join(outDir, "scan.json"), &stdout, &stderr)
	if got := highestVersion("20", "22.1.0"); got != "22.1.0" {
		t.Errorf("highestVersion=%q, want 22.1.0", got)
	}
	if got := highestVersion("1.24.2", "1.23"); got != "1.24.2" {
		t.Errorf("highestVersion=%q, want 1.24.2", got)
	}
	if got := normalizeVersion("v20.1.0"); got != "20.1.0" {
		t.Errorf("normalizeVersion=%q, want 20.1.0", got)
	}
	if got := normalizeVersion("20.x"); got != "" {
		t.Errorf("normalizeVersion(20.x)=%q, want empty", got)
	}
	if got := compactValue(map[string]any{"a": 1}); !strings.Contains(got, `"a":1`) {
		t.Errorf("compactValue=%q", got)
	}
}

func TestRunCheckCatalogResolvesSchemaFromMainCatalog(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	mainDir := t.TempDir()
	sampleDir := t.TempDir()
	copyFile := func(src, dst string) {
		t.Helper()
		raw, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	copyFile(filepath.Join(root, "docs", "ci03", "workload-catalog.json"), filepath.Join(mainDir, "workload-catalog.json"))
	copyFile(filepath.Join(root, "docs", "ci03", "workload-catalog.schema.json"), filepath.Join(mainDir, "workload-catalog.schema.json"))
	shards, err := filepath.Glob(filepath.Join(root, "docs", "ci03", "workload-catalog.workloads-*.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, shard := range shards {
		copyFile(shard, filepath.Join(mainDir, filepath.Base(shard)))
	}
	copyFile(filepath.Join(root, "docs", "ci03", "workload-sample.json"), filepath.Join(sampleDir, "workload-sample.json"))

	var stdout, stderr bytes.Buffer
	rc := RunCheckCatalog(filepath.Join(mainDir, "workload-catalog.json"), "", filepath.Join(sampleDir, "workload-sample.json"), &stdout, &stderr)
	if rc != 0 {
		t.Fatalf("sample in another directory must use the main catalog schema: rc=%d stderr=%s", rc, stderr.String())
	}
}

func TestWriteShardedCatalogRemovesStaleShards(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	out := filepath.Join(dir, "catalog.json")
	rows := make([]map[string]any, 201)
	for i := range rows {
		rows[i] = map[string]any{"job_id": "job"}
	}
	if err := WriteShardedCatalog(map[string]any{"schema_version": "1.0.0", "workloads": rows}, out); err != nil {
		t.Fatal(err)
	}
	second := filepath.Join(dir, "catalog.workloads-0002.json")
	if _, err := os.Stat(second); err != nil {
		t.Fatalf("expected second shard: %v", err)
	}
	if err := WriteShardedCatalog(map[string]any{"schema_version": "1.0.0", "workloads": rows[:1]}, out); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(second); !os.IsNotExist(err) {
		t.Fatalf("stale shard must be removed, stat err=%v", err)
	}
}

func TestNegativeRecordsRequiresEveryGate(t *testing.T) {
	t.Parallel()
	cohort, err := loadFixtureCohort(filepath.Join(repoRoot(t), "docs", "ci03", "shadow-cohort.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := negativeRecords(cohort); err != nil {
		t.Fatalf("checked-in cohort must produce negative records: %v", err)
	}
	if _, err := negativeRecords(loadedCohort{}); err == nil {
		t.Fatal("expected an error when the cohort lacks the required gates")
	}
}
