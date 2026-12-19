package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func loadSampleFixture(t *testing.T) (string, map[string]any) {
	t.Helper()
	root := repoRoot(t)
	tmp := t.TempDir()
	schemaBytes, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "workload-catalog.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, "workload-catalog.schema.json"), schemaBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	sampleBytes, err := os.ReadFile(filepath.Join(root, "docs", "ci03", "workload-sample.json"))
	if err != nil {
		t.Fatal(err)
	}
	var catalog map[string]any
	if err := json.Unmarshal(sampleBytes, &catalog); err != nil {
		t.Fatal(err)
	}
	return tmp, catalog
}

func runCheckerOnCatalog(t *testing.T, dir string, catalog map[string]any) (int, string, string) {
	t.Helper()
	data, err := json.MarshalIndent(catalog, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, "catalog.json")
	if err := os.WriteFile(p, append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := run([]string{p}, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func makeGoCandidate(catalog map[string]any) map[string]any {
	row := catalog["workloads"].([]any)[0].(map[string]any)
	row["fit"] = "go-candidate"
	row["gap"] = nil
	row["artifact"] = false
	row["cache"] = false
	mapping := row["orchestrator_mapping"].(map[string]any)
	mapping["artifact_mode"] = "logs-only"
	mapping["cache_mode"] = "no-cache"
	counts := catalog["counts"].(map[string]any)
	counts["conditional"] = 0
	counts["go-candidate"] = 1
	return row
}

func TestCheckedInCatalogAndShards(t *testing.T) {
	root := repoRoot(t)
	catalogPath := filepath.Join(root, "docs", "ci03", "workload-catalog.json")
	samplePath := filepath.Join(root, "docs", "ci03", "workload-sample.json")
	var stdout, stderr bytes.Buffer
	code := run([]string{"--sample", samplePath, catalogPath}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ci03 catalog ok:") {
		t.Fatalf("unexpected stdout: %s", stdout.String())
	}

	raw, err := os.ReadFile(catalogPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > 524288 {
		t.Fatalf("catalog exceeds 512 KiB: %d", len(raw))
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	shards, ok := doc["workload_shards"].([]any)
	if !ok || len(shards) == 0 {
		t.Fatal("checked-in catalog must use bounded workload shards")
	}
	for _, s := range shards {
		sm := s.(map[string]any)
		sp := filepath.Join(filepath.Dir(catalogPath), sm["path"].(string))
		info, err := os.Stat(sp)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > 524288 {
			t.Fatalf("shard %s exceeds 512 KiB: %d", sp, info.Size())
		}
	}
}

func TestCatalogRejections(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(dir string, c map[string]any)
		want   string
	}{
		{
			name: "sharded_hash_mismatch",
			mutate: func(dir string, c map[string]any) {
				rows := c["workloads"].([]any)
				data, _ := json.MarshalIndent(rows, "", "  ")
				_ = os.WriteFile(filepath.Join(dir, "rows-0001.json"), append(data, '\n'), 0o600)
				delete(c, "workloads")
				c["workload_shards"] = []any{map[string]any{
					"path": "rows-0001.json", "workload_count": len(rows), "sha256": strings.Repeat("0", 64),
				}}
			},
			want: "sha256",
		},
		{
			name: "duplicate_canonical_identity",
			mutate: func(_ string, c map[string]any) {
				c["workload_count"] = 2
				c["counts"].(map[string]any)["conditional"] = 2
				rows := c["workloads"].([]any)
				c["workloads"] = append(rows, rows[0])
			},
			want: "duplicate canonical workload identity",
		},
		{
			name: "checkout_local_repo_name",
			mutate: func(_ string, c map[string]any) {
				row := c["workloads"].([]any)[0].(map[string]any)
				canonical := row["repo"].(string)
				repos := c["source_repositories"].(map[string]any)
				repos["-github"] = repos[canonical]
				delete(repos, canonical)
				row["repo"] = "-github"
			},
			want: "canonical GroepOnline/<repo> identity",
		},
		{
			name: "missing_source_tree_sha",
			mutate: func(_ string, c map[string]any) {
				delete(c["workloads"].([]any)[0].(map[string]any), "source_tree_sha")
			},
			want: "source_tree_sha",
		},
		{
			name: "source_metadata_mismatch",
			mutate: func(_ string, c map[string]any) {
				row := c["workloads"].([]any)[0].(map[string]any)
				repo := row["repo"].(string)
				c["source_repositories"].(map[string]any)[repo].(map[string]any)["tree_sha"] = strings.Repeat("0", 40)
			},
			want: "source_tree_sha does not match",
		},
		{
			name: "counts_mismatch",
			mutate: func(_ string, c map[string]any) {
				c["counts"].(map[string]any)["conditional"] = 0
			},
			want: "does not match observed workload tally",
		},
		{
			name: "long_running_go_candidate",
			mutate: func(_ string, c map[string]any) {
				row := makeGoCandidate(c)
				row["orchestrator_mapping"].(map[string]any)["handoff_mode"] = "long-running"
			},
			want: "long-running service workload must be excluded",
		},
		{
			name: "language_mismatch",
			mutate: func(_ string, c map[string]any) {
				c["workloads"].([]any)[0].(map[string]any)["language"] = "go"
			},
			want: "language does not match ordered toolchain runtimes",
		},
		{
			name: "duplicate_toolchain_runtime",
			mutate: func(_ string, c map[string]any) {
				row := c["workloads"].([]any)[0].(map[string]any)
				tc := row["toolchain"].([]any)
				row["toolchain"] = append(tc, tc[0])
			},
			want: "duplicate toolchain runtime",
		},
		{
			name: "profile_id_mismatch",
			mutate: func(_ string, c map[string]any) {
				row := c["workloads"].([]any)[0].(map[string]any)
				row["orchestrator_mapping"].(map[string]any)["profile_id"] = "profile-ci-go-standard-x64"
			},
			want: "profile_id does not encode",
		},
		{
			name: "missing_required_repo",
			mutate: func(_ string, c map[string]any) {
				delete(c["source_repositories"].(map[string]any), "GroepOnline/spoor")
			},
			want: "required source repository coverage missing",
		},
		{
			name: "missing_regression_repo_declaration",
			mutate: func(_ string, c map[string]any) {
				var filtered []any
				for _, r := range c["required_source_repositories"].([]any) {
					if r.(string) != "GroepOnline/spoor" {
						filtered = append(filtered, r)
					}
				}
				c["required_source_repositories"] = filtered
			},
			want: "coverage regression repositories not declared required",
		},
		{
			name: "go_candidate_with_write_permission",
			mutate: func(_ string, c map[string]any) {
				row := makeGoCandidate(c)
				row["write_permissions"] = []any{"id-token"}
			},
			want: "write-permission or host-capability workload cannot be unconditional go",
		},
		{
			name: "go_candidate_with_cache",
			mutate: func(_ string, c map[string]any) {
				row := makeGoCandidate(c)
				row["cache"] = true
				row["orchestrator_mapping"].(map[string]any)["cache_mode"] = "namespaced-cachestore-required"
			},
			want: "artifact or cache workload cannot be unconditional go",
		},
		{
			name: "cache_mode_mismatch",
			mutate: func(_ string, c map[string]any) {
				row := c["workloads"].([]any)[0].(map[string]any)
				row["orchestrator_mapping"].(map[string]any)["cache_mode"] = "no-cache"
			},
			want: "cache_mode does not match cache evidence",
		},
		{
			name: "admission_semantics_duplicated",
			mutate: func(_ string, c map[string]any) {
				c["admission_semantics"].(map[string]any)["event_semantics_duplicated"] = true
			},
			want: "event_semantics_duplicated",
		},
		{
			name: "secret_value_in_catalog",
			mutate: func(_ string, c map[string]any) {
				row := c["workloads"].([]any)[0].(map[string]any)
				row["gap"] = "ghp_" + strings.Repeat("a", 24)
			},
			want: "possible secret value in catalog",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir, catalog := loadSampleFixture(t)
			tc.mutate(dir, catalog)
			code, _, stderr := runCheckerOnCatalog(t, dir, catalog)
			if code == 0 {
				t.Fatalf("expected non-zero exit code for %s", tc.name)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Fatalf("expected stderr to contain %q, got:\n%s", tc.want, stderr)
			}
		})
	}
}

func TestShardTraversalAndMissingFile(t *testing.T) {
	dir, catalog := loadSampleFixture(t)
	delete(catalog, "workloads")
	catalog["workload_shards"] = []any{map[string]any{"path": "../escape.json", "workload_count": 1, "sha256": strings.Repeat("a", 64)}}
	code, _, stderr := runCheckerOnCatalog(t, dir, catalog)
	if code != 2 || !strings.Contains(stderr, "must stay inside") {
		t.Fatalf("expected exit 2 traversal error, got %d: %s", code, stderr)
	}

	var stdout, stderr2 bytes.Buffer
	if code := run([]string{filepath.Join(dir, "missing.json")}, &stdout, &stderr2); code != 2 {
		t.Fatalf("expected exit 2 for missing file, got %d", code)
	}

	// Symlink inside catalog dir pointing outside must be rejected.
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "outside.json")
	if err := os.WriteFile(outsideFile, []byte("[]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(dir, "escape-link.json")
	if err := os.Symlink(outsideFile, linkPath); err != nil {
		t.Fatal(err)
	}
	catalog["workload_shards"] = []any{map[string]any{"path": "escape-link.json", "workload_count": 0, "sha256": strings.Repeat("b", 64)}}
	code, _, stderr = runCheckerOnCatalog(t, dir, catalog)
	if code != 2 || !strings.Contains(stderr, "must stay inside") {
		t.Fatalf("expected exit 2 symlink containment error, got %d: %s", code, stderr)
	}
}
