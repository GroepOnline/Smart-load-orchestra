package ci03

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func toString(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func compactValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []any:
		parts := make([]string, len(x))
		for i, item := range x {
			parts[i] = toString(item)
		}
		return strings.Join(parts, ",")
	case map[string]any:
		b, _ := json.Marshal(x)
		return string(b)
	default:
		return fmt.Sprint(x)
	}
}

func walkStrings(v any, out *[]string) {
	switch x := v.(type) {
	case string:
		*out = append(*out, x)
	case map[string]any:
		for k, val := range x {
			*out = append(*out, k)
			walkStrings(val, out)
		}
	case []any:
		for _, item := range x {
			walkStrings(item, out)
		}
	}
}

func jobStepFields(steps []any) ([]string, []string) {
	var uses, runs []string
	for _, raw := range steps {
		step, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if step["uses"] != nil {
			uses = append(uses, toString(step["uses"]))
		}
		if step["run"] != nil {
			runs = append(runs, toString(step["run"]))
		}
	}
	return uses, runs
}

// BuildWorkloadRow constructs a catalog workload row from a parsed GitHub Actions job.
func BuildWorkloadRow(repo, ref, commitSHA, treeSHA, workflowPath, workflowName, jobID string, job map[string]any, repoPath string, workflowPermissions any) map[string]any {
	if job == nil {
		return nil
	}
	steps, _ := job["steps"].([]any)
	uses, runs := jobStepFields(steps)
	var allStrings []string
	walkStrings(job, &allStrings)

	secretSet := make(map[string]struct{})
	for _, text := range allStrings {
		for _, m := range secretRE.FindAllStringSubmatch(text, -1) {
			secretSet[m[1]] = struct{}{}
		}
	}
	secrets := sortedKeys(secretSet)
	runsOn := compactValue(job["runs-on"])
	jobName := jobID
	if job["name"] != nil && toString(job["name"]) != "" {
		jobName = toString(job["name"])
	}
	services := extractServices(job["services"])
	container := job["container"] != nil && job["container"] != false && job["container"] != ""
	artifact, cache := detectArtifactAndCache(uses)
	toolchain := DetectToolchain(uses, runs, steps, repoPath, ref)
	lang := ToolchainLanguage(toolchain)
	arch := "x64"
	if strings.Contains(strings.ToLower(runsOn), "arm") {
		arch = "arm64"
	}
	size := resourceSize(runsOn, workflowName, jobName)
	writePerms := unionSorted(WritePermissionScopes(workflowPermissions), WritePermissionScopes(job["permissions"]))
	hostCaps := HostCapabilityHits(uses, runs)
	fit, gap := Classify(ClassifyInput{
		Repo: repo, WorkflowName: workflowName, JobID: jobID, JobName: jobName,
		RunsOn: runsOn, Secrets: secrets, HasServices: len(services) > 0,
		HasContainer: container, Uses: uses, Runs: runs,
		EvidenceText: strings.Join(allStrings, " "), WritePermissions: writePerms,
		HostCapabilities: hostCaps, Artifact: artifact, Cache: cache,
	})
	timeout := job["timeout-minutes"]
	estimatedUnits := timeoutSeconds(timeout)
	secretClasses := extractSecretClasses(secrets)

	return map[string]any{
		"repo": repo, "source_ref_input": ref, "source_commit_sha": commitSHA,
		"source_tree_sha": treeSHA, "workflow_path": workflowPath, "workflow_name": workflowName,
		"job_id": jobID, "job_name": jobName, "runs_on": runsOn,
		"needs": extractNeeds(job["needs"]), "language": lang, "toolchain": toolchain,
		"arch": arch, "timeout_minutes": timeout, "artifact": artifact, "cache": cache,
		"services": services, "container": container, "write_permissions": writePerms,
		"host_capabilities": hostCaps, "secret_classes": secretClasses,
		"secret_ref_names": secrets, "uses": nonNilSlice(uses), "fit": fit, "gap": gap,
		"orchestrator_mapping": buildMapping(arch, lang, size, artifact, cache, estimatedUnits),
	}
}

func detectArtifactAndCache(uses []string) (bool, bool) {
	artifact, cache := false, false
	for _, u := range uses {
		if strings.Contains(u, "upload-artifact") || strings.Contains(u, "download-artifact") {
			artifact = true
		}
		if strings.Contains(u, "actions/cache") || strings.Contains(u, "setup-node") ||
			strings.Contains(u, "setup-go") || strings.Contains(u, "setup-python") {
			cache = true
		}
	}
	return artifact, cache
}

func buildMapping(arch, lang, size string, artifact, cache bool, estimatedUnits int) map[string]any {
	artifactMode := "logs-only"
	if artifact {
		artifactMode = "artifact-contract-required"
	}
	cacheMode := "no-cache"
	if cache {
		cacheMode = "namespaced-cachestore-required"
	}
	return map[string]any{
		"pool_id":       "pool-ci-ephemeral-" + arch,
		"profile_id":    fmt.Sprintf("profile-ci-%s-%s-%s", lang, size, arch),
		"handoff_mode":  "jit_ephemeral",
		"isolation":     "jit_ephemeral",
		"artifact_mode": artifactMode,
		"cache_mode":    cacheMode,
		"budget":        map[string]any{"rate_card_id": "rate-ci-seconds", "estimated_units": estimatedUnits},
	}
}

func extractServices(raw any) []string {
	m, ok := raw.(map[string]any)
	if !ok {
		return []string{}
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func extractNeeds(raw any) []string {
	switch n := raw.(type) {
	case string:
		return []string{n}
	case []any:
		out := make([]string, 0, len(n))
		for _, item := range n {
			out = append(out, toString(item))
		}
		sort.Strings(out)
		return out
	default:
		return []string{}
	}
}

func timeoutSeconds(raw any) int {
	switch v := raw.(type) {
	case int:
		if v > 0 {
			return v * 60
		}
	case int64:
		if v > 0 {
			return int(v) * 60
		}
	case float64:
		if v > 0 {
			return int(v) * 60
		}
	}
	return 30 * 60
}

func extractSecretClasses(secrets []string) []string {
	set := make(map[string]struct{}, len(secrets))
	for _, s := range secrets {
		set[SecretClass(s)] = struct{}{}
	}
	return sortedKeys(set)
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func unionSorted(a, b []string) []string {
	set := make(map[string]struct{}, len(a)+len(b))
	for _, s := range a {
		set[s] = struct{}{}
	}
	for _, s := range b {
		set[s] = struct{}{}
	}
	return sortedKeys(set)
}

func nonNilSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// WriteShardedCatalog writes bounded 200-row shards and the manifest JSON file.
func WriteShardedCatalog(catalog map[string]any, outputPath string) error {
	rows, _ := catalog["workloads"].([]map[string]any)
	const shardLimit = 200
	dir := filepath.Dir(outputPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	stem := strings.TrimSuffix(filepath.Base(outputPath), filepath.Ext(outputPath))
	shards := make([]map[string]any, 0)
	for i := 0; i < len(rows); i += shardLimit {
		end := i + shardLimit
		if end > len(rows) {
			end = len(rows)
		}
		shardRows := rows[i:end]
		shardName := fmt.Sprintf("%s.workloads-%04d.json", stem, i/shardLimit+1)
		payload, err := json.MarshalIndent(shardRows, "", "  ")
		if err != nil {
			return err
		}
		payload = append(payload, '\n')
		if err := os.WriteFile(filepath.Join(dir, shardName), payload, 0o644); err != nil {
			return err
		}
		sum := sha256.Sum256(payload)
		shards = append(shards, map[string]any{
			"path":           shardName,
			"workload_count": len(shardRows),
			"sha256":         hex.EncodeToString(sum[:]),
		})
	}
	manifest := make(map[string]any, len(catalog))
	for k, v := range catalog {
		if k != "workloads" {
			manifest[k] = v
		}
	}
	manifest["workload_shards"] = shards
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(outputPath, append(data, '\n'), 0o644)
}
