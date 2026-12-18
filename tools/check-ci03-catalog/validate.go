package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var (
	secretValueRE = regexp.MustCompile(
		`(-----BEGIN [A-Z0-9 ]*PRIVATE KEY[A-Z ]*-----` +
			`|ghp_[A-Za-z0-9_]{20,}` +
			`|github_pat_[A-Za-z0-9_]{20,}` +
			`|gho_[A-Za-z0-9_]{20,}` +
			`|ghu_[A-Za-z0-9_]{20,}` +
			`|ghs_[A-Za-z0-9_]{20,}` +
			`|ghr_[A-Za-z0-9_]{20,}` +
			`|glpat-[A-Za-z0-9_-]{20,}` +
			`|AKIA[0-9A-Z]{16}` +
			`|xox[aboprs]-[A-Za-z0-9-]{10,}` +
			`|xoxe\.[A-Za-z0-9-]{10,}` +
			`|sk-[A-Za-z0-9_-]{20,}` +
			`|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})`,
	)
	canonicalRepoRE = regexp.MustCompile(`^GroepOnline/[^/\s]+$`)
	hex40RE         = regexp.MustCompile(`^[0-9a-f]{40}$`)
	requiredMapping = []string{
		"artifact_mode", "budget", "cache_mode", "handoff_mode",
		"isolation", "pool_id", "profile_id",
	}
	fitClasses      = []string{"conditional", "go-candidate", "no-go-excluded", "review-gap"}
	requiredRegress = []string{"GroepOnline/pi-agent-orchestrator", "GroepOnline/spoor"}
)

func unmarshalJSONNumber(data []byte) (any, error) {
	return jsonschema.UnmarshalJSON(bytes.NewReader(data))
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case json.Number:
		i, err := strconv.Atoi(n.String())
		return i, err == nil
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if float64(int(n)) == n {
			return int(n), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func asBool(v any) bool {
	b, _ := v.(bool)
	return b
}

func isTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return true
	}
}

func loadCatalog(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	doc, err := unmarshalJSONNumber(raw)
	if err != nil {
		return nil, fmt.Errorf("parse catalog JSON: %w", err)
	}
	catalog, ok := doc.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("catalog must be a JSON object")
	}
	if _, hasWorkloads := catalog["workloads"]; hasWorkloads {
		return catalog, nil
	}
	shardsRaw, ok := catalog["workload_shards"].([]any)
	if !ok || len(shardsRaw) == 0 {
		return nil, fmt.Errorf("catalog has neither workloads nor nonempty workload_shards")
	}
	rows, err := loadShards(filepath.Dir(path), shardsRaw)
	if err != nil {
		return nil, err
	}
	expanded := make(map[string]any, len(catalog))
	for k, v := range catalog {
		if k != "workload_shards" {
			expanded[k] = v
		}
	}
	expanded["workloads"] = rows
	return expanded, nil
}

func loadShards(dir string, shardsRaw []any) ([]any, error) {
	var rows []any
	for i, item := range shardsRaw {
		shard, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("workload_shards[%d] must be an object", i)
		}
		shardName := asString(shard["path"])
		if shardName == "" {
			return nil, fmt.Errorf("workload_shards[%d] missing path", i)
		}
		if filepath.IsAbs(shardName) || containsParentTraversal(shardName) {
			return nil, fmt.Errorf("workload_shards[%d] path must stay inside the catalog directory", i)
		}
		payload, err := os.ReadFile(filepath.Join(dir, shardName))
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(payload)
		actual := hex.EncodeToString(sum[:])
		expected := asString(shard["sha256"])
		if expected == "" || expected != actual {
			return nil, fmt.Errorf("workload shard %s sha256 mismatch: expected %v, got %s", shardName, shard["sha256"], actual)
		}
		shardDoc, err := unmarshalJSONNumber(payload)
		if err != nil {
			return nil, fmt.Errorf("parse shard %s: %w", shardName, err)
		}
		shardRows, ok := shardDoc.([]any)
		if !ok {
			return nil, fmt.Errorf("workload shard %s must contain a workload array", shardName)
		}
		wc, ok := asInt(shard["workload_count"])
		if !ok || wc != len(shardRows) {
			return nil, fmt.Errorf("workload shard %s workload_count %v does not match rows length %d", shardName, shard["workload_count"], len(shardRows))
		}
		rows = append(rows, shardRows...)
	}
	return rows, nil
}

func containsParentTraversal(p string) bool {
	for _, part := range strings.Split(filepath.ToSlash(p), "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func validateCatalog(path, schemaPath string) (map[string]any, []string, error) {
	catalog, err := loadCatalog(path)
	if err != nil {
		return nil, nil, err
	}
	schemaErrors, err := runSchemaValidation(catalog, schemaPath)
	if err != nil {
		return nil, nil, err
	}
	errs := append([]string(nil), schemaErrors...)
	workloads, _ := catalog["workloads"].([]any)
	if len(workloads) == 0 {
		errs = append(errs, "catalog has no workloads")
	}
	if wc, ok := asInt(catalog["workload_count"]); !ok || wc != len(workloads) {
		errs = append(errs, fmt.Sprintf("workload_count %v does not match workloads length %d", catalog["workload_count"], len(workloads)))
	}
	sourceRepos, repoErrs := validateSourceRepos(catalog)
	errs = append(errs, repoErrs...)

	tally := make(map[string]int, len(fitClasses))
	for _, f := range fitClasses {
		tally[f] = 0
	}
	seenIDs := make(map[string]string, len(workloads))
	for i, item := range workloads {
		w, ok := item.(map[string]any)
		if !ok {
			continue
		}
		fit := asString(w["fit"])
		if _, known := tally[fit]; known {
			tally[fit]++
		}
		errs = append(errs, validateWorkload(i, w, sourceRepos, seenIDs)...)
	}
	errs = append(errs, validateCounts(catalog, tally)...)
	if isTruthy(catalog["errors"]) {
		errs = append(errs, fmt.Sprintf("scan errors present: %v", catalog["errors"]))
	}
	return catalog, errs, nil
}

func runSchemaValidation(catalog map[string]any, schemaPath string) ([]string, error) {
	raw, err := os.ReadFile(schemaPath)
	if err != nil {
		return nil, err
	}
	schemaDoc, err := unmarshalJSONNumber(raw)
	if err != nil {
		return nil, fmt.Errorf("parse schema JSON: %w", err)
	}
	c := jsonschema.NewCompiler()
	const loc = "workload-catalog.schema.json"
	if err := c.AddResource(loc, schemaDoc); err != nil {
		return nil, err
	}
	sch, err := c.Compile(loc)
	if err != nil {
		return nil, err
	}
	if err := sch.Validate(catalog); err != nil {
		return []string{fmt.Sprintf("schema: %s", err.Error())}, nil
	}
	return nil, nil
}

func validateSourceRepos(catalog map[string]any) (map[string]any, []string) {
	var errs []string
	sourceRepos, ok := catalog["source_repositories"].(map[string]any)
	if !ok {
		errs = append(errs, "source_repositories must be an object")
		sourceRepos = map[string]any{}
	}
	reqRaw, ok := catalog["required_source_repositories"].([]any)
	if !ok {
		errs = append(errs, "required_source_repositories must be an array")
		reqRaw = nil
	}
	reqSet := make(map[string]bool, len(reqRaw))
	var declaredMissing []string
	for _, item := range reqRaw {
		r := asString(item)
		reqSet[r] = true
		if _, exists := sourceRepos[r]; !exists {
			declaredMissing = append(declaredMissing, r)
		}
	}
	if len(declaredMissing) > 0 {
		sort.Strings(declaredMissing)
		errs = append(errs, fmt.Sprintf("required source repository coverage missing: %v", declaredMissing))
	}
	var missingReg []string
	for _, r := range requiredRegress {
		if !reqSet[r] {
			missingReg = append(missingReg, r)
		}
	}
	if len(missingReg) > 0 {
		errs = append(errs, fmt.Sprintf("coverage regression repositories not declared required: %v", missingReg))
	}
	errs = append(errs, validateSourceRepoEntries(sourceRepos)...)
	return sourceRepos, errs
}

func validateSourceRepoEntries(sourceRepos map[string]any) []string {
	var errs []string
	keys := make([]string, 0, len(sourceRepos))
	for k := range sourceRepos {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, repo := range keys {
		if !canonicalRepoRE.MatchString(repo) {
			errs = append(errs, fmt.Sprintf("source repository key %q is not canonical GroepOnline/<repo> identity", repo))
		}
		meta, ok := sourceRepos[repo].(map[string]any)
		if !ok {
			errs = append(errs, fmt.Sprintf("source repository %s: metadata must be an object", repo))
			continue
		}
		for _, field := range []string{"checkout", "ref_input", "commit_sha", "tree_sha"} {
			if !isTruthy(meta[field]) {
				errs = append(errs, fmt.Sprintf("source repository %s: missing %s", repo, field))
			}
		}
		for _, field := range []string{"commit_sha", "tree_sha"} {
			if val, ok := meta[field].(string); ok && !hex40RE.MatchString(val) {
				errs = append(errs, fmt.Sprintf("source repository %s: %s is not exact lowercase hex SHA", repo, field))
			}
		}
	}
	return errs
}

func validateWorkload(index int, w map[string]any, sourceRepos map[string]any, seenIDs map[string]string) []string {
	var errs []string
	repo := asString(w["repo"])
	label := fmt.Sprintf("workload[%d] %v/%v:%v", index, w["repo"], w["workflow_path"], w["job_id"])
	if !canonicalRepoRE.MatchString(repo) {
		errs = append(errs, fmt.Sprintf("%s: repo is not canonical GroepOnline/<repo> identity", label))
	}
	idKey := fmt.Sprintf("%s\x00%s\x00%s", repo, asString(w["workflow_path"]), asString(w["job_id"]))
	if prev, dup := seenIDs[idKey]; dup {
		errs = append(errs, fmt.Sprintf("%s: duplicate canonical workload identity also used by %s", label, prev))
	} else {
		seenIDs[idKey] = label
	}
	errs = append(errs, validateWorkloadSourceMeta(label, repo, w, sourceRepos)...)
	runtimes, tcErrs := validateToolchain(label, w)
	errs = append(errs, tcErrs...)
	errs = append(errs, validateMappingAndFit(label, w, runtimes)...)
	if hasSecretValue(w) {
		errs = append(errs, fmt.Sprintf("%s: possible secret value in catalog", label))
	}
	return errs
}

func validateWorkloadSourceMeta(label, repo string, w, sourceRepos map[string]any) []string {
	var errs []string
	metaRaw, exists := sourceRepos[repo]
	if !exists {
		errs = append(errs, fmt.Sprintf("%s: repo missing from source_repositories", label))
	} else if meta, ok := metaRaw.(map[string]any); ok {
		pairs := [][2]string{
			{"source_ref_input", "ref_input"},
			{"source_commit_sha", "commit_sha"},
			{"source_tree_sha", "tree_sha"},
		}
		for _, p := range pairs {
			if asString(w[p[0]]) != asString(meta[p[1]]) {
				errs = append(errs, fmt.Sprintf("%s: %s does not match source repository %s", label, p[0], p[1]))
			}
		}
	}
	for _, field := range []string{"source_commit_sha", "source_tree_sha"} {
		if val, ok := w[field].(string); ok && !hex40RE.MatchString(val) {
			errs = append(errs, fmt.Sprintf("%s: %s is not exact lowercase hex SHA", label, field))
		}
	}
	return errs
}

func validateToolchain(label string, w map[string]any) ([]string, []string) {
	var errs []string
	var runtimes []string
	seen := make(map[string]bool)
	if tc, ok := w["toolchain"].([]any); ok {
		for _, item := range tc {
			entry, ok := item.(map[string]any)
			if !ok {
				continue
			}
			rt := asString(entry["runtime"])
			if seen[rt] {
				errs = append(errs, fmt.Sprintf("%s: duplicate toolchain runtime %s", label, rt))
			}
			seen[rt] = true
			runtimes = append(runtimes, rt)
			if !isTruthy(entry["evidence"]) {
				errs = append(errs, fmt.Sprintf("%s: toolchain runtime %s lacks scan evidence", label, rt))
			}
		}
	}
	if len(runtimes) > 0 && asString(w["language"]) != strings.Join(runtimes, "+") {
		errs = append(errs, fmt.Sprintf("%s: language does not match ordered toolchain runtimes", label))
	}
	return runtimes, errs
}

func validateMappingAndFit(label string, w map[string]any, runtimes []string) []string {
	var errs []string
	mapping, _ := w["orchestrator_mapping"].(map[string]any)
	var missing []string
	for _, key := range requiredMapping {
		if _, ok := mapping[key]; !ok {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		errs = append(errs, fmt.Sprintf("%s: missing mapping fields %v", label, missing))
	}
	if len(runtimes) > 0 {
		prefix := fmt.Sprintf("profile-ci-%s-", asString(w["language"]))
		if !strings.HasPrefix(asString(mapping["profile_id"]), prefix) {
			errs = append(errs, fmt.Sprintf("%s: profile_id does not encode the multi-runtime toolchain language", label))
		}
	}
	budget, _ := mapping["budget"].(map[string]any)
	units, okUnits := asInt(budget["estimated_units"])
	if !isTruthy(budget["rate_card_id"]) || !okUnits || units <= 0 {
		errs = append(errs, fmt.Sprintf("%s: invalid budget mapping", label))
	}
	errs = append(errs, validateFitRules(label, w, mapping)...)
	return errs
}

func validateFitRules(label string, w, mapping map[string]any) []string {
	var errs []string
	fit := asString(w["fit"])
	if fit != "go-candidate" && !isTruthy(w["gap"]) {
		errs = append(errs, fmt.Sprintf("%s: non-go workload lacks explicit gap", label))
	}
	if fit == "go-candidate" {
		errs = append(errs, validateGoCandidateRules(label, w, mapping)...)
	}
	expectedArtifact := "logs-only"
	if asBool(w["artifact"]) {
		expectedArtifact = "artifact-contract-required"
	}
	if asString(mapping["artifact_mode"]) != expectedArtifact {
		errs = append(errs, fmt.Sprintf("%s: artifact_mode does not match artifact evidence", label))
	}
	expectedCache := "no-cache"
	if asBool(w["cache"]) {
		expectedCache = "namespaced-cachestore-required"
	}
	if asString(mapping["cache_mode"]) != expectedCache {
		errs = append(errs, fmt.Sprintf("%s: cache_mode does not match cache evidence", label))
	}
	return errs
}

func validateGoCandidateRules(label string, w, mapping map[string]any) []string {
	var errs []string
	if isTruthy(w["gap"]) {
		errs = append(errs, fmt.Sprintf("%s: go candidate must not carry a blocking gap", label))
	}
	if isTruthy(w["secret_ref_names"]) || isTruthy(w["services"]) || isTruthy(w["container"]) {
		errs = append(errs, fmt.Sprintf("%s: secret/service/container workload cannot be unconditional go", label))
	}
	if isTruthy(w["write_permissions"]) || isTruthy(w["host_capabilities"]) {
		errs = append(errs, fmt.Sprintf("%s: write-permission or host-capability workload cannot be unconditional go", label))
	}
	if isTruthy(w["artifact"]) || isTruthy(w["cache"]) {
		errs = append(errs, fmt.Sprintf("%s: artifact or cache workload cannot be unconditional go", label))
	}
	if asString(mapping["handoff_mode"]) == "long-running" {
		errs = append(errs, fmt.Sprintf("%s: long-running service workload must be excluded", label))
	}
	return errs
}

func validateCounts(catalog map[string]any, tally map[string]int) []string {
	var errs []string
	counts, _ := catalog["counts"].(map[string]any)
	for _, fit := range fitClasses {
		val, ok := asInt(counts[fit])
		if !ok || val != tally[fit] {
			errs = append(errs, fmt.Sprintf("counts[%q] %v does not match observed workload tally %d", fit, counts[fit], tally[fit]))
		}
	}
	return errs
}

func hasSecretValue(v any) bool {
	switch x := v.(type) {
	case string:
		return secretValueRE.MatchString(x)
	case map[string]any:
		for k, val := range x {
			if secretValueRE.MatchString(k) || hasSecretValue(val) {
				return true
			}
		}
	case []any:
		for _, item := range x {
			if hasSecretValue(item) {
				return true
			}
		}
	}
	return false
}
