package ci03

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

var (
	secretValueRe = regexp.MustCompile(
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
	hex40Re         = regexp.MustCompile(`^[0-9a-f]{40}$`)
	requiredMapping = []string{"artifact_mode", "budget", "cache_mode", "handoff_mode", "isolation", "pool_id", "profile_id"}
	fitClasses      = []string{"conditional", "go-candidate", "no-go-excluded", "review-gap"}
	regressionRepos = []string{"GroepOnline/pi-agent-orchestrator", "GroepOnline/spoor"}
)

func asStrictInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if math.Trunc(n) == n && !math.IsNaN(n) && !math.IsInf(n, 0) {
			return int(n), true
		}
		return 0, false
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return 0, false
		}
		return int(i), true
	default:
		return 0, false
	}
}

// LoadCatalog reads a standalone or sharded CI-03 catalog JSON file and expands shards.
func LoadCatalog(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, err
	}
	var catalog map[string]any
	if err := json.Unmarshal(raw, &catalog); err != nil {
		return nil, err
	}
	if _, ok := catalog["workloads"]; ok {
		return catalog, nil
	}
	shards, ok := catalog["workload_shards"].([]any)
	if !ok || len(shards) == 0 {
		return nil, fmt.Errorf("catalog has neither workloads nor nonempty workload_shards")
	}
	rows, err := loadShards(filepath.Dir(path), shards)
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

func loadShards(baseDir string, shards []any) ([]any, error) {
	var rows []any
	for i, rawShard := range shards {
		shard, ok := rawShard.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("workload_shards[%d] must be an object", i)
		}
		shardName, ok := shard["path"].(string)
		if !ok || shardName == "" {
			return nil, fmt.Errorf("workload_shards[%d] missing path", i)
		}
		if filepath.IsAbs(shardName) || slices.Contains(strings.Split(filepath.ToSlash(shardName), "/"), "..") {
			return nil, fmt.Errorf("workload_shards[%d] path must stay inside the catalog directory", i)
		}
		payload, err := os.ReadFile(filepath.Join(baseDir, shardName)) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(payload)
		actualSHA := hex.EncodeToString(sum[:])
		expectedSHA, ok := shard["sha256"].(string)
		if !ok || expectedSHA != actualSHA {
			return nil, fmt.Errorf("workload shard %s sha256 mismatch: expected %v, got %s", shardName, shard["sha256"], actualSHA)
		}
		var shardRows []any
		if err := json.Unmarshal(payload, &shardRows); err != nil {
			return nil, fmt.Errorf("workload shard %s must contain a workload array: %w", shardName, err)
		}
		if wc, ok := asStrictInt(shard["workload_count"]); !ok || wc != len(shardRows) {
			return nil, fmt.Errorf("workload shard %s workload_count %v does not match rows length %d", shardName, shard["workload_count"], len(shardRows))
		}
		rows = append(rows, shardRows...)
	}
	return rows, nil
}

// ValidateCatalog validates a CI-03 catalog against its JSON schema and semantic invariants.
func ValidateCatalog(path, schemaPath string) (map[string]any, []string, error) {
	catalog, err := LoadCatalog(path)
	if err != nil {
		return nil, nil, err
	}
	schemaErrors, err := validateCatalogSchema(catalog, schemaPath)
	if err != nil {
		return nil, nil, err
	}
	errs := append([]string{}, schemaErrors...)
	workloads, _ := catalog["workloads"].([]any)
	if len(workloads) == 0 {
		errs = append(errs, "catalog has no workloads")
	}
	if wc, ok := asStrictInt(catalog["workload_count"]); !ok || wc != len(workloads) {
		errs = append(errs, fmt.Sprintf("workload_count %v does not match workloads length %d", catalog["workload_count"], len(workloads)))
	}

	sourceRepos, repoErrs := validateSourceRepositories(catalog)
	errs = append(errs, repoErrs...)

	tally := map[string]int{"conditional": 0, "go-candidate": 0, "no-go-excluded": 0, "review-gap": 0}
	seenIDs := make(map[string]string, len(workloads))
	for i, raw := range workloads {
		w, ok := raw.(map[string]any)
		if !ok {
			errs = append(errs, fmt.Sprintf("workload[%d] must be an object", i))
			continue
		}
		errs = append(errs, validateWorkloadRow(i, w, sourceRepos, seenIDs, tally)...)
	}

	counts, _ := catalog["counts"].(map[string]any)
	for _, fit := range fitClasses {
		obs := tally[fit]
		if c, ok := asStrictInt(counts[fit]); !ok || c != obs {
			errs = append(errs, fmt.Sprintf("counts[%q] %v does not match observed workload tally %d", fit, counts[fit], obs))
		}
	}
	if scanErrs, ok := catalog["errors"].([]any); ok && len(scanErrs) > 0 {
		errs = append(errs, fmt.Sprintf("scan errors present: %v", scanErrs))
	}
	return catalog, errs, nil
}

func validateCatalogSchema(catalog map[string]any, schemaPath string) ([]string, error) {
	schemaRaw, err := os.ReadFile(schemaPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, err
	}
	schemaDoc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schemaRaw))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	if err := compiler.AddResource("schema.json", schemaDoc); err != nil {
		return nil, err
	}
	compiled, err := compiler.Compile("schema.json")
	if err != nil {
		return nil, err
	}
	catBytes, err := json.Marshal(catalog)
	if err != nil {
		return nil, err
	}
	catDoc, err := jsonschema.UnmarshalJSON(bytes.NewReader(catBytes))
	if err != nil {
		return nil, err
	}
	if err := compiled.Validate(catDoc); err != nil {
		return []string{"schema: " + err.Error()}, nil //nolint:nilerr // schema validation errors are returned as structured findings
	}
	return nil, nil
}

func validateSourceRepositories(catalog map[string]any) (map[string]any, []string) {
	var errs []string
	sourceRepos, ok := catalog["source_repositories"].(map[string]any)
	if !ok {
		errs = append(errs, "source_repositories must be an object")
		sourceRepos = map[string]any{}
	}
	reqRaw, ok := catalog["required_source_repositories"].([]any)
	if !ok {
		errs = append(errs, "required_source_repositories must be an array")
	}
	reqSet := make(map[string]struct{}, len(reqRaw))
	for _, r := range reqRaw {
		if s, ok := r.(string); ok {
			reqSet[s] = struct{}{}
		}
	}
	var declaredMissing []string
	for r := range reqSet {
		if _, exists := sourceRepos[r]; !exists {
			declaredMissing = append(declaredMissing, r)
		}
	}
	if len(declaredMissing) > 0 {
		slices.Sort(declaredMissing)
		errs = append(errs, fmt.Sprintf("required source repository coverage missing: %v", declaredMissing))
	}
	var missingReg []string
	for _, r := range regressionRepos {
		if _, exists := reqSet[r]; !exists {
			missingReg = append(missingReg, r)
		}
	}
	if len(missingReg) > 0 {
		errs = append(errs, fmt.Sprintf("coverage regression repositories not declared required: %v", missingReg))
	}
	for _, repo := range sortedMapKeys(sourceRepos) {
		errs = append(errs, validateOneSourceRepo(repo, sourceRepos[repo])...)
	}
	return sourceRepos, errs
}

func validateOneSourceRepo(repo string, raw any) []string {
	var errs []string
	if !canonicalRepoRe.MatchString(repo) {
		errs = append(errs, fmt.Sprintf("source repository key %q is not canonical GroepOnline/<repo> identity", repo))
	}
	meta, ok := raw.(map[string]any)
	if !ok {
		return append(errs, fmt.Sprintf("source repository %s: metadata must be an object", repo))
	}
	for _, field := range []string{"checkout", "ref_input", "commit_sha", "tree_sha"} {
		if !isTruthy(meta[field]) {
			errs = append(errs, fmt.Sprintf("source repository %s: missing %s", repo, field))
		}
	}
	for _, field := range []string{"commit_sha", "tree_sha"} {
		if val, ok := meta[field].(string); ok && !hex40Re.MatchString(val) {
			errs = append(errs, fmt.Sprintf("source repository %s: %s is not exact lowercase hex SHA", repo, field))
		}
	}
	return errs
}

func validateWorkloadRow(index int, w map[string]any, sourceRepos map[string]any, seenIDs map[string]string, tally map[string]int) []string {
	var errs []string
	label := fmt.Sprintf("workload[%d] %v/%v:%v", index, w["repo"], w["workflow_path"], w["job_id"])
	if fit, ok := w["fit"].(string); ok {
		if _, valid := tally[fit]; valid {
			tally[fit]++
		}
	}
	repo, ok := w["repo"].(string)
	if !ok || !canonicalRepoRe.MatchString(repo) {
		errs = append(errs, label+": repo is not canonical GroepOnline/<repo> identity")
	}
	idKey := fmt.Sprintf("%s\x00%v\x00%v", repo, w["workflow_path"], w["job_id"])
	if prev, dup := seenIDs[idKey]; dup {
		errs = append(errs, fmt.Sprintf("%s: duplicate canonical workload identity also used by %s", label, prev))
	} else {
		seenIDs[idKey] = label
	}
	errs = append(errs, validateWorkloadProvenance(label, repo, w, sourceRepos)...)
	errs = append(errs, validateWorkloadToolchainAndMapping(label, w)...)
	errs = append(errs, validateWorkloadFitAndSecrets(label, w)...)
	return errs
}

func validateWorkloadProvenance(label, repo string, w, sourceRepos map[string]any) []string {
	var errs []string
	metaRaw, exists := sourceRepos[repo]
	if !exists {
		errs = append(errs, label+": repo missing from source_repositories")
	} else if meta, ok := metaRaw.(map[string]any); ok {
		for _, pair := range [][2]string{
			{"source_ref_input", "ref_input"},
			{"source_commit_sha", "commit_sha"},
			{"source_tree_sha", "tree_sha"},
		} {
			if w[pair[0]] != meta[pair[1]] {
				errs = append(errs, fmt.Sprintf("%s: %s does not match source repository %s", label, pair[0], pair[1]))
			}
		}
	}
	for _, field := range []string{"source_commit_sha", "source_tree_sha"} {
		if val, ok := w[field].(string); ok && !hex40Re.MatchString(val) {
			errs = append(errs, fmt.Sprintf("%s: %s is not exact lowercase hex SHA", label, field))
		}
	}
	return errs
}

func validateWorkloadToolchain(label string, w map[string]any) ([]string, []string) {
	var errs []string
	var runtimes []string
	tc, ok := w["toolchain"].([]any)
	if !ok {
		return nil, nil
	}
	for _, raw := range tc {
		entry, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		rt, _ := entry["runtime"].(string)
		if slices.Contains(runtimes, rt) {
			errs = append(errs, fmt.Sprintf("%s: duplicate toolchain runtime %s", label, rt))
		}
		runtimes = append(runtimes, rt)
		if !isTruthy(entry["evidence"]) {
			errs = append(errs, fmt.Sprintf("%s: toolchain runtime %s lacks scan evidence", label, rt))
		}
	}
	return runtimes, errs
}

func validateWorkloadToolchainAndMapping(label string, w map[string]any) []string {
	runtimes, errs := validateWorkloadToolchain(label, w)
	if len(runtimes) > 0 && w["language"] != strings.Join(runtimes, "+") {
		errs = append(errs, label+": language does not match ordered toolchain runtimes")
	}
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
		profileID, _ := mapping["profile_id"].(string)
		if !strings.HasPrefix(profileID, fmt.Sprintf("profile-ci-%v-", w["language"])) {
			errs = append(errs, label+": profile_id does not encode the multi-runtime toolchain language")
		}
	}
	budget, _ := mapping["budget"].(map[string]any)
	units, unitsOK := asStrictInt(budget["estimated_units"])
	if !isTruthy(budget["rate_card_id"]) || !unitsOK || units <= 0 {
		errs = append(errs, label+": invalid budget mapping")
	}
	return errs
}

func validateGoCandidateConstraints(label string, w, mapping map[string]any) []string {
	var errs []string
	if isTruthy(w["gap"]) {
		errs = append(errs, label+": go candidate must not carry a blocking gap")
	}
	if isTruthy(w["secret_ref_names"]) || isTruthy(w["services"]) || isTruthy(w["container"]) {
		errs = append(errs, label+": secret/service/container workload cannot be unconditional go")
	}
	if isTruthy(w["write_permissions"]) || isTruthy(w["host_capabilities"]) {
		errs = append(errs, label+": write-permission or host-capability workload cannot be unconditional go")
	}
	if isTruthy(w["artifact"]) || isTruthy(w["cache"]) {
		errs = append(errs, label+": artifact or cache workload cannot be unconditional go")
	}
	if mapping["handoff_mode"] == "long-running" {
		errs = append(errs, label+": long-running service workload must be excluded")
	}
	return errs
}

func validateWorkloadFitAndSecrets(label string, w map[string]any) []string {
	var errs []string
	fit, _ := w["fit"].(string)
	mapping, _ := w["orchestrator_mapping"].(map[string]any)
	if fit != "go-candidate" && !isTruthy(w["gap"]) {
		errs = append(errs, label+": non-go workload lacks explicit gap")
	}
	if fit == "go-candidate" {
		errs = append(errs, validateGoCandidateConstraints(label, w, mapping)...)
	}
	expectedArtifact := "logs-only"
	if isTruthy(w["artifact"]) {
		expectedArtifact = "artifact-contract-required"
	}
	if mapping["artifact_mode"] != expectedArtifact {
		errs = append(errs, label+": artifact_mode does not match artifact evidence")
	}
	expectedCache := "no-cache"
	if isTruthy(w["cache"]) {
		expectedCache = "namespaced-cachestore-required"
	}
	if mapping["cache_mode"] != expectedCache {
		errs = append(errs, label+": cache_mode does not match cache evidence")
	}
	var allStrings []string
	walkStrings(w, &allStrings)
	for _, text := range allStrings {
		if secretValueRe.MatchString(text) {
			errs = append(errs, label+": possible secret value in catalog")
		}
	}
	return errs
}

// RunCheckCatalog validates the primary catalog and optional sample catalog.
func RunCheckCatalog(catalogPath, schemaPath, samplePath string, stdout, stderr io.Writer) int {
	type target struct{ label, path string }
	targets := []target{{label: "catalog", path: catalogPath}}
	if samplePath != "" {
		targets = append(targets, target{label: "sample", path: samplePath})
	}
	var allErrs []string
	// The sample catalog may live in another directory, so the default schema
	// is always resolved next to the primary catalog.
	defaultSchema := schemaPath
	if defaultSchema == "" {
		defaultSchema = filepath.Join(filepath.Dir(catalogPath), "workload-catalog.schema.json")
	}
	for _, t := range targets {
		sp := defaultSchema
		catalog, errs, err := ValidateCatalog(t.path, sp)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "%s: cannot validate: %v\n", t.label, err)
			return 2
		}
		if len(errs) > 0 {
			for _, e := range errs {
				allErrs = append(allErrs, t.label+": "+e)
			}
		} else {
			workloads, _ := catalog["workloads"].([]any)
			_, _ = fmt.Fprintf(stdout, "ci03 %s ok: workloads=%d counts=%v\n", t.label, len(workloads), catalog["counts"])
		}
	}
	if len(allErrs) > 0 {
		_, _ = fmt.Fprintln(stderr, strings.Join(allErrs, "\n"))
		return 1
	}
	return 0
}
