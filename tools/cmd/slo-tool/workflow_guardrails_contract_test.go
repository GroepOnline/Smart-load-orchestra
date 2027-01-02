package main

import (
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

var (
	approvedSelfHostedRunners = [][]any{
		{"self-hosted", "Linux", "X64", "slo-cluster"},
		{"self-hosted", "Linux", "ARM64", "slo-arm64", "lanes-arm64"},
	}

	approvedPRHybridRunners = map[string]bool{
		`${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04"]' || '["self-hosted","Linux","ARM64","slo-arm64","lanes-arm64"]') }}`:     true,
		`${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04"]' || '["self-hosted","Linux","X64","slo-cluster"]') }}`:                   true,
		`${{ fromJSON((github.event_name == 'pull_request' || github.event_name == 'merge_group') && '["ubuntu-24.04-arm"]' || '["self-hosted","Linux","ARM64","slo-arm64","lanes-arm64"]') }}`: true,
	}

	// Audited workflows that intentionally enforce job-level concurrency instead
	// of top-level workflow concurrency (see insight_queue_contract_test.go).
	auditedJobLevelConcurrencyWorkflows = map[string]string{
		"error-to-insight.yml": "triage",
	}

	// Workflows whose push-to-main runs are required release checks and must
	// scope push concurrency per github.sha so GitHub Actions' 1-pending limit
	// cannot cancel older pending main runs during rapid merges.
	pushSHAScopedConcurrencyWorkflows = map[string]bool{
		"hygiene.yml": true,
		"codeql.yml":  true,
	}
)

func discoverWorkflowFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	for _, pattern := range []string{"*.yml", "*.yaml"} {
		matches, err := filepath.Glob(filepath.Join(root, ".github", "workflows", pattern))
		if err != nil {
			t.Fatalf("glob workflows %s: %v", pattern, err)
		}
		files = append(files, matches...)
	}
	slices.Sort(files)
	if len(files) == 0 {
		t.Fatal("no workflow files found under .github/workflows/")
	}
	return files
}

func workflowTriggerNames(doc map[string]any) []string {
	onVal, exists := doc["on"]
	if !exists {
		return nil
	}
	var names []string
	switch v := onVal.(type) {
	case string:
		names = append(names, v)
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				names = append(names, s)
			}
		}
	case map[string]any:
		for k := range v {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	return names
}

func isPRCapableWorkflow(triggers []string) bool {
	for _, tr := range triggers {
		if tr == "pull_request" || tr == "pull_request_target" || tr == "merge_group" {
			return true
		}
	}
	return false
}

func isApprovedSelfHostedRunner(runsOn any) bool {
	for _, allowed := range approvedSelfHostedRunners {
		if reflect.DeepEqual(runsOn, allowed) {
			return true
		}
	}
	return false
}

func isApprovedMatrixSelfHostedRunner(job map[string]any) bool {
	if runsOn, _ := job["runs-on"].(string); runsOn != "${{ matrix.runs_on }}" {
		return false
	}
	strategy, _ := job["strategy"].(map[string]any)
	matrix, _ := strategy["matrix"].(map[string]any)
	includes, _ := matrix["include"].([]any)
	if len(includes) == 0 {
		return false
	}
	for _, raw := range includes {
		entry, ok := raw.(map[string]any)
		if !ok || !isApprovedSelfHostedRunner(entry["runs_on"]) {
			return false
		}
	}
	return true
}

func validateJobRunner(workflowName, jobID string, job map[string]any, prCapable, hasPRTarget bool) error {
	if uses, _ := job["uses"].(string); uses != "" {
		// Reusable workflow call jobs delegate runner selection to the callee.
		return nil
	}
	runsOn := job["runs-on"]
	if prCapable {
		expr, ok := runsOn.(string)
		if !ok || !approvedPRHybridRunners[expr] {
			return fmt.Errorf("%s PR-capable job %q must use an approved hybrid runner expression, got %#v", workflowName, jobID, runsOn)
		}
		if hasPRTarget && !strings.Contains(expr, "github.event_name == 'pull_request_target'") {
			return fmt.Errorf("%s job %q triggers on pull_request_target without routing it to a hosted runner", workflowName, jobID)
		}
		return nil
	}
	if isApprovedSelfHostedRunner(runsOn) || isApprovedMatrixSelfHostedRunner(job) {
		return nil
	}
	return fmt.Errorf("%s non-PR job %q must use approved self-hosted runner labels, got %#v", workflowName, jobID, runsOn)
}

func validateCheckoutSteps(workflowName, jobID string, job map[string]any) error {
	steps, _ := job["steps"].([]any)
	for idx, raw := range steps {
		step, _ := raw.(map[string]any)
		uses, _ := step["uses"].(string)
		if uses != "actions/checkout" && !strings.HasPrefix(uses, "actions/checkout@") {
			continue
		}
		env, _ := step["env"].(map[string]any)
		if env["GIT_CONFIG_COUNT"] != "1" ||
			env["GIT_CONFIG_KEY_0"] != "http.version" ||
			env["GIT_CONFIG_VALUE_0"] != "HTTP/1.1" {
			return fmt.Errorf(
				"%s job %q step %d (%s) missing HTTP/1.1 checkout env vars (GIT_CONFIG_COUNT=1, GIT_CONFIG_KEY_0=http.version, GIT_CONFIG_VALUE_0=HTTP/1.1)",
				workflowName, jobID, idx, uses,
			)
		}
		withMap, _ := step["with"].(map[string]any)
		if persist, ok := withMap["persist-credentials"].(bool); !ok || persist {
			return fmt.Errorf("%s job %q step %d (%s) must set persist-credentials: false", workflowName, jobID, idx, uses)
		}
	}
	return nil
}

func jobCanRunOnSelfHosted(job map[string]any) bool {
	if isApprovedSelfHostedRunner(job["runs-on"]) || isApprovedMatrixSelfHostedRunner(job) {
		return true
	}
	switch v := job["runs-on"].(type) {
	case string:
		return strings.Contains(v, "self-hosted")
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s == "self-hosted" {
				return true
			}
		}
	}
	return false
}

func normalizeWorkflowExpr(expr string) string {
	s := strings.TrimSpace(expr)
	if strings.HasPrefix(s, "${{") && strings.HasSuffix(s, "}}") {
		s = strings.TrimSpace(s[3 : len(s)-2])
	}
	return strings.Join(strings.Fields(s), " ")
}

func stepExcludesSelfHosted(step map[string]any) bool {
	ifExpr, _ := step["if"].(string)
	return normalizeWorkflowExpr(ifExpr) == "runner.environment != 'self-hosted'"
}

func validateSetupNodeStepForSelfHosted(workflowName, jobID string, idx int, uses string, step map[string]any) error {
	if stepExcludesSelfHosted(step) {
		return nil
	}
	withMap, _ := step["with"].(map[string]any)
	if rawCache, hasCache := withMap["cache"]; hasCache {
		cacheStr, isStr := rawCache.(string)
		if !isStr || strings.TrimSpace(cacheStr) != "" {
			return fmt.Errorf(
				"%s job %q step %d (%s) enables setup-node cache=%#v on a self-hosted-capable job; gate the step on runner.environment != 'self-hosted' or omit cache",
				workflowName, jobID, idx, uses, rawCache,
			)
		}
	}
	pmCache, hasPMCache := withMap["package-manager-cache"]
	if !hasPMCache {
		return fmt.Errorf(
			"%s job %q step %d (%s) reachable on self-hosted must set package-manager-cache: false",
			workflowName, jobID, idx, uses,
		)
	}
	if b, ok := pmCache.(bool); ok && !b {
		return nil
	}
	return fmt.Errorf(
		"%s job %q step %d (%s) reachable on self-hosted has package-manager-cache=%#v, want literal false",
		workflowName, jobID, idx, uses, pmCache,
	)
}

func validateSetupGoStepForSelfHosted(workflowName, jobID string, idx int, uses string, step map[string]any) error {
	if stepExcludesSelfHosted(step) {
		return nil
	}
	withMap, _ := step["with"].(map[string]any)
	rawCache, hasCache := withMap["cache"]
	if !hasCache {
		return fmt.Errorf(
			"%s job %q step %d (%s) reachable on self-hosted must explicitly set cache: false",
			workflowName, jobID, idx, uses,
		)
	}
	if b, ok := rawCache.(bool); ok && !b {
		return nil
	}
	return fmt.Errorf(
		"%s job %q step %d (%s) reachable on self-hosted has cache=%#v, want literal false",
		workflowName, jobID, idx, uses, rawCache,
	)
}

func validateSelfHostedToolchainCaching(workflowName, jobID string, job map[string]any) error {
	if !jobCanRunOnSelfHosted(job) {
		return nil
	}
	steps, _ := job["steps"].([]any)
	for idx, raw := range steps {
		step, _ := raw.(map[string]any)
		uses, _ := step["uses"].(string)
		switch {
		case uses == "actions/setup-node" || strings.HasPrefix(uses, "actions/setup-node@"):
			if err := validateSetupNodeStepForSelfHosted(workflowName, jobID, idx, uses, step); err != nil {
				return err
			}
		case uses == "actions/setup-go" || strings.HasPrefix(uses, "actions/setup-go@"):
			if err := validateSetupGoStepForSelfHosted(workflowName, jobID, idx, uses, step); err != nil {
				return err
			}
		}
	}
	return nil
}

func hasNonEmptyConcurrency(val any) bool {
	switch c := val.(type) {
	case string:
		return strings.TrimSpace(c) != ""
	case map[string]any:
		return len(c) > 0
	default:
		return false
	}
}

func validatePushSHAScopedConcurrency(workflowName string, raw any) error {
	cMap, ok := raw.(map[string]any)
	if !ok {
		return fmt.Errorf("%s concurrency must be a mapping with group and cancel-in-progress", workflowName)
	}
	group, ok := cMap["group"].(string)
	if !ok || strings.TrimSpace(group) == "" {
		return fmt.Errorf("%s concurrency.group must be a non-empty string", workflowName)
	}
	normalizedGroup := strings.Join(strings.Fields(group), " ")
	if !strings.Contains(normalizedGroup, "github.event_name == 'push' && github.sha") {
		return fmt.Errorf("%s concurrency.group=%q must scope push events by github.sha to prevent 1-pending cancellation on rapid main merges", workflowName, group)
	}
	cancelRaw, exists := cMap["cancel-in-progress"]
	if !exists {
		return fmt.Errorf("%s concurrency.cancel-in-progress must be declared", workflowName)
	}
	cancelStr, ok := cancelRaw.(string)
	if !ok || normalizeWorkflowExpr(cancelStr) != "github.event_name == 'pull_request'" {
		return fmt.Errorf("%s concurrency.cancel-in-progress=%#v must be \"${{ github.event_name == 'pull_request' }}\"", workflowName, cancelRaw)
	}
	return nil
}

func validateWorkflowConcurrency(workflowName string, doc, jobs map[string]any) error {
	if auditedJob, isAudited := auditedJobLevelConcurrencyWorkflows[workflowName]; isAudited {
		if _, hasTop := doc["concurrency"]; hasTop {
			return fmt.Errorf("%s must keep job-level concurrency on %q (no top-level concurrency)", workflowName, auditedJob)
		}
		job, _ := jobs[auditedJob].(map[string]any)
		if job == nil || !hasNonEmptyConcurrency(job["concurrency"]) {
			return fmt.Errorf("%s audited job %q missing job-level concurrency", workflowName, auditedJob)
		}
		return nil
	}
	if !hasNonEmptyConcurrency(doc["concurrency"]) {
		return fmt.Errorf("%s must declare top-level concurrency", workflowName)
	}
	if pushSHAScopedConcurrencyWorkflows[workflowName] {
		return validatePushSHAScopedConcurrency(workflowName, doc["concurrency"])
	}
	return nil
}

func validateNightlyWorkflowSpecifics(triggers []string, jobs map[string]any) error {
	wantTriggers := []string{"schedule", "workflow_dispatch"}
	if !reflect.DeepEqual(triggers, wantTriggers) {
		return fmt.Errorf("flaky-nightly.yml triggers = %v, want %v", triggers, wantTriggers)
	}
	flakyJob, _ := jobs["flaky"].(map[string]any)
	wantFlaky := []any{"self-hosted", "Linux", "X64", "slo-cluster"}
	if flakyJob == nil || !reflect.DeepEqual(flakyJob["runs-on"], wantFlaky) {
		return fmt.Errorf("flaky-nightly.yml jobs.flaky runs-on must be %v", wantFlaky)
	}
	depsJob, _ := jobs["deps-tidy"].(map[string]any)
	wantDeps := []any{"self-hosted", "Linux", "ARM64", "slo-arm64", "lanes-arm64"}
	if depsJob == nil || !reflect.DeepEqual(depsJob["runs-on"], wantDeps) {
		return fmt.Errorf("flaky-nightly.yml jobs.deps-tidy runs-on must be %v", wantDeps)
	}
	return nil
}

func validateWorkflowGuardrails(workflowName string, doc map[string]any) error {
	jobs, _ := doc["jobs"].(map[string]any)
	if len(jobs) == 0 {
		return fmt.Errorf("%s missing jobs map", workflowName)
	}
	if err := validateWorkflowConcurrency(workflowName, doc, jobs); err != nil {
		return err
	}
	triggers := workflowTriggerNames(doc)
	prCapable := isPRCapableWorkflow(triggers)
	hasPRTarget := slices.Contains(triggers, "pull_request_target")
	if workflowName == "flaky-nightly.yml" {
		if err := validateNightlyWorkflowSpecifics(triggers, jobs); err != nil {
			return err
		}
	}
	for jobID, rawJob := range jobs {
		job, ok := rawJob.(map[string]any)
		if !ok {
			return fmt.Errorf("%s job %q is not a map", workflowName, jobID)
		}
		if err := validateJobRunner(workflowName, jobID, job, prCapable, hasPRTarget); err != nil {
			return err
		}
		if err := validateCheckoutSteps(workflowName, jobID, job); err != nil {
			return err
		}
		if err := validateSelfHostedToolchainCaching(workflowName, jobID, job); err != nil {
			return err
		}
	}
	return nil
}

func TestRepoWideWorkflowGuardrails(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	for _, path := range discoverWorkflowFiles(t, root) {
		name := filepath.Base(path)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			doc := loadYAMLMap(t, path)
			if err := validateWorkflowGuardrails(name, doc); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRepoWideWorkflowGuardrailsRejectsMutations(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	flakyPath := filepath.Join(root, ".github", "workflows", "flaky-nightly.yml")
	hygienePath := filepath.Join(root, ".github", "workflows", "hygiene.yml")
	codeqlPath := filepath.Join(root, ".github", "workflows", "codeql.yml")
	insightPath := filepath.Join(root, ".github", "workflows", "error-to-insight.yml")
	verifyPath := filepath.Join(root, ".github", "workflows", "verify.yml")
	releaseSDKsPath := filepath.Join(root, ".github", "workflows", "release-sdks.yml")

	cases := []struct {
		name         string
		workflowPath string
		mutate       func(doc map[string]any)
	}{
		{
			name:         "drop HTTP/1.1 checkout env var",
			workflowPath: flakyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				flaky := jobs["flaky"].(map[string]any)
				step := flaky["steps"].([]any)[0].(map[string]any)
				delete(step["env"].(map[string]any), "GIT_CONFIG_VALUE_0")
			},
		},
		{
			name:         "bare ubuntu-24.04 on non-PR workflow",
			workflowPath: flakyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				deps := jobs["deps-tidy"].(map[string]any)
				deps["runs-on"] = "ubuntu-24.04"
			},
		},
		{
			name:         "bare ubuntu-24.04 on PR workflow",
			workflowPath: hygienePath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				hygiene := jobs["hygiene"].(map[string]any)
				hygiene["runs-on"] = "ubuntu-24.04"
			},
		},
		{
			name:         "direct self-hosted runner on PR workflow",
			workflowPath: codeqlPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				analyze := jobs["analyze"].(map[string]any)
				analyze["runs-on"] = []any{"self-hosted", "Linux", "X64", "slo-cluster"}
			},
		},
		{
			name:         "matrix self-hosted runner on PR workflow",
			workflowPath: codeqlPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				analyze := jobs["analyze"].(map[string]any)
				analyze["runs-on"] = "${{ matrix.runs_on }}"
				analyze["strategy"] = map[string]any{
					"matrix": map[string]any{
						"include": []any{
							map[string]any{"runs_on": []any{"self-hosted", "Linux", "X64", "slo-cluster"}},
							map[string]any{"runs_on": []any{"self-hosted", "Linux", "ARM64", "slo-arm64", "lanes-arm64"}},
						},
					},
				}
			},
		},
		{
			name:         "pull_request_target without hosted routing in PR hybrid expression",
			workflowPath: codeqlPath,
			mutate: func(doc map[string]any) {
				doc["on"].(map[string]any)["pull_request_target"] = nil
			},
		},
		{
			name:         "remove top-level concurrency",
			workflowPath: flakyPath,
			mutate: func(doc map[string]any) {
				delete(doc, "concurrency")
			},
		},
		{
			name:         "add pull_request trigger to flaky-nightly",
			workflowPath: flakyPath,
			mutate: func(doc map[string]any) {
				doc["on"].(map[string]any)["pull_request"] = nil
			},
		},
		{
			name:         "remove audited job-level concurrency from error-to-insight",
			workflowPath: insightPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				delete(jobs["triage"].(map[string]any), "concurrency")
			},
		},
		{
			name:         "unconditional setup-node cache npm on hybrid verify-ts-sdk",
			workflowPath: verifyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				tsJob := jobs["verify-ts-sdk"].(map[string]any)
				for _, raw := range tsJob["steps"].([]any) {
					step := raw.(map[string]any)
					if step["name"] == "Set up Node (hosted)" {
						step["if"] = "steps.node_check.outputs.has_node != 'true'"
					}
				}
			},
		},
		{
			name:         "missing package-manager-cache false on self-hosted setup-node",
			workflowPath: releaseSDKsPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				verifySDKs := jobs["verify-sdks"].(map[string]any)
				for _, raw := range verifySDKs["steps"].([]any) {
					step := raw.(map[string]any)
					if uses, _ := step["uses"].(string); strings.HasPrefix(uses, "actions/setup-node@") {
						delete(step["with"].(map[string]any), "package-manager-cache")
					}
				}
			},
		},
		{
			name:         "hosted setup-node if uses || allowing self-hosted",
			workflowPath: verifyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				tsJob := jobs["verify-ts-sdk"].(map[string]any)
				for _, raw := range tsJob["steps"].([]any) {
					step := raw.(map[string]any)
					if step["name"] == "Set up Node (hosted)" {
						step["if"] = "steps.node_check.outputs.has_node != 'true' || runner.environment != 'self-hosted'"
					}
				}
			},
		},
		{
			name:         "setup-node cache expression returning truthy on self-hosted",
			workflowPath: verifyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				tsJob := jobs["verify-ts-sdk"].(map[string]any)
				for _, raw := range tsJob["steps"].([]any) {
					step := raw.(map[string]any)
					if step["name"] == "Set up Node (self-hosted)" {
						step["with"].(map[string]any)["cache"] = "${{ runner.environment != 'self-hosted' && 'npm' || 'npm' }}"
					}
				}
			},
		},
		{
			name:         "enable setup-go cache true on self-hosted-capable job",
			workflowPath: verifyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				amd64 := jobs["native-amd64"].(map[string]any)
				for _, raw := range amd64["steps"].([]any) {
					step := raw.(map[string]any)
					if uses, _ := step["uses"].(string); strings.HasPrefix(uses, "actions/setup-go@") {
						step["with"].(map[string]any)["cache"] = true
					}
				}
			},
		},
		{
			name:         "setup-go cache expression returning truthy on self-hosted",
			workflowPath: verifyPath,
			mutate: func(doc map[string]any) {
				jobs := doc["jobs"].(map[string]any)
				amd64 := jobs["native-amd64"].(map[string]any)
				for _, raw := range amd64["steps"].([]any) {
					step := raw.(map[string]any)
					if uses, _ := step["uses"].(string); strings.HasPrefix(uses, "actions/setup-go@") {
						step["with"].(map[string]any)["cache"] = "${{ runner.environment != 'self-hosted' || true }}"
					}
				}
			},
		},
		{
			name:         "hygiene branch-wide concurrency cancels pending main pushes",
			workflowPath: hygienePath,
			mutate: func(doc map[string]any) {
				doc["concurrency"].(map[string]any)["group"] = "${{ github.workflow }}-${{ github.ref }}"
			},
		},
		{
			name:         "codeql branch-wide concurrency cancels pending main pushes",
			workflowPath: codeqlPath,
			mutate: func(doc map[string]any) {
				doc["concurrency"].(map[string]any)["group"] = "${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}"
			},
		},
		{
			name:         "hygiene unconditional cancel-in-progress true",
			workflowPath: hygienePath,
			mutate: func(doc map[string]any) {
				doc["concurrency"].(map[string]any)["cancel-in-progress"] = true
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			doc := loadYAMLMap(t, tc.workflowPath)
			tc.mutate(doc)
			if err := validateWorkflowGuardrails(filepath.Base(tc.workflowPath), doc); err == nil {
				t.Fatalf("expected guardrail validation to fail for mutation %q", tc.name)
			}
		})
	}
}
