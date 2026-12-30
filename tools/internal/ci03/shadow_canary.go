// Package ci03 provides native Go validators and fixture generators for CI-03 shadow parity.
package ci03

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

var (
	policyAllowedKeys   = map[string]bool{"schema_version": true, "dispatch_mode": true, "canary_percent": true, "selectors": true}
	selectorAllowedKeys = map[string]bool{"name": true, "repos": true, "labels": true, "label_mode": true, "workflows": true, "jobs": true, "admission": true}
)

// CheckShadowCanary validates alignment between the CI-03 shadow cohort and canary policy JSON files.
func CheckShadowCanary(cohortPath, policyPath string, stdout, stderr io.Writer) int {
	cohort, err := loadJSONObject(cohortPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	policy, err := loadJSONObject(policyPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}

	problems := validateShadowCanary(cohort, policy)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}

	repo, _ := cohort["repo"].(string)
	workflowName, _ := cohort["workflow_name"].(string)
	labels := stringSlice(cohort["runner_labels"])
	percent, _ := jsonInt(policy["canary_percent"])
	selector := firstSelector(policy)
	jobs := stringSlice(selector["jobs"])
	slices.Sort(jobs)

	_, _ = fmt.Fprintf(
		stdout,
		"ci03 shadow canary alignment ok: repo=%s workflow=%s jobs=%s labels=%s mode=shadow percent=%d\n",
		repo, workflowName, strings.Join(jobs, ","), strings.Join(labels, ","), percent,
	)
	return 0
}

func loadJSONObject(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, fmt.Errorf("%s: invalid JSON: %w", path, err)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("%s: invalid JSON: %w", path, err)
	}
	obj, ok := parsed.(map[string]any)
	if !ok {
		return nil, nil
	}
	return obj, nil
}

func validateShadowCanary(cohort, policy map[string]any) []string {
	var problems []string
	if cohort == nil {
		problems = append(problems, "cohort must be an object")
		cohort = map[string]any{}
	}
	if policy == nil {
		problems = append(problems, "canary policy must be an object")
		policy = map[string]any{}
	}

	if unknown := unknownKeys(policy, policyAllowedKeys); len(unknown) > 0 {
		problems = append(problems, fmt.Sprintf("canary policy has unknown fields %v", unknown))
	}
	schemaVersion, _ := policy["schema_version"].(string)
	if schemaVersion != "1.1" && schemaVersion != "1.2" {
		problems = append(problems, "canary policy schema_version must be 1.1 or 1.2")
	}
	if mode, _ := policy["dispatch_mode"].(string); mode != "shadow" {
		problems = append(problems, "canary policy dispatch_mode must remain shadow before explicit GO")
	}
	percent, ok := jsonInt(policy["canary_percent"])
	if !ok || percent < 1 || percent > 10 {
		problems = append(problems, "canary_percent must be an integer from 1 through 10 for the initial cohort")
	}

	selector := firstSelector(policy)
	if selector == nil {
		problems = append(problems, "canary policy must contain exactly one cohort selector")
		selector = map[string]any{}
	}
	problems = append(problems, validateCanarySelector(cohort, selector, schemaVersion)...)
	return problems
}

func validateCanarySelector(cohort, selector map[string]any, schemaVersion string) []string {
	var problems []string
	if unknown := unknownKeys(selector, selectorAllowedKeys); len(unknown) > 0 {
		problems = append(problems, fmt.Sprintf("canary selector has unknown fields %v", unknown))
	}
	if selector["admission"] != nil && schemaVersion != "1.2" {
		problems = append(problems, "canary selector admission requires schema_version 1.2")
	}

	repo, _ := cohort["repo"].(string)
	if !slices.Equal(stringSlice(selector["repos"]), []string{repo}) {
		problems = append(problems, fmt.Sprintf("canary selector repos must exactly contain cohort repo %s", repo))
	}

	cohortLabels := stringSlice(cohort["runner_labels"])
	selLabels := stringSlice(selector["labels"])
	slices.Sort(cohortLabels)
	slices.Sort(selLabels)
	if !slices.Equal(selLabels, cohortLabels) {
		problems = append(problems, fmt.Sprintf("canary selector labels must exactly match cohort runner_labels %v", cohort["runner_labels"]))
	}

	if lm, _ := selector["label_mode"].(string); lm != "all" {
		problems = append(problems, "canary selector label_mode must be all")
	}
	workflowName, _ := cohort["workflow_name"].(string)
	if !slices.Equal(stringSlice(selector["workflows"]), []string{workflowName}) {
		problems = append(problems, fmt.Sprintf("canary selector workflows must exactly contain cohort workflow_name %s", workflowName))
	}

	expectedJobs := cohortRequiredGateNames(cohort)
	selJobs := stringSlice(selector["jobs"])
	slices.Sort(selJobs)
	if !slices.Equal(selJobs, expectedJobs) {
		problems = append(problems, fmt.Sprintf("canary selector jobs must exactly match cohort required gate names %v", expectedJobs))
	}
	return problems
}

func firstSelector(policy map[string]any) map[string]any {
	raw, ok := policy["selectors"].([]any)
	if !ok || len(raw) != 1 {
		return nil
	}
	sel, ok := raw[0].(map[string]any)
	if !ok {
		return nil
	}
	return sel
}

func cohortRequiredGateNames(cohort map[string]any) []string {
	raw, _ := cohort["required_gates"].([]any)
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if m, ok := item.(map[string]any); ok {
			g, _ := m["gate"].(string)
			out = append(out, g)
		}
	}
	slices.Sort(out)
	return out
}

func unknownKeys(obj map[string]any, allowed map[string]bool) []string {
	var extra []string
	for k := range obj {
		if !allowed[k] {
			extra = append(extra, k)
		}
	}
	slices.Sort(extra)
	return extra
}

func stringSlice(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		s, ok := item.(string)
		if !ok {
			return nil
		}
		out = append(out, s)
	}
	return out
}

func jsonInt(v any) (int, bool) {
	num, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	if strings.ContainsAny(num.String(), ".eE") {
		return 0, false
	}
	n, err := num.Int64()
	if err != nil {
		return 0, false
	}
	return int(n), true
}
