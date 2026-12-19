package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strings"
)

var (
	policyKeys   = map[string]bool{"schema_version": true, "dispatch_mode": true, "canary_percent": true, "selectors": true}
	selectorKeys = map[string]bool{"name": true, "repos": true, "labels": true, "label_mode": true, "workflows": true, "jobs": true, "admission": true}
)

func loadJSONObject(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid JSON: %w", path, err)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("%s: invalid JSON: %w", path, err)
	}
	return obj, nil
}

func unknownKeys(m map[string]any, allowed map[string]bool) []string {
	var out []string
	for k := range m {
		if !allowed[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func stringSlice(v any) ([]string, bool) {
	raw, ok := v.([]any)
	if !ok {
		return nil, false
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		s, ok := item.(string)
		if !ok {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func validateCanaryAlignment(cohort, policy map[string]any) ([]string, int) {
	var problems []string
	if unk := unknownKeys(policy, policyKeys); len(unk) > 0 {
		problems = append(problems, fmt.Sprintf("canary policy has unknown fields %v", unk))
	}
	sv, _ := policy["schema_version"].(string)
	if sv != "1.1" && sv != "1.2" {
		problems = append(problems, "canary policy schema_version must be 1.1 or 1.2")
	}
	if policy["dispatch_mode"] != "shadow" {
		problems = append(problems, "canary policy dispatch_mode must remain shadow before explicit GO")
	}
	pctFloat, ok := policy["canary_percent"].(float64)
	percent := int(pctFloat)
	if !ok || float64(percent) != pctFloat || percent < 1 || percent > 10 {
		problems = append(problems, "canary_percent must be an integer from 1 through 10 for the initial cohort")
	}

	rawSelectors, _ := policy["selectors"].([]any)
	var selector map[string]any
	if len(rawSelectors) != 1 {
		problems = append(problems, "canary policy must contain exactly one cohort selector")
	} else if s, ok := rawSelectors[0].(map[string]any); ok {
		selector = s
	} else {
		problems = append(problems, "canary policy must contain exactly one cohort selector")
	}
	if selector != nil {
		problems = append(problems, validateSelector(cohort, selector, sv)...)
	}
	return problems, percent
}

func expectedCohortGates(cohort map[string]any) []string {
	rawGates, _ := cohort["required_gates"].([]any)
	var expectedJobs []string
	for _, item := range rawGates {
		if g, ok := item.(map[string]any); ok {
			if gate, ok := g["gate"].(string); ok {
				expectedJobs = append(expectedJobs, gate)
			}
		}
	}
	sort.Strings(expectedJobs)
	return expectedJobs
}

func validateSelector(cohort, selector map[string]any, schemaVersion string) []string {
	var problems []string
	if unk := unknownKeys(selector, selectorKeys); len(unk) > 0 {
		problems = append(problems, fmt.Sprintf("canary selector has unknown fields %v", unk))
	}
	if selector["admission"] != nil && schemaVersion != "1.2" {
		problems = append(problems, "canary selector admission requires schema_version 1.2")
	}
	repo, _ := cohort["repo"].(string)
	labels, _ := stringSlice(cohort["runner_labels"])
	if repos, ok := stringSlice(selector["repos"]); !ok || !slices.Equal(repos, []string{repo}) {
		problems = append(problems, fmt.Sprintf("canary selector repos must exactly contain cohort repo %s", repo))
	}
	if selLabels, ok := stringSlice(selector["labels"]); !ok || !slices.Equal(sortedCopy(selLabels), sortedCopy(labels)) {
		problems = append(problems, fmt.Sprintf("canary selector labels must exactly match cohort runner_labels %v", labels))
	}
	if selector["label_mode"] != "all" {
		problems = append(problems, "canary selector label_mode must be all")
	}
	workflowName, _ := cohort["workflow_name"].(string)
	if workflows, ok := stringSlice(selector["workflows"]); !ok || !slices.Equal(workflows, []string{workflowName}) {
		problems = append(problems, fmt.Sprintf("canary selector workflows must exactly contain cohort workflow_name %s", workflowName))
	}
	expectedJobs := expectedCohortGates(cohort)
	if jobs, ok := stringSlice(selector["jobs"]); !ok || !slices.Equal(sortedCopy(jobs), expectedJobs) {
		problems = append(problems, fmt.Sprintf("canary selector jobs must exactly match cohort required gate names %v", expectedJobs))
	}
	return problems
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("check-ci03-shadow-canary", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cohortPath := fs.String("cohort", "docs/ci03/shadow-cohort.json", "shadow cohort JSON path")
	policyPath := fs.String("policy", "configs/canary/chefgroep-status.json", "canary policy JSON path")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cohort, err := loadJSONObject(*cohortPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	policy, err := loadJSONObject(*policyPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	problems, percent := validateCanaryAlignment(cohort, policy)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	sel := policy["selectors"].([]any)[0].(map[string]any)
	selJobs, _ := stringSlice(sel["jobs"])
	jobs := sortedCopy(selJobs)
	labels, _ := stringSlice(cohort["runner_labels"])
	_, _ = fmt.Fprintf(stdout, "ci03 shadow canary alignment ok: repo=%s workflow=%s jobs=%s labels=%s mode=shadow percent=%d\n",
		cohort["repo"], cohort["workflow_name"], strings.Join(jobs, ","), strings.Join(labels, ","), percent)
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
