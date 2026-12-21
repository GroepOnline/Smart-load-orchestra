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
	canaryPolicyKeys   = map[string]bool{"schema_version": true, "dispatch_mode": true, "canary_percent": true, "selectors": true}
	canarySelectorKeys = map[string]bool{"name": true, "repos": true, "labels": true, "label_mode": true, "workflows": true, "jobs": true, "admission": true}
)

func loadJSONFile(path string) (any, string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Sprintf("%s: invalid JSON: %v", path, err)
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Sprintf("%s: invalid JSON: %v", path, err)
	}
	return out, ""
}

func unknownKeys(m map[string]any, allowed map[string]bool) []string {
	var out []string
	for k := range m {
		if !allowed[k] {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func stringSlice(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func sortedCopy(in []string) []string {
	cp := append([]string(nil), in...)
	slices.Sort(cp)
	return cp
}

// RunCheckShadowCanary validates CI-03 shadow cohort and canary policy alignment.
func RunCheckShadowCanary(cohortPath, policyPath string, stdout, stderr io.Writer) int {
	cohortRaw, errMsg := loadJSONFile(cohortPath)
	if errMsg != "" {
		_, _ = fmt.Fprintln(stderr, errMsg)
		return 1
	}
	policyRaw, errMsg := loadJSONFile(policyPath)
	if errMsg != "" {
		_, _ = fmt.Fprintln(stderr, errMsg)
		return 1
	}

	var problems []string
	cohort, ok := cohortRaw.(map[string]any)
	if !ok {
		problems = append(problems, "cohort must be an object")
		cohort = map[string]any{}
	}
	policy, ok := policyRaw.(map[string]any)
	if !ok {
		problems = append(problems, "canary policy must be an object")
		policy = map[string]any{}
	}

	problems = append(problems, validateCanaryPolicyHeader(policy)...)
	selector, selProblems := extractCanarySelector(policy)
	problems = append(problems, selProblems...)
	problems = append(problems, validateCanarySelectorAlignment(cohort, selector)...)

	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	percent, _ := asStrictInt(policy["canary_percent"])
	jobs := sortedCopy(stringSlice(selector["jobs"]))
	labels := stringSlice(cohort["runner_labels"])
	_, _ = fmt.Fprintf(
		stdout,
		"ci03 shadow canary alignment ok: repo=%v workflow=%v jobs=%s labels=%s mode=shadow percent=%d\n",
		cohort["repo"], cohort["workflow_name"], strings.Join(jobs, ","), strings.Join(labels, ","), percent,
	)
	return 0
}

func validateCanaryPolicyHeader(policy map[string]any) []string {
	var problems []string
	if unk := unknownKeys(policy, canaryPolicyKeys); len(unk) > 0 {
		problems = append(problems, fmt.Sprintf("canary policy has unknown fields %v", unk))
	}
	sv, _ := policy["schema_version"].(string)
	if sv != "1.1" && sv != "1.2" {
		problems = append(problems, "canary policy schema_version must be 1.1 or 1.2")
	}
	if policy["dispatch_mode"] != "shadow" {
		problems = append(problems, "canary policy dispatch_mode must remain shadow before explicit GO")
	}
	percent, ok := asStrictInt(policy["canary_percent"])
	if !ok || percent < 1 || percent > 10 {
		problems = append(problems, "canary_percent must be an integer from 1 through 10 for the initial cohort")
	}
	return problems
}

func extractCanarySelector(policy map[string]any) (map[string]any, []string) {
	var problems []string
	selectors, ok := policy["selectors"].([]any)
	selector := map[string]any{}
	if !ok || len(selectors) != 1 {
		problems = append(problems, "canary policy must contain exactly one cohort selector")
	} else if s, ok := selectors[0].(map[string]any); !ok {
		problems = append(problems, "canary policy must contain exactly one cohort selector")
	} else {
		selector = s
	}
	if unk := unknownKeys(selector, canarySelectorKeys); len(unk) > 0 {
		problems = append(problems, fmt.Sprintf("canary selector has unknown fields %v", unk))
	}
	if selector["admission"] != nil && policy["schema_version"] != "1.2" {
		problems = append(problems, "canary selector admission requires schema_version 1.2")
	}
	return selector, problems
}

func validateCanarySelectorAlignment(cohort, selector map[string]any) []string {
	var problems []string
	repo, _ := cohort["repo"].(string)
	labels := stringSlice(cohort["runner_labels"])
	if !slices.Equal(stringSlice(selector["repos"]), []string{repo}) {
		problems = append(problems, fmt.Sprintf("canary selector repos must exactly contain cohort repo %s", repo))
	}
	if !slices.Equal(sortedCopy(stringSlice(selector["labels"])), sortedCopy(labels)) {
		problems = append(problems, fmt.Sprintf("canary selector labels must exactly match cohort runner_labels %v", labels))
	}
	if selector["label_mode"] != "all" {
		problems = append(problems, "canary selector label_mode must be all")
	}
	wfName, _ := cohort["workflow_name"].(string)
	if !slices.Equal(stringSlice(selector["workflows"]), []string{wfName}) {
		problems = append(problems, fmt.Sprintf("canary selector workflows must exactly contain cohort workflow_name %s", wfName))
	}
	var expectedJobs []string
	if gates, ok := cohort["required_gates"].([]any); ok {
		for _, g := range gates {
			if gm, ok := g.(map[string]any); ok {
				if gate, ok := gm["gate"].(string); ok {
					expectedJobs = append(expectedJobs, gate)
				}
			}
		}
	}
	slices.Sort(expectedJobs)
	if !slices.Equal(sortedCopy(stringSlice(selector["jobs"])), expectedJobs) {
		problems = append(problems, fmt.Sprintf("canary selector jobs must exactly match cohort required gate names %v", expectedJobs))
	}
	return problems
}
