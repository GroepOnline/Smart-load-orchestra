package ci03

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
)

var (
	identityFields = []string{"event_id", "repo", "ref", "head_sha", "workflow", "event_type", "injection"}
	repoPattern    = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
)

type identityKey struct {
	EventID   string
	Repo      string
	Ref       string
	HeadSHA   string
	Workflow  string
	EventType string
	Injection string
}

type gatePair struct {
	Job  string
	Gate string
}

// CheckShadowCoverage validates CI-03 shadow required-gate coverage against incumbent and orchestrator JSONL files.
func CheckShadowCoverage(cohortPath, incumbentPath, orchestratorPath string, stdout, stderr io.Writer) int {
	cohort, err := loadJSONObject(cohortPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid cohort manifest: %v\n", cohortPath, err)
		return 1
	}
	problems := validateCoverageCohort(cohort)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}

	incRows, incLoadErrs := loadJSONL(incumbentPath)
	problems = append(problems, incLoadErrs...)
	incGrouped, incSideErrs := validateCoverageSide("incumbent", incRows, cohort)
	problems = append(problems, incSideErrs...)

	orchRows, orchLoadErrs := loadJSONL(orchestratorPath)
	problems = append(problems, orchLoadErrs...)
	orchGrouped, orchSideErrs := validateCoverageSide("orchestrator", orchRows, cohort)
	problems = append(problems, orchSideErrs...)

	problems = append(problems, validateCoverageCrossSide(incGrouped, orchGrouped, len(incRows), cohort)...)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}

	eventCount := uniqueEventCount(incGrouped)
	evidence, _ := cohort["required_checks_evidence"].(map[string]any)
	protection, _ := evidence["live_branch_protection"].(string)
	requiredGates, _ := cohort["required_gates"].([]any)

	_, _ = fmt.Fprintf(
		stdout,
		"ci03 shadow coverage ok: repo=%s workflow=%s events=%d comparisons=%d required_gates=%d coverage=100%% live_branch_protection=%s\n",
		cohort["repo"], cohort["workflow"], eventCount, len(incRows), len(requiredGates), protection,
	)
	return 0
}

func loadJSONL(path string) ([]map[string]any, []string) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return nil, []string{fmt.Sprintf("%s: unreadable input: %v", path, err)}
	}
	var rows []map[string]any
	var problems []string
	for idx, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		var parsed any
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			problems = append(problems, fmt.Sprintf("%s:%d: invalid JSON: %v", path, idx+1, err))
			continue
		}
		obj, ok := parsed.(map[string]any)
		if !ok {
			problems = append(problems, fmt.Sprintf("%s:%d: row must be an object", path, idx+1))
			continue
		}
		rows = append(rows, obj)
	}
	return rows, problems
}

func validateCoverageCohort(cohort map[string]any) []string {
	if cohort == nil {
		return []string{"cohort manifest must be a JSON object"}
	}
	var problems []string
	if sv, _ := cohort["schema_version"].(string); sv != "ci03-shadow-cohort/v2" {
		problems = append(problems, "schema_version must be ci03-shadow-cohort/v2")
	}
	if repo, _ := cohort["repo"].(string); !repoPattern.MatchString(repo) {
		problems = append(problems, "repo must be owner/name")
	}
	if wf, _ := cohort["workflow"].(string); !strings.HasPrefix(wf, ".github/workflows/") {
		problems = append(problems, "workflow must be a .github/workflows path")
	}
	if wn, _ := cohort["workflow_name"].(string); wn == "" {
		problems = append(problems, "workflow_name must be the non-empty GitHub workflow display name")
	}
	problems = append(problems, validateCohortLists(cohort)...)
	problems = append(problems, validateCohortGatesAndEvidence(cohort)...)
	return problems
}

func validateCohortLists(cohort map[string]any) []string {
	var problems []string
	labels, ok := nonEmptyStringList(cohort["runner_labels"])
	if !ok {
		problems = append(problems, "runner_labels must be a non-empty string list")
	} else if hasDuplicates(labels) {
		problems = append(problems, "runner_labels must not contain duplicates")
	}
	for _, field := range []string{"minimum_events", "minimum_comparisons"} {
		if n, ok := jsonInt(cohort[field]); !ok || n <= 0 {
			problems = append(problems, fmt.Sprintf("%s must be a positive integer", field))
		}
	}
	for _, field := range []string{"required_event_types", "required_injections"} {
		if _, ok := nonEmptyStringList(cohort[field]); !ok {
			problems = append(problems, fmt.Sprintf("%s must be a non-empty string list", field))
		}
	}
	return problems
}

func validateCohortGatesAndEvidence(cohort map[string]any) []string {
	var problems []string
	rawGates, ok := cohort["required_gates"].([]any)
	if !ok || len(rawGates) == 0 {
		problems = append(problems, "required_gates must be a non-empty list")
	}
	seen := make(map[gatePair]bool)
	for i, item := range rawGates {
		m, ok := item.(map[string]any)
		if !ok {
			problems = append(problems, fmt.Sprintf("required_gates[%d] must be an object", i))
			continue
		}
		job, _ := m["job"].(string)
		gate, _ := m["gate"].(string)
		pair := gatePair{Job: job, Gate: gate}
		if job == "" || gate == "" {
			problems = append(problems, fmt.Sprintf("required_gates[%d] must define non-empty job and gate", i))
		} else if seen[pair] {
			problems = append(problems, fmt.Sprintf("required_gates[%d] duplicates (%s, %s)", i, job, gate))
		}
		seen[pair] = true
	}

	evidence, ok := cohort["required_checks_evidence"].(map[string]any)
	if !ok {
		problems = append(problems, "required_checks_evidence must be an object")
		evidence = map[string]any{}
	}
	if t, _ := evidence["type"].(string); t != "documented-required-checks" {
		problems = append(problems, "required_checks_evidence.type must be documented-required-checks")
	}
	state, _ := evidence["live_branch_protection"].(string)
	if state != "not-verified" && state != "verified" {
		problems = append(problems, "live_branch_protection must be not-verified or verified")
	}
	if state == "verified" && !isTruthy(evidence["verification_evidence"]) {
		problems = append(problems, "verified live_branch_protection requires verification_evidence")
	}
	return problems
}

func validateCoverageSide(name string, rows []map[string]any, cohort map[string]any) (map[identityKey]map[gatePair]bool, []string) {
	var problems []string
	required := requiredGateSet(cohort)
	cohortRepo, _ := cohort["repo"].(string)
	cohortWF, _ := cohort["workflow"].(string)

	grouped := make(map[identityKey]map[gatePair]bool)
	for idx, row := range rows {
		label := fmt.Sprintf("%s[%d]", name, idx)
		if missing := missingIdentityFields(row); len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("%s: missing identity fields %v", label, missing))
			continue
		}
		if row["repo"] != cohortRepo || row["workflow"] != cohortWF {
			problems = append(problems, fmt.Sprintf("%s: row is outside cohort repo/workflow", label))
			continue
		}
		key := extractIdentityKey(row)
		pair := gatePair{Job: strVal(row["job"]), Gate: strVal(row["gate"])}
		if grouped[key] == nil {
			grouped[key] = make(map[gatePair]bool)
		}
		if grouped[key][pair] {
			problems = append(problems, fmt.Sprintf("%s: duplicate gate (%s, %s) for input %s", label, pair.Job, pair.Gate, key.EventID))
		}
		grouped[key][pair] = true
	}

	for _, key := range sortedIdentityKeys(grouped) {
		pairs := grouped[key]
		if missing := diffGatePairs(required, pairs); len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("%s: input %s misses required gates %v", name, key.EventID, missing))
		}
		if extra := diffGatePairs(pairs, required); len(extra) > 0 {
			problems = append(problems, fmt.Sprintf("%s: input %s has non-cohort gates %v", name, key.EventID, extra))
		}
	}
	return grouped, problems
}

func validateCoverageCrossSide(
	incGrouped, orchGrouped map[identityKey]map[gatePair]bool,
	comparisonCount int,
	cohort map[string]any,
) []string {
	var problems []string
	if !sameIdentityKeySet(incGrouped, orchGrouped) {
		problems = append(problems, "incumbent and orchestrator inputs are not identical")
	}
	if len(incGrouped) > 0 {
		eventTypes := make(map[string]bool)
		injections := make(map[string]bool)
		for k := range incGrouped {
			eventTypes[k.EventType] = true
			injections[k.Injection] = true
		}
		for _, req := range stringSlice(cohort["required_event_types"]) {
			if !eventTypes[req] {
				problems = append(problems, fmt.Sprintf("missing required event type %s", req))
			}
		}
		for _, req := range stringSlice(cohort["required_injections"]) {
			if !injections[req] {
				problems = append(problems, fmt.Sprintf("missing required injection %s", req))
			}
		}
	}
	eventCount := uniqueEventCount(incGrouped)
	minEvents, _ := jsonInt(cohort["minimum_events"])
	minComparisons, _ := jsonInt(cohort["minimum_comparisons"])
	if eventCount < minEvents {
		problems = append(problems, fmt.Sprintf("events=%d below minimum_events=%d", eventCount, minEvents))
	}
	if comparisonCount < minComparisons {
		problems = append(problems, fmt.Sprintf("comparisons=%d below minimum_comparisons=%d", comparisonCount, minComparisons))
	}
	return problems
}

func nonEmptyStringList(v any) ([]string, bool) {
	raw, ok := v.([]any)
	if !ok || len(raw) == 0 {
		return nil, false
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		s, ok := item.(string)
		if !ok || s == "" {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func hasDuplicates(items []string) bool {
	seen := make(map[string]bool, len(items))
	for _, s := range items {
		if seen[s] {
			return true
		}
		seen[s] = true
	}
	return false
}

func isTruthy(v any) bool {
	switch val := v.(type) {
	case nil:
		return false
	case bool:
		return val
	case string:
		return val != ""
	case []any:
		return len(val) > 0
	case map[string]any:
		return len(val) > 0
	default:
		return true
	}
}

func requiredGateSet(cohort map[string]any) map[gatePair]bool {
	raw, _ := cohort["required_gates"].([]any)
	out := make(map[gatePair]bool, len(raw))
	for _, item := range raw {
		if m, ok := item.(map[string]any); ok {
			out[gatePair{Job: strVal(m["job"]), Gate: strVal(m["gate"])}] = true
		}
	}
	return out
}

func missingIdentityFields(row map[string]any) []string {
	var missing []string
	for _, f := range identityFields {
		if strVal(row[f]) == "" {
			missing = append(missing, f)
		}
	}
	return missing
}

func extractIdentityKey(row map[string]any) identityKey {
	return identityKey{
		EventID:   strVal(row["event_id"]),
		Repo:      strVal(row["repo"]),
		Ref:       strVal(row["ref"]),
		HeadSHA:   strVal(row["head_sha"]),
		Workflow:  strVal(row["workflow"]),
		EventType: strVal(row["event_type"]),
		Injection: strVal(row["injection"]),
	}
}

func sortedIdentityKeys(m map[identityKey]map[gatePair]bool) []identityKey {
	keys := make([]identityKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b identityKey) int {
		return cmp.Compare(a.EventID, b.EventID)
	})
	return keys
}

func diffGatePairs(a, b map[gatePair]bool) []gatePair {
	var out []gatePair
	for p := range a {
		if !b[p] {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b gatePair) int {
		return cmp.Or(cmp.Compare(a.Job, b.Job), cmp.Compare(a.Gate, b.Gate))
	})
	return out
}

func sameIdentityKeySet(a, b map[identityKey]map[gatePair]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func uniqueEventCount(m map[identityKey]map[gatePair]bool) int {
	ids := make(map[string]bool, len(m))
	for k := range m {
		ids[k.EventID] = true
	}
	return len(ids)
}

func strVal(v any) string {
	s, _ := v.(string)
	return s
}
