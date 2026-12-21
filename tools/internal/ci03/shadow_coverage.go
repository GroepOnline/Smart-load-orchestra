package ci03

import (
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
	shadowRepoRe   = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
)

type gatePair struct {
	job  string
	gate string
}

type rowIdentity struct {
	eventID   string
	repo      string
	ref       string
	headSHA   string
	workflow  string
	eventType string
	injection string
}

func loadJSONL(path string) ([]map[string]any, []string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, []string{fmt.Sprintf("%s: unreadable input: %v", path, err)}
	}
	var rows []map[string]any
	var problems []string
	for i, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var item any
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			problems = append(problems, fmt.Sprintf("%s:%d: invalid JSON: %v", path, i+1, err))
			continue
		}
		obj, ok := item.(map[string]any)
		if !ok {
			problems = append(problems, fmt.Sprintf("%s:%d: row must be an object", path, i+1))
			continue
		}
		rows = append(rows, obj)
	}
	return rows, problems
}

func isNonEmptyStringList(v any) ([]string, bool) {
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

func validateCohortFields(cohort map[string]any) []string {
	var problems []string
	if cohort["schema_version"] != "ci03-shadow-cohort/v2" {
		problems = append(problems, "schema_version must be ci03-shadow-cohort/v2")
	}
	if repo, ok := cohort["repo"].(string); !ok || !shadowRepoRe.MatchString(repo) {
		problems = append(problems, "repo must be owner/name")
	}
	if wf, ok := cohort["workflow"].(string); !ok || !strings.HasPrefix(wf, ".github/workflows/") {
		problems = append(problems, "workflow must be a .github/workflows path")
	}
	if wfName, ok := cohort["workflow_name"].(string); !ok || wfName == "" {
		problems = append(problems, "workflow_name must be the non-empty GitHub workflow display name")
	}
	return problems
}

// ValidateCohort validates the CI-03 shadow cohort manifest structure.
func ValidateCohort(cohort map[string]any) []string {
	if cohort == nil {
		return []string{"cohort manifest must be a JSON object"}
	}
	problems := validateCohortFields(cohort)
	labels, ok := isNonEmptyStringList(cohort["runner_labels"])
	if !ok {
		problems = append(problems, "runner_labels must be a non-empty string list")
	} else if len(slices.Compact(sortedCopy(labels))) != len(labels) {
		problems = append(problems, "runner_labels must not contain duplicates")
	}
	for _, name := range []string{"minimum_events", "minimum_comparisons"} {
		if n, ok := asStrictInt(cohort[name]); !ok || n <= 0 {
			problems = append(problems, name+" must be a positive integer")
		}
	}
	for _, name := range []string{"required_event_types", "required_injections"} {
		if _, ok := isNonEmptyStringList(cohort[name]); !ok {
			problems = append(problems, name+" must be a non-empty string list")
		}
	}
	problems = append(problems, validateCohortGates(cohort)...)
	problems = append(problems, validateCohortEvidence(cohort)...)
	return problems
}

func validateCohortGates(cohort map[string]any) []string {
	var problems []string
	rawGates, ok := cohort["required_gates"].([]any)
	if !ok || len(rawGates) == 0 {
		problems = append(problems, "required_gates must be a non-empty list")
	}
	seen := make(map[gatePair]bool)
	for i, raw := range rawGates {
		gm, ok := raw.(map[string]any)
		if !ok {
			problems = append(problems, fmt.Sprintf("required_gates[%d] must be an object", i))
			continue
		}
		job, okJ := gm["job"].(string)
		gate, okG := gm["gate"].(string)
		pair := gatePair{job: job, gate: gate}
		if !okJ || !okG || job == "" || gate == "" {
			problems = append(problems, fmt.Sprintf("required_gates[%d] must define non-empty job and gate", i))
		} else if seen[pair] {
			problems = append(problems, fmt.Sprintf("required_gates[%d] duplicates %v", i, pair))
		}
		seen[pair] = true
	}
	return problems
}

func validateCohortEvidence(cohort map[string]any) []string {
	var problems []string
	ev, ok := cohort["required_checks_evidence"].(map[string]any)
	if !ok {
		problems = append(problems, "required_checks_evidence must be an object")
		ev = map[string]any{}
	}
	if ev["type"] != "documented-required-checks" {
		problems = append(problems, "required_checks_evidence.type must be documented-required-checks")
	}
	state, _ := ev["live_branch_protection"].(string)
	if state != "not-verified" && state != "verified" {
		problems = append(problems, "live_branch_protection must be not-verified or verified")
	}
	if state == "verified" && !isTruthy(ev["verification_evidence"]) {
		problems = append(problems, "verified live_branch_protection requires verification_evidence")
	}
	return problems
}

func rowID(row map[string]any) rowIdentity {
	return rowIdentity{
		eventID:   fmt.Sprint(row["event_id"]),
		repo:      fmt.Sprint(row["repo"]),
		ref:       fmt.Sprint(row["ref"]),
		headSHA:   fmt.Sprint(row["head_sha"]),
		workflow:  fmt.Sprint(row["workflow"]),
		eventType: fmt.Sprint(row["event_type"]),
		injection: fmt.Sprint(row["injection"]),
	}
}

func checkGroupedGates(name string, grouped map[rowIdentity]map[gatePair]bool, requiredGates map[gatePair]bool) []string {
	var problems []string
	for key, pairs := range grouped {
		var missing, extra []gatePair
		for req := range requiredGates {
			if !pairs[req] {
				missing = append(missing, req)
			}
		}
		for got := range pairs {
			if !requiredGates[got] {
				extra = append(extra, got)
			}
		}
		if len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("%s: input %s misses required gates %v", name, key.eventID, missing))
		}
		if len(extra) > 0 {
			problems = append(problems, fmt.Sprintf("%s: input %s has non-cohort gates %v", name, key.eventID, extra))
		}
	}
	return problems
}

func validateSide(name string, rows []map[string]any, cohort map[string]any) (map[rowIdentity]map[gatePair]bool, []string) {
	var problems []string
	requiredGates := make(map[gatePair]bool)
	for _, raw := range cohort["required_gates"].([]any) {
		gm := raw.(map[string]any)
		requiredGates[gatePair{job: gm["job"].(string), gate: gm["gate"].(string)}] = true
	}
	grouped := make(map[rowIdentity]map[gatePair]bool)
	for i, row := range rows {
		label := fmt.Sprintf("%s[%d]", name, i)
		var missing []string
		for _, f := range identityFields {
			if !isTruthy(row[f]) {
				missing = append(missing, f)
			}
		}
		if len(missing) > 0 {
			problems = append(problems, fmt.Sprintf("%s: missing identity fields %v", label, missing))
			continue
		}
		if row["repo"] != cohort["repo"] || row["workflow"] != cohort["workflow"] {
			problems = append(problems, label+": row is outside cohort repo/workflow")
			continue
		}
		key := rowID(row)
		pair := gatePair{job: fmt.Sprint(row["job"]), gate: fmt.Sprint(row["gate"])}
		if grouped[key] == nil {
			grouped[key] = make(map[gatePair]bool)
		}
		if grouped[key][pair] {
			problems = append(problems, fmt.Sprintf("%s: duplicate gate %v for input %s", label, pair, key.eventID))
		}
		grouped[key][pair] = true
	}
	problems = append(problems, checkGroupedGates(name, grouped, requiredGates)...)
	return grouped, problems
}

func sameInputKeys(a, b map[rowIdentity]map[gatePair]bool) bool {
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

// RunCheckShadowCoverage validates CI-03 shadow required-gate coverage.
func RunCheckShadowCoverage(cohortPath, incumbentPath, orchestratorPath string, stdout, stderr io.Writer) int {
	rawCohort, errMsg := loadJSONFile(cohortPath)
	if errMsg != "" {
		_, _ = fmt.Fprintf(stderr, "%s: invalid cohort manifest: %s\n", cohortPath, errMsg)
		return 1
	}
	cohort, _ := rawCohort.(map[string]any)
	problems := ValidateCohort(cohort)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}

	incRows, incLoadErrs := loadJSONL(incumbentPath)
	problems = append(problems, incLoadErrs...)
	incGrouped, incSideErrs := validateSide("incumbent", incRows, cohort)
	problems = append(problems, incSideErrs...)

	orchRows, orchLoadErrs := loadJSONL(orchestratorPath)
	problems = append(problems, orchLoadErrs...)
	orchGrouped, orchSideErrs := validateSide("orchestrator", orchRows, cohort)
	problems = append(problems, orchSideErrs...)

	if !sameInputKeys(incGrouped, orchGrouped) {
		problems = append(problems, "incumbent and orchestrator inputs are not identical")
	}
	problems = append(problems, checkShadowEventCoverage(incGrouped, len(incRows), cohort)...)

	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	eventIDs := make(map[string]struct{})
	for k := range incGrouped {
		eventIDs[k.eventID] = struct{}{}
	}
	ev := cohort["required_checks_evidence"].(map[string]any)
	gates := cohort["required_gates"].([]any)
	_, _ = fmt.Fprintf(
		stdout,
		"ci03 shadow coverage ok: repo=%v workflow=%v events=%d comparisons=%d required_gates=%d coverage=100%% live_branch_protection=%v\n",
		cohort["repo"], cohort["workflow"], len(eventIDs), len(incRows), len(gates), ev["live_branch_protection"],
	)
	return 0
}

func checkShadowEventCoverage(incGrouped map[rowIdentity]map[gatePair]bool, comparisonCount int, cohort map[string]any) []string {
	var problems []string
	eventTypes := make(map[string]bool)
	injections := make(map[string]bool)
	eventIDs := make(map[string]bool)
	for k := range incGrouped {
		eventTypes[k.eventType] = true
		injections[k.injection] = true
		eventIDs[k.eventID] = true
	}
	if len(incGrouped) > 0 {
		for _, req := range stringSlice(cohort["required_event_types"]) {
			if !eventTypes[req] {
				problems = append(problems, "missing required event type "+req)
			}
		}
		for _, req := range stringSlice(cohort["required_injections"]) {
			if !injections[req] {
				problems = append(problems, "missing required injection "+req)
			}
		}
	}
	minEvents, _ := asStrictInt(cohort["minimum_events"])
	if len(eventIDs) < minEvents {
		problems = append(problems, fmt.Sprintf("events=%d below minimum_events=%d", len(eventIDs), minEvents))
	}
	minComparisons, _ := asStrictInt(cohort["minimum_comparisons"])
	if comparisonCount < minComparisons {
		problems = append(problems, fmt.Sprintf("comparisons=%d below minimum_comparisons=%d", comparisonCount, minComparisons))
	}
	return problems
}
