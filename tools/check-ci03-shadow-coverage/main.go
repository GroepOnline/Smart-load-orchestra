package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
)

var (
	identityFields = []string{"event_id", "repo", "ref", "head_sha", "workflow", "event_type", "injection"}
	repoRe         = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)
)

type identityKey struct {
	eventID   string
	repo      string
	ref       string
	headSHA   string
	workflow  string
	eventType string
	injection string
}

type gatePair struct {
	job  string
	gate string
}

func loadJSONL(path string) ([]map[string]any, []string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, []string{fmt.Sprintf("%s: unreadable input: %v", path, err)}
	}
	var rows []map[string]any
	var problems []string
	for idx, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			problems = append(problems, fmt.Sprintf("%s:%d: invalid JSON: %v", path, idx+1, err))
			continue
		}
		if row == nil {
			problems = append(problems, fmt.Sprintf("%s:%d: row must be an object", path, idx+1))
			continue
		}
		rows = append(rows, row)
	}
	return rows, problems
}

func stringList(v any) ([]string, bool) {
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

func positiveInt(v any) (int, bool) {
	f, ok := v.(float64)
	if !ok || float64(int(f)) != f || int(f) <= 0 {
		return 0, false
	}
	return int(f), true
}

func validateCohort(cohort map[string]any) []string {
	var problems []string
	if cohort["schema_version"] != "ci03-shadow-cohort/v2" {
		problems = append(problems, "schema_version must be ci03-shadow-cohort/v2")
	}
	if repo, ok := cohort["repo"].(string); !ok || !repoRe.MatchString(repo) {
		problems = append(problems, "repo must be owner/name")
	}
	if wf, ok := cohort["workflow"].(string); !ok || !strings.HasPrefix(wf, ".github/workflows/") {
		problems = append(problems, "workflow must be a .github/workflows path")
	}
	if wfName, ok := cohort["workflow_name"].(string); !ok || wfName == "" {
		problems = append(problems, "workflow_name must be the non-empty GitHub workflow display name")
	}
	labels, ok := stringList(cohort["runner_labels"])
	if !ok {
		problems = append(problems, "runner_labels must be a non-empty string list")
	} else {
		seen := make(map[string]bool, len(labels))
		for _, l := range labels {
			if seen[l] {
				problems = append(problems, "runner_labels must not contain duplicates")
				break
			}
			seen[l] = true
		}
	}
	for _, field := range []string{"minimum_events", "minimum_comparisons"} {
		if _, ok := positiveInt(cohort[field]); !ok {
			problems = append(problems, fmt.Sprintf("%s must be a positive integer", field))
		}
	}
	for _, field := range []string{"required_event_types", "required_injections"} {
		if _, ok := stringList(cohort[field]); !ok {
			problems = append(problems, fmt.Sprintf("%s must be a non-empty string list", field))
		}
	}
	problems = append(problems, validateCohortGatesAndEvidence(cohort)...)
	return problems
}

func validateCohortGatesAndEvidence(cohort map[string]any) []string {
	var problems []string
	rawGates, ok := cohort["required_gates"].([]any)
	if !ok || len(rawGates) == 0 {
		problems = append(problems, "required_gates must be a non-empty list")
	}
	seen := make(map[gatePair]bool)
	for i, raw := range rawGates {
		g, ok := raw.(map[string]any)
		if !ok {
			problems = append(problems, fmt.Sprintf("required_gates[%d] must be an object", i))
			continue
		}
		job, _ := g["job"].(string)
		gate, _ := g["gate"].(string)
		pair := gatePair{job: job, gate: gate}
		if job == "" || gate == "" {
			problems = append(problems, fmt.Sprintf("required_gates[%d] must define non-empty job and gate", i))
		} else if seen[pair] {
			problems = append(problems, fmt.Sprintf("required_gates[%d] duplicates %v", i, pair))
		}
		seen[pair] = true
	}
	ev, ok := cohort["required_checks_evidence"].(map[string]any)
	if !ok {
		problems = append(problems, "required_checks_evidence must be an object")
		return problems
	}
	if ev["type"] != "documented-required-checks" {
		problems = append(problems, "required_checks_evidence.type must be documented-required-checks")
	}
	state, _ := ev["live_branch_protection"].(string)
	if state != "not-verified" && state != "verified" {
		problems = append(problems, "live_branch_protection must be not-verified or verified")
	}
	if state == "verified" {
		if ve, _ := ev["verification_evidence"].(string); ve == "" {
			problems = append(problems, "verified live_branch_protection requires verification_evidence")
		}
	}
	return problems
}

func requiredGateSet(cohort map[string]any) map[gatePair]bool {
	set := make(map[gatePair]bool)
	for _, raw := range cohort["required_gates"].([]any) {
		g := raw.(map[string]any)
		set[gatePair{job: g["job"].(string), gate: g["gate"].(string)}] = true
	}
	return set
}

func validateSide(name string, rows []map[string]any, cohort map[string]any) (map[identityKey]map[gatePair]bool, []string) {
	var problems []string
	reqGates := requiredGateSet(cohort)
	grouped := make(map[identityKey]map[gatePair]bool)
	for i, row := range rows {
		key, pair, prob := parseSideRow(fmt.Sprintf("%s[%d]", name, i), row, cohort)
		if prob != "" {
			problems = append(problems, prob)
			continue
		}
		if grouped[key] == nil {
			grouped[key] = make(map[gatePair]bool)
		}
		if grouped[key][pair] {
			problems = append(problems, fmt.Sprintf("%s[%d]: duplicate gate %v for input %s", name, i, pair, key.eventID))
		}
		grouped[key][pair] = true
	}
	for key, pairs := range grouped {
		problems = append(problems, compareGateSets(name, key.eventID, reqGates, pairs)...)
	}
	return grouped, problems
}

func parseSideRow(label string, row, cohort map[string]any) (identityKey, gatePair, string) {
	var missing []string
	for _, f := range identityFields {
		if s, ok := row[f].(string); !ok || s == "" {
			missing = append(missing, f)
		}
	}
	if len(missing) > 0 {
		return identityKey{}, gatePair{}, fmt.Sprintf("%s: missing identity fields %v", label, missing)
	}
	if row["repo"] != cohort["repo"] || row["workflow"] != cohort["workflow"] {
		return identityKey{}, gatePair{}, fmt.Sprintf("%s: row is outside cohort repo/workflow", label)
	}
	key := identityKey{
		eventID:   row["event_id"].(string),
		repo:      row["repo"].(string),
		ref:       row["ref"].(string),
		headSHA:   row["head_sha"].(string),
		workflow:  row["workflow"].(string),
		eventType: row["event_type"].(string),
		injection: row["injection"].(string),
	}
	return key, gatePair{job: fmt.Sprint(row["job"]), gate: fmt.Sprint(row["gate"])}, ""
}

func compareGateSets(name, eventID string, reqGates, pairs map[gatePair]bool) []string {
	var missing, extra, problems []string
	for g := range reqGates {
		if !pairs[g] {
			missing = append(missing, g.job+"/"+g.gate)
		}
	}
	for g := range pairs {
		if !reqGates[g] {
			extra = append(extra, g.job+"/"+g.gate)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) > 0 {
		problems = append(problems, fmt.Sprintf("%s: input %s misses required gates %v", name, eventID, missing))
	}
	if len(extra) > 0 {
		problems = append(problems, fmt.Sprintf("%s: input %s has non-cohort gates %v", name, eventID, extra))
	}
	return problems
}

func sameKeySet(a, b map[identityKey]map[gatePair]bool) bool {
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

func checkCoverageRequirements(cohort map[string]any, incGrouped, orchGrouped map[identityKey]map[gatePair]bool, incCount int) []string {
	var problems []string
	if !sameKeySet(incGrouped, orchGrouped) {
		problems = append(problems, "incumbent and orchestrator inputs are not identical")
	}
	eventTypes := make(map[string]bool)
	injections := make(map[string]bool)
	eventIDs := make(map[string]bool)
	for k := range incGrouped {
		eventTypes[k.eventType] = true
		injections[k.injection] = true
		eventIDs[k.eventID] = true
	}
	if len(incGrouped) > 0 {
		reqTypes, _ := stringList(cohort["required_event_types"])
		for _, r := range reqTypes {
			if !eventTypes[r] {
				problems = append(problems, fmt.Sprintf("missing required event type %s", r))
			}
		}
		reqInj, _ := stringList(cohort["required_injections"])
		for _, r := range reqInj {
			if !injections[r] {
				problems = append(problems, fmt.Sprintf("missing required injection %s", r))
			}
		}
	}
	minEvents, _ := positiveInt(cohort["minimum_events"])
	minComparisons, _ := positiveInt(cohort["minimum_comparisons"])
	if len(eventIDs) < minEvents {
		problems = append(problems, fmt.Sprintf("events=%d below minimum_events=%d", len(eventIDs), minEvents))
	}
	if incCount < minComparisons {
		problems = append(problems, fmt.Sprintf("comparisons=%d below minimum_comparisons=%d", incCount, minComparisons))
	}
	return problems
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("check-ci03-shadow-coverage", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cohortPath := fs.String("cohort", "docs/ci03/shadow-cohort.json", "shadow cohort JSON")
	incPath := fs.String("incumbent", "docs/ci03/shadow-fixture/incumbent.jsonl", "incumbent JSONL")
	orchPath := fs.String("orchestrator", "docs/ci03/shadow-fixture/orchestrator.jsonl", "orchestrator JSONL")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rawCohort, err := os.ReadFile(*cohortPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid cohort manifest: %v\n", *cohortPath, err)
		return 1
	}
	var cohort map[string]any
	if err := json.Unmarshal(rawCohort, &cohort); err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: invalid cohort manifest: %v\n", *cohortPath, err)
		return 1
	}
	problems := validateCohort(cohort)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}

	incRows, p1 := loadJSONL(*incPath)
	orchRows, p2 := loadJSONL(*orchPath)
	incGrouped, p3 := validateSide("incumbent", incRows, cohort)
	orchGrouped, p4 := validateSide("orchestrator", orchRows, cohort)
	problems = append(problems, p1...)
	problems = append(problems, p2...)
	problems = append(problems, p3...)
	problems = append(problems, p4...)
	problems = append(problems, checkCoverageRequirements(cohort, incGrouped, orchGrouped, len(incRows))...)

	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	eventIDs := make(map[string]bool)
	for k := range incGrouped {
		eventIDs[k.eventID] = true
	}
	ev := cohort["required_checks_evidence"].(map[string]any)
	_, _ = fmt.Fprintf(stdout, "ci03 shadow coverage ok: repo=%s workflow=%s events=%d comparisons=%d required_gates=%d coverage=100%% live_branch_protection=%s\n",
		cohort["repo"], cohort["workflow"], len(eventIDs), len(incRows), len(cohort["required_gates"].([]any)), ev["live_branch_protection"])
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
