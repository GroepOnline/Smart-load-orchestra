package ci03

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type fixtureEvent struct {
	eventID    string
	eventType  string
	injection  string
	outcome    string
	durationMS int
	cacheState string
}

type fixtureGate struct {
	job   string
	gate  string
	scale int
}

var shadowFixtureEvents = []fixtureEvent{
	{"pr-success-1", "pull_request", "none", "success", 410000, "hit"},
	{"pr-error-1", "pull_request", "error", "failure", 290000, "hit"},
	{"pr-timeout-1", "pull_request", "timeout", "timed_out", 600000, "hit"},
	{"pr-cachemiss-1", "pull_request", "cachemiss", "success", 520000, "miss"},
	{"pr-tamper-1", "pull_request", "tamper", "failure", 315000, "hit"},
	{"main-success-1", "push", "none", "success", 430000, "hit"},
	{"mg-error-1", "merge_group", "error", "failure", 350000, "hit"},
	{"pr-cancel-1", "pull_request", "cancel", "cancelled", 90000, "hit"},
	{"pr-supersede-1", "pull_request", "supersede", "cancelled", 75000, "hit"},
	{"mg-timeout-1", "merge_group", "timeout", "timed_out", 600000, "hit"},
}

type loadedCohort struct {
	repo               string
	workflow           string
	requiredEventTypes []string
	requiredInjections []string
	gates              []fixtureGate
}

func loadFixtureCohort(cohortPath string) (loadedCohort, error) {
	raw, err := os.ReadFile(cohortPath)
	if err != nil {
		return loadedCohort{}, err
	}
	var cohort map[string]any
	if err := json.Unmarshal(raw, &cohort); err != nil {
		return loadedCohort{}, err
	}
	if cohort["schema_version"] != "ci03-shadow-cohort/v2" {
		return loadedCohort{}, fmt.Errorf("shadow cohort schema_version must be ci03-shadow-cohort/v2")
	}
	repo, okR := cohort["repo"].(string)
	wf, okW := cohort["workflow"].(string)
	if !okR || !okW {
		return loadedCohort{}, fmt.Errorf("shadow cohort must define repo and workflow")
	}
	reqEvents, okE := isNonEmptyStringList(cohort["required_event_types"])
	reqInj, okI := isNonEmptyStringList(cohort["required_injections"])
	if !okE || !okI {
		return loadedCohort{}, fmt.Errorf("shadow cohort required_event_types and required_injections must be string lists")
	}
	gates, err := parseFixtureGates(cohort["required_gates"])
	if err != nil {
		return loadedCohort{}, err
	}
	return loadedCohort{
		repo:               repo,
		workflow:           wf,
		requiredEventTypes: reqEvents,
		requiredInjections: reqInj,
		gates:              gates,
	}, nil
}

func parseFixtureGates(raw any) ([]fixtureGate, error) {
	items, ok := raw.([]any)
	if !ok || len(items) == 0 {
		return nil, fmt.Errorf("shadow cohort must define required gates")
	}
	seen := make(map[gatePair]bool)
	gates := make([]fixtureGate, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("shadow cohort required_gates must contain unique job/gate pairs")
		}
		job, _ := m["job"].(string)
		gate, _ := m["gate"].(string)
		pair := gatePair{job: job, gate: gate}
		if job == "" || gate == "" || seen[pair] {
			return nil, fmt.Errorf("shadow cohort required_gates must contain unique job/gate pairs")
		}
		scale, ok := asStrictInt(m["fixture_duration_scale"])
		if !ok || scale <= 0 {
			return nil, fmt.Errorf("shadow cohort fixture_duration_scale must be a positive integer")
		}
		seen[pair] = true
		gates = append(gates, fixtureGate{job: job, gate: gate, scale: scale})
	}
	return gates, nil
}

func outcomeClass(outcome, injection string) string {
	switch outcome {
	case "success":
		return "passed"
	case "timed_out":
		return "infra_error"
	case "cancelled":
		if injection == "supersede" {
			return "superseded"
		}
		return "cancelled"
	default:
		if injection == "tamper" {
			return "missing_evidence"
		}
		return "failed"
	}
}

func sha256HexStr(input string) string {
	sum := sha256.Sum256([]byte(input))
	return hex.EncodeToString(sum[:])
}

func buildFixtureRecord(cohort loadedCohort, index int, ev fixtureEvent, g fixtureGate, side string) map[string]any {
	dur := ev.durationMS * g.scale / 100
	if side == "orchestrator" {
		dur = dur * 105 / 100
	}
	costMicros := ((dur + 999) / 1000) * 1000000
	headSHA := sha256HexStr(ev.eventID + ":head")[:40]
	var ref string
	switch ev.eventType {
	case "pull_request":
		ref = fmt.Sprintf("refs/pull/%d/merge", index)
	case "push":
		ref = "refs/heads/main"
	default:
		ref = fmt.Sprintf("refs/heads/gh-readonly-queue/main/pr-%d-%s", index, headSHA)
	}
	hashes := map[string]string{
		"backend-build": "sha256:" + sha256HexStr(fmt.Sprintf("%s:%s:backend-build", ev.eventID, g.gate)),
		"web-build":     "sha256:" + sha256HexStr(fmt.Sprintf("%s:%s:web-build", ev.eventID, g.gate)),
	}
	rec := map[string]any{
		"artifact_hashes": hashes,
		"cache_state":     ev.cacheState,
		"cost_micros":     costMicros,
		"cost_model":      "runner_budget_seconds_microunits_v1",
		"duration_ms":     dur,
		"event_id":        ev.eventID,
		"event_type":      ev.eventType,
		"gate":            g.gate,
		"head_sha":        headSHA,
		"injection":       ev.injection,
		"job":             g.job,
		"log_complete":    true,
		"outcome":         ev.outcome,
		"ref":             ref,
		"repo":            cohort.repo,
		"stability":       "stable",
		"workflow":        cohort.workflow,
	}
	if side == "orchestrator" {
		rec["outcome_class"] = outcomeClass(ev.outcome, ev.injection)
	}
	return rec
}

func positiveRecords(cohort loadedCohort, side string) []map[string]any {
	out := make([]map[string]any, 0, len(shadowFixtureEvents)*len(cohort.gates))
	for i, ev := range shadowFixtureEvents {
		for _, g := range cohort.gates {
			out = append(out, buildFixtureRecord(cohort, i+1, ev, g, side))
		}
	}
	return out
}

func negativeRecords(cohort loadedCohort) ([]map[string]any, error) {
	neg := positiveRecords(cohort, "orchestrator")
	var missing []string
	find := func(eventID, gate string) map[string]any {
		for _, item := range neg {
			if item["event_id"] == eventID && item["gate"] == gate {
				return item
			}
		}
		missing = append(missing, eventID+"/"+gate)
		return nil
	}
	if r := find("pr-error-1", "test-build"); r != nil {
		r["outcome"] = "success"
		r["outcome_class"] = "passed"
	}
	if r := find("pr-tamper-1", "migration-postgres-18"); r != nil {
		orig := r["artifact_hashes"].(map[string]string)
		tampered := map[string]string{"backend-build": orig["backend-build"], "web-build": "sha256:" + strings.Repeat("0", 64)}
		r["artifact_hashes"] = tampered
	}
	if r := find("pr-cachemiss-1", "test-build"); r != nil {
		r["duration_ms"] = r["duration_ms"].(int) * 2
		r["cost_micros"] = r["cost_micros"].(int) * 2
	}
	if r := find("mg-timeout-1", "migration-postgres-18"); r != nil {
		r["log_complete"] = false
	}
	if r := find("pr-cancel-1", "migration-postgres-18"); r != nil {
		r["stability"] = "flaky"
	}
	if r := find("main-success-1", "test-build"); r != nil {
		r["stability"] = "unknown"
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("shadow fixture cohort is missing required event/gate pairs: %s", strings.Join(missing, ", "))
	}
	return neg, nil
}

func encodeJSONL(records []map[string]any) ([]byte, error) {
	var buf bytes.Buffer
	for _, rec := range records {
		b, err := json.Marshal(rec)
		if err != nil {
			return nil, err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

// RunShadowFixtures generates or validates the deterministic CI-03 shadow parity fixtures.
func RunShadowFixtures(repoRoot string, write bool, stdout, stderr io.Writer) int {
	fixtureDir := filepath.Join(repoRoot, "docs", "ci03", "shadow-fixture")
	cohortPath := filepath.Join(repoRoot, "docs", "ci03", "shadow-cohort.json")
	cohort, err := loadFixtureCohort(cohortPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}

	incBytes, err := encodeJSONL(positiveRecords(cohort, "incumbent"))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	orchBytes, err := encodeJSONL(positiveRecords(cohort, "orchestrator"))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	negRecords, err := negativeRecords(cohort)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	negBytes, err := encodeJSONL(negRecords)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	files := map[string][]byte{
		"incumbent.jsonl":             incBytes,
		"orchestrator.jsonl":          orchBytes,
		"orchestrator-negative.jsonl": negBytes,
	}
	comparisonCount := len(shadowFixtureEvents) * len(cohort.gates)
	if write {
		if err := os.MkdirAll(fixtureDir, 0o755); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		for name, content := range files {
			if err := os.WriteFile(filepath.Join(fixtureDir, name), content, 0o644); err != nil {
				_, _ = fmt.Fprintln(stderr, err)
				return 1
			}
		}
		_, _ = fmt.Fprintf(stdout, "ci03 shadow fixtures written: comparisons=%d\n", comparisonCount)
		return 0
	}

	problems := validateGeneratedFixtures(cohort, files)
	for _, name := range []string{"incumbent.jsonl", "orchestrator.jsonl", "orchestrator-negative.jsonl"} {
		p := filepath.Join(fixtureDir, name)
		actual, err := os.ReadFile(p)
		if err != nil {
			problems = append(problems, fmt.Sprintf("missing fixture docs/ci03/shadow-fixture/%s", name))
			continue
		}
		if !bytes.Equal(actual, files[name]) {
			problems = append(problems, fmt.Sprintf("fixture docs/ci03/shadow-fixture/%s is stale; run slo-tool generate-ci03-shadow-fixtures --write", name))
		}
	}
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "ci03 shadow fixtures ok: comparisons=%d injections=7 event_types=3 outcomes=4 gates=%d\n", comparisonCount, len(cohort.gates))
	return 0
}

func validateGeneratedFixtures(cohort loadedCohort, files map[string][]byte) []string {
	var problems []string
	expectedCount := len(shadowFixtureEvents) * len(cohort.gates)
	if expectedCount < 20 {
		problems = append(problems, "fixture source must define at least 20 gate comparisons")
	}
	inc := parseJSONLBytes(files["incumbent.jsonl"])
	orch := parseJSONLBytes(files["orchestrator.jsonl"])
	if len(inc) != expectedCount || len(orch) != expectedCount {
		problems = append(problems, "positive fixture corpus must contain every generated gate comparison per side")
	}
	eventTypes, injections, outcomes, classes := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, r := range inc {
		eventTypes[fmt.Sprint(r["event_type"])] = true
		injections[fmt.Sprint(r["injection"])] = true
		outcomes[fmt.Sprint(r["outcome"])] = true
	}
	for _, r := range orch {
		classes[fmt.Sprint(r["outcome_class"])] = true
		if fmt.Sprint(r["outcome_class"]) != outcomeClass(fmt.Sprint(r["outcome"]), fmt.Sprint(r["injection"])) {
			problems = append(problems, "orchestrator outcome_class mapping is inconsistent")
			break
		}
	}
	for _, req := range cohort.requiredEventTypes {
		if !eventTypes[req] {
			problems = append(problems, "missing event type "+req)
		}
	}
	for _, req := range cohort.requiredInjections {
		if !injections[req] {
			problems = append(problems, "missing injection "+req)
		}
	}
	for _, req := range []string{"success", "failure", "timed_out", "cancelled"} {
		if !outcomes[req] {
			problems = append(problems, "missing outcome "+req)
		}
	}
	for _, req := range []string{"passed", "failed", "missing_evidence", "infra_error", "cancelled", "superseded"} {
		if !classes[req] {
			problems = append(problems, "missing orchestrator outcome class "+req)
		}
	}
	return problems
}

func parseJSONLBytes(raw []byte) []map[string]any {
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}
