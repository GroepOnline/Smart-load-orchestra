package ci03

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

type fixtureEvent struct {
	EventID    string
	EventType  string
	Injection  string
	Outcome    string
	DurationMS int64
	CacheState string
}

type fixtureGateSpec struct {
	Job           string
	Gate          string
	DurationScale int64
}

type fixtureCohort struct {
	Repo               string
	Workflow           string
	RequiredEventTypes []string
	RequiredInjections []string
	Gates              []fixtureGateSpec
}

var fixtureEvents = []fixtureEvent{
	{"pr-success-1", "pull_request", "none", "success", 410_000, "hit"},
	{"pr-error-1", "pull_request", "error", "failure", 290_000, "hit"},
	{"pr-timeout-1", "pull_request", "timeout", "timed_out", 600_000, "hit"},
	{"pr-cachemiss-1", "pull_request", "cachemiss", "success", 520_000, "miss"},
	{"pr-tamper-1", "pull_request", "tamper", "failure", 315_000, "hit"},
	{"main-success-1", "push", "none", "success", 430_000, "hit"},
	{"mg-error-1", "merge_group", "error", "failure", 350_000, "hit"},
	{"pr-cancel-1", "pull_request", "cancel", "cancelled", 90_000, "hit"},
	{"pr-supersede-1", "pull_request", "supersede", "cancelled", 75_000, "hit"},
	{"mg-timeout-1", "merge_group", "timeout", "timed_out", 600_000, "hit"},
}

// GenerateShadowFixtures validates or writes the deterministic CI-03 shadow fixture corpus.
func GenerateShadowFixtures(repoRoot string, write bool, stdout, stderr io.Writer) int {
	if repoRoot == "" {
		repoRoot = "."
	}
	fixtureDir := filepath.Join(repoRoot, "docs", "ci03", "shadow-fixture")
	cohortPath := filepath.Join(repoRoot, "docs", "ci03", "shadow-cohort.json")

	cohort, err := loadFixtureCohort(cohortPath)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}

	files, err := generateFixtureFiles(cohort)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}

	comparisonCount := len(fixtureEvents) * len(cohort.Gates)
	if write {
		if err := os.MkdirAll(fixtureDir, 0o750); err != nil {
			_, _ = fmt.Fprintf(stderr, "mkdir %s: %v\n", fixtureDir, err)
			return 1
		}
		for name, content := range files {
			if err := os.WriteFile(filepath.Join(fixtureDir, name), content, 0o600); err != nil {
				_, _ = fmt.Fprintf(stderr, "write %s: %v\n", name, err)
				return 1
			}
		}
		_, _ = fmt.Fprintf(stdout, "ci03 shadow fixtures written: comparisons=%d\n", comparisonCount)
		return 0
	}

	problems := validateGeneratedFixtures(cohort, files)
	for _, name := range []string{"incumbent.jsonl", "orchestrator.jsonl", "orchestrator-negative.jsonl"} {
		fullPath := filepath.Join(fixtureDir, name)
		relPath := filepath.Join("docs", "ci03", "shadow-fixture", name)
		got, err := os.ReadFile(fullPath) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			problems = append(problems, fmt.Sprintf("missing fixture %s", relPath))
			continue
		}
		if !bytes.Equal(got, files[name]) {
			problems = append(problems, fmt.Sprintf("fixture %s is stale; run slo-tool generate-ci03-shadow-fixtures --write", relPath))
		}
	}
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	_, _ = fmt.Fprintf(
		stdout,
		"ci03 shadow fixtures ok: comparisons=%d injections=7 event_types=3 outcomes=4 gates=2\n",
		comparisonCount,
	)
	return 0
}

func loadFixtureCohort(path string) (fixtureCohort, error) {
	raw, err := loadJSONObject(path)
	if err != nil {
		return fixtureCohort{}, err
	}
	if sv, _ := raw["schema_version"].(string); sv != "ci03-shadow-cohort/v2" {
		return fixtureCohort{}, errors.New("shadow cohort schema_version must be ci03-shadow-cohort/v2")
	}
	repo, ok1 := raw["repo"].(string)
	wf, ok2 := raw["workflow"].(string)
	if !ok1 || !ok2 {
		return fixtureCohort{}, errors.New("shadow cohort must define repo and workflow")
	}
	evTypes, ok := nonEmptyStringList(raw["required_event_types"])
	if !ok {
		return fixtureCohort{}, errors.New("shadow cohort required_event_types must be a string list")
	}
	injs, ok := nonEmptyStringList(raw["required_injections"])
	if !ok {
		return fixtureCohort{}, errors.New("shadow cohort required_injections must be a string list")
	}

	rawGates, _ := raw["required_gates"].([]any)
	gates := make([]fixtureGateSpec, 0, len(rawGates))
	seen := make(map[gatePair]bool)
	for _, item := range rawGates {
		m, ok := item.(map[string]any)
		if !ok {
			return fixtureCohort{}, errors.New("shadow cohort required_gates must contain objects")
		}
		job, _ := m["job"].(string)
		gate, _ := m["gate"].(string)
		pair := gatePair{Job: job, Gate: gate}
		if job == "" || gate == "" || seen[pair] {
			return fixtureCohort{}, errors.New("shadow cohort required_gates must contain unique job/gate pairs")
		}
		scale, ok := jsonInt(m["fixture_duration_scale"])
		if !ok || scale <= 0 {
			return fixtureCohort{}, errors.New("shadow cohort fixture_duration_scale must be a positive integer")
		}
		seen[pair] = true
		gates = append(gates, fixtureGateSpec{Job: job, Gate: gate, DurationScale: int64(scale)})
	}
	if len(gates) == 0 {
		return fixtureCohort{}, errors.New("shadow cohort must define required gates")
	}
	return fixtureCohort{
		Repo:               repo,
		Workflow:           wf,
		RequiredEventTypes: evTypes,
		RequiredInjections: injs,
		Gates:              gates,
	}, nil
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

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func buildFixtureRecord(cohort fixtureCohort, index int, ev fixtureEvent, gate fixtureGateSpec, side string) map[string]any {
	durationMS := (ev.DurationMS * gate.DurationScale) / 100
	if side == "orchestrator" {
		durationMS = (durationMS * 105) / 100
	}
	costMicros := ((durationMS + 999) / 1000) * 1_000_000
	headSHA := sha256Hex(ev.EventID + ":head")[:40]
	var ref string
	switch ev.EventType {
	case "pull_request":
		ref = fmt.Sprintf("refs/pull/%d/merge", index)
	case "push":
		ref = "refs/heads/main"
	default:
		ref = fmt.Sprintf("refs/heads/gh-readonly-queue/main/pr-%d-%s", index, headSHA)
	}
	rec := map[string]any{
		"event_id":    ev.EventID,
		"repo":        cohort.Repo,
		"ref":         ref,
		"head_sha":    headSHA,
		"workflow":    cohort.Workflow,
		"job":         gate.Job,
		"gate":        gate.Gate,
		"event_type":  ev.EventType,
		"injection":   ev.Injection,
		"outcome":     ev.Outcome,
		"duration_ms": durationMS,
		"cost_micros": costMicros,
		"cost_model":  "runner_budget_seconds_microunits_v1",
		"cache_state": ev.CacheState,
		"stability":   "stable",
		"artifact_hashes": map[string]string{
			"backend-build": "sha256:" + sha256Hex(fmt.Sprintf("%s:%s:backend-build", ev.EventID, gate.Gate)),
			"web-build":     "sha256:" + sha256Hex(fmt.Sprintf("%s:%s:web-build", ev.EventID, gate.Gate)),
		},
		"log_complete": true,
	}
	if side == "orchestrator" {
		rec["outcome_class"] = outcomeClass(ev.Outcome, ev.Injection)
	}
	return rec
}

func positiveRecords(cohort fixtureCohort, side string) []map[string]any {
	out := make([]map[string]any, 0, len(fixtureEvents)*len(cohort.Gates))
	for i, ev := range fixtureEvents {
		for _, g := range cohort.Gates {
			out = append(out, buildFixtureRecord(cohort, i+1, ev, g, side))
		}
	}
	return out
}

func negativeRecords(cohort fixtureCohort) []map[string]any {
	neg := positiveRecords(cohort, "orchestrator")
	find := func(eventID, gate string) map[string]any {
		for _, item := range neg {
			if item["event_id"] == eventID && item["gate"] == gate {
				return item
			}
		}
		return nil
	}
	if fg := find("pr-error-1", "test-build"); fg != nil {
		fg["outcome"] = "success"
		fg["outcome_class"] = "passed"
	}
	if tr := find("pr-tamper-1", "migration-postgres-18"); tr != nil {
		orig := tr["artifact_hashes"].(map[string]string)
		tr["artifact_hashes"] = map[string]string{
			"backend-build": orig["backend-build"],
			"web-build":     "sha256:" + string(bytes.Repeat([]byte("0"), 64)),
		}
	}
	if cm := find("pr-cachemiss-1", "test-build"); cm != nil {
		cm["duration_ms"] = cm["duration_ms"].(int64) * 2
		cm["cost_micros"] = cm["cost_micros"].(int64) * 2
	}
	if row := find("mg-timeout-1", "migration-postgres-18"); row != nil {
		row["log_complete"] = false
	}
	if row := find("pr-cancel-1", "migration-postgres-18"); row != nil {
		row["stability"] = "flaky"
	}
	if row := find("main-success-1", "test-build"); row != nil {
		row["stability"] = "unknown"
	}
	return neg
}

func encodeJSONL(records []map[string]any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func generateFixtureFiles(cohort fixtureCohort) (map[string][]byte, error) {
	inc, err := encodeJSONL(positiveRecords(cohort, "incumbent"))
	if err != nil {
		return nil, err
	}
	orch, err := encodeJSONL(positiveRecords(cohort, "orchestrator"))
	if err != nil {
		return nil, err
	}
	neg, err := encodeJSONL(negativeRecords(cohort))
	if err != nil {
		return nil, err
	}
	return map[string][]byte{
		"incumbent.jsonl":             inc,
		"orchestrator.jsonl":          orch,
		"orchestrator-negative.jsonl": neg,
	}, nil
}

func validateGeneratedFixtures(cohort fixtureCohort, files map[string][]byte) []string {
	var problems []string
	expectedCount := len(fixtureEvents) * len(cohort.Gates)
	if expectedCount < 20 {
		problems = append(problems, "fixture source must define at least 20 gate comparisons")
	}
	inc := parseJSONLBytes(files["incumbent.jsonl"])
	orch := parseJSONLBytes(files["orchestrator.jsonl"])
	if len(inc) != expectedCount || len(orch) != expectedCount {
		problems = append(problems, "positive fixture corpus must contain every generated gate comparison per side")
	}
	if !equalFixtureKeys(inc, orch) {
		problems = append(problems, "incumbent and orchestrator positive fixtures do not cover identical inputs")
	}
	problems = append(problems, validateFixtureCoverageSets(cohort, inc, orch)...)
	return problems
}

func parseJSONLBytes(raw []byte) []map[string]any {
	var out []map[string]any
	for line := range bytes.SplitSeq(bytes.TrimSpace(raw), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		var obj map[string]any
		if err := dec.Decode(&obj); err == nil {
			out = append(out, obj)
		}
	}
	return out
}

func equalFixtureKeys(inc, orch []map[string]any) bool {
	keys := func(rows []map[string]any) []string {
		out := make([]string, 0, len(rows))
		for _, r := range rows {
			out = append(out, fmt.Sprintf("%s|%s|%s|%s|%s|%s|%s|%s|%s",
				r["event_id"], r["repo"], r["ref"], r["head_sha"], r["workflow"],
				r["job"], r["gate"], r["event_type"], r["injection"]))
		}
		slices.Sort(out)
		return out
	}
	a, b := keys(inc), keys(orch)
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func validateFixtureCoverageSets(cohort fixtureCohort, inc, orch []map[string]any) []string {
	var problems []string
	evTypes, injs, outcomes, classes := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, r := range inc {
		evTypes[strVal(r["event_type"])] = true
		injs[strVal(r["injection"])] = true
		outcomes[strVal(r["outcome"])] = true
	}
	for _, r := range orch {
		classes[strVal(r["outcome_class"])] = true
		if strVal(r["outcome_class"]) != outcomeClass(strVal(r["outcome"]), strVal(r["injection"])) {
			problems = append(problems, "orchestrator outcome_class mapping is inconsistent")
			break
		}
	}
	for _, req := range cohort.RequiredEventTypes {
		if !evTypes[req] {
			problems = append(problems, "missing event type "+req)
		}
	}
	for _, req := range cohort.RequiredInjections {
		if !injs[req] {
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
