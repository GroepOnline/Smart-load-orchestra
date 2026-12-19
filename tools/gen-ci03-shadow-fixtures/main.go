package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type cohortManifest struct {
	SchemaVersion      string         `json:"schema_version"`
	Repo               string         `json:"repo"`
	Workflow           string         `json:"workflow"`
	RequiredEventTypes []string       `json:"required_event_types"`
	RequiredInjections []string       `json:"required_injections"`
	RequiredGates      []requiredGate `json:"required_gates"`
}

type requiredGate struct {
	Job                  string `json:"job"`
	Gate                 string `json:"gate"`
	FixtureDurationScale int    `json:"fixture_duration_scale"`
}

type eventSpec struct {
	id         string
	eventType  string
	injection  string
	outcome    string
	durationMS int
	cacheState string
}

var events = []eventSpec{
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

func loadCohort(path string) (cohortManifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return cohortManifest{}, err
	}
	var c cohortManifest
	if err := json.Unmarshal(raw, &c); err != nil {
		return cohortManifest{}, err
	}
	if c.SchemaVersion != "ci03-shadow-cohort/v2" {
		return cohortManifest{}, fmt.Errorf("shadow cohort schema_version must be ci03-shadow-cohort/v2")
	}
	if c.Repo == "" || c.Workflow == "" {
		return cohortManifest{}, fmt.Errorf("shadow cohort must define repo and workflow")
	}
	if len(c.RequiredGates) == 0 {
		return cohortManifest{}, fmt.Errorf("shadow cohort must define required gates")
	}
	seen := make(map[string]bool)
	for _, g := range c.RequiredGates {
		key := g.Job + "\x00" + g.Gate
		if g.Job == "" || g.Gate == "" || seen[key] {
			return cohortManifest{}, fmt.Errorf("shadow cohort required_gates must contain unique job/gate pairs")
		}
		if g.FixtureDurationScale <= 0 {
			return cohortManifest{}, fmt.Errorf("shadow cohort fixture_duration_scale must be a positive integer")
		}
		seen[key] = true
	}
	if err := validateCohortCoverage(c); err != nil {
		return cohortManifest{}, err
	}
	return c, nil
}

func validateCohortCoverage(c cohortManifest) error {
	supportedEventTypes := make(map[string]bool, len(events))
	supportedInjections := make(map[string]bool, len(events))
	for _, ev := range events {
		supportedEventTypes[ev.eventType] = true
		supportedInjections[ev.injection] = true
	}
	for _, et := range c.RequiredEventTypes {
		if !supportedEventTypes[et] {
			return fmt.Errorf("shadow cohort required_event_types contains unsupported event type %q", et)
		}
	}
	for _, inj := range c.RequiredInjections {
		if !supportedInjections[inj] {
			return fmt.Errorf("shadow cohort required_injections contains unsupported injection %q", inj)
		}
	}
	return nil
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

func buildRecord(cohort cohortManifest, index int, ev eventSpec, g requiredGate, side string) map[string]any {
	durationMS := ev.durationMS * g.FixtureDurationScale / 100
	if side == "orchestrator" {
		durationMS = durationMS * 105 / 100
	}
	costMicros := ((durationMS + 999) / 1000) * 1000000
	headSHA := sha256Hex(ev.id + ":head")[:40]
	var ref string
	switch ev.eventType {
	case "pull_request":
		ref = fmt.Sprintf("refs/pull/%d/merge", index)
	case "push":
		ref = "refs/heads/main"
	default:
		ref = fmt.Sprintf("refs/heads/gh-readonly-queue/main/pr-%d-%s", index, headSHA)
	}
	rec := map[string]any{
		"event_id":    ev.id,
		"repo":        cohort.Repo,
		"ref":         ref,
		"head_sha":    headSHA,
		"workflow":    cohort.Workflow,
		"job":         g.Job,
		"gate":        g.Gate,
		"event_type":  ev.eventType,
		"injection":   ev.injection,
		"outcome":     ev.outcome,
		"duration_ms": durationMS,
		"cost_micros": costMicros,
		"cost_model":  "runner_budget_seconds_microunits_v1",
		"cache_state": ev.cacheState,
		"stability":   "stable",
		"artifact_hashes": map[string]string{
			"backend-build": "sha256:" + sha256Hex(fmt.Sprintf("%s:%s:backend-build", ev.id, g.Gate)),
			"web-build":     "sha256:" + sha256Hex(fmt.Sprintf("%s:%s:web-build", ev.id, g.Gate)),
		},
		"log_complete": true,
	}
	if side == "orchestrator" {
		rec["outcome_class"] = outcomeClass(ev.outcome, ev.injection)
	}
	return rec
}

func positiveRecords(cohort cohortManifest, side string) []map[string]any {
	out := make([]map[string]any, 0, len(events)*len(cohort.RequiredGates))
	for i, ev := range events {
		for _, g := range cohort.RequiredGates {
			out = append(out, buildRecord(cohort, i+1, ev, g, side))
		}
	}
	return out
}

func negativeRecords(cohort cohortManifest) []map[string]any {
	neg := positiveRecords(cohort, "orchestrator")
	findRow := func(eventID, gate string) map[string]any {
		for _, item := range neg {
			if item["event_id"] == eventID && item["gate"] == gate {
				return item
			}
		}
		return nil
	}
	if r := findRow("pr-error-1", "test-build"); r != nil {
		r["outcome"] = "success"
		r["outcome_class"] = "passed"
	}
	if r := findRow("pr-tamper-1", "migration-postgres-18"); r != nil {
		hashes := r["artifact_hashes"].(map[string]string)
		hashes["web-build"] = "sha256:" + strings.Repeat("0", 64)
	}
	if r := findRow("pr-cachemiss-1", "test-build"); r != nil {
		r["duration_ms"] = r["duration_ms"].(int) * 2
		r["cost_micros"] = r["cost_micros"].(int) * 2
	}
	if r := findRow("mg-timeout-1", "migration-postgres-18"); r != nil {
		r["log_complete"] = false
	}
	if r := findRow("pr-cancel-1", "migration-postgres-18"); r != nil {
		r["stability"] = "flaky"
	}
	if r := findRow("main-success-1", "test-build"); r != nil {
		r["stability"] = "unknown"
	}
	return neg
}

func marshalJSONL(records []map[string]any) ([]byte, error) {
	var buf bytes.Buffer
	for _, rec := range records {
		line, err := json.Marshal(rec)
		if err != nil {
			return nil, err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

func generateFiles(cohort cohortManifest) (map[string][]byte, error) {
	inc, err := marshalJSONL(positiveRecords(cohort, "incumbent"))
	if err != nil {
		return nil, err
	}
	orch, err := marshalJSONL(positiveRecords(cohort, "orchestrator"))
	if err != nil {
		return nil, err
	}
	neg, err := marshalJSONL(negativeRecords(cohort))
	if err != nil {
		return nil, err
	}
	return map[string][]byte{
		"incumbent.jsonl":             inc,
		"orchestrator.jsonl":          orch,
		"orchestrator-negative.jsonl": neg,
	}, nil
}

func run(args []string, root string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("gen-ci03-shadow-fixtures", flag.ContinueOnError)
	fs.SetOutput(stderr)
	writeFlag := fs.Bool("write", false, "rewrite the deterministic fixture files")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	fixtureDir := filepath.Join(root, "docs", "ci03", "shadow-fixture")
	cohort, err := loadCohort(filepath.Join(root, "docs", "ci03", "shadow-cohort.json"))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	files, err := generateFiles(cohort)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	comparisons := len(events) * len(cohort.RequiredGates)
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	if *writeFlag {
		if err := os.MkdirAll(fixtureDir, 0o755); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		for _, name := range names {
			if err := os.WriteFile(filepath.Join(fixtureDir, name), files[name], 0o644); err != nil {
				_, _ = fmt.Fprintln(stderr, err)
				return 1
			}
		}
		_, _ = fmt.Fprintf(stdout, "ci03 shadow fixtures written: comparisons=%d\n", comparisons)
		return 0
	}

	problems := checkFixtures(fixtureDir, files, names)
	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintln(stderr, p)
		}
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "ci03 shadow fixtures ok: comparisons=%d injections=7 event_types=3 outcomes=4 gates=%d\n", comparisons, len(cohort.RequiredGates))
	return 0
}

func checkFixtures(fixtureDir string, files map[string][]byte, names []string) []string {
	var problems []string
	for _, name := range names {
		full := filepath.Join(fixtureDir, name)
		actual, err := os.ReadFile(full)
		if err != nil {
			problems = append(problems, fmt.Sprintf("missing fixture docs/ci03/shadow-fixture/%s", name))
			continue
		}
		if !bytes.Equal(actual, files[name]) {
			problems = append(problems, fmt.Sprintf("fixture docs/ci03/shadow-fixture/%s is stale; run go run ./tools/gen-ci03-shadow-fixtures --write", name))
		}
	}
	if entries, err := os.ReadDir(fixtureDir); err == nil {
		for _, entry := range entries {
			if _, expected := files[entry.Name()]; !expected {
				problems = append(problems, fmt.Sprintf("unexpected fixture entry docs/ci03/shadow-fixture/%s", entry.Name()))
			}
		}
	}
	return problems
}

func main() {
	os.Exit(run(os.Args[1:], ".", os.Stdout, os.Stderr))
}
