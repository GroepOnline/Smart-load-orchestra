package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	parityKind                         = "chef.bridge.parity_report"
	paritySchemaVersion                = "1.4"
	parityCostModelRunnerBudgetV1      = "runner_budget_seconds_microunits_v1"
	parityArtifactModeLogsOnly         = "logs-only"
	parityArtifactModeContractRequired = "artifact-contract-required"
)

var (
	artifactHashRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	headSHARe      = regexp.MustCompile(`^[0-9a-f]{40}$`)
	repoRe         = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+$`)
)

type parityLimits struct {
	MaxDurationIncreasePercent int64 `json:"max_duration_increase_percent"`
	MaxCostIncreasePercent     int64 `json:"max_cost_increase_percent"`
}

type parityKey struct {
	EventID   string `json:"event_id"`
	Repo      string `json:"repo"`
	Ref       string `json:"ref"`
	HeadSHA   string `json:"head_sha"`
	Workflow  string `json:"workflow"`
	Job       string `json:"job"`
	Gate      string `json:"gate"`
	EventType string `json:"event_type"`
	Injection string `json:"injection"`
}

type parityRecord struct {
	EventID        string              `json:"event_id"`
	Repo           string              `json:"repo"`
	Ref            string              `json:"ref"`
	HeadSHA        string              `json:"head_sha"`
	Workflow       string              `json:"workflow"`
	Job            string              `json:"job"`
	Gate           string              `json:"gate"`
	EventType      string              `json:"event_type"`
	Injection      string              `json:"injection"`
	Outcome        string              `json:"outcome"`
	OutcomeClass   domain.OutcomeClass `json:"outcome_class,omitempty"`
	DurationMS     *int64              `json:"duration_ms"`
	CostMicros     *int64              `json:"cost_micros"`
	CostModel      string              `json:"cost_model"`
	CacheState     string              `json:"cache_state"`
	Stability      string              `json:"stability"`
	ArtifactHashes map[string]string   `json:"artifact_hashes"`
	ArtifactMode   string              `json:"artifact_mode,omitempty"`
	LogComplete    *bool               `json:"log_complete"`
}

func (r parityRecord) key() parityKey {
	return parityKey{
		EventID:   r.EventID,
		Repo:      r.Repo,
		Ref:       r.Ref,
		HeadSHA:   r.HeadSHA,
		Workflow:  r.Workflow,
		Job:       r.Job,
		Gate:      r.Gate,
		EventType: r.EventType,
		Injection: r.Injection,
	}
}

func (k parityKey) sortString() string {
	return strings.Join([]string{k.EventID, k.Repo, k.Ref, k.HeadSHA, k.Workflow, k.Job, k.Gate, k.EventType, k.Injection}, "\x1f")
}

type parityEntry struct {
	Key                      parityKey `json:"key"`
	CostModel                string    `json:"cost_model,omitempty"`
	IncumbentOutcome         string    `json:"incumbent_outcome,omitempty"`
	OrchestratorOutcome      string    `json:"orchestrator_outcome,omitempty"`
	OrchestratorOutcomeClass string    `json:"orchestrator_outcome_class,omitempty"`
	DurationDeltaMS          int64     `json:"duration_delta_ms,omitempty"`
	CostDeltaMicros          int64     `json:"cost_delta_micros,omitempty"`
	Status                   string    `json:"status"`
	Issues                   []string  `json:"issues"`
}

type parityTotals struct {
	IncumbentRecords      int `json:"incumbent_records"`
	OrchestratorRecords   int `json:"orchestrator_records"`
	Compared              int `json:"compared"`
	Matches               int `json:"matches"`
	Failures              int `json:"failures"`
	Uncomparable          int `json:"uncomparable"`
	FalseGreen            int `json:"false_green"`
	FlakyIncumbent        int `json:"flaky_incumbent"`
	FlakyOrchestrator     int `json:"flaky_orchestrator"`
	FlakyBoth             int `json:"flaky_both"`
	StabilityUnclassified int `json:"stability_unclassified"`
}

type parityReport struct {
	Kind                string        `json:"kind"`
	SchemaVersion       string        `json:"schema_version"`
	OrchestratorRelease string        `json:"orchestrator_release"`
	Limits              parityLimits  `json:"limits"`
	Totals              parityTotals  `json:"totals"`
	ZeroFalseGreen      bool          `json:"zero_false_green"`
	GoNoGo              string        `json:"go_no_go"`
	Entries             []parityEntry `json:"entries"`
}

// parityJSONFrame tracks one open JSON object or array while scanning.
type parityJSONFrame struct {
	isObj     bool
	expectKey bool
	keys      map[string]struct{}
}

// rejectDuplicateObjectKeys rejects JSON objects with a repeated key, which
// encoding/json would silently collapse with last-write-wins semantics.
func rejectDuplicateObjectKeys(raw []byte) error {
	stack := []parityJSONFrame{}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	for {
		tok, err := decoder.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case json.Delim:
			switch t {
			case '{':
				stack = append(stack, parityJSONFrame{isObj: true, expectKey: true, keys: map[string]struct{}{}})
			case '[':
				stack = append(stack, parityJSONFrame{})
			case '}', ']':
				if len(stack) == 0 {
					return fmt.Errorf("unbalanced delimiter %q", string(t))
				}
				stack = stack[:len(stack)-1]
				markValueComplete(stack)
			}
		default:
			if err := markValue(stack, t); err != nil {
				return err
			}
		}
	}
}

func markValueComplete(stack []parityJSONFrame) {
	if len(stack) == 0 {
		return
	}
	top := &stack[len(stack)-1]
	if top.isObj {
		top.expectKey = true
	}
}

func markValue(stack []parityJSONFrame, value any) error {
	if len(stack) == 0 {
		return nil
	}
	top := &stack[len(stack)-1]
	if !top.isObj {
		// A scalar element of an array changes nothing.
		return nil
	}
	if top.expectKey {
		key, ok := value.(string)
		if !ok {
			return fmt.Errorf("object key must be a string")
		}
		if _, duplicate := top.keys[key]; duplicate {
			return fmt.Errorf("duplicate object key %q", key)
		}
		top.keys[key] = struct{}{}
		top.expectKey = false
		return nil
	}
	top.expectKey = true
	return nil
}

func loadParityJSONL(path string) (map[parityKey]parityRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	records := make(map[parityKey]parityRecord)
	reader := bufio.NewReader(file)
	lineNumber := 0
	for {
		rawLine, readErr := reader.ReadBytes('\n')
		if len(rawLine) > 0 {
			lineNumber++
			line := bytes.TrimSpace(rawLine)
			if len(line) == 0 {
				return nil, fmt.Errorf("%s:%d: blank JSONL line", path, lineNumber)
			}
			if err := rejectDuplicateObjectKeys(line); err != nil {
				return nil, fmt.Errorf("%s:%d: %w", path, lineNumber, err)
			}
			var record parityRecord
			decoder := json.NewDecoder(bytes.NewReader(line))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&record); err != nil {
				return nil, fmt.Errorf("%s:%d: decode parity record: %w", path, lineNumber, err)
			}
			var trailing json.RawMessage
			if err := decoder.Decode(&trailing); err != io.EOF {
				return nil, fmt.Errorf("%s:%d: trailing data after parity record", path, lineNumber)
			}
			if err := validateParityRecord(record); err != nil {
				return nil, fmt.Errorf("%s:%d: %w", path, lineNumber, err)
			}
			key := record.key()
			if _, duplicate := records[key]; duplicate {
				return nil, fmt.Errorf("%s:%d: duplicate parity key %q", path, lineNumber, key.EventID)
			}
			records[key] = record
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, fmt.Errorf("read %s: %w", path, readErr)
		}
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("%s: no parity records", path)
	}
	return records, nil
}

func cmdParityReport(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("parity-report", stderr)
	incumbentPath := fs.String("incumbent", "", "path to incumbent JSONL results (required)")
	orchestratorPath := fs.String("orchestrator", "", "path to orchestrator JSONL results (required)")
	durationLimit := fs.Int64("max-duration-increase-percent", -1, "maximum allowed orchestrator duration increase percent (required)")
	costLimit := fs.Int64("max-cost-increase-percent", -1, "maximum allowed orchestrator cost increase percent (required)")
	orchestratorRelease := fs.String("orchestrator-release", "", "exact orchestrator release or build identifier (required)")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge parity-report: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *incumbentPath == "" || *orchestratorPath == "" {
		warn(stderr, "chef-bridge parity-report: --incumbent and --orchestrator are required\n")
		return 1
	}
	if *durationLimit < 0 || *costLimit < 0 {
		warn(stderr, "chef-bridge parity-report: increase limits must be >= 0\n")
		return 1
	}
	if strings.TrimSpace(*orchestratorRelease) == "" {
		warn(stderr, "chef-bridge parity-report: --orchestrator-release is required\n")
		return 1
	}
	incumbent, err := loadParityJSONL(*incumbentPath)
	if err != nil {
		warn(stderr, "chef-bridge parity-report: incumbent: %v\n", err)
		return 1
	}
	orchestrator, err := loadParityJSONL(*orchestratorPath)
	if err != nil {
		warn(stderr, "chef-bridge parity-report: orchestrator: %v\n", err)
		return 1
	}
	if err := requireOrchestratorOutcomeClasses(orchestrator); err != nil {
		warn(stderr, "chef-bridge parity-report: orchestrator: %v\n", err)
		return 1
	}
	report := compareParity(incumbent, orchestrator, parityLimits{
		MaxDurationIncreasePercent: *durationLimit,
		MaxCostIncreasePercent:     *costLimit,
	})
	report.OrchestratorRelease = *orchestratorRelease
	if err := printJSON(stdout, report); err != nil {
		warn(stderr, "chef-bridge parity-report: %v\n", err)
		return 1
	}
	if report.GoNoGo != "go" {
		return 1
	}
	return 0
}
