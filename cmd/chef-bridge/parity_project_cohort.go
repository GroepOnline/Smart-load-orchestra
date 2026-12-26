package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type parityCohortGate struct {
	Job                  string `json:"job"`
	Gate                 string `json:"gate"`
	FixtureDurationScale int64  `json:"fixture_duration_scale"`
}

type parityCohortChecksEvidence struct {
	Type                 string `json:"type"`
	SourceRepository     string `json:"source_repository"`
	SourceSHA            string `json:"source_sha"`
	Path                 string `json:"path"`
	LiveBranchProtection string `json:"live_branch_protection"`
	VerificationEvidence string `json:"verification_evidence,omitempty"`
}

type parityCohort struct {
	SchemaVersion          string                     `json:"schema_version"`
	Repo                   string                     `json:"repo"`
	Workflow               string                     `json:"workflow"`
	WorkflowName           string                     `json:"workflow_name"`
	RunnerLabels           []string                   `json:"runner_labels"`
	MinimumEvents          int                        `json:"minimum_events"`
	MinimumComparisons     int                        `json:"minimum_comparisons"`
	RequiredEventTypes     []string                   `json:"required_event_types"`
	RequiredInjections     []string                   `json:"required_injections"`
	RequiredGates          []parityCohortGate         `json:"required_gates"`
	RequiredChecksEvidence parityCohortChecksEvidence `json:"required_checks_evidence"`
}

func loadParityCohort(path string) (parityCohort, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return parityCohort{}, fmt.Errorf("read cohort manifest: %w", err)
	}
	if err := rejectDuplicateObjectKeys(raw); err != nil {
		return parityCohort{}, fmt.Errorf("decode cohort manifest: %w", err)
	}
	var cohort parityCohort
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cohort); err != nil {
		return parityCohort{}, fmt.Errorf("decode cohort manifest: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return parityCohort{}, errors.New("cohort manifest has trailing data")
	}
	if err := validateParityCohort(cohort); err != nil {
		return parityCohort{}, err
	}
	return cohort, nil
}

func validateParityCohort(cohort parityCohort) error {
	if cohort.SchemaVersion != "ci03-shadow-cohort/v2" {
		return errors.New("cohort schema_version must be ci03-shadow-cohort/v2")
	}
	if !repoRe.MatchString(cohort.Repo) {
		return errors.New("cohort repo must use owner/name form")
	}
	if !domain.ValidImpactWorkflowPath(cohort.Workflow) {
		return errors.New("cohort workflow must be an exact .github/workflows YAML path")
	}
	if strings.TrimSpace(cohort.WorkflowName) == "" || len(cohort.RunnerLabels) == 0 || cohort.MinimumEvents < 1 || cohort.MinimumComparisons < 1 {
		return errors.New("cohort workflow_name, runner_labels, minimum_events and minimum_comparisons must be exact positive evidence")
	}
	if len(cohort.RequiredEventTypes) == 0 || len(cohort.RequiredInjections) == 0 || len(cohort.RequiredGates) == 0 {
		return errors.New("cohort required event types, injections and gates must be non-empty")
	}
	if err := validateParityCohortClassified(cohort); err != nil {
		return err
	}
	return validateParityCohortGates(cohort.RequiredGates)
}

func validateParityCohortClassified(cohort parityCohort) error {
	seenLabels := map[string]bool{}
	for _, label := range cohort.RunnerLabels {
		if label == "" || seenLabels[label] {
			return errors.New("cohort runner_labels must be non-empty unique strings")
		}
		seenLabels[label] = true
	}
	for _, eventType := range cohort.RequiredEventTypes {
		if !oneOf(eventType, "pull_request", "push", "merge_group") {
			return fmt.Errorf("cohort event_type %q is unsupported", eventType)
		}
	}
	for _, injection := range cohort.RequiredInjections {
		if !oneOf(injection, "none", "error", "timeout", "tamper", "cachemiss", "cancel", "supersede") {
			return fmt.Errorf("cohort injection %q is unsupported", injection)
		}
	}
	return validateParityCohortChecksEvidence(cohort.RequiredChecksEvidence)
}

func validateParityCohortChecksEvidence(evidence parityCohortChecksEvidence) error {
	if evidence.Type != "documented-required-checks" {
		return errors.New("cohort required checks evidence type must be documented-required-checks")
	}
	if strings.TrimSpace(evidence.SourceRepository) == "" || !headSHARe.MatchString(evidence.SourceSHA) || strings.TrimSpace(evidence.Path) == "" {
		return errors.New("cohort required checks evidence must carry exact source repository, source SHA and path")
	}
	if !oneOf(evidence.LiveBranchProtection, "not-verified", "verified") {
		return errors.New("cohort live branch protection must be not-verified or verified")
	}
	if evidence.LiveBranchProtection == "verified" && strings.TrimSpace(evidence.VerificationEvidence) == "" {
		return errors.New("verified cohort live branch protection requires verification evidence")
	}
	return nil
}

func validateParityCohortGates(requiredGates []parityCohortGate) error {
	jobs := map[string]bool{}
	pairs := map[string]bool{}
	for _, gate := range requiredGates {
		if gate.Job == "" || gate.Gate == "" {
			return errors.New("cohort required gate job and gate must be non-empty")
		}
		if gate.FixtureDurationScale < 1 {
			return errors.New("cohort fixture duration scale must be positive")
		}
		if jobs[gate.Job] {
			return fmt.Errorf("cohort job %q is ambiguous across multiple gates", gate.Job)
		}
		pair := gate.Job + "\x1f" + gate.Gate
		if pairs[pair] {
			return fmt.Errorf("cohort gate mapping %q/%q is duplicated", gate.Job, gate.Gate)
		}
		jobs[gate.Job] = true
		pairs[pair] = true
	}
	return nil
}

func parityCohortGates(cohort parityCohort) map[string]string {
	gates := make(map[string]string, len(cohort.RequiredGates))
	for _, gate := range cohort.RequiredGates {
		gates[gate.Job] = gate.Gate
	}
	return gates
}

func validateProjectedCohortCoverage(records []parityRecord, cohort parityCohort) error {
	eventIDs := map[string]bool{}
	eventTypes := map[string]bool{}
	injections := map[string]bool{}
	inputGates := map[string]map[string]bool{}
	for _, record := range records {
		eventIDs[record.EventID] = true
		eventTypes[record.EventType] = true
		injections[record.Injection] = true
		input := strings.Join([]string{record.EventID, record.Repo, record.Ref, record.HeadSHA, record.Workflow, record.EventType, record.Injection}, "\x1f")
		if inputGates[input] == nil {
			inputGates[input] = map[string]bool{}
		}
		inputGates[input][record.Job+"\x1f"+record.Gate] = true
	}
	missing := []string{}
	if len(eventIDs) < cohort.MinimumEvents {
		missing = append(missing, fmt.Sprintf("events=%d below minimum %d", len(eventIDs), cohort.MinimumEvents))
	}
	if len(records) < cohort.MinimumComparisons {
		missing = append(missing, fmt.Sprintf("comparisons=%d below minimum %d", len(records), cohort.MinimumComparisons))
	}
	for _, required := range cohort.RequiredEventTypes {
		if !eventTypes[required] {
			missing = append(missing, "event_type="+required)
		}
	}
	for _, required := range cohort.RequiredInjections {
		if !injections[required] {
			missing = append(missing, "injection="+required)
		}
	}
	requiredGates := make([]string, 0, len(cohort.RequiredGates))
	for _, required := range cohort.RequiredGates {
		requiredGates = append(requiredGates, required.Job+"\x1f"+required.Gate)
	}
	slices.Sort(requiredGates)
	inputs := make([]string, 0, len(inputGates))
	for input := range inputGates {
		inputs = append(inputs, input)
	}
	slices.Sort(inputs)
	for _, input := range inputs {
		parts := strings.SplitN(input, "\x1f", 2)
		label := parts[0]
		for _, required := range requiredGates {
			if !inputGates[input][required] {
				missing = append(missing, "input="+label+" missing_gate="+strings.ReplaceAll(required, "\x1f", "/"))
			}
		}
	}
	if len(missing) != 0 {
		return fmt.Errorf("projected records do not satisfy cohort coverage: %s", strings.Join(missing, ", "))
	}
	return nil
}
