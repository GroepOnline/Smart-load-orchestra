package parity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/evidencepublish"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

func projectCompletionCandidate(ctx context.Context, control evidencepublish.ControlPlane, cohort parityCohort, gates map[string]string, event domain.Event) (*parityProjectionCandidate, string, error) {
	ev, decodeErr := evidencepublish.DecodeCompletionEvidence(event)
	jobID := ev.JobID
	if decodeErr != nil {
		jobID = completionEvidenceJobID(event)
		if jobID == "" {
			return nil, "completion_evidence_invalid", nil
		}
	}
	job, err := control.GetJob(ctx, jobID)
	if err != nil {
		return nil, "", fmt.Errorf("load canonical job evidence: %w", err)
	}
	gate, inCohort, gateMapped := cohortGateForJob(job, cohort, gates)
	if decodeErr != nil {
		if inCohort && gateMapped {
			return nil, "", fmt.Errorf("cohort completion evidence for job %s is invalid: %w", jobID, decodeErr)
		}
		return nil, "completion_evidence_invalid", nil
	}
	if !inCohort {
		return nil, "outside_cohort", nil
	}
	if !gateMapped {
		return nil, "gate_mapping_missing", nil
	}
	if err := evidencepublish.ValidateJobEvidence(ev, job); err != nil {
		return nil, "", fmt.Errorf("cohort canonical job evidence for job %s is invalid: %w", jobID, err)
	}
	impact := job.Impact
	eventID, ref, reason := directParityIdentity(impact)
	if reason != "" {
		return nil, reason, nil
	}
	outcome, err := parityProjectionOutcome(ev.OutcomeClass)
	if err != nil {
		return nil, "outcome_mapping_invalid", nil //nolint:nilerr // invalid outcome class reported as structured skip reason
	}
	if ev.MeasuredUsage > math.MaxInt64/1000000 {
		return nil, "cost_evidence_overflow", nil
	}
	duration := ev.MeasuredDurationMS
	cost := ev.MeasuredUsage * 1000000
	logComplete := ev.LogComplete
	return &parityProjectionCandidate{
		record: parityRecord{
			EventID:        eventID,
			Repo:           impact.Repo,
			Ref:            ref,
			HeadSHA:        impact.HeadSHA,
			Workflow:       impact.SourceEvent.WorkflowPath,
			Job:            impact.SourceEvent.WorkflowJobID,
			Gate:           gate,
			EventType:      impact.SourceEvent.EventType,
			Injection:      "none",
			Outcome:        outcome,
			OutcomeClass:   ev.OutcomeClass,
			DurationMS:     &duration,
			CostMicros:     &cost,
			CostModel:      parityProjectionCostModel,
			CacheState:     "disabled",
			Stability:      "unknown",
			ArtifactHashes: map[string]string{},
			ArtifactMode:   parityArtifactModeLogsOnly,
			LogComplete:    &logComplete,
		},
		createdAt:    event.CreatedAt,
		canonicalID:  event.ID,
		attemptID:    ev.AttemptID,
		jobID:        ev.JobID,
		outcomeClass: ev.OutcomeClass,
	}, "", nil
}

func candidateAfter(candidate, current parityProjectionCandidate) bool {
	if !candidate.createdAt.Equal(current.createdAt) {
		return candidate.createdAt.After(current.createdAt)
	}
	if candidate.canonicalID != current.canonicalID {
		return candidate.canonicalID > current.canonicalID
	}
	if candidate.jobID != current.jobID {
		return candidate.jobID > current.jobID
	}
	return candidate.attemptID > current.attemptID
}

func substantiveParityOutcome(outcome domain.OutcomeClass) (string, bool) {
	switch outcome {
	case domain.OutcomeClassPassed:
		return "success", true
	case domain.OutcomeClassFailed, domain.OutcomeClassInfraError, domain.OutcomeClassMissingEvidence:
		return "failure", true
	case domain.OutcomeClassTimedOut:
		return "timed_out", true
	default:
		return "", false
	}
}

func classifyParityStability(candidates []parityProjectionCandidate, minimumRuns int) string {
	outcomes := map[string]bool{}
	substantive := 0
	for _, candidate := range candidates {
		outcome, ok := substantiveParityOutcome(candidate.outcomeClass)
		if !ok {
			continue
		}
		substantive++
		outcomes[outcome] = true
	}
	if len(outcomes) > 1 {
		return "flaky"
	}
	if substantive >= minimumRuns {
		return "stable"
	}
	return "unknown"
}

func completionEvidenceAttemptID(event domain.Event) string {
	value, ok := event.Data["attempt_id"].(string)
	if !ok || domain.ValidateEntityID(domain.KindAttempt, value) != nil {
		return ""
	}
	return value
}

func inParityMeasurementWindow(createdAt, start, end time.Time) bool {
	return !createdAt.Before(start) && createdAt.Before(end)
}

func collectParityCandidateGroups(ctx context.Context, source evidencepublish.EventSource, control evidencepublish.ControlPlane, cohort parityCohort, opts parityProjectionOptions, report *parityProjectionReport) (map[parityKey][]parityProjectionCandidate, error) {
	events, err := evidencepublish.ListCompleteEventHistoryFiltered(ctx, source, evidencepublish.CompletionEventType, evidencepublish.DefaultEventPageLimit, opts.maxEvents)
	if err != nil {
		return nil, err
	}
	report.ScannedEvents = len(events)
	seenCanonicalEvents := map[string]bool{}
	seenAttempts := map[string]bool{}
	groups := map[parityKey][]parityProjectionCandidate{}
	gates := parityCohortGates(cohort)
	for _, event := range events {
		if seenCanonicalEvents[event.ID] {
			return nil, fmt.Errorf("telemetry event %s is duplicated", event.ID)
		}
		seenCanonicalEvents[event.ID] = true
		if !inParityMeasurementWindow(event.CreatedAt, opts.windowStart, opts.windowEnd) {
			report.OutsideWindowEvents++
			continue
		}
		if event.Type != "attempt.completed" {
			report.IgnoredEvents++
			continue
		}
		report.CompletionEvents++
		if attemptID := completionEvidenceAttemptID(event); attemptID != "" {
			if seenAttempts[attemptID] {
				return nil, fmt.Errorf("attempt %s has duplicate terminal completion events", attemptID)
			}
			seenAttempts[attemptID] = true
		}
		candidate, reason, err := projectCompletionCandidate(ctx, control, cohort, gates, event)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			skipProjectionCandidate(report, reason)
			continue
		}
		key := candidate.record.key()
		groups[key] = append(groups[key], *candidate)
	}
	return groups, nil
}

func selectParityRecords(groups map[parityKey][]parityProjectionCandidate, cohort parityCohort, opts parityProjectionOptions, report *parityProjectionReport) ([]parityRecord, error) {
	if len(groups) == 0 {
		return nil, errors.New("complete telemetry history contains no projectable cohort records")
	}
	keys := make([]parityKey, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b parityKey) int { return strings.Compare(a.sortString(), b.sortString()) })
	records := make([]parityRecord, 0, len(keys))
	for _, key := range keys {
		candidates := groups[key]
		chosen := candidates[0]
		for _, candidate := range candidates[1:] {
			if candidateAfter(candidate, chosen) {
				chosen = candidate
			}
		}
		record := chosen.record
		record.Stability = classifyParityStability(candidates, opts.stabilityMinRuns)
		if record.Stability != "unknown" {
			report.StabilityClassified++
		}
		if err := validateParityRecord(record); err != nil {
			return nil, fmt.Errorf("projected parity record for %s is invalid: %w", key.EventID, err)
		}
		records = append(records, record)
	}
	report.ProjectedRecords = len(records)
	if err := validateProjectedCohortCoverage(records, cohort); err != nil {
		return nil, err
	}
	return records, nil
}

func projectParityEventBatch(ctx context.Context, source evidencepublish.EventSource, control evidencepublish.ControlPlane, cohort parityCohort, opts parityProjectionOptions, report *parityProjectionReport) ([]parityRecord, error) {
	groups, err := collectParityCandidateGroups(ctx, source, control, cohort, opts, report)
	if err != nil {
		return nil, err
	}
	return selectParityRecords(groups, cohort, opts, report)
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

func syncParityOutputDir(dir string) error {
	handle, err := os.Open(dir) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return err
	}
	syncErr := handle.Sync()
	closeErr := handle.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func writeParityJSONL(path string, records []parityRecord) error {
	if len(records) == 0 {
		return errors.New("refusing to write empty parity JSONL evidence")
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".parity-orchestrator-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	encoder := json.NewEncoder(tmp)
	for _, record := range records {
		if err := encoder.Encode(record); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Link(tmpName, path); err != nil {
		return fmt.Errorf("install parity JSONL without replacing existing evidence: %w", err)
	}
	if err := syncParityOutputDir(dir); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("persist parity JSONL directory entry: %w", err)
	}
	return nil
}

func CmdProjectParityEvidence(args []string, stdout, stderr io.Writer) int {
	opts, code := parseProjectParityEvidenceOptions(args, stderr)
	if code >= 0 {
		return code
	}
	cohort, err := loadParityCohort(opts.cohortPath)
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: %v\n", err)
		return 1
	}
	tokens, err := control.BridgeTokenSource()
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: auth token source: %v\n", err)
		return 1
	}
	controlClient, err := evidencepublish.NewAPIClientWithTokenSource(opts.controlURL, tokens, control.Version(), opts.httpTimeout)
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: control client: %v\n", err)
		return 1
	}
	telemetry, err := evidencepublish.NewAPIClientWithTokenSource(opts.telemetryURL, tokens, control.Version(), opts.httpTimeout)
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: telemetry client: %v\n", err)
		return 1
	}
	report := newParityProjectionReport(opts)
	records, err := projectParityEventBatch(context.Background(), telemetry, controlClient, cohort, opts, &report)
	if err == nil {
		err = writeParityJSONL(opts.outputPath, records)
	}
	if report.ProjectedRecords != 0 || report.ScannedEvents != 0 {
		raw, marshalErr := json.Marshal(report)
		if marshalErr == nil {
			_, _ = stdout.Write(append(raw, '\n'))
		}
	}
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: %v\n", err)
		return 1
	}
	return 0
}
