package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/evidencepublish"
)

const (
	parityProjectionCostModel = parityCostModelRunnerBudgetV1
	parityProjectionEventIDV1 = "direct-src-v1"
)

type parityProjectionReport struct {
	ScannedEvents       int            `json:"scanned_events"`
	CompletionEvents    int            `json:"completion_events"`
	IgnoredEvents       int            `json:"ignored_events"`
	ProjectedRecords    int            `json:"projected_records"`
	SkippedCompletions  int            `json:"skipped_completions"`
	SkipReasons         map[string]int `json:"skip_reasons,omitempty"`
	StabilityMinRuns    int            `json:"stability_min_runs"`
	CostModel           string         `json:"cost_model"`
	HistoryScanMode     string         `json:"history_scan_mode"`
	ArtifactMode        string         `json:"artifact_mode"`
	CacheState          string         `json:"cache_state"`
	OutputPath          string         `json:"output_path"`
	WindowStart         time.Time      `json:"window_start"`
	WindowEnd           time.Time      `json:"window_end"`
	OutsideWindowEvents int            `json:"outside_window_events"`
	StabilityClassified int            `json:"stability_classified"`
}

func newParityProjectionReport(opts parityProjectionOptions) parityProjectionReport {
	return parityProjectionReport{
		SkipReasons:      map[string]int{},
		StabilityMinRuns: opts.stabilityMinRuns,
		CostModel:        parityProjectionCostModel,
		HistoryScanMode:  "paginated_non_atomic_controlled_quiet_window",
		ArtifactMode:     parityArtifactModeLogsOnly,
		CacheState:       "disabled",
		OutputPath:       opts.outputPath,
		WindowStart:      opts.windowStart,
		WindowEnd:        opts.windowEnd,
	}
}

type parityProjectionCandidate struct {
	record       parityRecord
	createdAt    time.Time
	canonicalID  string
	attemptID    string
	jobID        string
	outcomeClass domain.OutcomeClass
}

func skipProjectionCandidate(report *parityProjectionReport, reason string) {
	report.SkippedCompletions++
	report.SkipReasons[reason]++
}

func parityProjectionOutcome(outcome domain.OutcomeClass) (string, error) {
	switch outcome {
	case domain.OutcomeClassPassed:
		return "success", nil
	case domain.OutcomeClassFailed, domain.OutcomeClassInfraError, domain.OutcomeClassMissingEvidence:
		return "failure", nil
	case domain.OutcomeClassTimedOut:
		return "timed_out", nil
	case domain.OutcomeClassSkipped, domain.OutcomeClassCancelled, domain.OutcomeClassSuperseded:
		return "cancelled", nil
	default:
		return "", fmt.Errorf("outcome %q has no parity outcome", outcome)
	}
}

func directParityIdentity(impact *domain.JobImpact) (string, string, string) {
	source := impact.SourceEvent
	// The event id is a deterministic logical input identity, not the transport
	// delivery id: duplicate signed deliveries for the same exact source input
	// must converge to the same parity input while distinct heads/refs do not.
	sourceIdentity := source.Ref
	if source.EventType == "pull_request" {
		if source.PullNumber <= 0 {
			return "", "", "pull_request_merge_semantics_unproven"
		}
		sourceIdentity = fmt.Sprintf("refs/pull/%d/merge", source.PullNumber)
		if !domain.ValidPullMergeRef(sourceIdentity) || impact.FreshnessRef != sourceIdentity {
			return "", "", "pull_request_merge_semantics_unproven"
		}
	} else if source.EventType == "merge_group" {
		if !domain.ValidMergeGroupRef(sourceIdentity) || impact.FreshnessRef != sourceIdentity {
			return "", "", "merge_group_semantics_unproven"
		}
	} else if source.EventType != "push" {
		return "", "", "source_event_semantics_unproven"
	}
	eventID := strings.Join([]string{parityProjectionEventIDV1, source.EventType, impact.Repo, sourceIdentity, impact.HeadSHA}, ":")
	return eventID, sourceIdentity, ""
}

func cohortGateForJob(job domain.Job, cohort parityCohort, gates map[string]string) (string, bool, bool) {
	if job.Impact == nil || job.Impact.SourceEvent == nil {
		return "", false, false
	}
	impact := job.Impact
	if impact.Repo != cohort.Repo || impact.SourceEvent.WorkflowPath != cohort.Workflow {
		return "", false, false
	}
	gate, mapped := gates[impact.SourceEvent.WorkflowJobID]
	return gate, true, mapped
}

func completionEvidenceJobID(event domain.Event) string {
	value, ok := event.Data["job_id"].(string)
	if !ok || domain.ValidateEntityID(domain.KindJob, value) != nil {
		return ""
	}
	return value
}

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
		return nil, "outcome_mapping_invalid", nil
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
	events, err := evidencepublish.ListCompleteEventHistory(ctx, source, opts.maxEvents)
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
