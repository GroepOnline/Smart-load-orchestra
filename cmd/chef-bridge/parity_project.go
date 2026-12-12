package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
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

type parityProjectionOptions struct {
	controlURL       string
	telemetryURL     string
	cohortPath       string
	outputPath       string
	maxEvents        int
	stabilityMinRuns int
	httpTimeout      time.Duration
	windowStart      time.Time
	windowEnd        time.Time
}

func parseProjectParityEvidenceOptions(args []string, stderr io.Writer) (parityProjectionOptions, int) {
	fs := newFlagSet("project-parity-evidence", stderr)
	controlURL := fs.String("control-url", "", "control-plane base URL")
	telemetryURL := fs.String("telemetry-url", "", "telemetry-plane base URL")
	cohortPath := fs.String("cohort", "", "ci03 shadow cohort manifest")
	outputPath := fs.String("output", "", "orchestrator parity JSONL output path")
	maxEvents := fs.Int("max-events", 10000, "bounded complete telemetry history scan")
	stabilityMinRuns := fs.Int("stability-min-runs", 2, "minimum identical substantive outcomes before stable classification")
	httpTimeout := fs.Duration("http-timeout", 10*time.Second, "bounded outbound HTTP timeout")
	windowStartRaw := fs.String("window-start", "", "inclusive measurement-window start (RFC3339)")
	windowEndRaw := fs.String("window-end", "", "exclusive measurement-window end (RFC3339)")
	if code := parseFlags(fs, args); code >= 0 {
		return parityProjectionOptions{}, code
	}
	opts := parityProjectionOptions{
		controlURL:       *controlURL,
		telemetryURL:     *telemetryURL,
		cohortPath:       *cohortPath,
		outputPath:       *outputPath,
		maxEvents:        *maxEvents,
		stabilityMinRuns: *stabilityMinRuns,
		httpTimeout:      *httpTimeout,
	}
	for _, item := range []struct {
		name  string
		value string
	}{
		{"control-url", opts.controlURL},
		{"telemetry-url", opts.telemetryURL},
		{"cohort", opts.cohortPath},
		{"output", opts.outputPath},
		{"window-start", *windowStartRaw},
		{"window-end", *windowEndRaw},
	} {
		if strings.TrimSpace(item.value) == "" {
			warn(stderr, "chef-bridge project-parity-evidence: --%s is required\n", item.name)
			return parityProjectionOptions{}, 1
		}
	}
	if opts.maxEvents < 1 || opts.maxEvents > 100000 {
		warn(stderr, "chef-bridge project-parity-evidence: --max-events must be in [1,100000]\n")
		return parityProjectionOptions{}, 1
	}
	if opts.stabilityMinRuns < 1 || opts.stabilityMinRuns > 100 {
		warn(stderr, "chef-bridge project-parity-evidence: --stability-min-runs must be in [1,100]\n")
		return parityProjectionOptions{}, 1
	}
	if opts.httpTimeout <= 0 {
		warn(stderr, "chef-bridge project-parity-evidence: --http-timeout must be positive\n")
		return parityProjectionOptions{}, 1
	}
	windowStart, err := time.Parse(time.RFC3339Nano, *windowStartRaw)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: --window-start must be RFC3339: %v\n", err)
		return parityProjectionOptions{}, 1
	}
	windowEnd, err := time.Parse(time.RFC3339Nano, *windowEndRaw)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: --window-end must be RFC3339: %v\n", err)
		return parityProjectionOptions{}, 1
	}
	opts.windowStart = windowStart.UTC()
	opts.windowEnd = windowEnd.UTC()
	if !opts.windowStart.Before(opts.windowEnd) {
		warn(stderr, "chef-bridge project-parity-evidence: --window-start must be before --window-end\n")
		return parityProjectionOptions{}, 1
	}
	return opts, -1
}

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

func listCompleteTelemetryHistory(ctx context.Context, source evidencepublish.EventSource, maxEvents int) ([]domain.Event, error) {
	events := []domain.Event{}
	cursor := ""
	for {
		page, err := source.ListEvents(ctx, cursor)
		if err != nil {
			return nil, fmt.Errorf("list telemetry events: %w", err)
		}
		if len(page.Items) == 0 {
			if page.NextCursor != nil && *page.NextCursor != "" {
				return nil, errors.New("telemetry event page is empty but still has a next cursor")
			}
			return events, nil
		}
		if len(events)+len(page.Items) > maxEvents {
			return nil, fmt.Errorf("telemetry history exceeds bounded scan of %d events", maxEvents)
		}
		events = append(events, page.Items...)
		if page.NextCursor == nil || *page.NextCursor == "" {
			return events, nil
		}
		if *page.NextCursor == cursor {
			return nil, errors.New("telemetry event cursor did not advance")
		}
		cursor = *page.NextCursor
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
	if source.EventType != "push" {
		return "", "", "pull_request_merge_semantics_unproven"
	}
	// The event id is a deterministic logical input identity, not the transport
	// delivery id: duplicate signed deliveries for the same exact source input
	// must converge to the same parity input while distinct heads/refs do not.
	sourceIdentity := source.Ref
	eventID := strings.Join([]string{parityProjectionEventIDV1, source.EventType, impact.Repo, sourceIdentity, impact.HeadSHA}, ":")
	return eventID, source.Ref, ""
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
	events, err := listCompleteTelemetryHistory(ctx, source, opts.maxEvents)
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
	handle, err := os.Open(dir)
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

func cmdProjectParityEvidence(args []string, stdout, stderr io.Writer) int {
	opts, code := parseProjectParityEvidenceOptions(args, stderr)
	if code >= 0 {
		return code
	}
	cohort, err := loadParityCohort(opts.cohortPath)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: %v\n", err)
		return 1
	}
	authToken := os.Getenv(envAuthToken)
	control, err := evidencepublish.NewAPIClient(opts.controlURL, authToken, version, opts.httpTimeout)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: control client: %v\n", err)
		return 1
	}
	telemetry, err := evidencepublish.NewAPIClient(opts.telemetryURL, authToken, version, opts.httpTimeout)
	if err != nil {
		warn(stderr, "chef-bridge project-parity-evidence: telemetry client: %v\n", err)
		return 1
	}
	report := newParityProjectionReport(opts)
	records, err := projectParityEventBatch(context.Background(), telemetry, control, cohort, opts, &report)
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
		warn(stderr, "chef-bridge project-parity-evidence: %v\n", err)
		return 1
	}
	return 0
}
