package parity

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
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
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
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
	fs := control.NewFlagSet("project-parity-evidence", stderr)
	controlURL := fs.String("control-url", "", "control-plane base URL")
	telemetryURL := fs.String("telemetry-url", "", "telemetry-plane base URL")
	cohortPath := fs.String("cohort", "", "ci03 shadow cohort manifest")
	outputPath := fs.String("output", "", "orchestrator parity JSONL output path")
	maxEvents := fs.Int("max-events", 10000, "bounded complete telemetry history scan")
	stabilityMinRuns := fs.Int("stability-min-runs", 2, "minimum identical substantive outcomes before stable classification")
	httpTimeout := fs.Duration("http-timeout", 10*time.Second, "bounded outbound HTTP timeout")
	windowStartRaw := fs.String("window-start", "", "inclusive measurement-window start (RFC3339)")
	windowEndRaw := fs.String("window-end", "", "exclusive measurement-window end (RFC3339)")
	if code := control.ParseFlags(fs, args); code >= 0 {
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
			control.Warn(stderr, "chef-bridge project-parity-evidence: --%s is required\n", item.name)
			return parityProjectionOptions{}, 1
		}
	}
	if opts.maxEvents < 1 || opts.maxEvents > 100000 {
		control.Warn(stderr, "chef-bridge project-parity-evidence: --max-events must be in [1,100000]\n")
		return parityProjectionOptions{}, 1
	}
	if opts.stabilityMinRuns < 1 || opts.stabilityMinRuns > 100 {
		control.Warn(stderr, "chef-bridge project-parity-evidence: --stability-min-runs must be in [1,100]\n")
		return parityProjectionOptions{}, 1
	}
	if opts.httpTimeout <= 0 {
		control.Warn(stderr, "chef-bridge project-parity-evidence: --http-timeout must be positive\n")
		return parityProjectionOptions{}, 1
	}
	windowStart, err := time.Parse(time.RFC3339Nano, *windowStartRaw)
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: --window-start must be RFC3339: %v\n", err)
		return parityProjectionOptions{}, 1
	}
	windowEnd, err := time.Parse(time.RFC3339Nano, *windowEndRaw)
	if err != nil {
		control.Warn(stderr, "chef-bridge project-parity-evidence: --window-end must be RFC3339: %v\n", err)
		return parityProjectionOptions{}, 1
	}
	opts.windowStart = windowStart.UTC()
	opts.windowEnd = windowEnd.UTC()
	if !opts.windowStart.Before(opts.windowEnd) {
		control.Warn(stderr, "chef-bridge project-parity-evidence: --window-start must be before --window-end\n")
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
