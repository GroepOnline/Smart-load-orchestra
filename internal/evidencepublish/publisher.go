package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

// CheckName is deliberately outside every GitHub Actions required-check
// namespace. It is additive local evidence, never a required-check substitute.
const CheckName = "local/smart-ci"

const externalIDPrefix = "smart-local-ci:v1:"

// ControlPlane is the narrow control-plane read surface needed to project one
// terminal attempt into exact local evidence.
type ControlPlane interface {
	GetJob(ctx context.Context, jobID string) (domain.Job, error)
	GetAttempt(ctx context.Context, attemptID string) (domain.Attempt, error)
}

// CheckStore is the narrow GitHub Checks surface needed for deterministic
// external-id dedupe and convergence.
type CheckStore interface {
	ListCheckRunsForRef(ctx context.Context, owner, repo, ref string) ([]githubbridge.CheckRun, error)
	CreateCheckRun(ctx context.Context, owner, repo string, in githubbridge.CreateCheckRunInput) (int64, error)
	UpdateCheckRun(ctx context.Context, owner, repo string, checkRunID int64, in githubbridge.UpdateCheckRunInput) error
}

// Publisher projects canonical terminal attempt evidence. It does not read or
// publish raw logs; the details URL points at the authenticated telemetry
// receipt surface and the check output contains only bounded metadata,
// redacted step summaries, and bounded annotations.
type Publisher struct {
	Control        ControlPlane
	Telemetry      AttemptReader
	Checks         CheckStore
	DetailsBaseURL string
}

// UnpublishableError marks terminal input that cannot honestly become local
// evidence (for example legacy attempts without an executor digest). It is a
// permanent skip for the projection worker, never a success or retryable API
// failure.
type UnpublishableError struct {
	Reason string
	Err    error
}

func (e *UnpublishableError) Error() string {
	if e.Err == nil {
		return e.Reason
	}
	return e.Reason + ": " + e.Err.Error()
}

func (e *UnpublishableError) Unwrap() error { return e.Err }

// IsUnpublishable reports whether err is permanent missing/invalid evidence
// input rather than a transport or remote consistency failure.
func IsUnpublishable(err error) bool {
	var target *UnpublishableError
	return errors.As(err, &target)
}

func unpublishable(reason string, err error) error {
	return &UnpublishableError{Reason: reason, Err: err}
}

// CompletionEvidence is the exact terminal execution evidence carried by a
// canonical attempt.completed event. It is shared by evidence publication and
// parity projection so both consume the same fail-closed evidence contract.
type CompletionEvidence struct {
	AttemptID          string
	JobID              string
	SystemID           string
	State              domain.AttemptState
	OutcomeClass       domain.OutcomeClass
	MeasuredUsage      int64
	MeasuredDurationMS int64
	LogComplete        bool
	ExecutorDigest     string
}

func requiredString(data map[string]any, key string) (string, error) {
	value, ok := data[key].(string)
	if !ok || value == "" {
		return "", fmt.Errorf("completion event missing exact %s", key)
	}
	return value, nil
}

func requiredInt(data map[string]any, key string) (int64, error) {
	switch value := data[key].(type) {
	case int64:
		return value, nil
	case int:
		return int64(value), nil
	case float64:
		if value < 0 || value > 1<<53-1 || value != float64(int64(value)) {
			return 0, fmt.Errorf("completion event %s is outside the exact integer evidence range", key)
		}
		return int64(value), nil
	case json.Number:
		v, err := value.Int64()
		if err != nil {
			return 0, fmt.Errorf("completion event %s is not an exact integer", key)
		}
		return v, nil
	default:
		return 0, fmt.Errorf("completion event missing exact %s", key)
	}
}

func requiredBool(data map[string]any, key string) (bool, error) {
	value, ok := data[key].(bool)
	if !ok {
		return false, fmt.Errorf("completion event missing exact %s", key)
	}
	return value, nil
}

func validateCompletionOutcome(state domain.AttemptState, outcome domain.OutcomeClass) error {
	if !state.Valid() || !outcome.Valid() {
		return errors.New("completion event terminal state or outcome class is invalid")
	}
	if outcome.TerminalAttemptState() != state {
		return fmt.Errorf("completion event outcome %q conflicts with state %q", outcome, state)
	}
	return nil
}

// DecodeCompletionEvidence decodes and validates the exact terminal execution
// evidence contract for one canonical attempt.completed event.
func DecodeCompletionEvidence(event domain.Event) (CompletionEvidence, error) {
	if event.Type != "attempt.completed" {
		return CompletionEvidence{}, errors.New("event is not attempt.completed")
	}
	var (
		attemptID, jobID, systemID, stateRaw, outcomeRaw, executorDigest string
		measured, measuredDuration                                       int64
		logComplete                                                      bool
		err                                                              error
	)
	if attemptID, err = requiredString(event.Data, "attempt_id"); err != nil {
		return CompletionEvidence{}, err
	}
	if jobID, err = requiredString(event.Data, "job_id"); err != nil {
		return CompletionEvidence{}, err
	}
	if systemID, err = requiredString(event.Data, "system_id"); err != nil {
		return CompletionEvidence{}, err
	}
	if stateRaw, err = requiredString(event.Data, "state"); err != nil {
		return CompletionEvidence{}, err
	}
	if outcomeRaw, err = requiredString(event.Data, "outcome_class"); err != nil {
		return CompletionEvidence{}, err
	}
	if executorDigest, err = requiredString(event.Data, "executor_digest"); err != nil {
		return CompletionEvidence{}, err
	}
	if measured, err = requiredInt(event.Data, "measured_usage"); err != nil {
		return CompletionEvidence{}, err
	}
	if measuredDuration, err = requiredInt(event.Data, "measured_duration_ms"); err != nil {
		return CompletionEvidence{}, err
	}
	if logComplete, err = requiredBool(event.Data, "log_complete"); err != nil {
		return CompletionEvidence{}, err
	}
	if err = validateCompletionFields(attemptID, jobID, systemID, domain.AttemptState(stateRaw), domain.OutcomeClass(outcomeRaw), measured, measuredDuration, executorDigest); err != nil {
		return CompletionEvidence{}, err
	}
	return CompletionEvidence{
		AttemptID: attemptID, JobID: jobID, SystemID: systemID,
		State: domain.AttemptState(stateRaw), OutcomeClass: domain.OutcomeClass(outcomeRaw),
		MeasuredUsage: measured, MeasuredDurationMS: measuredDuration,
		LogComplete: logComplete, ExecutorDigest: executorDigest,
	}, nil
}

func validateCompletionFields(attemptID, jobID, systemID string, state domain.AttemptState, outcome domain.OutcomeClass, measured, measuredDuration int64, executorDigest string) error {
	if err := domain.ValidateEntityID(domain.KindAttempt, attemptID); err != nil {
		return err
	}
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return err
	}
	if err := domain.ValidateEntityID(domain.KindSystem, systemID); err != nil {
		return err
	}
	if err := validateCompletionOutcome(state, outcome); err != nil {
		return err
	}
	if measured < 0 || measured > 1<<53-1 {
		return errors.New("completion event measured usage is outside the exact evidence range")
	}
	if measuredDuration < 0 || measuredDuration > 1<<53-1 {
		return errors.New("completion event measured duration is outside the exact evidence range")
	}
	if !domain.ValidSHA256Digest(executorDigest) {
		return errors.New("completion event executor digest is malformed")
	}
	return nil
}

func splitRepository(repo string) (string, string, error) {
	owner, name, ok := strings.Cut(repo, "/")
	if !ok || !isRepositoryPart(owner) || !isRepositoryPart(name) {
		return "", "", errors.New("job impact repo is not exact OWNER/REPO evidence")
	}
	return owner, name, nil
}

func conclusionFor(outcome domain.OutcomeClass) (string, error) {
	switch outcome {
	case domain.OutcomeClassPassed:
		return "success", nil
	case domain.OutcomeClassFailed, domain.OutcomeClassInfraError, domain.OutcomeClassMissingEvidence:
		return "failure", nil
	case domain.OutcomeClassTimedOut:
		return "timed_out", nil
	case domain.OutcomeClassSkipped:
		return "skipped", nil
	case domain.OutcomeClassCancelled, domain.OutcomeClassSuperseded:
		return "cancelled", nil
	default:
		return "", fmt.Errorf("outcome %q has no honest GitHub check conclusion", outcome)
	}
}

func checkOutput(ev CompletionEvidence, job domain.Job, attempt domain.Attempt, conclusion string) *githubbridge.CheckRunOutput {
	impact := job.Impact
	command := impact.Command
	if len(command) > 2048 {
		command = command[:2048] + "…"
	}
	var sb strings.Builder
	sb.Grow(128 + len(impact.WorkloadID) + len(job.PoolID) + len(conclusion))
	sb.WriteString("terminal Smart execution evidence for ")
	writeMarkdownCode(&sb, impact.WorkloadID)
	sb.WriteString(" on ")
	writeMarkdownCode(&sb, job.PoolID)
	sb.WriteString(" is ")
	writeMarkdownCode(&sb, conclusion)
	summary := sb.String()

	var tb strings.Builder
	tb.Grow(1280 + len(command))
	tb.WriteString("Exact local execution receipt metadata (raw logs are not embedded):\n")
	writeMarkdownField(&tb, "repository", impact.Repo)
	writeMarkdownField(&tb, "head_sha", impact.HeadSHA)
	writeMarkdownField(&tb, "tree_sha", impact.TreeSHA)
	writeMarkdownField(&tb, "job_id", job.ID)
	writeMarkdownField(&tb, "attempt_id", ev.AttemptID)
	writeMarkdownField(&tb, "system_id", ev.SystemID)
	writeMarkdownField(&tb, "pool_id", job.PoolID)
	writeMarkdownField(&tb, "profile_id", job.ProfileID)
	writeMarkdownField(&tb, "executor_digest", ev.ExecutorDigest)
	writeMarkdownField(&tb, "command", command)
	writeMarkdownField(&tb, "platform", impact.Platform)
	writeMarkdownField(&tb, "outcome_class", string(ev.OutcomeClass))
	writeMarkdownIntField(&tb, "measured_usage", ev.MeasuredUsage)
	writeMarkdownIntField(&tb, "measured_duration_ms", ev.MeasuredDurationMS)
	if ev.LogComplete {
		tb.WriteString("\n- log_complete: <code>&#34;true&#34;</code>")
	} else {
		tb.WriteString("\n- log_complete: <code>&#34;false&#34;</code>")
	}
	if impact.ExecutionTimeoutSec != nil {
		writeMarkdownIntField(&tb, "execution_timeout_sec", *impact.ExecutionTimeoutSec)
	}
	appendSummaryToCheckText(&tb, attempt.Summary)
	fallbackPath := ""
	if impact.SourceEvent != nil {
		fallbackPath = impact.SourceEvent.WorkflowPath
	}
	return &githubbridge.CheckRunOutput{
		Title:       CheckName + " exact terminal evidence",
		Summary:     summary,
		Text:        tb.String(),
		Annotations: checkRunAnnotations(attempt.Annotations, fallbackPath),
	}
}

func validateJobEvidenceIdentity(ev CompletionEvidence, job domain.Job) error {
	if job.ID != ev.JobID {
		return errors.New("control job id does not match completion event")
	}
	if err := domain.ValidateEntityID(domain.KindJob, job.ID); err != nil {
		return err
	}
	if job.PoolID == "" {
		return errors.New("local evidence requires exact pool and profile identity")
	}
	if err := domain.ValidateEntityID(domain.KindPool, job.PoolID); err != nil {
		return err
	}
	if job.ProfileID == "" {
		return errors.New("local evidence requires exact pool and profile identity")
	}
	return domain.ValidateEntityID(domain.KindExecutionProfile, job.ProfileID)
}

func validateJobImpactEvidence(impact *domain.JobImpact) error {
	if impact == nil {
		return errors.New("local evidence requires canonical job impact")
	}
	if impact.SourceEvent == nil {
		return errors.New("local evidence requires canonical direct source-event impact")
	}
	if err := domain.ValidateJobImpact(impact); err != nil {
		return err
	}
	if impact.Repo == "" || impact.HeadSHA == "" || impact.TreeSHA == "" || impact.Command == "" || impact.Platform == "" {
		return errors.New("local evidence requires exact repo/head/tree/command/platform impact")
	}
	if !isLowerHexSHA1(impact.HeadSHA) || !isLowerHexSHA1(impact.TreeSHA) {
		return errors.New("local evidence requires exact lowercase git head/tree SHA evidence")
	}
	_, _, err := splitRepository(impact.Repo)
	return err
}

// ValidateJobEvidence validates that the canonical job impact belongs to the
// completion evidence and is sufficient for exact direct-source downstream
// evidence projection.
func ValidateJobEvidence(ev CompletionEvidence, job domain.Job) error {
	if err := validateJobEvidenceIdentity(ev, job); err != nil {
		return err
	}
	return validateJobImpactEvidence(job.Impact)
}

func (p *Publisher) validate() error {
	if p.Control == nil || p.Checks == nil {
		return errors.New("evidence publisher requires control-plane and checks clients")
	}
	if !validHTTPBaseURL(strings.TrimRight(p.DetailsBaseURL, "/")) {
		return errors.New("evidence publisher requires a valid HTTP(S) telemetry details base URL without userinfo or query")
	}
	return nil
}

// PublishCompletion projects one canonical terminal completion event. Existing
// evidence is deduplicated by deterministic external_id and fail-closed if a
// collision or duplicate remote evidence is detected.
func (p *Publisher) PublishCompletion(ctx context.Context, event domain.Event) error {
	publication, err := p.preparePublication(ctx, event)
	if err != nil {
		return err
	}
	existing, err := p.existingRemoteEvidence(ctx, publication)
	if err != nil {
		return err
	}
	if existing == nil {
		return p.createRemoteEvidence(ctx, publication, event.CreatedAt)
	}
	return p.convergeRemoteEvidence(ctx, publication, *existing, event.CreatedAt)
}

type preparedPublication struct {
	job        domain.Job
	owner      string
	repo       string
	conclusion string
	externalID string
	detailsURL string
	output     *githubbridge.CheckRunOutput
}

func (p *Publisher) preparePublication(ctx context.Context, event domain.Event) (preparedPublication, error) {
	if err := p.validate(); err != nil {
		return preparedPublication{}, err
	}
	ev, err := DecodeCompletionEvidence(event)
	if err != nil {
		return preparedPublication{}, unpublishable("completion evidence input is incomplete or invalid", err)
	}
	job, err := p.Control.GetJob(ctx, ev.JobID)
	if err != nil {
		return preparedPublication{}, fmt.Errorf("load canonical job evidence: %w", err)
	}
	if err := ValidateJobEvidence(ev, job); err != nil {
		return preparedPublication{}, unpublishable("canonical job impact cannot support exact local evidence", err)
	}
	attemptReader := p.Telemetry
	if attemptReader == nil {
		attemptReader = p.Control
	}
	attempt, err := attemptReader.GetAttempt(ctx, ev.AttemptID)
	if err != nil {
		return preparedPublication{}, fmt.Errorf("load terminal attempt evidence: %w", err)
	}
	owner, repo, err := splitRepository(job.Impact.Repo)
	if err != nil {
		return preparedPublication{}, unpublishable("canonical job impact cannot support exact local evidence", err)
	}
	conclusion, err := conclusionFor(ev.OutcomeClass)
	if err != nil {
		return preparedPublication{}, unpublishable("completion outcome has no honest check conclusion", err)
	}
	externalID := externalIDPrefix + ev.JobID + ":" + ev.AttemptID
	detailsURL := strings.TrimRight(p.DetailsBaseURL, "/") + "/v1/telemetry/attempts/" + ev.AttemptID
	return preparedPublication{
		job:        job,
		owner:      owner,
		repo:       repo,
		conclusion: conclusion,
		externalID: externalID,
		detailsURL: detailsURL,
		output:     checkOutput(ev, job, attempt, conclusion),
	}, nil
}

func (p *Publisher) existingRemoteEvidence(ctx context.Context, publication preparedPublication) (*githubbridge.CheckRun, error) {
	runs, err := p.Checks.ListCheckRunsForRef(ctx, publication.owner, publication.repo, publication.job.Impact.HeadSHA)
	if err != nil {
		return nil, fmt.Errorf("list existing exact-head check evidence: %w", err)
	}
	matchIdx := -1
	for i := range runs {
		if runs[i].ExternalID == publication.externalID {
			if matchIdx >= 0 {
				return nil, fmt.Errorf("duplicate remote evidence for external_id %s", publication.externalID)
			}
			matchIdx = i
		}
	}
	if matchIdx < 0 {
		return nil, nil
	}
	match := runs[matchIdx]
	return &match, nil
}

func (p *Publisher) createRemoteEvidence(ctx context.Context, publication preparedPublication, completedAt time.Time) error {
	createdID, err := p.Checks.CreateCheckRun(ctx, publication.owner, publication.repo, githubbridge.CreateCheckRunInput{
		Name:        CheckName,
		HeadSHA:     publication.job.Impact.HeadSHA,
		DetailsURL:  publication.detailsURL,
		ExternalID:  publication.externalID,
		Status:      "completed",
		Conclusion:  publication.conclusion,
		CompletedAt: &completedAt,
		Output:      publication.output,
	})
	if err != nil {
		return fmt.Errorf("create exact local evidence check run: %w", err)
	}
	existing, err := p.existingRemoteEvidence(ctx, publication)
	if err != nil {
		return err
	}
	if existing == nil || existing.ID != createdID {
		return fmt.Errorf("created exact local evidence check run %d is not the unique remote external_id evidence", createdID)
	}
	return nil
}

func (p *Publisher) convergeRemoteEvidence(ctx context.Context, publication preparedPublication, existing githubbridge.CheckRun, completedAt time.Time) error {
	if existing.Name != CheckName || existing.HeadSHA != publication.job.Impact.HeadSHA {
		return fmt.Errorf("remote evidence external_id %s collides with different check identity", publication.externalID)
	}
	if err := p.Checks.UpdateCheckRun(ctx, publication.owner, publication.repo, existing.ID, githubbridge.UpdateCheckRunInput{
		Name:        CheckName,
		DetailsURL:  publication.detailsURL,
		ExternalID:  publication.externalID,
		Status:      "completed",
		Conclusion:  publication.conclusion,
		Output:      publication.output,
		CompletedAt: &completedAt,
	}); err != nil {
		return fmt.Errorf("converge exact local evidence check run: %w", err)
	}
	return nil
}
