package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

// CheckName is deliberately outside every GitHub Actions required-check
// namespace. It is additive local evidence, never a required-check substitute.
const CheckName = "local/smart-ci"

const externalIDPrefix = "smart-local-ci:v1:"

var (
	repositoryPart = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)
	gitSHA         = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

// ControlPlane is the narrow control-plane read surface needed to project one
// terminal attempt into exact local evidence.
type ControlPlane interface {
	GetJob(ctx context.Context, jobID string) (domain.Job, error)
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
// receipt surface and the check output contains only bounded metadata.
type Publisher struct {
	Control        ControlPlane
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

func requiredStrings(data map[string]any, keys ...string) (map[string]string, error) {
	values := make(map[string]string, len(keys))
	for _, key := range keys {
		value, err := requiredString(data, key)
		if err != nil {
			return nil, err
		}
		values[key] = value
	}
	return values, nil
}

func validateCompletionEntityIDs(values map[string]string) error {
	for _, item := range []struct {
		kind  domain.EntityKind
		value string
	}{
		{domain.KindAttempt, values["attempt_id"]},
		{domain.KindJob, values["job_id"]},
		{domain.KindSystem, values["system_id"]},
	} {
		if err := domain.ValidateEntityID(item.kind, item.value); err != nil {
			return err
		}
	}
	return nil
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
	values, err := requiredStrings(event.Data, "attempt_id", "job_id", "system_id", "state", "outcome_class", "executor_digest")
	if err != nil {
		return CompletionEvidence{}, err
	}
	measured, err := requiredInt(event.Data, "measured_usage")
	if err != nil {
		return CompletionEvidence{}, err
	}
	measuredDuration, err := requiredInt(event.Data, "measured_duration_ms")
	if err != nil {
		return CompletionEvidence{}, err
	}
	logComplete, err := requiredBool(event.Data, "log_complete")
	if err != nil {
		return CompletionEvidence{}, err
	}
	if err := validateCompletionEntityIDs(values); err != nil {
		return CompletionEvidence{}, err
	}
	state := domain.AttemptState(values["state"])
	outcome := domain.OutcomeClass(values["outcome_class"])
	if err := validateCompletionOutcome(state, outcome); err != nil {
		return CompletionEvidence{}, err
	}
	if measured < 0 || measured > 1<<53-1 {
		return CompletionEvidence{}, errors.New("completion event measured usage is outside the exact evidence range")
	}
	if measuredDuration < 0 || measuredDuration > 1<<53-1 {
		return CompletionEvidence{}, errors.New("completion event measured duration is outside the exact evidence range")
	}
	if !domain.ValidSHA256Digest(values["executor_digest"]) {
		return CompletionEvidence{}, errors.New("completion event executor digest is malformed")
	}
	return CompletionEvidence{
		AttemptID:          values["attempt_id"],
		JobID:              values["job_id"],
		SystemID:           values["system_id"],
		State:              state,
		OutcomeClass:       outcome,
		MeasuredUsage:      measured,
		MeasuredDurationMS: measuredDuration,
		LogComplete:        logComplete,
		ExecutorDigest:     values["executor_digest"],
	}, nil
}

func splitRepository(repo string) (string, string, error) {
	parts := strings.Split(repo, "/")
	if len(parts) != 2 || !repositoryPart.MatchString(parts[0]) || !repositoryPart.MatchString(parts[1]) {
		return "", "", errors.New("job impact repo is not exact OWNER/REPO evidence")
	}
	return parts[0], parts[1], nil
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

func markdownCode(value string) string {
	quoted := strconv.Quote(value)
	return "<code>" + html.EscapeString(quoted) + "</code>"
}

func checkOutput(ev CompletionEvidence, job domain.Job, conclusion string) *githubbridge.CheckRunOutput {
	impact := job.Impact
	command := impact.Command
	if len(command) > 2048 {
		command = command[:2048] + "…"
	}
	summary := fmt.Sprintf("terminal Smart execution evidence for %s on %s is %s", markdownCode(impact.WorkloadID), markdownCode(job.PoolID), markdownCode(conclusion))
	lines := []string{
		"Exact local execution receipt metadata (raw logs are not embedded):",
		"",
		"- repository: " + markdownCode(impact.Repo),
		"- head_sha: " + markdownCode(impact.HeadSHA),
		"- tree_sha: " + markdownCode(impact.TreeSHA),
		"- job_id: " + markdownCode(job.ID),
		"- attempt_id: " + markdownCode(ev.AttemptID),
		"- system_id: " + markdownCode(ev.SystemID),
		"- pool_id: " + markdownCode(job.PoolID),
		"- profile_id: " + markdownCode(job.ProfileID),
		"- executor_digest: " + markdownCode(ev.ExecutorDigest),
		"- command: " + markdownCode(command),
		"- platform: " + markdownCode(impact.Platform),
		"- outcome_class: " + markdownCode(string(ev.OutcomeClass)),
		"- measured_usage: " + markdownCode(fmt.Sprintf("%d", ev.MeasuredUsage)),
		"- measured_duration_ms: " + markdownCode(fmt.Sprintf("%d", ev.MeasuredDurationMS)),
		"- log_complete: " + markdownCode(strconv.FormatBool(ev.LogComplete)),
	}
	if impact.ExecutionTimeoutSec != nil {
		lines = append(lines, "- execution_timeout_sec: "+markdownCode(fmt.Sprintf("%d", *impact.ExecutionTimeoutSec)))
	}
	text := strings.Join(lines, "\n")
	return &githubbridge.CheckRunOutput{
		Title:   CheckName + " exact terminal evidence",
		Summary: summary,
		Text:    text,
	}
}

func validateJobEvidenceIdentity(ev CompletionEvidence, job domain.Job) error {
	if job.ID != ev.JobID {
		return errors.New("control job id does not match completion event")
	}
	if err := domain.ValidateEntityID(domain.KindJob, job.ID); err != nil {
		return err
	}
	for _, item := range []struct {
		kind  domain.EntityKind
		value string
	}{
		{domain.KindPool, job.PoolID},
		{domain.KindExecutionProfile, job.ProfileID},
	} {
		if item.value == "" {
			return errors.New("local evidence requires exact pool and profile identity")
		}
		if err := domain.ValidateEntityID(item.kind, item.value); err != nil {
			return err
		}
	}
	return nil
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
	if !gitSHA.MatchString(impact.HeadSHA) || !gitSHA.MatchString(impact.TreeSHA) {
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
	parsed, err := url.Parse(strings.TrimRight(p.DetailsBaseURL, "/"))
	if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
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
		output:     checkOutput(ev, job, conclusion),
	}, nil
}

func (p *Publisher) existingRemoteEvidence(ctx context.Context, publication preparedPublication) (*githubbridge.CheckRun, error) {
	runs, err := p.Checks.ListCheckRunsForRef(ctx, publication.owner, publication.repo, publication.job.Impact.HeadSHA)
	if err != nil {
		return nil, fmt.Errorf("list existing exact-head check evidence: %w", err)
	}
	matches := make([]githubbridge.CheckRun, 0, 1)
	for _, run := range runs {
		if run.ExternalID == publication.externalID {
			matches = append(matches, run)
		}
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf("duplicate remote evidence for external_id %s", publication.externalID)
	}
	if len(matches) == 0 {
		return nil, nil
	}
	return &matches[0], nil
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
