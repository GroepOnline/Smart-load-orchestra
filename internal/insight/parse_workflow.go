package insight

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type workflowEnvelope struct {
	Action     string `json:"action"`
	Repository struct {
		FullName string `json:"full_name"`
		HTMLURL  string `json:"html_url"`
	} `json:"repository"`
	WorkflowRun  *workflowRun  `json:"workflow_run"`
	WorkflowRuns []workflowRun `json:"workflow_runs"`
}

type workflowRun struct {
	ID              int64         `json:"id"`
	Name            string        `json:"name"`
	DisplayTitle    string        `json:"display_title"`
	HeadBranch      string        `json:"head_branch"`
	HeadSHA         string        `json:"head_sha"`
	HTMLURL         string        `json:"html_url"`
	Conclusion      string        `json:"conclusion"`
	RunAttempt      int           `json:"run_attempt"`
	Event           string        `json:"event"`
	CreatedAt       string        `json:"created_at"`
	UpdatedAt       string        `json:"updated_at"`
	Jobs            []workflowJob `json:"jobs"`
	JobsComplete    *bool         `json:"jobs_complete"`
	SentinelTrusted bool          `json:"sentinel_trusted"`
}

func optionalEvidenceBool(raw json.RawMessage) *bool {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var value bool
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil
	}
	return &value
}

func evidenceBool(raw json.RawMessage) bool {
	value := optionalEvidenceBool(raw)
	return value != nil && *value
}

func (run *workflowRun) UnmarshalJSON(data []byte) error {
	var wire struct {
		ID              int64           `json:"id"`
		Name            string          `json:"name"`
		DisplayTitle    string          `json:"display_title"`
		HeadBranch      string          `json:"head_branch"`
		HeadSHA         string          `json:"head_sha"`
		HTMLURL         string          `json:"html_url"`
		Conclusion      string          `json:"conclusion"`
		RunAttempt      int             `json:"run_attempt"`
		Event           string          `json:"event"`
		CreatedAt       string          `json:"created_at"`
		UpdatedAt       string          `json:"updated_at"`
		Jobs            []workflowJob   `json:"jobs"`
		JobsComplete    json.RawMessage `json:"jobs_complete"`
		SentinelTrusted json.RawMessage `json:"sentinel_trusted"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*run = workflowRun{
		ID:              wire.ID,
		Name:            wire.Name,
		DisplayTitle:    wire.DisplayTitle,
		HeadBranch:      wire.HeadBranch,
		HeadSHA:         wire.HeadSHA,
		HTMLURL:         wire.HTMLURL,
		Conclusion:      wire.Conclusion,
		RunAttempt:      wire.RunAttempt,
		Event:           wire.Event,
		CreatedAt:       wire.CreatedAt,
		UpdatedAt:       wire.UpdatedAt,
		Jobs:            wire.Jobs,
		JobsComplete:    optionalEvidenceBool(wire.JobsComplete),
		SentinelTrusted: evidenceBool(wire.SentinelTrusted),
	}
	return nil
}

type workflowJob struct {
	ID          int64          `json:"id"`
	Name        string         `json:"name"`
	Conclusion  string         `json:"conclusion"`
	HTMLURL     string         `json:"html_url"`
	StartedAt   string         `json:"started_at"`
	CompletedAt string         `json:"completed_at"`
	Steps       []workflowStep `json:"steps"`
}

type workflowStep struct {
	Name       string `json:"name"`
	Number     int    `json:"number"`
	Conclusion string `json:"conclusion"`
}

func parseWorkflow(data []byte) ([]Event, error) {
	var envelope workflowEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		var runs []workflowRun
		if arrayErr := json.Unmarshal(data, &runs); arrayErr != nil {
			return nil, fmt.Errorf("decode workflow payload: %w", err)
		}
		envelope.WorkflowRuns = runs
	}
	if envelope.Action != "" && envelope.Action != "completed" {
		return nil, nil
	}
	runs := envelope.WorkflowRuns
	if envelope.WorkflowRun != nil {
		runs = append(runs, *envelope.WorkflowRun)
	}
	if len(runs) == 0 {
		var single workflowRun
		if err := json.Unmarshal(data, &single); err != nil {
			return nil, fmt.Errorf("decode workflow run: %w", err)
		}
		runs = []workflowRun{single}
	}
	var events []Event
	for _, run := range runs {
		if run.ID == 0 && run.Name == "" {
			continue
		}
		if !workflowFailed(run.Conclusion) {
			continue
		}
		events = append(events, runEvents(run, envelope.Repository.FullName)...)
	}
	return normalizeParsed(events), nil
}

func workflowFailed(conclusion string) bool {
	switch strings.ToLower(conclusion) {
	case "failure", "timed_out", "startup_failure", "action_required":
		return true
	default:
		return false
	}
}

func isDraftVerificationSentinelJob(run workflowRun, job workflowJob) bool {
	sentinelShape := (run.Name == "Milestone verification" && job.Name == "verify") ||
		(run.Name == "Hygiene Gates" && job.Name == "Structural hygiene")
	return sentinelShape &&
		run.Event == "pull_request" &&
		hasExactFailedStep(job.Steps, "Reject draft pull request")
}

func runEvents(run workflowRun, repository string) []Event {
	severity := SeverityError
	if run.Event == "schedule" {
		severity = SeverityWarning
	}
	runKey := strconv.FormatInt(run.ID, 10)
	if run.ID == 0 {
		runKey = hashText(run.Name + "|" + run.HeadSHA + "|" + run.HeadBranch)[:12]
	}
	fields := map[string]string{
		"workflow":    run.Name,
		"branch":      run.HeadBranch,
		"commit":      shortSHA(run.HeadSHA),
		"conclusion":  run.Conclusion,
		"run_url":     run.HTMLURL,
		"run_attempt": strconv.Itoa(run.RunAttempt),
		"trigger":     run.Event,
	}
	if repository != "" {
		fields["repository"] = repository
	}
	failedJobs := 0
	draftSentinel := false
	jobsComplete := run.JobsComplete != nil && *run.JobsComplete
	var events []Event
	for _, job := range run.Jobs {
		if !workflowFailed(job.Conclusion) {
			continue
		}
		if isDraftVerificationSentinelJob(run, job) {
			// Sentinel failures are never product evidence themselves. Trusted complete
			// evidence suppresses the deliberate admission rejection. Without that proof,
			// the run-level fallback remains visible when the sentinel is the only failure;
			// a genuine job failure already keeps the run visible, so the non-actionable
			// sentinel must not add a second event.
			if jobsComplete && run.SentinelTrusted {
				draftSentinel = true
			}
			continue
		}
		failedJobs++
		jobKey := strconv.FormatInt(job.ID, 10)
		if job.ID == 0 {
			jobKey = hashText(job.Name)[:12]
		}
		jobFields := copyFields(fields)
		jobFields["job"] = job.Name
		jobFields["job_conclusion"] = job.Conclusion
		if steps := failedStepNames(job.Steps); steps != "" {
			jobFields["failed_steps"] = steps
		}
		events = append(events, Event{
			Source:     SourceWorkflow,
			ID:         fmt.Sprintf("workflow-run:%s:job:%s", runKey, jobKey),
			Signal:     strings.TrimSpace(run.Name + " / " + job.Name),
			Severity:   severity,
			Message:    fmt.Sprintf("job %q failed in %s", job.Name, run.Name),
			Link:       firstNonEmpty(job.HTMLURL, run.HTMLURL),
			OccurredAt: firstTime(job.CompletedAt, job.StartedAt, run.UpdatedAt),
			Fields:     jobFields,
		})
	}
	if failedJobs == 0 && !draftSentinel {
		events = append(events, Event{
			Source:     SourceWorkflow,
			ID:         fmt.Sprintf("workflow-run:%s:attempt:%d", runKey, run.RunAttempt),
			Signal:     run.Name,
			Severity:   severity,
			Message:    fmt.Sprintf("%s failed", run.Name),
			Link:       run.HTMLURL,
			OccurredAt: firstTime(run.UpdatedAt, run.CreatedAt),
			Fields:     fields,
		})
	}
	return events
}

func hasExactFailedStep(steps []workflowStep, want string) bool {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		if workflowFailed(step.Conclusion) {
			names = append(names, step.Name)
		}
	}
	return len(names) == 1 && names[0] == want
}

func failedStepNames(steps []workflowStep) string {
	names := make([]string, 0, len(steps))
	for _, step := range steps {
		if workflowFailed(step.Conclusion) && strings.TrimSpace(step.Name) != "" {
			names = append(names, strings.TrimSpace(step.Name))
		}
	}
	return strings.Join(names, ",")
}
