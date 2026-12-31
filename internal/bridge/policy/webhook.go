package policy

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

// webhookJob is the normalized view of a GitHub webhook job delivery the
// bridge routes on. Flags take precedence over payload fields.
type WebhookJob struct {
	Repo           string
	Labels         []string
	DeliveryID     string
	HeadSHA        string
	CurrentHeadSHA string
	Workflow       string
	JobName        string
	Action         string
	Status         string
	RunID          int64
	RunAttempt     int64
	WorkflowJobID  int64
}

type WebhookRepository struct {
	FullName   string `json:"full_name"`
	ID         int64  `json:"id"`
	Private    *bool  `json:"private"`
	Visibility string `json:"visibility"`
}

type webhookWorkflowJob struct {
	ID           int64           `json:"id"`
	RunID        int64           `json:"run_id"`
	RunAttempt   int64           `json:"run_attempt"`
	Status       string          `json:"status"`
	HeadSHA      string          `json:"head_sha"`
	WorkflowName string          `json:"workflow_name"`
	Name         string          `json:"name"`
	Labels       json.RawMessage `json:"labels"`
}

type webhookProbe struct {
	Repo           json.RawMessage     `json:"repo"`
	Repository     *WebhookRepository  `json:"repository"`
	Labels         json.RawMessage     `json:"labels"`
	DeliveryID     string              `json:"delivery_id"`
	DeliveryIDV2   string              `json:"deliveryId"`
	HeadSHA        string              `json:"head_sha"`
	HeadSHAV2      string              `json:"headSha"`
	CurrentHeadSHA string              `json:"current_head_sha"`
	Workflow       string              `json:"workflow"`
	WorkflowName   string              `json:"workflow_name"`
	Job            string              `json:"job"`
	JobName        string              `json:"job_name"`
	Action         string              `json:"action"`
	Status         string              `json:"status"`
	RunID          int64               `json:"run_id"`
	RunAttempt     int64               `json:"run_attempt"`
	WorkflowJobID  int64               `json:"workflow_job_id"`
	WorkflowJob    *webhookWorkflowJob `json:"workflow_job"`
	CheckRun       *struct {
		HeadSHA string `json:"head_sha"`
	} `json:"check_run"`
}

func (p *webhookProbe) labels() ([]string, error) {
	labels, err := decodeLabels(p.Labels)
	if err != nil || len(labels) > 0 || p.WorkflowJob == nil {
		return labels, err
	}
	return decodeLabels(p.WorkflowJob.Labels)
}

func (p *webhookProbe) deliveryID() string {
	return firstNonEmpty(p.DeliveryID, p.DeliveryIDV2)
}

func (p *webhookProbe) headSHA() string {
	head := firstNonEmpty(p.HeadSHA, p.HeadSHAV2)
	if head == "" && p.WorkflowJob != nil {
		head = p.WorkflowJob.HeadSHA
	}
	if head == "" && p.CheckRun != nil {
		head = p.CheckRun.HeadSHA
	}
	return head
}

func (p *webhookProbe) workflow() string {
	workflow := firstNonEmpty(p.Workflow, p.WorkflowName)
	if workflow == "" && p.WorkflowJob != nil {
		workflow = p.WorkflowJob.WorkflowName
	}
	return workflow
}

func (p *webhookProbe) jobName() string {
	job := firstNonEmpty(p.Job, p.JobName)
	if job == "" && p.WorkflowJob != nil {
		job = p.WorkflowJob.Name
	}
	return job
}

func (p *webhookProbe) status() string {
	status := p.Status
	if status == "" && p.WorkflowJob != nil {
		status = p.WorkflowJob.Status
	}
	return status
}

func (p *webhookProbe) runID() int64 {
	if p.RunID != 0 {
		return p.RunID
	}
	if p.WorkflowJob != nil {
		return p.WorkflowJob.RunID
	}
	return 0
}

func (p *webhookProbe) runAttempt() int64 {
	if p.RunAttempt != 0 {
		return p.RunAttempt
	}
	if p.WorkflowJob != nil {
		return p.WorkflowJob.RunAttempt
	}
	return 0
}

func (p *webhookProbe) workflowJobID() int64 {
	if p.WorkflowJobID != 0 {
		return p.WorkflowJobID
	}
	if p.WorkflowJob != nil {
		return p.WorkflowJob.ID
	}
	return 0
}

func (p *webhookProbe) validateIdentityConflicts() error {
	if p.WorkflowJob == nil {
		return nil
	}
	if p.Status != "" && p.WorkflowJob.Status != "" && p.Status != p.WorkflowJob.Status {
		return fmt.Errorf("conflicting workflow_job status values %q and %q", p.Status, p.WorkflowJob.Status)
	}
	for _, pair := range []struct {
		name string
		flat int64
		nest int64
	}{
		{"run_id", p.RunID, p.WorkflowJob.RunID},
		{"run_attempt", p.RunAttempt, p.WorkflowJob.RunAttempt},
		{"workflow_job_id", p.WorkflowJobID, p.WorkflowJob.ID},
	} {
		if pair.flat != 0 && pair.nest != 0 && pair.flat != pair.nest {
			return fmt.Errorf("conflicting workflow_job %s values %d and %d", pair.name, pair.flat, pair.nest)
		}
	}
	return nil
}

// UnmarshalJSON accepts the canonical bridge payload
// {"repo": "...", "labels": [...], "delivery_id": "..."} plus common
// GitHub shapes: "repository.full_name", label objects {"name": ...},
// workflow_job labels/workflow_name/name, and the "deliveryId" alias.
func (j *WebhookJob) UnmarshalJSON(data []byte) error {
	var probe webhookProbe
	if err := json.Unmarshal(data, &probe); err != nil {
		return err
	}
	if err := probe.validateIdentityConflicts(); err != nil {
		return err
	}
	repo, err := decodeRepo(probe.Repo, probe.Repository)
	if err != nil {
		return err
	}
	labels, err := probe.labels()
	if err != nil {
		return err
	}
	j.Repo = repo
	j.Labels = labels
	j.DeliveryID = probe.deliveryID()
	j.HeadSHA = probe.headSHA()
	j.CurrentHeadSHA = probe.CurrentHeadSHA
	j.Workflow = probe.workflow()
	j.JobName = probe.jobName()
	j.Action = probe.Action
	j.Status = probe.status()
	j.RunID = probe.runID()
	j.RunAttempt = probe.runAttempt()
	j.WorkflowJobID = probe.workflowJobID()
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// decodeRepo accepts a repo string, a {"full_name": ...} object, or the
// GitHub "repository" wrapper.
func decodeRepo(raw json.RawMessage, repository *WebhookRepository) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		if repository != nil {
			return repository.FullName, nil
		}
		return "", nil
	}
	var name string
	if err := json.Unmarshal(raw, &name); err == nil {
		return name, nil
	}
	var obj struct {
		FullName string `json:"full_name"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil || obj.FullName == "" {
		return "", errors.New("repo must be a string or an object with full_name")
	}
	return obj.FullName, nil
}

// decodeLabels accepts ["a","b"], [{"name":"a"}] or a bare string.
func decodeLabels(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return list, nil
	}
	var objs []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &objs); err == nil {
		labels := make([]string, 0, len(objs))
		for _, o := range objs {
			labels = append(labels, o.Name)
		}
		return labels, nil
	}
	var single string
	if err := json.Unmarshal(raw, &single); err != nil {
		return nil, errors.New("labels must be an array of strings or objects")
	}
	if single == "" {
		return nil, nil
	}
	return []string{single}, nil
}

// decodeWebhookJob normalizes one raw JSON payload. Unknown GitHub fields
// remain accepted; conflicting duplicate identity already failed inside
// UnmarshalJSON. Callers validate required routing identity after merging any
// transport- or flag-supplied fields.
func DecodeWebhookJob(data []byte) (WebhookJob, error) {
	var job WebhookJob
	if err := json.Unmarshal(data, &job); err != nil {
		return job, fmt.Errorf("parse webhook payload: %w", err)
	}
	return job, nil
}

// resolveJob merges --payload input (a file path, or "-" for stdin) with
// explicit flag overrides, then enforces the fields routing requires.
// fs.Visit detects which override flags were actually set.
func ResolveJob(fs *flag.FlagSet, payloadPath string, repoFlag, labelsFlag, deliveryFlag, headSHAFlag, currentHeadSHAFlag, workflowFlag, jobNameFlag *string, stdin io.Reader) (WebhookJob, error) {
	var job WebhookJob
	if payloadPath != "" {
		var (
			data []byte
			err  error
		)
		if payloadPath == "-" {
			data, err = io.ReadAll(stdin)
		} else {
			data, err = os.ReadFile(payloadPath) //nolint:gosec // reads validated or operator-configured file path
		}
		if err != nil {
			return job, fmt.Errorf("read webhook payload: %w", err)
		}
		job, err = DecodeWebhookJob(data)
		if err != nil {
			return job, err
		}
	}
	set := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if set["repo"] {
		job.Repo = strings.TrimSpace(*repoFlag)
	}
	if set["delivery-id"] {
		job.DeliveryID = strings.TrimSpace(*deliveryFlag)
	}
	if set["labels"] {
		job.Labels = SplitLabels(*labelsFlag)
	}
	if set["head-sha"] {
		job.HeadSHA = strings.TrimSpace(*headSHAFlag)
	}
	if set["current-head-sha"] {
		job.CurrentHeadSHA = strings.TrimSpace(*currentHeadSHAFlag)
	}
	if set["workflow"] {
		job.Workflow = strings.TrimSpace(*workflowFlag)
	}
	if set["job"] {
		job.JobName = strings.TrimSpace(*jobNameFlag)
	}
	if job.DeliveryID == "" && !StableRunIdentity(job) {
		return job, errors.New("delivery_id is required unless stable workflow_job run identity is present")
	}
	if job.Repo == "" {
		return job, errors.New("repo is required (use --repo or include it in --payload)")
	}
	return job, nil
}

func SplitLabels(raw string) []string {
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if label := strings.TrimSpace(part); label != "" {
			out = append(out, label)
		}
	}
	return out
}
