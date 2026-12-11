package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

// controlJobBody is the canonical subset the bridge submits for server-side
// admission. The control plane assigns the canonical envelope (id, schema
// version, revision, timestamps) before validation and persistence.
type controlJobBody struct {
	TenantID       string            `json:"tenant_id"`
	PoolID         string            `json:"pool_id"`
	SourceID       string            `json:"source_id"`
	ProfileID      string            `json:"profile_id"`
	Priority       int64             `json:"priority"`
	TrustTier      string            `json:"trust_tier"`
	HandoffMode    string            `json:"handoff_mode"`
	EstimatedUnits int64             `json:"estimated_units"`
	BudgetID       *string           `json:"budget_id,omitempty"`
	IdempotencyKey string            `json:"idempotency_key"`
	Impact         *domain.JobImpact `json:"impact,omitempty"`
}

// admissionReport is the machine-readable result of dispatch-admission.
// Posted means a complete HTTP response was received, not that the control
// plane accepted it; http_status and job_id carry the authoritative result.
type admissionReport struct {
	Posted            bool          `json:"posted"`
	HTTPStatus        int           `json:"http_status,omitempty"`
	JobID             string        `json:"job_id,omitempty"`
	IdempotencyKey    string        `json:"idempotency_key,omitempty"`
	AdmissionReason   string        `json:"admission_reason,omitempty"`
	Decision          routeDecision `json:"decision"`
	ResponseBody      string        `json:"response_body,omitempty"`
	ResponseTruncated bool          `json:"response_truncated,omitempty"`
}

func stableRunIdentity(job webhookJob) bool {
	return job.RunID > 0 && job.RunAttempt > 0 && job.WorkflowJobID > 0
}

func admissionIdempotencyKey(job webhookJob) string {
	return fmt.Sprintf("github-workflow-job:%s:%d:%d:%d",
		strings.ToLower(job.Repo), job.RunID, job.WorkflowJobID, job.RunAttempt)
}

func validateAdmissionLifecycle(job webhookJob) (string, error) {
	if job.Action == "" {
		return "lifecycle_missing", errors.New("workflow_job action is required for canonical admission")
	}
	if job.Status != "" && job.Status != job.Action {
		return "lifecycle_conflict", fmt.Errorf("workflow_job action %q conflicts with status %q", job.Action, job.Status)
	}
	if job.Action != githubbridge.ActionQueued {
		return "lifecycle_not_queued", nil
	}
	if !stableRunIdentity(job) {
		return "run_identity_missing", errors.New("queued workflow_job admission requires run_id, workflow_job.id and run_attempt")
	}
	return "", nil
}

func selectorByName(policy *canaryPolicy, name string) *canarySelector {
	for i := range policy.Selectors {
		if policy.Selectors[i].Name == name {
			return &policy.Selectors[i]
		}
	}
	return nil
}

func admissionJobBody(mapping *admissionMapping, key string) controlJobBody {
	var budgetID *string
	if mapping.BudgetID != "" {
		budgetID = &mapping.BudgetID
	}
	return controlJobBody{
		TenantID:       mapping.TenantID,
		PoolID:         mapping.PoolID,
		SourceID:       mapping.SourceID,
		ProfileID:      mapping.ProfileID,
		Priority:       mapping.Priority,
		TrustTier:      mapping.TrustTier,
		HandoffMode:    mapping.HandoffMode,
		EstimatedUnits: mapping.EstimatedUnits,
		BudgetID:       budgetID,
		IdempotencyKey: key,
	}
}

// canonicalJobsEndpoint accepts either the documented control-plane base URL
// or an explicit jobs endpoint/proxy path. A bare base URL is canonicalised to
// POST /v1/control/jobs; non-empty paths are preserved for explicit proxies.
func canonicalJobsEndpoint(target string) (string, error) {
	u, err := url.Parse(target)
	if err != nil {
		return "", err
	}
	if u.Query().Has("dry_run") {
		return "", errors.New("admission endpoint must not contain a dry_run query parameter")
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/v1/control/jobs"
	}
	return u.String(), nil
}

func precheckAdmission(component string, policy *canaryPolicy, job webhookJob, report *admissionReport, stderr io.Writer) (*canarySelector, bool, int) {
	lifecycleReason, lifecycleErr := validateAdmissionLifecycle(job)
	report.AdmissionReason = lifecycleReason
	if lifecycleErr != nil {
		warn(stderr, "chef-bridge %s: %v\n", component, lifecycleErr)
		return nil, false, 1
	}
	if lifecycleReason != "" {
		return nil, false, 0
	}
	if !report.Decision.Selected {
		report.AdmissionReason = report.Decision.Reason
		return nil, false, 0
	}
	selector := selectorByName(policy, report.Decision.Selector)
	if selector == nil || selector.Admission == nil {
		report.AdmissionReason = "admission_mapping_missing"
		warn(stderr, "chef-bridge %s: selected cohort has no canonical admission mapping\n", component)
		return nil, false, 1
	}
	if policy.DispatchMode == modeShadow && selector.Admission.HandoffMode != "jit_ephemeral" {
		report.AdmissionReason = "shadow_handoff_blocked"
		warn(stderr, "chef-bridge %s: shadow admission requires jit_ephemeral handoff, got %q\n", component, selector.Admission.HandoffMode)
		return nil, false, 1
	}
	return selector, true, 0
}

func acceptedJobID(body string) (string, bool) {
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil {
		return "", false
	}
	if err := domain.ValidateEntityID(domain.KindJob, created.ID); err != nil {
		return "", false
	}
	return created.ID, true
}

func admissionPostResult(status int, body string) (reason, jobID string, exitCode int) {
	if status < 200 || status >= 300 {
		return "admission_rejected", "", 1
	}
	jobID, ok := acceptedJobID(body)
	if !ok {
		return "admission_response_invalid", "", 1
	}
	return "admission_posted", jobID, 0
}

// executeAdmission performs the shared policy gate and canonical control-plane
// POST for one normalized workflow_job delivery. The CLI prints the full
// report; the webhook ingress maps the same report to fail-closed HTTP status.
func executeAdmission(ctx context.Context, component string, policy *canaryPolicy, job webhookJob, target string, timeout time.Duration, stderr io.Writer) (admissionReport, int) {
	report := admissionReport{Decision: policy.decide(job)}
	selector, proceed, exitCode := precheckAdmission(component, policy, job, &report, stderr)
	if !proceed {
		return report, exitCode
	}

	key := admissionIdempotencyKey(job)
	report.IdempotencyKey = key
	resp, err := postControlJSON(ctx, component, target, admissionJobBody(selector.Admission, key), key, timeout, stderr)
	report.HTTPStatus = resp.status
	report.ResponseBody = resp.body
	report.ResponseTruncated = resp.truncated
	if err != nil {
		report.AdmissionReason = "admission_post_unverified"
		return report, 1
	}
	report.Posted = true
	reason, jobID, postExitCode := admissionPostResult(resp.status, resp.body)
	report.AdmissionReason = reason
	report.JobID = jobID
	return report, postExitCode
}

func cmdDispatchAdmission(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, code := parseControlOptions("dispatch-admission", args, false, stderr)
	if code >= 0 {
		return code
	}
	target, err := canonicalJobsEndpoint(opts.target)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	opts.target = target
	if opts.payloadPath == "" {
		warn(stderr, "chef-bridge dispatch-admission: --payload is required\n")
		return 1
	}
	policy, err := loadCanaryPolicy(opts.policyPath)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	job, err := resolveJob(opts.fs, opts.payloadPath, &opts.repo, &opts.labels, &opts.deliveryID, &opts.headSHA, &opts.currentHeadSHA, &opts.workflow, &opts.jobName, stdin)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	report, exitCode := executeAdmission(context.Background(), "dispatch-admission", policy, job, opts.target, opts.timeout, stderr)
	return printAdmissionReport(stdout, stderr, report, exitCode)
}

func printAdmissionReport(stdout, stderr io.Writer, report admissionReport, exitCode int) int {
	if err := printJSON(stdout, report); err != nil {
		warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	return exitCode
}
