package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// controlJobBody is the canonical subset the bridge submits for server-side
// admission. The control plane assigns the canonical envelope (id, schema
// version, revision, timestamps) before validation and persistence.
type ControlJobBody struct {
	TenantID          string                    `json:"tenant_id"`
	PoolID            string                    `json:"pool_id"`
	SourceID          string                    `json:"source_id"`
	ProfileID         string                    `json:"profile_id"`
	Priority          int64                     `json:"priority"`
	TrustTier         string                    `json:"trust_tier"`
	HandoffMode       string                    `json:"handoff_mode"`
	EstimatedUnits    int64                     `json:"estimated_units"`
	ResourcesOverride *domain.Resources         `json:"resources_override,omitempty"`
	BudgetID          *string                   `json:"budget_id,omitempty"`
	IdempotencyKey    string                    `json:"idempotency_key"`
	ServiceRefs       []string                  `json:"service_refs,omitempty"`
	Impact            *domain.JobImpact         `json:"impact,omitempty"`
	Services          []domain.ServiceContainer `json:"services,omitempty"`
}

// admissionReport is the machine-readable result of dispatch-admission.
// Posted means a complete HTTP response was received, not that the control
// plane accepted it; http_status and job_id carry the authoritative result.
type AdmissionReport struct {
	Posted                  bool                       `json:"posted"`
	HTTPStatus              int                        `json:"http_status,omitempty"`
	JobID                   string                     `json:"job_id,omitempty"`
	IdempotencyKey          string                     `json:"idempotency_key,omitempty"`
	AdmissionReason         string                     `json:"admission_reason,omitempty"`
	Decision                bridgepolicy.RouteDecision `json:"decision"`
	ControlPolicyHTTPStatus int                        `json:"control_policy_http_status,omitempty"`
	ControlDispatchMode     string                     `json:"control_dispatch_mode,omitempty"`
	ResponseBody            string                     `json:"response_body,omitempty"`
	ResponseTruncated       bool                       `json:"response_truncated,omitempty"`
}

func AdmissionIdempotencyKey(job bridgepolicy.WebhookJob) string {
	return fmt.Sprintf("github-workflow-job:%s:%d:%d:%d",
		strings.ToLower(job.Repo), job.RunID, job.WorkflowJobID, job.RunAttempt)
}

func validateAdmissionLifecycle(job bridgepolicy.WebhookJob) (string, error) {
	if job.Action == "" {
		return "lifecycle_missing", errors.New("workflow_job action is required for canonical admission")
	}
	if job.Status != "" && job.Status != job.Action {
		return "lifecycle_conflict", fmt.Errorf("workflow_job action %q conflicts with status %q", job.Action, job.Status)
	}
	switch job.Action {
	case githubbridge.ActionQueued:
	case "waiting", "in_progress", "completed":
		return "lifecycle_not_queued", nil
	default:
		return "lifecycle_invalid", fmt.Errorf("unsupported workflow_job action %q", job.Action)
	}
	if job.Status == "" {
		return "lifecycle_missing", errors.New("queued workflow_job admission requires exact status provenance")
	}
	if job.Status != githubbridge.ActionQueued {
		return "lifecycle_conflict", fmt.Errorf("workflow_job queued action conflicts with status %q", job.Status)
	}
	if !bridgepolicy.StableRunIdentity(job) {
		return "run_identity_missing", errors.New("queued workflow_job admission requires positive run_id, workflow_job.id and run_attempt")
	}
	if !bridgepolicy.ValidBridgeGitSHA(job.HeadSHA) {
		return "run_identity_missing", errors.New("queued workflow_job admission requires exact lowercase head_sha")
	}
	return "", nil
}

func selectorByName(policy *bridgepolicy.CanaryPolicy, name string) *bridgepolicy.CanarySelector {
	for i := range policy.Selectors {
		if policy.Selectors[i].Name == name {
			return &policy.Selectors[i]
		}
	}
	return nil
}

func AdmissionJobBody(mapping *bridgepolicy.AdmissionMapping, key string) ControlJobBody {
	var budgetID *string
	if mapping.BudgetID != "" {
		budgetID = &mapping.BudgetID
	}
	return ControlJobBody{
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
func CanonicalJobsEndpoint(target string) (string, error) {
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

func AdmissionEndpointWithExpectedDispatchMode(target string, mode bridgepolicy.DispatchMode) (string, error) {
	u, err := url.Parse(target)
	if err != nil {
		return "", err
	}
	query := u.Query()
	if existing := query.Get("expected_dispatch_mode"); existing != "" && existing != string(mode) {
		return "", fmt.Errorf("admission endpoint expected_dispatch_mode %q conflicts with bridge policy %q", existing, mode)
	}
	query.Set("expected_dispatch_mode", string(mode))
	u.RawQuery = query.Encode()
	return u.String(), nil
}

// controlPolicyEndpoint derives the read-only policy endpoint for the same
// canonical control-plane path shape. Custom proxy paths that do not preserve
// the canonical suffix fail closed because the bridge cannot prove which
// policy document the POST will use.
func ControlPolicyEndpoint(jobsEndpoint string) (string, error) {
	u, err := url.Parse(jobsEndpoint)
	if err != nil {
		return "", err
	}
	const jobsPath = "/v1/control/jobs"
	if !strings.HasSuffix(u.Path, jobsPath) {
		return "", errors.New("admission endpoint does not expose the canonical jobs path needed to derive policy verification")
	}
	prefix := strings.TrimSuffix(u.Path, jobsPath)
	u.Path = prefix + "/v1/control/policy"
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func VerifyControlDispatchMode(ctx context.Context, component, target string, want bridgepolicy.DispatchMode, client *httpclient.Client, report *AdmissionReport, stderr io.Writer) bool {
	policyEndpoint, err := ControlPolicyEndpoint(target)
	if err != nil {
		report.AdmissionReason = "control_policy_endpoint_unverified"
		Warn(stderr, "chef-bridge %s: %v\n", component, err)
		return false
	}
	resp, err := GetControlJSON(ctx, component, policyEndpoint, client, stderr)
	report.ControlPolicyHTTPStatus = resp.Status
	if err != nil {
		report.AdmissionReason = "control_policy_unverified"
		return false
	}
	if resp.Status != http.StatusOK || resp.Truncated {
		report.AdmissionReason = "control_policy_unverified"
		return false
	}
	var policy struct {
		DispatchMode string `json:"dispatch_mode"`
	}
	if err := json.Unmarshal([]byte(resp.Body), &policy); err != nil {
		report.AdmissionReason = "control_policy_invalid"
		return false
	}
	report.ControlDispatchMode = policy.DispatchMode
	if policy.DispatchMode != string(want) {
		report.AdmissionReason = "control_policy_dispatch_mismatch"
		Warn(stderr, "chef-bridge %s: control-plane dispatch_mode %q does not match bridge policy %q\n", component, policy.DispatchMode, want)
		return false
	}
	return true
}

func precheckAdmission(component string, policy *bridgepolicy.CanaryPolicy, job bridgepolicy.WebhookJob, report *AdmissionReport, stderr io.Writer) (*bridgepolicy.CanarySelector, bool, int) {
	lifecycleReason, lifecycleErr := validateAdmissionLifecycle(job)
	report.AdmissionReason = lifecycleReason
	if lifecycleErr != nil {
		Warn(stderr, "chef-bridge %s: %v\n", component, lifecycleErr)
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
		Warn(stderr, "chef-bridge %s: selected cohort has no canonical admission mapping\n", component)
		return nil, false, 1
	}
	if policy.DispatchMode == bridgepolicy.ModeShadow && selector.Admission.HandoffMode != "jit_ephemeral" {
		report.AdmissionReason = "shadow_handoff_blocked"
		Warn(stderr, "chef-bridge %s: shadow admission requires jit_ephemeral handoff, got %q\n", component, selector.Admission.HandoffMode)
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

func AdmissionPostResult(status int, body string) (reason, jobID string, exitCode int) {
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
func ExecuteAdmission(ctx context.Context, component string, policy *bridgepolicy.CanaryPolicy, job bridgepolicy.WebhookJob, target string, client *httpclient.Client, stderr io.Writer) (AdmissionReport, int) {
	report := AdmissionReport{Decision: policy.Decide(job)}
	selector, proceed, exitCode := precheckAdmission(component, policy, job, &report, stderr)
	if !proceed {
		return report, exitCode
	}

	key := AdmissionIdempotencyKey(job)
	report.IdempotencyKey = key
	postTarget, err := AdmissionEndpointWithExpectedDispatchMode(target, policy.DispatchMode)
	if err != nil {
		report.AdmissionReason = "admission_endpoint_invalid"
		Warn(stderr, "chef-bridge %s: %v\n", component, err)
		return report, 1
	}
	if !VerifyControlDispatchMode(ctx, component, target, policy.DispatchMode, client, &report, stderr) {
		return report, 1
	}
	resp, err := PostControlJSON(ctx, component, postTarget, AdmissionJobBody(selector.Admission, key), key, client, stderr)
	report.HTTPStatus = resp.Status
	report.ResponseBody = resp.Body
	report.ResponseTruncated = resp.Truncated
	if err != nil || resp.Truncated {
		report.AdmissionReason = "admission_post_unverified"
		return report, 1
	}
	report.Posted = true
	reason, jobID, postExitCode := AdmissionPostResult(resp.Status, resp.Body)
	report.AdmissionReason = reason
	report.JobID = jobID
	return report, postExitCode
}

func CmdDispatchAdmission(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, code := parseControlOptions("dispatch-admission", args, false, stderr)
	if code >= 0 {
		return code
	}
	target, err := CanonicalJobsEndpoint(opts.target)
	if err != nil {
		Warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	opts.target = target
	if opts.payloadPath == "" {
		Warn(stderr, "chef-bridge dispatch-admission: --payload is required\n")
		return 1
	}
	policy, err := bridgepolicy.LoadCanaryPolicy(opts.policyPath)
	if err != nil {
		Warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	job, err := bridgepolicy.ResolveJob(opts.fs, opts.payloadPath, &opts.repo, &opts.labels, &opts.deliveryID, &opts.headSHA, &opts.currentHeadSHA, &opts.workflow, &opts.jobName, stdin)
	if err != nil {
		Warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	client, err := NewControlClient(opts.timeout)
	if err != nil {
		Warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	report, exitCode := ExecuteAdmission(context.Background(), "dispatch-admission", policy, job, opts.target, client, stderr)
	return printAdmissionReport(stdout, stderr, report, exitCode)
}

func printAdmissionReport(stdout, stderr io.Writer, report AdmissionReport, exitCode int) int {
	if err := PrintJSON(stdout, report); err != nil {
		Warn(stderr, "chef-bridge dispatch-admission: %v\n", err)
		return 1
	}
	return exitCode
}
