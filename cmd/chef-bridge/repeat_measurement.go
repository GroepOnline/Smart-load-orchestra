package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const controlledRepeatSchemaVersion = "controlled-shadow-repeat/v1"

var controlledRepeatMeasurementID = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

type controlledRepeatOptions struct {
	controlTarget string
	jobID         string
	measurementID string
	repeats       int
	httpTimeout   time.Duration
}

type controlledRepeatResult struct {
	RepeatIndex         int    `json:"repeat_index"`
	IdempotencyKey      string `json:"idempotency_key"`
	Posted              bool   `json:"posted"`
	HTTPStatus          int    `json:"http_status,omitempty"`
	JobID               string `json:"job_id,omitempty"`
	AdmissionReason     string `json:"admission_reason"`
	ImpactIdentityMatch bool   `json:"impact_identity_match"`
}

type controlledRepeatReport struct {
	SchemaVersion     string                   `json:"schema_version"`
	SourceJobID       string                   `json:"source_job_id"`
	MeasurementID     string                   `json:"measurement_id"`
	RequestedRepeats  int                      `json:"requested_repeats"`
	CreatedRepeats    int                      `json:"created_repeats"`
	ImpactIdentity    string                   `json:"impact_identity,omitempty"`
	ControlDispatch   string                   `json:"control_dispatch_mode,omitempty"`
	ControlDedupe     string                   `json:"control_dedupe_policy,omitempty"`
	Results           []controlledRepeatResult `json:"results"`
	TerminalError     string                   `json:"terminal_error,omitempty"`
	ResponseTruncated bool                     `json:"response_truncated,omitempty"`
}

type controlledRepeatJobBody struct {
	TenantID          string            `json:"tenant_id"`
	PoolID            string            `json:"pool_id"`
	SourceID          string            `json:"source_id"`
	ProfileID         string            `json:"profile_id"`
	Priority          int64             `json:"priority"`
	TrustTier         string            `json:"trust_tier"`
	HandoffMode       string            `json:"handoff_mode"`
	EstimatedUnits    int64             `json:"estimated_units"`
	ResourcesOverride *domain.Resources `json:"resources_override,omitempty"`
	BudgetID          *string           `json:"budget_id,omitempty"`
	IdempotencyKey    string            `json:"idempotency_key"`
	Impact            *domain.JobImpact `json:"impact"`
}

func parseControlledRepeatOptions(args []string, stderr io.Writer) (controlledRepeatOptions, int) {
	fs := newFlagSet("repeat-shadow-measurement", stderr)
	controlURL := fs.String("control-url", "", "control-plane base URL or canonical jobs endpoint")
	jobID := fs.String("job-id", "", "exact canonical source job id")
	measurementID := fs.String("measurement-id", "", "stable operator measurement identity for retry convergence")
	repeats := fs.Int("repeats", 0, "additional controlled repeat admissions to create [1,10]")
	httpTimeout := fs.Duration("http-timeout", 10*time.Second, "bounded outbound HTTP timeout")
	if code := parseFlags(fs, args); code >= 0 {
		return controlledRepeatOptions{}, code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge repeat-shadow-measurement: unexpected arguments: %v\n", fs.Args())
		return controlledRepeatOptions{}, 1
	}
	for _, item := range []struct {
		name  string
		value string
	}{
		{"control-url", *controlURL},
		{"job-id", *jobID},
		{"measurement-id", *measurementID},
	} {
		if strings.TrimSpace(item.value) == "" {
			warn(stderr, "chef-bridge repeat-shadow-measurement: --%s is required\n", item.name)
			return controlledRepeatOptions{}, 1
		}
	}
	if !controlledRepeatMeasurementID.MatchString(*measurementID) {
		warn(stderr, "chef-bridge repeat-shadow-measurement: --measurement-id must be a bounded lowercase stable identity\n")
		return controlledRepeatOptions{}, 1
	}
	if *repeats < 1 || *repeats > 10 {
		warn(stderr, "chef-bridge repeat-shadow-measurement: --repeats must be in [1,10]\n")
		return controlledRepeatOptions{}, 1
	}
	if *httpTimeout <= 0 {
		warn(stderr, "chef-bridge repeat-shadow-measurement: --http-timeout must be positive\n")
		return controlledRepeatOptions{}, 1
	}
	if err := domain.ValidateEntityID(domain.KindJob, *jobID); err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: --job-id is not canonical: %v\n", err)
		return controlledRepeatOptions{}, 1
	}
	return controlledRepeatOptions{controlTarget: *controlURL, jobID: *jobID, measurementID: *measurementID, repeats: *repeats, httpTimeout: *httpTimeout}, -1
}

func controlledRepeatKey(sourceJobID, measurementID string, index int) string {
	return fmt.Sprintf("controlled-repeat:%s:%s:%02d", sourceJobID, measurementID, index)
}

func controlledRepeatJobEndpoint(jobsEndpoint, jobID string) (string, error) {
	u, err := url.Parse(jobsEndpoint)
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(u.Path, "/v1/control/jobs") {
		return "", errors.New("control endpoint does not expose the canonical jobs path")
	}
	u.Path = strings.TrimSuffix(u.Path, "/v1/control/jobs") + "/v1/control/jobs/" + url.PathEscape(jobID)
	u.RawQuery = ""
	u.Fragment = ""
	return u.String(), nil
}

func controlledRepeatBody(job domain.Job, key string) controlledRepeatJobBody {
	return controlledRepeatJobBody{
		TenantID:          job.TenantID,
		PoolID:            job.PoolID,
		SourceID:          job.SourceID,
		ProfileID:         job.ProfileID,
		Priority:          job.Priority,
		TrustTier:         job.TrustTier,
		HandoffMode:       string(job.HandoffMode),
		EstimatedUnits:    job.EstimatedUnits,
		ResourcesOverride: job.ResourcesOverride,
		BudgetID:          job.BudgetID,
		IdempotencyKey:    key,
		Impact:            job.Impact,
	}
}

func validateControlledRepeatSource(job domain.Job, jobID string) error {
	if job.ID != jobID {
		return errors.New("control-plane returned a different job id")
	}
	if job.SchemaVersion != domain.SchemaV1 {
		return errors.New("source job schema version is not exact v1 evidence")
	}
	if job.Impact == nil || job.Impact.SourceEvent == nil {
		return errors.New("source job lacks canonical impact source-event evidence")
	}
	if err := domain.ValidateJobImpact(job.Impact); err != nil {
		return fmt.Errorf("source job canonical impact invalid: %w", err)
	}
	if job.ImpactIdentitySHA256() == "" {
		return errors.New("source job canonical impact identity is empty")
	}
	if job.HandoffMode != domain.HandoffJITEphemeral {
		return errors.New("controlled shadow repeats require jit_ephemeral handoff evidence")
	}
	return job.Validate()
}

func controlledRepeatResourcesMatch(source, repeated *domain.Resources) bool {
	if source == nil || repeated == nil {
		return source == nil && repeated == nil
	}
	if source.CPUMillis != repeated.CPUMillis || source.MemoryBytes != repeated.MemoryBytes {
		return false
	}
	if source.DiskBytes == nil || repeated.DiskBytes == nil {
		return source.DiskBytes == nil && repeated.DiskBytes == nil
	}
	return *source.DiskBytes == *repeated.DiskBytes
}

func controlledRepeatBudgetMatch(source, repeated *string) bool {
	if source == nil || repeated == nil {
		return source == nil && repeated == nil
	}
	return *source == *repeated
}

func controlledRepeatImpactsMatch(source, repeated *domain.JobImpact) bool {
	if source == nil || repeated == nil {
		return source == nil && repeated == nil
	}
	return reflect.DeepEqual(source, repeated)
}

func controlledRepeatAdmissionFieldsMatch(source, repeated domain.Job) bool {
	return source.TenantID == repeated.TenantID &&
		source.PoolID == repeated.PoolID &&
		source.SourceID == repeated.SourceID &&
		source.ProfileID == repeated.ProfileID &&
		source.Priority == repeated.Priority &&
		source.TrustTier == repeated.TrustTier &&
		source.HandoffMode == repeated.HandoffMode &&
		source.EstimatedUnits == repeated.EstimatedUnits &&
		controlledRepeatResourcesMatch(source.ResourcesOverride, repeated.ResourcesOverride) &&
		controlledRepeatBudgetMatch(source.BudgetID, repeated.BudgetID) &&
		controlledRepeatImpactsMatch(source.Impact, repeated.Impact) &&
		source.ImpactIdentitySHA256() == repeated.ImpactIdentitySHA256()
}

func decodeControlledRepeatJob(body string) (domain.Job, error) {
	var job domain.Job
	decoder := json.NewDecoder(strings.NewReader(body))
	if err := decoder.Decode(&job); err != nil {
		return domain.Job{}, err
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return domain.Job{}, errors.New("control job response has trailing data")
	}
	return job, nil
}

func failControlledRepeat(report controlledRepeatReport, result *controlledRepeatResult, reason string, stdout io.Writer) int {
	if result != nil {
		result.AdmissionReason = reason
	}
	report.TerminalError = reason
	_ = printJSON(stdout, report)
	return 1
}

func verifyControlledRepeatControlPolicy(ctx context.Context, jobsEndpoint string, client *httpclient.Client, report *controlledRepeatReport, stderr io.Writer) string {
	policyEndpoint, err := controlPolicyEndpoint(jobsEndpoint)
	if err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: %v\n", err)
		return "control_policy_endpoint_unverified"
	}
	resp, err := getControlJSON(ctx, "repeat-shadow-measurement", policyEndpoint, client, stderr)
	if err != nil || resp.status != http.StatusOK || resp.truncated {
		report.ResponseTruncated = resp.truncated
		return "control_policy_unverified"
	}
	var policy domain.PlatformPolicy
	decoder := json.NewDecoder(strings.NewReader(resp.body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&policy); err != nil {
		return "control_policy_invalid"
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		return "control_policy_invalid"
	}
	if err := policy.Validate(); err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: control-plane policy invalid: %v\n", err)
		return "control_policy_invalid"
	}
	report.ControlDispatch = string(policy.DispatchMode)
	report.ControlDedupe = string(policy.DedupePolicy)
	if policy.DispatchMode != domain.DispatchShadow {
		warn(stderr, "chef-bridge repeat-shadow-measurement: control-plane dispatch_mode %q does not match shadow\n", policy.DispatchMode)
		return "control_policy_dispatch_mismatch"
	}
	if policy.DedupePolicy != domain.DedupeNone {
		warn(stderr, "chef-bridge repeat-shadow-measurement: control-plane dedupe_policy %q is not exact none\n", policy.DedupePolicy)
		return "control_policy_dedupe_mismatch"
	}
	return ""
}

func loadControlledRepeatSource(ctx context.Context, opts controlledRepeatOptions, jobsEndpoint string, client *httpclient.Client, report *controlledRepeatReport, stderr io.Writer) (domain.Job, string, string) {
	if reason := verifyControlledRepeatControlPolicy(ctx, jobsEndpoint, client, report, stderr); reason != "" {
		return domain.Job{}, "", reason
	}
	jobEndpoint, err := controlledRepeatJobEndpoint(jobsEndpoint, opts.jobID)
	if err != nil {
		return domain.Job{}, "", "control_endpoint_invalid"
	}
	sourceResp, err := getControlJSON(ctx, "repeat-shadow-measurement", jobEndpoint, client, stderr)
	if err != nil || sourceResp.status != http.StatusOK || sourceResp.truncated {
		report.ResponseTruncated = sourceResp.truncated
		return domain.Job{}, "", "source_job_unverified"
	}
	sourceJob, err := decodeControlledRepeatJob(sourceResp.body)
	if err != nil {
		return domain.Job{}, "", "source_job_invalid"
	}
	if err := validateControlledRepeatSource(sourceJob, opts.jobID); err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: %v\n", err)
		return domain.Job{}, "", "source_job_not_repeatable"
	}
	postTarget, err := admissionEndpointWithExpectedDispatchMode(jobsEndpoint, modeShadow)
	if err != nil {
		return domain.Job{}, "", "admission_endpoint_invalid"
	}
	return sourceJob, postTarget, ""
}

func postControlledRepeatAdmission(ctx context.Context, postTarget string, sourceJob domain.Job, key string, client *httpclient.Client, result *controlledRepeatResult, report *controlledRepeatReport, stderr io.Writer) string {
	resp, err := postControlJSON(ctx, "repeat-shadow-measurement", postTarget, controlledRepeatBody(sourceJob, key), key, client, stderr)
	result.Posted = err == nil
	result.HTTPStatus = resp.status
	if err != nil {
		return "admission_post_unverified"
	}
	if resp.truncated {
		report.ResponseTruncated = true
		return "admission_response_unverified"
	}
	if resp.status < 200 || resp.status >= 300 {
		return "admission_rejected"
	}
	repeatedJob, err := decodeControlledRepeatJob(resp.body)
	if err != nil || repeatedJob.ID == "" || repeatedJob.ID == sourceJob.ID || repeatedJob.IdempotencyKey != key {
		return "admission_response_invalid"
	}
	if err := repeatedJob.Validate(); err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: repeated job response invalid: %v\n", err)
		return "admission_response_invalid"
	}
	result.JobID = repeatedJob.ID
	if !controlledRepeatAdmissionFieldsMatch(sourceJob, repeatedJob) {
		return "canonical_impact_mismatch"
	}
	result.ImpactIdentityMatch = true
	return ""
}

func executeControlledRepeat(ctx context.Context, opts controlledRepeatOptions, client *httpclient.Client, stdout, stderr io.Writer) int {
	report := controlledRepeatReport{
		SchemaVersion:    controlledRepeatSchemaVersion,
		SourceJobID:      opts.jobID,
		MeasurementID:    opts.measurementID,
		RequestedRepeats: opts.repeats,
		Results:          []controlledRepeatResult{},
	}
	jobsEndpoint, err := canonicalJobsEndpoint(opts.controlTarget)
	if err != nil {
		return failControlledRepeat(report, nil, "control_endpoint_invalid", stdout)
	}
	sourceJob, postTarget, reason := loadControlledRepeatSource(ctx, opts, jobsEndpoint, client, &report, stderr)
	if reason != "" {
		return failControlledRepeat(report, nil, reason, stdout)
	}
	report.ImpactIdentity = sourceJob.ImpactIdentitySHA256()
	for index := 1; index <= opts.repeats; index++ {
		key := controlledRepeatKey(opts.jobID, opts.measurementID, index)
		report.Results = append(report.Results, controlledRepeatResult{RepeatIndex: index, IdempotencyKey: key, AdmissionReason: "admission_not_posted"})
		result := &report.Results[len(report.Results)-1]
		if reason := postControlledRepeatAdmission(ctx, postTarget, sourceJob, key, client, result, &report, stderr); reason != "" {
			return failControlledRepeat(report, result, reason, stdout)
		}
		result.AdmissionReason = "admission_posted"
		report.CreatedRepeats++
	}
	if err := printJSON(stdout, report); err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: write report: %v\n", err)
		return 1
	}
	return 0
}

func cmdControlledRepeatMeasurement(args []string, stdout, stderr io.Writer) int {
	opts, code := parseControlledRepeatOptions(args, stderr)
	if code >= 0 {
		return code
	}
	client, err := newControlClient(opts.httpTimeout)
	if err != nil {
		warn(stderr, "chef-bridge repeat-shadow-measurement: %v\n", err)
		return 1
	}
	return executeControlledRepeat(context.Background(), opts, client, stdout, stderr)
}
