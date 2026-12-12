package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const directEvidenceScopeArtifactCacheFreeLocal = "artifact_cache_free_local"

// directTriggerEvent is the verified source-event identity used for the
// private/internal-repo migration path. Unlike workflow_job admission, every
// field that becomes canonical impact evidence comes from a signed event or an
// authenticated commit-tree resolution; absence is fail-closed.
type directTriggerEvent struct {
	Event      string
	Action     string
	Repo       string
	DeliveryID string
	Ref        string
	Before     string
	HeadSHA    string
	TreeSHA    string
}

type directTriggerProbe struct {
	Action     string             `json:"action"`
	Ref        string             `json:"ref"`
	Before     string             `json:"before"`
	After      string             `json:"after"`
	Repository *webhookRepository `json:"repository"`
	HeadCommit *struct {
		ID     string `json:"id"`
		TreeID string `json:"tree_id"`
	} `json:"head_commit"`
	PullRequest *struct {
		Head struct {
			SHA  string             `json:"sha"`
			Ref  string             `json:"ref"`
			Repo *webhookRepository `json:"repo"`
		} `json:"head"`
	} `json:"pull_request"`
}

type commitTreeResolver interface {
	GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error)
}

var errTreeResolverMissing = errors.New("direct pull_request admission requires a configured GitHub commit tree resolver")

func exactNonEmptyContractString(value string) bool {
	return value != "" && strings.TrimSpace(value) == value
}

func splitGitHubRepo(fullName string) (string, string, error) {
	parts := strings.Split(fullName, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.TrimSpace(fullName) != fullName {
		return "", "", errors.New("repository must use owner/repo")
	}
	return parts[0], parts[1], nil
}

func validNonZeroBridgeGitSHA(value string) bool {
	return validBridgeGitSHA(value) && value != strings.Repeat("0", 40)
}

func supportedDirectPullRequestAction(action string) bool {
	switch action {
	case "opened", "reopened", "synchronize":
		return true
	default:
		return false
	}
}

// decodeDirectTriggerEvent extracts exact source provenance from one already
// HMAC-verified push or pull_request payload. It deliberately does not infer a
// tree for pull_request: that requires the authenticated resolver path.
func decodeDirectTriggerEvent(eventType string, data []byte, deliveryID string) (directTriggerEvent, error) {
	event := directTriggerEvent{Event: eventType, DeliveryID: strings.TrimSpace(deliveryID)}
	if eventType != "push" && eventType != "pull_request" {
		return event, fmt.Errorf("unsupported direct trigger event %q", eventType)
	}
	if event.DeliveryID == "" {
		return event, errors.New("delivery id is required")
	}
	var probe directTriggerProbe
	if err := json.Unmarshal(data, &probe); err != nil {
		return event, fmt.Errorf("parse direct trigger payload: %w", err)
	}
	if probe.Repository == nil || probe.Repository.FullName == "" {
		return event, errors.New("repository.full_name is required")
	}
	if _, _, err := splitGitHubRepo(probe.Repository.FullName); err != nil {
		return event, err
	}
	event.Repo = probe.Repository.FullName
	event.Action = probe.Action

	var err error
	if eventType == "push" {
		err = decodePushDirectEvent(&event, &probe)
	} else {
		err = decodePullRequestDirectEvent(&event, &probe)
	}
	return event, err
}

func decodePushDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.Ref = probe.Ref
	if !exactNonEmptyContractString(event.Ref) || !strings.HasPrefix(event.Ref, "refs/") {
		return errors.New("push ref must be exact refs/ provenance")
	}
	if !validBridgeGitSHA(probe.Before) {
		return errors.New("push before SHA must be a lowercase 40-character hex SHA")
	}
	event.Before = probe.Before
	event.HeadSHA = probe.After
	if !validNonZeroBridgeGitSHA(event.HeadSHA) {
		return errors.New("push after SHA must be a non-zero lowercase 40-character hex SHA")
	}
	if probe.HeadCommit == nil || !validNonZeroBridgeGitSHA(probe.HeadCommit.ID) || probe.HeadCommit.ID != event.HeadSHA {
		return errors.New("push head_commit.id must equal after for exact head provenance")
	}
	if !validNonZeroBridgeGitSHA(probe.HeadCommit.TreeID) {
		return errors.New("push head_commit.tree_id is required for exact tree provenance")
	}
	event.TreeSHA = probe.HeadCommit.TreeID
	return nil
}

func decodePullRequestDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	if strings.TrimSpace(probe.Action) == "" || probe.Action != strings.TrimSpace(probe.Action) {
		return errors.New("pull_request action must be exact event provenance")
	}
	if probe.PullRequest == nil {
		return errors.New("pull_request object is required")
	}
	event.Ref = probe.PullRequest.Head.Ref
	if !exactNonEmptyContractString(event.Ref) {
		return errors.New("pull_request head ref must be exact event provenance")
	}
	event.HeadSHA = probe.PullRequest.Head.SHA
	if !validNonZeroBridgeGitSHA(event.HeadSHA) {
		return errors.New("pull_request head SHA must be a non-zero lowercase 40-character hex SHA")
	}
	if probe.PullRequest.Head.Repo == nil || probe.PullRequest.Head.Repo.FullName == "" {
		return errors.New("pull_request head repo is required")
	}
	if !strings.EqualFold(probe.PullRequest.Head.Repo.FullName, event.Repo) {
		return errors.New("pull_request head repo must match the target repository in the direct trigger scope")
	}
	return nil
}

func directEventEnabled(d *directTrigger, eventType string) bool {
	if d == nil {
		return false
	}
	for _, event := range d.Events {
		if event == eventType {
			return true
		}
	}
	return false
}

func (p *canaryPolicy) matchDirectSelectors(event directTriggerEvent) []*canarySelector {
	var out []*canarySelector
	for i := range p.Selectors {
		selector := &p.Selectors[i]
		if selector.matchesRepo(event.Repo) && directEventEnabled(selector.DirectTrigger, event.Event) {
			out = append(out, selector)
		}
	}
	return out
}

func directRolloutIdentity(event directTriggerEvent, trigger *directTrigger) string {
	return fmt.Sprintf("direct:%s:%s:%s", event.HeadSHA, trigger.WorkflowPath, trigger.JobID)
}

// decideDirect applies the same rollout mode machinery as workflow_job
// admission, but uses the exact source-event head plus the explicit workflow
// intent as its stable identity. Head freshness is already proven by the
// source event, so no separate current-head comparison is needed here.
func (p *canaryPolicy) decideDirect(event directTriggerEvent, selector *canarySelector) routeDecision {
	d := routeDecision{
		Mode:     string(p.DispatchMode),
		Selector: selector.Name,
		Bucket:   bucketFor(event.Repo, directRolloutIdentity(event, selector.DirectTrigger)),
	}
	inSlice := d.Bucket < p.CanaryPercent
	switch p.DispatchMode {
	case modeLive:
		d.Selected = true
		d.Reason = "live_mode"
	case modeCanary:
		d.Selected = inSlice
		if inSlice {
			d.Reason = "canary_bucket_selected"
		} else {
			d.Reason = "canary_bucket_skipped"
		}
	default:
		d.Selected = inSlice
		if inSlice {
			d.Reason = "shadow_observe_selected"
		} else {
			d.Reason = "shadow_observe_skipped"
		}
	}
	return d
}

func directAdmissionIdempotencyKey(event directTriggerEvent, trigger *directTrigger) string {
	return fmt.Sprintf("github-direct:%s:%s:%s:%s",
		strings.ToLower(event.Repo), event.HeadSHA, trigger.WorkflowPath, trigger.JobID)
}

func directPolicyDigest(trigger *directTrigger, mapping *admissionMapping) string {
	raw, _ := json.Marshal(struct {
		Trigger   *directTrigger    `json:"trigger"`
		Admission *admissionMapping `json:"admission"`
	}{Trigger: trigger, Admission: mapping})
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func directJobImpact(event directTriggerEvent, trigger *directTrigger, mapping *admissionMapping, now time.Time) *domain.JobImpact {
	closure := make([]domain.ImpactDependency, 0, len(trigger.DependencyClosure))
	for _, dep := range trigger.DependencyClosure {
		closure = append(closure, domain.ImpactDependency{Name: dep.Name, Digest: dep.Digest})
	}
	return &domain.JobImpact{
		WorkloadID:        trigger.WorkloadID,
		WorkloadVersion:   trigger.WorkloadVersion,
		Repo:              event.Repo,
		HeadSHA:           event.HeadSHA,
		TreeSHA:           event.TreeSHA,
		Command:           trigger.Command,
		LockfileDigest:    trigger.LockfileDigest,
		Platform:          trigger.Platform,
		PolicyDigest:      directPolicyDigest(trigger, mapping),
		ScanFreshnessSec:  trigger.ScanFreshnessSec,
		ScannedAt:         now.UTC().Truncate(time.Second),
		DependencyClosure: closure,
		// Direct source admission is not a change-impact scanner. Marking the
		// input unknown is deliberately conservative: it prevents silent reuse
		// while still recording exact head/tree workload identity.
		UnknownChanges: true,
	}
}

// directAdmissionReport is one fanout result. ControlJobID is the canonical
// Smart job id; SourceJobID is the workflow job id declared by the selector.
type directAdmissionReport struct {
	Selector                string        `json:"selector"`
	WorkflowPath            string        `json:"workflow_path"`
	SourceJobID             string        `json:"source_job_id"`
	Posted                  bool          `json:"posted"`
	HTTPStatus              int           `json:"http_status,omitempty"`
	ControlJobID            string        `json:"control_job_id,omitempty"`
	IdempotencyKey          string        `json:"idempotency_key,omitempty"`
	AdmissionReason         string        `json:"admission_reason,omitempty"`
	ControlPolicyHTTPStatus int           `json:"control_policy_http_status,omitempty"`
	ControlDispatchMode     string        `json:"control_dispatch_mode,omitempty"`
	Decision                routeDecision `json:"decision"`
}

func resolveDirectTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	if event.TreeSHA != "" {
		return nil
	}
	if resolver == nil {
		return errTreeResolverMissing
	}
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact commit tree: %w", err)
	}
	event.TreeSHA = tree
	return nil
}

// prepareDirectControlAdmission verifies the control-plane rollout mode once
// before a direct source fanout performs repository or workflow reads. The
// returned POST target carries expected_dispatch_mode so a later policy change
// still fails closed at the authoritative control-plane admission boundary.
func prepareDirectControlAdmission(ctx context.Context, component string, policy *canaryPolicy, event directTriggerEvent, selectors []*canarySelector, target string, client *httpclient.Client, stderr io.Writer) (string, *directAdmissionReport) {
	var preflightSelector *canarySelector
	for _, selector := range selectors {
		if selector.Admission == nil || !policy.decideDirect(event, selector).Selected {
			continue
		}
		if policy.DispatchMode == modeShadow && selector.Admission.HandoffMode != "jit_ephemeral" {
			continue
		}
		preflightSelector = selector
		break
	}
	if preflightSelector == nil {
		return target, nil
	}
	trigger := preflightSelector.DirectTrigger
	failure := func(reason string, probe admissionReport) *directAdmissionReport {
		return &directAdmissionReport{
			Selector:                preflightSelector.Name,
			WorkflowPath:            trigger.WorkflowPath,
			SourceJobID:             trigger.JobID,
			AdmissionReason:         reason,
			ControlPolicyHTTPStatus: probe.ControlPolicyHTTPStatus,
			ControlDispatchMode:     probe.ControlDispatchMode,
			Decision:                policy.decideDirect(event, preflightSelector),
		}
	}
	postTarget, err := admissionEndpointWithExpectedDispatchMode(target, policy.DispatchMode)
	if err != nil {
		warn(stderr, "chef-bridge %s: %v\n", component, err)
		return "", failure("admission_endpoint_invalid", admissionReport{})
	}
	probe := admissionReport{}
	if !verifyControlDispatchMode(ctx, component, target, policy.DispatchMode, client, &probe, stderr) {
		return "", failure(probe.AdmissionReason, probe)
	}
	return postTarget, nil
}

// executeDirectAdmissions materializes every matching explicit workflow intent
// for one direct source event. POSTs use stable idempotency and canonical
// impact input; a webhook retry after partial fanout therefore converges
// instead of duplicating successful admissions.
func executeDirectAdmissions(ctx context.Context, component string, policy *canaryPolicy, event directTriggerEvent, resolver commitTreeResolver, target string, client *httpclient.Client, stderr io.Writer) ([]directAdmissionReport, int) {
	if event.Event == "pull_request" && !supportedDirectPullRequestAction(event.Action) {
		return nil, 0
	}
	selectors := policy.matchDirectSelectors(event)
	if len(selectors) == 0 {
		return nil, 0
	}
	postTarget, preflightFailure := prepareDirectControlAdmission(ctx, component, policy, event, selectors, target, client, stderr)
	if preflightFailure != nil {
		return []directAdmissionReport{*preflightFailure}, 1
	}
	if err := resolveDirectTree(ctx, &event, resolver); err != nil {
		warn(stderr, "chef-bridge %s: %v\n", component, err)
		reason := "tree_provenance_missing"
		if errors.Is(err, errTreeResolverMissing) {
			reason = "tree_resolver_missing"
		}
		return []directAdmissionReport{{AdmissionReason: reason}}, 1
	}
	reports := make([]directAdmissionReport, 0, len(selectors))
	exitCode := 0
	for _, selector := range selectors {
		trigger := selector.DirectTrigger
		report := directAdmissionReport{
			Selector:     selector.Name,
			WorkflowPath: trigger.WorkflowPath,
			SourceJobID:  trigger.JobID,
			Decision:     policy.decideDirect(event, selector),
		}
		if !report.Decision.Selected {
			report.AdmissionReason = report.Decision.Reason
			reports = append(reports, report)
			continue
		}
		if selector.Admission == nil {
			report.AdmissionReason = "admission_mapping_missing"
			warn(stderr, "chef-bridge %s: direct trigger selector %q has no canonical admission mapping\n", component, selector.Name)
			exitCode = 1
			reports = append(reports, report)
			continue
		}
		if policy.DispatchMode == modeShadow && selector.Admission.HandoffMode != "jit_ephemeral" {
			report.AdmissionReason = "shadow_handoff_blocked"
			warn(stderr, "chef-bridge %s: shadow admission requires jit_ephemeral handoff, got %q\n", component, selector.Admission.HandoffMode)
			exitCode = 1
			reports = append(reports, report)
			continue
		}
		key := directAdmissionIdempotencyKey(event, trigger)
		report.IdempotencyKey = key
		body := admissionJobBody(selector.Admission, key)
		body.Impact = directJobImpact(event, trigger, selector.Admission, time.Now())
		resp, err := postControlJSON(ctx, component, postTarget, body, key, client, stderr)
		report.HTTPStatus = resp.status
		if err != nil {
			report.AdmissionReason = "admission_post_unverified"
			exitCode = 1
			reports = append(reports, report)
			continue
		}
		report.Posted = true
		reason, jobID, postExitCode := admissionPostResult(resp.status, resp.body)
		report.AdmissionReason = reason
		report.ControlJobID = jobID
		if postExitCode != 0 {
			exitCode = 1
		}
		reports = append(reports, report)
	}
	return reports, exitCode
}
