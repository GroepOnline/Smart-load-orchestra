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
	Event                string
	Action               string
	Repo                 string
	RepositoryID         int64
	RepositoryVisibility string
	RepositoryPrivate    bool
	DeliveryID           string
	Ref                  string
	BaseRef              string
	BaseSHA              string
	Before               string
	HeadSHA              string
	TreeSHA              string
	Forced               bool
	Deleted              bool
	Merged               bool
	MergeSHA             string
	MergeTreeSHA         string
	MergeRef             string
	FreshnessRef         string
	PullNumber           int
	Draft                *bool
	BaseRetarget         bool
}

type directTriggerProbe struct {
	Action  string `json:"action"`
	Number  int    `json:"number"`
	Changes *struct {
		Base *struct {
			Ref *struct {
				From string `json:"from"`
			} `json:"ref"`
			SHA *struct {
				From string `json:"from"`
			} `json:"sha"`
		} `json:"base"`
	} `json:"changes"`
	Ref        string             `json:"ref"`
	Before     string             `json:"before"`
	After      string             `json:"after"`
	Forced     *bool              `json:"forced"`
	Deleted    *bool              `json:"deleted"`
	Repository *webhookRepository `json:"repository"`
	HeadCommit *struct {
		ID     string `json:"id"`
		TreeID string `json:"tree_id"`
	} `json:"head_commit"`
	PullRequest *struct {
		Number int    `json:"number"`
		State  string `json:"state"`
		Draft  *bool  `json:"draft"`
		Merged *bool  `json:"merged"`
		Head   struct {
			SHA  string             `json:"sha"`
			Ref  string             `json:"ref"`
			Repo *webhookRepository `json:"repo"`
		} `json:"head"`
		Base struct {
			SHA  string             `json:"sha"`
			Ref  string             `json:"ref"`
			Repo *webhookRepository `json:"repo"`
		} `json:"base"`
	} `json:"pull_request"`
	MergeGroup *struct {
		HeadSHA    string `json:"head_sha"`
		HeadRef    string `json:"head_ref"`
		BaseSHA    string `json:"base_sha"`
		BaseRef    string `json:"base_ref"`
		HeadCommit struct {
			ID     string `json:"id"`
			TreeID string `json:"tree_id"`
		} `json:"head_commit"`
	} `json:"merge_group"`
}

type commitTreeResolver interface {
	GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error)
	GetCommitParents(ctx context.Context, owner, repo, commitSHA string) ([]string, error)
	GetRefHead(ctx context.Context, owner, repo, ref string) (string, error)
	GetFileContent(ctx context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error)
}

var (
	errTreeResolverMissing  = errors.New("direct source admission requires a configured GitHub source resolver")
	errStaleSourceHead      = errors.New("direct source event head is not the current ref head")
	errMergeRefMissing      = errors.New("direct pull_request merge ref is missing or unreadable")
	errMergeGroupRefMissing = errors.New("direct merge_group queue ref is missing or unreadable")
)

func (event directTriggerEvent) executionHeadSHA() string {
	if event.Event == "pull_request" {
		return event.MergeSHA
	}
	return event.HeadSHA
}

func (event directTriggerEvent) executionTreeSHA() string {
	if event.Event == "pull_request" {
		return event.MergeTreeSHA
	}
	return event.TreeSHA
}

func exactNonEmptyContractString(value string) bool {
	return value != "" && strings.TrimSpace(value) == value
}

func exactGitHubRepoPart(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '.' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func splitGitHubRepo(fullName string) (string, string, error) {
	parts := strings.Split(fullName, "/")
	if len(fullName) > 256 || len(parts) != 2 || !exactGitHubRepoPart(parts[0]) || !exactGitHubRepoPart(parts[1]) {
		return "", "", errors.New("repository must use exact OWNER/REPO source identity")
	}
	return parts[0], parts[1], nil
}

func validNonZeroBridgeGitSHA(value string) bool {
	return validBridgeGitSHA(value) && value != strings.Repeat("0", 40)
}

func supportedDirectPullRequestAction(action string) bool {
	switch action {
	case "opened", "reopened", "synchronize", "ready_for_review", "edited", "converted_to_draft", "closed":
		return true
	default:
		return false
	}
}

func directPullRequestLifecycleKind(event directTriggerEvent) string {
	if event.Action == discoveryObservedAction {
		return "admission"
	}
	if event.Event != "pull_request" {
		return ""
	}
	switch event.Action {
	case "opened", "reopened", "synchronize", "ready_for_review":
		return "admission"
	case "edited":
		if event.BaseRetarget {
			return "admission"
		}
		return "ignored"
	case "converted_to_draft", "closed":
		return "cancellation"
	default:
		return "ignored"
	}
}

func directRepositoryMetadata(repo *webhookRepository) (int64, string, bool, error) {
	if repo.ID <= 0 {
		return 0, "", false, errors.New("repository.id must be positive exact repository provenance")
	}
	switch repo.Visibility {
	case "public", "private", "internal":
	default:
		return 0, "", false, errors.New("repository.visibility must be exact public/private/internal provenance")
	}
	if repo.Private == nil {
		return 0, "", false, errors.New("repository.private boolean provenance is required")
	}
	if (repo.Visibility == "public") == *repo.Private {
		return 0, "", false, errors.New("repository.visibility and repository.private are internally inconsistent")
	}
	return repo.ID, repo.Visibility, *repo.Private, nil
}

func (event *directTriggerEvent) setRepositoryMetadata(repo *webhookRepository) error {
	id, visibility, private, err := directRepositoryMetadata(repo)
	if err != nil {
		return err
	}
	event.RepositoryID = id
	event.RepositoryVisibility = visibility
	event.RepositoryPrivate = private
	return nil
}

// decodeDirectTriggerEvent extracts exact source provenance from one already
// HMAC-verified push, pull_request or merge_group payload. It deliberately does
// not infer a tree for pull_request or merge-queue composition semantics:
// those require the authenticated resolver path.
func decodeDirectTriggerEvent(eventType string, data []byte, deliveryID string) (directTriggerEvent, error) {
	event := directTriggerEvent{Event: eventType, DeliveryID: strings.TrimSpace(deliveryID)}
	if eventType != "push" && eventType != "pull_request" && eventType != "merge_group" {
		return event, fmt.Errorf("unsupported direct trigger event %q", eventType)
	}
	if event.DeliveryID == "" {
		return event, errors.New("delivery id is required")
	}
	if !githubDeliveryUUIDPattern.MatchString(event.DeliveryID) {
		return event, errors.New("delivery id must be exact lowercase GitHub delivery UUID provenance")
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
	if err := event.setRepositoryMetadata(probe.Repository); err != nil {
		return event, err
	}
	event.Action = probe.Action

	var err error
	switch eventType {
	case "push":
		err = decodePushDirectEvent(&event, &probe)
	case "pull_request":
		err = decodePullRequestDirectEvent(&event, &probe)
	default:
		err = decodeMergeGroupDirectEvent(&event, &probe)
	}
	return event, err
}

func decodePushDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.Ref = probe.Ref
	if !exactNonEmptyContractString(event.Ref) || !strings.HasPrefix(event.Ref, "refs/heads/") {
		return errors.New("push ref must be exact refs/heads branch provenance")
	}
	if !domain.ValidFreshnessRef(event.Ref) {
		return errors.New("push ref must be a conservative exact refs/heads freshness ref")
	}
	event.FreshnessRef = event.Ref
	if probe.Forced == nil || probe.Deleted == nil {
		return errors.New("push forced/deleted boolean provenance is required")
	}
	event.Forced = *probe.Forced
	event.Deleted = *probe.Deleted
	if !validBridgeGitSHA(probe.Before) {
		return errors.New("push before SHA must be a lowercase 40-character hex SHA")
	}
	event.Before = probe.Before
	event.HeadSHA = probe.After
	if event.Deleted {
		if event.HeadSHA != strings.Repeat("0", 40) {
			return errors.New("deleted push after SHA must be exact zero provenance")
		}
		return nil
	}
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

// decodeMergeGroupDirectEvent validates the exact checks_requested/destroyed
// merge-queue provenance documented by GitHub. It deliberately does not infer
// which pull request or merge method produced the group: admission evidence is
// the immutable queue commit itself, while base_ref/head_ref consistency binds
// the queue branch to its target branch shape.
func decodeMergeGroupDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	if probe.Action != "checks_requested" && probe.Action != "destroyed" {
		return errors.New("merge_group action must be exact checks_requested or destroyed provenance")
	}
	if probe.MergeGroup == nil {
		return errors.New("merge_group object is required")
	}
	group := probe.MergeGroup
	event.HeadSHA = group.HeadSHA
	if !validNonZeroBridgeGitSHA(event.HeadSHA) {
		return errors.New("merge_group head_sha must be a non-zero lowercase 40-character hex SHA")
	}
	if !validNonZeroBridgeGitSHA(group.HeadCommit.ID) || group.HeadCommit.ID != event.HeadSHA {
		return errors.New("merge_group head_commit.id must equal head_sha for exact head provenance")
	}
	if !validNonZeroBridgeGitSHA(group.HeadCommit.TreeID) {
		return errors.New("merge_group head_commit.tree_id is required for exact tree provenance")
	}
	event.TreeSHA = group.HeadCommit.TreeID
	event.BaseSHA = group.BaseSHA
	if !validNonZeroBridgeGitSHA(event.BaseSHA) {
		return errors.New("merge_group base_sha must be exact non-zero lowercase provenance")
	}
	if !exactNonEmptyContractString(group.BaseRef) || !strings.HasPrefix(group.BaseRef, "refs/heads/") || !domain.ValidFreshnessRef(group.BaseRef) {
		return errors.New("merge_group base_ref must be an exact refs/heads target branch ref")
	}
	baseBranch := strings.TrimPrefix(group.BaseRef, "refs/heads/")
	event.BaseRef = baseBranch
	event.Ref = group.HeadRef
	if !exactNonEmptyContractString(event.Ref) || !domain.ValidMergeGroupRef(event.Ref) {
		return errors.New("merge_group head_ref must be an exact gh-readonly-queue ref")
	}
	expectedPrefix := "refs/heads/gh-readonly-queue/" + baseBranch + "/pr-"
	if !strings.HasPrefix(event.Ref, expectedPrefix) {
		return errors.New("merge_group head_ref must exactly encode the payload base branch")
	}
	event.FreshnessRef = event.Ref
	return nil
}

func validateEditedBaseRetarget(event *directTriggerEvent, probe *directTriggerProbe) error {
	if probe.Action != "edited" {
		return nil
	}
	previousBaseRefValid := false
	if probe.Changes != nil && probe.Changes.Base != nil && probe.Changes.Base.Ref != nil {
		previousRef := probe.Changes.Base.Ref.From
		previousBaseRefValid = exactNonEmptyContractString(previousRef) && !strings.HasPrefix(previousRef, "refs/") && domain.ValidFreshnessRef("refs/heads/"+previousRef)
	}
	baseChangeValid := probe.Changes != nil && probe.Changes.Base != nil && probe.Changes.Base.Ref != nil && probe.Changes.Base.SHA != nil &&
		previousBaseRefValid && validNonZeroBridgeGitSHA(probe.Changes.Base.SHA.From)
	if probe.Changes != nil && probe.Changes.Base != nil && !baseChangeValid {
		return errors.New("pull_request edited base retarget requires exact nonzero previous base provenance")
	}
	event.BaseRetarget = baseChangeValid
	return nil
}

func validatePullRequestLifecycleConsistency(probe *directTriggerProbe) error {
	if probe.PullRequest.Draft == nil || probe.PullRequest.Merged == nil {
		return errors.New("pull_request draft/merged boolean provenance is required")
	}
	if probe.PullRequest.State != "open" && probe.PullRequest.State != "closed" {
		return errors.New("pull_request state must be exact open/closed provenance")
	}
	if probe.Action == "closed" {
		if probe.PullRequest.State != "closed" {
			return errors.New("pull_request closed action conflicts with open state")
		}
	} else if probe.Action != "edited" && probe.PullRequest.State != "open" {
		return errors.New("pull_request non-closed action conflicts with closed state")
	}
	if probe.Action == "ready_for_review" && *probe.PullRequest.Draft {
		return errors.New("pull_request ready_for_review action conflicts with draft state")
	}
	if probe.Action == "converted_to_draft" && !*probe.PullRequest.Draft {
		return errors.New("pull_request converted_to_draft action conflicts with non-draft state")
	}
	if *probe.PullRequest.Merged && probe.Action != "closed" {
		return errors.New("pull_request merged evidence conflicts with non-closed action")
	}
	return nil
}

func decodePullRequestDirectEvent(event *directTriggerEvent, probe *directTriggerProbe) error {
	if strings.TrimSpace(probe.Action) == "" || probe.Action != strings.TrimSpace(probe.Action) {
		return errors.New("pull_request action must be exact event provenance")
	}
	if err := validateEditedBaseRetarget(event, probe); err != nil {
		return err
	}
	if probe.PullRequest == nil {
		return errors.New("pull_request object is required")
	}
	if err := validatePullRequestLifecycleConsistency(probe); err != nil {
		return err
	}
	event.Draft = probe.PullRequest.Draft
	event.Merged = *probe.PullRequest.Merged
	if err := validatePullRequestHead(event, probe); err != nil {
		return err
	}
	return validatePullRequestNumber(event, probe)
}

func validatePullRequestHead(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.Ref = probe.PullRequest.Head.Ref
	if !exactNonEmptyContractString(event.Ref) {
		return errors.New("pull_request head ref must be exact event provenance")
	}
	if strings.HasPrefix(event.Ref, "refs/") {
		return errors.New("pull_request head ref must be branch-name provenance, not a full git ref")
	}
	event.FreshnessRef = "refs/heads/" + event.Ref
	if !domain.ValidFreshnessRef(event.FreshnessRef) {
		return errors.New("pull_request head ref must form a conservative exact branch freshness ref")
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
	headID, headVisibility, headPrivate, err := directRepositoryMetadata(probe.PullRequest.Head.Repo)
	if err != nil {
		return fmt.Errorf("pull_request head repository metadata invalid: %w", err)
	}
	if headID != event.RepositoryID || headVisibility != event.RepositoryVisibility || headPrivate != event.RepositoryPrivate {
		return errors.New("pull_request head repository metadata must match the target repository")
	}
	return validatePullRequestBase(event, probe)
}

func validatePullRequestBase(event *directTriggerEvent, probe *directTriggerProbe) error {
	event.BaseSHA = probe.PullRequest.Base.SHA
	if !validNonZeroBridgeGitSHA(event.BaseSHA) {
		return errors.New("pull_request base SHA must be exact non-zero lowercase provenance")
	}
	event.BaseRef = probe.PullRequest.Base.Ref
	if !exactNonEmptyContractString(event.BaseRef) || strings.HasPrefix(event.BaseRef, "refs/") {
		return errors.New("pull_request base ref must be exact branch-name provenance")
	}
	if !domain.ValidFreshnessRef("refs/heads/" + event.BaseRef) {
		return errors.New("pull_request base ref must form a conservative exact branch freshness ref")
	}
	if probe.PullRequest.Base.Repo == nil || probe.PullRequest.Base.Repo.FullName == "" {
		return errors.New("pull_request base repo is required")
	}
	if !strings.EqualFold(probe.PullRequest.Base.Repo.FullName, event.Repo) {
		return errors.New("pull_request base repo must match the target repository in the direct trigger scope")
	}
	baseID, baseVisibility, basePrivate, err := directRepositoryMetadata(probe.PullRequest.Base.Repo)
	if err != nil {
		return fmt.Errorf("pull_request base repository metadata invalid: %w", err)
	}
	if baseID != event.RepositoryID || baseVisibility != event.RepositoryVisibility || basePrivate != event.RepositoryPrivate {
		return errors.New("pull_request base repository metadata must match the target repository")
	}
	return nil
}

func validatePullRequestNumber(event *directTriggerEvent, probe *directTriggerProbe) error {
	if probe.Number <= 0 || probe.PullRequest.Number <= 0 {
		return errors.New("pull_request outer and nested numbers must be positive exact event provenance")
	}
	if probe.Number != probe.PullRequest.Number {
		return errors.New("pull_request root and object numbers conflict")
	}
	event.PullNumber = probe.Number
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
// intent as its stable identity. Source-event freshness is not execution
// freshness: the runtime must re-check the exact freshness ref immediately
// before materialization.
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
	sourceIdentity := event.Ref
	executionSHA := event.HeadSHA
	if event.Event == "pull_request" {
		sourceIdentity = fmt.Sprintf("pull/%d", event.PullNumber)
		executionSHA = event.MergeSHA
	}
	return fmt.Sprintf("github-direct:%s:%d:%s:%s:%s:%s:%s",
		strings.ToLower(event.Repo), event.RepositoryID, event.Event, sourceIdentity, executionSHA, trigger.WorkflowPath, trigger.JobID)
}

func directPolicyDigest(trigger *directTrigger, mapping *admissionMapping) string {
	raw, _ := json.Marshal(struct {
		Trigger   *directTrigger    `json:"trigger"`
		Admission *admissionMapping `json:"admission"`
	}{Trigger: trigger, Admission: mapping})
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func directJobImpact(event directTriggerEvent, trigger *directTrigger, mapping *admissionMapping, classification *workflowClassificationReport, job *workflowClassificationJob, workflow *workflowClassificationWorkflow, executionBinding *portableWorkflowExecutionBinding) *domain.JobImpact {
	closure := make([]domain.ImpactDependency, 0, len(trigger.DependencyClosure))
	for _, dep := range trigger.DependencyClosure {
		closure = append(closure, domain.ImpactDependency{Name: dep.Name, Digest: dep.Digest})
	}
	var executionTimeoutSec *int64
	if executionBinding.ExecutionTimeoutSec != nil {
		value := *executionBinding.ExecutionTimeoutSec
		executionTimeoutSec = &value
	}
	checkoutFetchDepth := executionBinding.CheckoutFetchDepth
	toolchainRequirements := append([]domain.ImpactToolchainRequirement(nil), executionBinding.ToolchainRequirements...)
	secondaryCheckouts := append([]domain.ImpactSecondaryCheckout(nil), executionBinding.SecondaryCheckouts...)
	return &domain.JobImpact{
		WorkloadID:            trigger.WorkloadID,
		WorkloadVersion:       trigger.WorkloadVersion,
		Repo:                  event.Repo,
		RepositoryID:          event.RepositoryID,
		HeadSHA:               event.executionHeadSHA(),
		FreshnessRef:          event.FreshnessRef,
		TreeSHA:               event.executionTreeSHA(),
		Command:               executionBinding.Command,
		LockfileDigest:        trigger.LockfileDigest,
		Platform:              trigger.Platform,
		PolicyDigest:          directPolicyDigest(trigger, mapping),
		ScanFreshnessSec:      trigger.ScanFreshnessSec,
		ExecutionTimeoutSec:   executionTimeoutSec,
		CheckoutFetchDepth:    &checkoutFetchDepth,
		SecondaryCheckouts:    secondaryCheckouts,
		ToolchainRequirements: toolchainRequirements,
		// Unix epoch is the explicit no-scan sentinel: direct source admission
		// does not perform impact scanning, so there is no scan observation time
		// to attest. Keeping this deterministic prevents a changing scan timestamp
		// from pretending that a fresh impact scan exists; control-plane
		// idempotency separately treats observation-only evidence as non-identity.
		ScannedAt:         time.Unix(0, 0).UTC(),
		DependencyClosure: closure,
		// Direct source admission is not a change-impact scanner. Marking the
		// input unknown is deliberately conservative: it prevents silent reuse
		// while still recording exact head/tree workload identity.
		UnknownChanges: true,
		SourceEvent:    directImpactSourceEvent(event, trigger, classification, job, workflow, executionBinding.Concurrency),
	}
}

func directImpactSourceEvent(event directTriggerEvent, trigger *directTrigger, classification *workflowClassificationReport, job *workflowClassificationJob, workflow *workflowClassificationWorkflow, concurrency *domain.ImpactWorkflowConcurrency) *domain.ImpactSourceEvent {
	observedAt, _ := time.Parse(time.RFC3339Nano, classification.ObservedAt)
	triggerEvents := append([]string(nil), workflow.TriggerEvents...)
	findingCodes := append([]string{}, job.FindingCodes...)
	return &domain.ImpactSourceEvent{
		EventType:                   event.Event,
		Ref:                         event.Ref,
		PullNumber:                  event.PullNumber,
		WorkflowPath:                trigger.WorkflowPath,
		WorkflowJobID:               trigger.JobID,
		WorkflowBlobSHA:             workflow.BlobSHA,
		TriggerEvents:               triggerEvents,
		ExecutionSemantics:          workflow.EventSemantics[event.Event],
		SelectorState:               job.SelectorState,
		Selectors:                   directImpactSelectors(job.Selectors),
		TargetUntrustedEphemeral:    job.TargetUntrustedEphemeral,
		Capabilities:                directImpactCapabilities(job.Capabilities),
		Concurrency:                 directImpactConcurrency(concurrency),
		FindingCodes:                findingCodes,
		ClassificationMode:          classification.Mode,
		ClassificationSchemaVersion: int64(classification.SchemaVersion),
		ClassificationObservedAt:    observedAt.UTC(),
	}
}

func directImpactConcurrency(concurrency *domain.ImpactWorkflowConcurrency) *domain.ImpactWorkflowConcurrency {
	if concurrency == nil {
		return nil
	}
	return &domain.ImpactWorkflowConcurrency{Group: concurrency.Group, CancelInProgress: concurrency.CancelInProgress}
}

func directImpactSelectors(selectors []workflowClassificationSelector) []domain.ImpactWorkflowSelector {
	if selectors == nil {
		return nil
	}
	out := make([]domain.ImpactWorkflowSelector, len(selectors))
	for i, selector := range selectors {
		out[i].Labels = append([]string{}, selector.Labels...)
		if selector.Group != nil {
			group := *selector.Group
			out[i].Group = &group
		}
	}
	return out
}

func directImpactCapabilities(capabilities *workflowClassificationCapabilities) *domain.ImpactWorkflowCapabilities {
	if capabilities == nil {
		return nil
	}
	return &domain.ImpactWorkflowCapabilities{
		WritePermissions:            append([]string{}, capabilities.WritePermissions...),
		PermissionResolution:        capabilities.PermissionResolution,
		PermissionScopeUnknown:      capabilities.PermissionScopeUnknown,
		Environment:                 capabilities.Environment,
		SecretReferences:            append([]string{}, capabilities.SecretReferences...),
		SecretsInherit:              capabilities.SecretsInherit,
		DeployOrHostControlLanguage: capabilities.DeployOrHostControlLanguage,
		SudoOrDockerLanguage:        capabilities.SudoOrDockerLanguage,
		ActionsArtifactDependency:   capabilities.ActionsArtifactDependency,
		ActionsArtifactStepCount:    capabilities.ActionsArtifactStepCount,
		ProvenanceAttestation:       capabilities.ProvenanceAttestation,
	}
}

// directAdmissionReport is one fanout result. ControlJobID is the canonical
// Smart job id; SourceJobID is the workflow job id declared by the selector.
type directAdmissionReport struct {
	Selector                string                    `json:"selector"`
	RouteID                 string                    `json:"route_id,omitempty"`
	RouteTrustClass         string                    `json:"route_trust_class,omitempty"`
	WorkflowPath            string                    `json:"workflow_path"`
	SourceJobID             string                    `json:"source_job_id"`
	Posted                  bool                      `json:"posted"`
	HTTPStatus              int                       `json:"http_status,omitempty"`
	ControlJobID            string                    `json:"control_job_id,omitempty"`
	IdempotencyKey          string                    `json:"idempotency_key,omitempty"`
	AdmissionReason         string                    `json:"admission_reason,omitempty"`
	Cancellation            *directCancellationReport `json:"cancellation,omitempty"`
	ControlPolicyHTTPStatus int                       `json:"control_policy_http_status,omitempty"`
	ControlDispatchMode     string                    `json:"control_dispatch_mode,omitempty"`
	Decision                routeDecision             `json:"decision"`
}

func resolveDirectTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	if resolver == nil {
		return errTreeResolverMissing
	}
	switch event.Event {
	case "pull_request":
		return resolvePullRequestMergeTree(ctx, event, resolver)
	case "merge_group":
		return resolveMergeGroupTree(ctx, event, resolver)
	default:
		return resolvePushDirectTree(ctx, event, resolver)
	}
}

func resolvePushDirectTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if event.FreshnessRef == "" {
		return errors.New("direct source freshness ref is required for admission-time head readback")
	}
	current, err := resolver.GetRefHead(ctx, owner, repo, event.FreshnessRef)
	if err != nil {
		return fmt.Errorf("resolve current source ref head: %w", err)
	}
	if current != event.HeadSHA {
		return fmt.Errorf("%w: %s points to %s, not event head %s", errStaleSourceHead, event.FreshnessRef, current, event.HeadSHA)
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact commit tree: %w", err)
	}
	if event.TreeSHA != "" && event.TreeSHA != tree {
		return fmt.Errorf("source-carried tree %s does not match authenticated readback tree %s", event.TreeSHA, tree)
	}
	event.TreeSHA = tree
	return nil
}

// resolvePullRequestMergeTree binds the signed candidate/base provenance to
// the exact immutable merge commit GitHub exposes for pull_request execution.
// GitHub uses the workflow file and checkout at refs/pull/<n>/merge, not the
// candidate branch head. The merge commit is accepted only when its immutable
// parents are exactly [base SHA, candidate head SHA]; a moved or missing merge
// ref therefore fails closed instead of approximating candidate execution.
func resolvePullRequestMergeTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if event.PullNumber <= 0 || !validNonZeroBridgeGitSHA(event.HeadSHA) || !validNonZeroBridgeGitSHA(event.BaseSHA) {
		return errors.New("pull_request merge resolution requires exact positive pull number and non-zero base/head provenance")
	}
	mergeRef := "refs/pull/" + fmt.Sprintf("%d", event.PullNumber) + "/merge"
	if !domain.ValidPullMergeRef(mergeRef) {
		return errors.New("pull_request merge resolution produced an invalid merge ref")
	}
	mergeSHA, err := resolver.GetRefHead(ctx, owner, repo, mergeRef)
	if err != nil {
		return fmt.Errorf("%w: resolve %s: %v", errMergeRefMissing, mergeRef, err)
	}
	parents, err := resolver.GetCommitParents(ctx, owner, repo, mergeSHA)
	if err != nil {
		return fmt.Errorf("resolve exact pull_request merge commit parents: %w", err)
	}
	if len(parents) != 2 || parents[0] != event.BaseSHA || parents[1] != event.HeadSHA {
		return fmt.Errorf("%w: %s commit %s parents do not exactly bind base %s and candidate head %s", errStaleSourceHead, mergeRef, mergeSHA, event.BaseSHA, event.HeadSHA)
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, mergeSHA)
	if err != nil {
		return fmt.Errorf("resolve exact pull_request merge commit tree: %w", err)
	}
	event.MergeSHA = mergeSHA
	event.MergeTreeSHA = tree
	event.MergeRef = mergeRef
	event.FreshnessRef = mergeRef
	return nil
}

// resolveMergeGroupTree binds signed merge-queue provenance to the immutable
// queue commit. The temporary queue ref must still point at the signed head at
// admission time, the authenticated commit must have the payload base SHA as
// its first parent because GitHub defines base_sha as the merge group's parent
// commit, and the authenticated tree must equal the signed tree. Additional
// queue composition parents are not interpreted as per-pull-request evidence.
func resolveMergeGroupTree(ctx context.Context, event *directTriggerEvent, resolver commitTreeResolver) error {
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if !domain.ValidMergeGroupRef(event.FreshnessRef) || event.FreshnessRef != event.Ref {
		return errors.New("merge_group resolution requires exact queue-ref freshness provenance")
	}
	current, err := resolver.GetRefHead(ctx, owner, repo, event.FreshnessRef)
	if err != nil {
		return fmt.Errorf("%w: resolve %s: %v", errMergeGroupRefMissing, event.FreshnessRef, err)
	}
	if current != event.HeadSHA {
		return fmt.Errorf("%w: %s points to %s, not event head %s", errStaleSourceHead, event.FreshnessRef, current, event.HeadSHA)
	}
	parents, err := resolver.GetCommitParents(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact merge_group commit parents: %w", err)
	}
	if len(parents) == 0 || parents[0] != event.BaseSHA {
		return fmt.Errorf("%w: merge_group commit %s first parent does not exactly bind payload parent %s", errStaleSourceHead, event.HeadSHA, event.BaseSHA)
	}
	tree, err := resolver.GetCommitTree(ctx, owner, repo, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("resolve exact merge_group commit tree: %w", err)
	}
	if event.TreeSHA != tree {
		return fmt.Errorf("merge_group source-carried tree %s does not match authenticated readback tree %s", event.TreeSHA, tree)
	}
	return nil
}

func directProvenanceFailureReason(err error) string {
	switch {
	case errors.Is(err, errTreeResolverMissing):
		return "tree_resolver_missing"
	case errors.Is(err, errStaleSourceHead):
		return "stale_source_head"
	case errors.Is(err, errMergeRefMissing):
		return "merge_ref_missing"
	case errors.Is(err, errMergeGroupRefMissing):
		return "merge_group_ref_missing"
	default:
		return "source_provenance_missing"
	}
}

type directAdmissionPreflight struct {
	cancellation   *directCancellationReport
	selectors      []*canarySelector
	route          *directRouteEntry
	event          directTriggerEvent
	classification *workflowClassificationReport
	postTarget     string
	reports        []directAdmissionReport
	exitCode       int
	proceed        bool
}

func directRepositoryScopeDecision(event directTriggerEvent) (string, bool) {
	switch event.RepositoryVisibility {
	case "":
		return "repository_visibility_missing", true
	case "public", "private", "internal":
	default:
		return "repository_visibility_invalid", true
	}
	if event.RepositoryVisibility == "public" {
		return "repository_visibility_blocked", false
	}
	return "", false
}

func supportedDirectLifecycleAction(event directTriggerEvent) bool {
	if event.Action == discoveryObservedAction {
		return true
	}
	switch event.Event {
	case "pull_request":
		return supportedDirectPullRequestAction(event.Action)
	case "merge_group":
		return event.Action == "checks_requested"
	default:
		return true
	}
}

func preflightDirectScopeAndRoute(component string, event directTriggerEvent, routeInventory *directRouteInventory, stderr io.Writer) (*directRouteEntry, *directAdmissionPreflight) {
	if reason, hard := directRepositoryScopeDecision(event); reason != "" {
		warn(stderr, "chef-bridge %s: direct source repository scope blocked for %s: %s\n", component, event.Repo, reason)
		out := &directAdmissionPreflight{reports: []directAdmissionReport{{AdmissionReason: reason}}}
		if hard {
			out.exitCode = 1
		}
		return nil, out
	}
	if routeInventory == nil {
		warn(stderr, "chef-bridge %s: ci-runners route inventory is not configured\n", component)
		return nil, &directAdmissionPreflight{
			reports:  []directAdmissionReport{{AdmissionReason: "route_inventory_missing"}},
			exitCode: 1,
		}
	}
	route, routeReason := routeInventory.directRouteForRepo(event.Repo)
	if routeReason != "" {
		warn(stderr, "chef-bridge %s: direct source route blocked for %s: %s\n", component, event.Repo, routeReason)
		return nil, &directAdmissionPreflight{reports: []directAdmissionReport{{AdmissionReason: routeReason}}}
	}
	return route, nil
}

func directLifecycleCancellationReason(cancellation directCancellationReport) string {
	if cancellation.Cancelled > 0 {
		return "lifecycle_cancelled"
	}
	if cancellation.Matched > 0 {
		return "lifecycle_already_inactive"
	}
	return "lifecycle_no_active_jobs"
}

func preflightDirectLifecycleCancellation(ctx context.Context, component string, event directTriggerEvent, lifecycleKind, target string, client *httpclient.Client, stderr io.Writer) (*directCancellationReport, *directAdmissionReport, bool) {
	if event.Event != "pull_request" || (lifecycleKind != "cancellation" && event.Action != "edited") {
		return nil, nil, false
	}
	cancellation, err := cancelDirectPullRequestJobs(ctx, component, target, event, client, stderr)
	if err != nil {
		warn(stderr, "chef-bridge %s: pull_request lifecycle cancellation unverified: %v\n", component, err)
		return nil, &directAdmissionReport{AdmissionReason: "lifecycle_cancellation_unverified"}, true
	}
	if lifecycleKind != "cancellation" {
		return &cancellation, nil, false
	}
	return &cancellation, &directAdmissionReport{
		AdmissionReason: directLifecycleCancellationReason(cancellation),
		Cancellation:    &cancellation,
	}, true
}

func verifyDirectAdmissionControl(ctx context.Context, component string, policy *canaryPolicy, target string, client *httpclient.Client, stderr io.Writer) (string, *directAdmissionReport) {
	postTarget, err := admissionEndpointWithExpectedDispatchMode(target, policy.DispatchMode)
	if err != nil {
		warn(stderr, "chef-bridge %s: %v\n", component, err)
		return "", &directAdmissionReport{AdmissionReason: "admission_endpoint_invalid"}
	}
	probe := admissionReport{}
	if !verifyControlDispatchMode(ctx, component, target, policy.DispatchMode, client, &probe, stderr) {
		return "", &directAdmissionReport{
			AdmissionReason:         probe.AdmissionReason,
			ControlPolicyHTTPStatus: probe.ControlPolicyHTTPStatus,
			ControlDispatchMode:     probe.ControlDispatchMode,
		}
	}
	return postTarget, nil
}

func resolveDirectWorkflowClassification(ctx context.Context, component string, event *directTriggerEvent, resolver commitTreeResolver, classifier workflowClassifier, stderr io.Writer) (*workflowClassificationReport, *directAdmissionReport) {
	if err := resolveDirectTree(ctx, event, resolver); err != nil {
		warn(stderr, "chef-bridge %s: %v\n", component, err)
		return nil, &directAdmissionReport{AdmissionReason: directProvenanceFailureReason(err)}
	}
	if classifier == nil {
		warn(stderr, "chef-bridge %s: workflow classifier is not configured\n", component)
		return nil, &directAdmissionReport{AdmissionReason: "workflow_classifier_missing"}
	}
	classification, err := classifier.ClassifyWorkflow(ctx, event.Repo, event.executionHeadSHA(), event.executionTreeSHA())
	if err != nil {
		warn(stderr, "chef-bridge %s: workflow classification unverified: %v\n", component, err)
		return nil, &directAdmissionReport{AdmissionReason: "workflow_classification_unverified"}
	}
	if err := validateWorkflowClassificationReport(classification, *event); err != nil {
		warn(stderr, "chef-bridge %s: invalid workflow classification: %v\n", component, err)
		return nil, &directAdmissionReport{AdmissionReason: "workflow_classification_invalid"}
	}
	if classification.Status != "OBSERVED" {
		warn(stderr, "chef-bridge %s: workflow classification status %q is not OBSERVED\n", component, classification.Status)
		return nil, &directAdmissionReport{AdmissionReason: "workflow_classification_unknown"}
	}
	return classification, nil
}

func directSelectorlessLifecycleReports(cancellation *directCancellationReport, route *directRouteEntry) []directAdmissionReport {
	if cancellation == nil {
		return nil
	}
	return []directAdmissionReport{{
		RouteID:         route.ID,
		RouteTrustClass: route.TrustClass,
		AdmissionReason: "lifecycle_revalidated",
		Cancellation:    cancellation,
	}}
}

func preflightDirectAdmission(ctx context.Context, component string, policy *canaryPolicy, event directTriggerEvent, resolver commitTreeResolver, classifier workflowClassifier, routeInventory *directRouteInventory, target string, client *httpclient.Client, stderr io.Writer) directAdmissionPreflight {
	out := directAdmissionPreflight{event: event}
	if event.Event == "push" && event.Deleted {
		out.reports = []directAdmissionReport{{AdmissionReason: "lifecycle_not_triggered"}}
		return out
	}
	lifecycleKind := directPullRequestLifecycleKind(event)
	if lifecycleKind == "ignored" || (event.Event != "pull_request" && !supportedDirectLifecycleAction(event)) {
		return out
	}
	cancellation, cancellationReport, lifecycleDone := preflightDirectLifecycleCancellation(ctx, component, event, lifecycleKind, target, client, stderr)
	out.cancellation = cancellation
	if lifecycleDone {
		out.reports = []directAdmissionReport{*cancellationReport}
		if cancellationReport.AdmissionReason == "lifecycle_cancellation_unverified" {
			out.exitCode = 1
		}
		return out
	}
	if lifecycleKind != "cancellation" && (event.Event != "pull_request" || event.Action != "edited") {
		out.selectors = policy.matchDirectSelectors(event)
		if len(out.selectors) == 0 {
			return out
		}
	}
	return completeDirectAdmissionPreflight(ctx, component, policy, event, resolver, classifier, routeInventory, target, client, stderr, out)
}

func completeDirectAdmissionPreflight(ctx context.Context, component string, policy *canaryPolicy, event directTriggerEvent, resolver commitTreeResolver, classifier workflowClassifier, routeInventory *directRouteInventory, target string, client *httpclient.Client, stderr io.Writer, out directAdmissionPreflight) directAdmissionPreflight {
	route, blocked := preflightDirectScopeAndRoute(component, event, routeInventory, stderr)
	if blocked != nil {
		out.reports = blocked.reports
		out.exitCode = blocked.exitCode
		return out
	}
	postTarget, controlReport := verifyDirectAdmissionControl(ctx, component, policy, target, client, stderr)
	if controlReport != nil {
		out.reports = []directAdmissionReport{*controlReport}
		out.exitCode = 1
		return out
	}
	out.postTarget = postTarget
	if out.selectors == nil {
		out.selectors = policy.matchDirectSelectors(event)
	}
	if len(out.selectors) == 0 {
		out.reports = directSelectorlessLifecycleReports(out.cancellation, route)
		return out
	}
	classification, classificationReport := resolveDirectWorkflowClassification(ctx, component, &out.event, resolver, classifier, stderr)
	if classificationReport != nil {
		out.reports = []directAdmissionReport{*classificationReport}
		out.exitCode = 1
		return out
	}
	out.classification = classification
	out.route = route
	out.proceed = true
	return out
}

func directWorkflowBindingFailure(err error) (string, bool) {
	if errors.Is(err, errWorkflowJobIfSkipped) {
		return "workflow_job_if_excluded", false
	}
	if errors.Is(err, errWorkflowEventFilterInvalid) {
		return "workflow_filter_binding_invalid", false
	}
	if errors.Is(err, errWorkflowCommandBindingUnverified) {
		return "workflow_command_binding_unverified", true
	}
	if errors.Is(err, errWorkflowFilterBindingUnverified) {
		return "workflow_filter_binding_unverified", true
	}
	return "workflow_command_binding_invalid", false
}

type directAdmissionExecution struct {
	ctx            context.Context
	component      string
	policy         *canaryPolicy
	event          directTriggerEvent
	resolver       commitTreeResolver
	classification *workflowClassificationReport
	postTarget     string
	client         *httpclient.Client
	stderr         io.Writer
}

func executeDirectAdmissionSelector(execution directAdmissionExecution, route *directRouteEntry, selector *canarySelector) (directAdmissionReport, bool) {
	trigger := selector.DirectTrigger
	policy := execution.policy
	event := execution.event
	report := directAdmissionReport{
		Selector:        selector.Name,
		RouteID:         route.ID,
		RouteTrustClass: route.TrustClass,
		WorkflowPath:    trigger.WorkflowPath,
		SourceJobID:     trigger.JobID,
		Decision:        policy.decideDirect(event, selector),
	}
	if !report.Decision.Selected {
		report.AdmissionReason = report.Decision.Reason
		return report, false
	}
	if selector.Admission == nil {
		report.AdmissionReason = "admission_mapping_missing"
		warn(execution.stderr, "chef-bridge %s: direct trigger selector %q has no canonical admission mapping\n", execution.component, selector.Name)
		return report, true
	}
	if route.TrustClass != selector.Admission.TrustTier {
		report.AdmissionReason = "route_trust_mismatch"
		warn(execution.stderr, "chef-bridge %s: route %q trust class %q does not match admission trust tier %q\n", execution.component, route.ID, route.TrustClass, selector.Admission.TrustTier)
		return report, false
	}
	classifiedJob, classifiedWorkflow, classificationReason := directJobClassificationDecision(execution.classification, trigger, event.Event)
	if classificationReason != "" {
		report.AdmissionReason = classificationReason
		warn(execution.stderr, "chef-bridge %s: direct workflow classification blocked %q: %s\n", execution.component, trigger.JobID, classificationReason)
		return report, false
	}
	executionBinding, err := validateDirectWorkflowCommandBinding(execution.ctx, execution.resolver, event, trigger, classifiedWorkflow)
	if err != nil {
		reason, unverified := directWorkflowBindingFailure(err)
		report.AdmissionReason = reason
		warn(execution.stderr, "chef-bridge %s: direct workflow binding blocked %q: %v\n", execution.component, trigger.JobID, err)
		return report, unverified
	}
	if policy.DispatchMode == modeShadow && selector.Admission.HandoffMode != "jit_ephemeral" {
		report.AdmissionReason = "shadow_handoff_blocked"
		warn(execution.stderr, "chef-bridge %s: shadow admission requires jit_ephemeral handoff, got %q\n", execution.component, selector.Admission.HandoffMode)
		return report, true
	}
	key := directAdmissionIdempotencyKey(event, trigger)
	report.IdempotencyKey = key
	body := admissionJobBody(selector.Admission, key)
	body.Impact = directJobImpact(event, trigger, selector.Admission, execution.classification, classifiedJob, classifiedWorkflow, executionBinding)
	if err := domain.ValidateJobImpact(body.Impact); err != nil {
		report.AdmissionReason = "workflow_manifest_invalid"
		warn(execution.stderr, "chef-bridge %s: canonical workflow manifest invalid for %q: %v\n", execution.component, trigger.JobID, err)
		return report, false
	}
	resp, err := postControlJSON(execution.ctx, execution.component, execution.postTarget, body, key, execution.client, execution.stderr)
	report.HTTPStatus = resp.status
	if err != nil {
		report.AdmissionReason = "admission_post_unverified"
		return report, true
	}
	report.Posted = true
	reason, jobID, postExitCode := admissionPostResult(resp.status, resp.body)
	report.AdmissionReason = reason
	report.ControlJobID = jobID
	return report, postExitCode != 0
}

func attachDirectCancellationEvidence(reports []directAdmissionReport, cancellation *directCancellationReport, route *directRouteEntry) []directAdmissionReport {
	if cancellation == nil {
		return reports
	}
	if len(reports) == 0 {
		return append(reports, directAdmissionReport{
			RouteID:         route.ID,
			RouteTrustClass: route.TrustClass,
			AdmissionReason: "lifecycle_revalidated",
			Cancellation:    cancellation,
		})
	}
	if reports[0].Cancellation == nil {
		reports[0].Cancellation = cancellation
	}
	return reports
}

// executeDirectAdmissions materializes every matching explicit workflow intent
// for one direct source event. POSTs use stable idempotency and canonical
// impact input; a webhook retry after partial fanout therefore converges
// instead of duplicating successful admissions.
func executeDirectAdmissions(ctx context.Context, component string, policy *canaryPolicy, event directTriggerEvent, resolver commitTreeResolver, classifier workflowClassifier, routeInventory *directRouteInventory, target string, client *httpclient.Client, stderr io.Writer) ([]directAdmissionReport, int) {
	preflight := preflightDirectAdmission(ctx, component, policy, event, resolver, classifier, routeInventory, target, client, stderr)
	if !preflight.proceed {
		return preflight.reports, preflight.exitCode
	}
	event = preflight.event
	route := preflight.route
	reports := make([]directAdmissionReport, 0, len(preflight.selectors))
	exitCode := 0
	execution := directAdmissionExecution{
		ctx:            ctx,
		component:      component,
		policy:         policy,
		event:          event,
		resolver:       resolver,
		classification: preflight.classification,
		postTarget:     preflight.postTarget,
		client:         client,
		stderr:         stderr,
	}
	for _, selector := range preflight.selectors {
		report, failed := executeDirectAdmissionSelector(execution, route, selector)
		if failed {
			exitCode = 1
		}
		reports = append(reports, report)
	}
	return attachDirectCancellationEvidence(reports, preflight.cancellation, route), exitCode
}
