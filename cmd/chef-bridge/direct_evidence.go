package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
