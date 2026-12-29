package direct

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func directEventEnabled(d *bridgepolicy.DirectTrigger, eventType string) bool {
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

func matchDirectSelectors(p *bridgepolicy.CanaryPolicy, event bridgepolicy.DirectTriggerEvent) []*bridgepolicy.CanarySelector {
	var out []*bridgepolicy.CanarySelector
	for i := range p.Selectors {
		selector := &p.Selectors[i]
		if selector.MatchesRepo(event.Repo) && directEventEnabled(selector.DirectTrigger, event.Event) {
			out = append(out, selector)
		}
	}
	return out
}

func directRolloutIdentity(event bridgepolicy.DirectTriggerEvent, trigger *bridgepolicy.DirectTrigger) string {
	return fmt.Sprintf("direct:%s:%s:%s", event.HeadSHA, trigger.WorkflowPath, trigger.JobID)
}

// decideDirect applies the same rollout mode machinery as workflow_job
// admission, but uses the exact source-event head plus the explicit workflow
// intent as its stable identity. Source-event freshness is not execution
// freshness: the runtime must re-check the exact freshness ref immediately
// before materialization.
func decideDirect(p *bridgepolicy.CanaryPolicy, event bridgepolicy.DirectTriggerEvent, selector *bridgepolicy.CanarySelector) bridgepolicy.RouteDecision {
	d := bridgepolicy.RouteDecision{
		Mode:     string(p.DispatchMode),
		Selector: selector.Name,
		Bucket:   bridgepolicy.BucketFor(event.Repo, directRolloutIdentity(event, selector.DirectTrigger)),
	}
	inSlice := d.Bucket < p.CanaryPercent
	switch p.DispatchMode {
	case bridgepolicy.ModeLive:
		d.Selected = true
		d.Reason = "live_mode"
	case bridgepolicy.ModeCanary:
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

func directAdmissionIdempotencyKey(event bridgepolicy.DirectTriggerEvent, trigger *bridgepolicy.DirectTrigger) string {
	sourceIdentity := event.Ref
	executionSHA := event.HeadSHA
	if event.Event == "pull_request" {
		sourceIdentity = fmt.Sprintf("pull/%d", event.PullNumber)
		executionSHA = event.MergeSHA
	}
	return fmt.Sprintf("github-direct:%s:%d:%s:%s:%s:%s:%s",
		strings.ToLower(event.Repo), event.RepositoryID, event.Event, sourceIdentity, executionSHA, trigger.WorkflowPath, trigger.JobID)
}

func directPolicyDigest(trigger *bridgepolicy.DirectTrigger, mapping *bridgepolicy.AdmissionMapping) string {
	raw, _ := json.Marshal(struct {
		Trigger   *bridgepolicy.DirectTrigger    `json:"trigger"`
		Admission *bridgepolicy.AdmissionMapping `json:"admission"`
	}{Trigger: trigger, Admission: mapping})
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func directJobImpact(event bridgepolicy.DirectTriggerEvent, trigger *bridgepolicy.DirectTrigger, mapping *bridgepolicy.AdmissionMapping, classification *bridgeworkflow.WorkflowClassificationReport, job *bridgeworkflow.WorkflowClassificationJob, workflow *bridgeworkflow.WorkflowClassificationWorkflow, executionBinding *bridgeworkflow.PortableWorkflowExecutionBinding) *domain.JobImpact {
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
		HeadSHA:               event.ExecutionHeadSHA(),
		FreshnessRef:          event.FreshnessRef,
		TreeSHA:               event.ExecutionTreeSHA(),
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

func directImpactSourceEvent(event bridgepolicy.DirectTriggerEvent, trigger *bridgepolicy.DirectTrigger, classification *bridgeworkflow.WorkflowClassificationReport, job *bridgeworkflow.WorkflowClassificationJob, workflow *bridgeworkflow.WorkflowClassificationWorkflow, concurrency *domain.ImpactWorkflowConcurrency) *domain.ImpactSourceEvent {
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

func directImpactSelectors(selectors []bridgeworkflow.WorkflowClassificationSelector) []domain.ImpactWorkflowSelector {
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

func directImpactCapabilities(capabilities *bridgeworkflow.WorkflowClassificationCapabilities) *domain.ImpactWorkflowCapabilities {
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
