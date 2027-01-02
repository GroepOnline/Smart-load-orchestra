package direct

import (
	"context"
	"errors"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// directAdmissionReport is one fanout result. ControlJobID is the canonical
// Smart job id; SourceJobID is the workflow job id declared by the selector.
type DirectAdmissionReport struct {
	Selector                string                     `json:"selector"`
	RouteID                 string                     `json:"route_id,omitempty"`
	RouteTrustClass         string                     `json:"route_trust_class,omitempty"`
	WorkflowPath            string                     `json:"workflow_path"`
	SourceJobID             string                     `json:"source_job_id"`
	Posted                  bool                       `json:"posted"`
	HTTPStatus              int                        `json:"http_status,omitempty"`
	ControlJobID            string                     `json:"control_job_id,omitempty"`
	IdempotencyKey          string                     `json:"idempotency_key,omitempty"`
	AdmissionReason         string                     `json:"admission_reason,omitempty"`
	Cancellation            *DirectCancellationReport  `json:"cancellation,omitempty"`
	ControlPolicyHTTPStatus int                        `json:"control_policy_http_status,omitempty"`
	ControlDispatchMode     string                     `json:"control_dispatch_mode,omitempty"`
	Decision                bridgepolicy.RouteDecision `json:"decision"`
}

type directAdmissionPreflight struct {
	cancellation   *DirectCancellationReport
	selectors      []*bridgepolicy.CanarySelector
	route          *bridgepolicy.DirectRouteEntry
	event          bridgepolicy.DirectTriggerEvent
	classification *bridgeworkflow.WorkflowClassificationReport
	postTarget     string
	reports        []DirectAdmissionReport
	exitCode       int
	proceed        bool
}

func directRepositoryScopeDecision(event bridgepolicy.DirectTriggerEvent) (string, bool) {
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

func supportedDirectLifecycleAction(event bridgepolicy.DirectTriggerEvent) bool {
	if event.Action == bridgepolicy.DiscoveryObservedAction {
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

func preflightDirectScopeAndRoute(component string, event bridgepolicy.DirectTriggerEvent, routeInventory *bridgepolicy.DirectRouteInventory, stderr io.Writer) (*bridgepolicy.DirectRouteEntry, *directAdmissionPreflight) {
	if reason, hard := directRepositoryScopeDecision(event); reason != "" {
		bridgecontrol.Warn(stderr, "chef-bridge %s: direct source repository scope blocked for %s: %s\n", component, event.Repo, reason)
		out := &directAdmissionPreflight{reports: []DirectAdmissionReport{{AdmissionReason: reason}}}
		if hard {
			out.exitCode = 1
		}
		return nil, out
	}
	if routeInventory == nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: ci-runners route inventory is not configured\n", component)
		return nil, &directAdmissionPreflight{
			reports:  []DirectAdmissionReport{{AdmissionReason: "route_inventory_missing"}},
			exitCode: 1,
		}
	}
	route, routeReason := routeInventory.DirectRouteForRepo(event.Repo)
	if routeReason != "" {
		bridgecontrol.Warn(stderr, "chef-bridge %s: direct source route blocked for %s: %s\n", component, event.Repo, routeReason)
		return nil, &directAdmissionPreflight{reports: []DirectAdmissionReport{{AdmissionReason: routeReason}}}
	}
	return route, nil
}

func directLifecycleCancellationReason(cancellation DirectCancellationReport) string {
	if cancellation.Cancelled > 0 {
		return "lifecycle_cancelled"
	}
	if cancellation.Matched > 0 {
		return "lifecycle_already_inactive"
	}
	return "lifecycle_no_active_jobs"
}

func preflightDirectLifecycleCancellation(ctx context.Context, component string, event bridgepolicy.DirectTriggerEvent, lifecycleKind, target string, client *httpclient.Client, stderr io.Writer) (*DirectCancellationReport, *DirectAdmissionReport, bool) {
	if event.Event != "pull_request" || (lifecycleKind != "cancellation" && event.Action != "edited") {
		return nil, nil, false
	}
	cancellation, err := cancelDirectPullRequestJobs(ctx, component, target, event, client, stderr)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: pull_request lifecycle cancellation unverified: %v\n", component, err)
		return nil, &DirectAdmissionReport{AdmissionReason: "lifecycle_cancellation_unverified"}, true
	}
	if lifecycleKind != "cancellation" {
		return &cancellation, nil, false
	}
	return &cancellation, &DirectAdmissionReport{
		AdmissionReason: directLifecycleCancellationReason(cancellation),
		Cancellation:    &cancellation,
	}, true
}

func verifyDirectAdmissionControl(ctx context.Context, component string, policy *bridgepolicy.CanaryPolicy, target string, client *httpclient.Client, stderr io.Writer) (string, *DirectAdmissionReport) {
	postTarget, err := bridgecontrol.AdmissionEndpointWithExpectedDispatchMode(target, policy.DispatchMode)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: %v\n", component, err)
		return "", &DirectAdmissionReport{AdmissionReason: "admission_endpoint_invalid"}
	}
	probe := bridgecontrol.AdmissionReport{}
	if !bridgecontrol.VerifyControlDispatchMode(ctx, component, target, policy.DispatchMode, client, &probe, stderr) {
		return "", &DirectAdmissionReport{
			AdmissionReason:         probe.AdmissionReason,
			ControlPolicyHTTPStatus: probe.ControlPolicyHTTPStatus,
			ControlDispatchMode:     probe.ControlDispatchMode,
		}
	}
	return postTarget, nil
}

func resolveDirectWorkflowClassification(ctx context.Context, component string, event *bridgepolicy.DirectTriggerEvent, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, stderr io.Writer) (*bridgeworkflow.WorkflowClassificationReport, *DirectAdmissionReport) {
	if err := ResolveDirectTree(ctx, event, resolver); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: %v\n", component, err)
		return nil, &DirectAdmissionReport{AdmissionReason: DirectProvenanceFailureReason(err)}
	}
	if classifier == nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: workflow classifier is not configured\n", component)
		return nil, &DirectAdmissionReport{AdmissionReason: "workflow_classifier_missing"}
	}
	classification, err := classifier.ClassifyWorkflow(ctx, event.Repo, event.ExecutionHeadSHA(), event.ExecutionTreeSHA())
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: workflow classification unverified: %v\n", component, err)
		return nil, &DirectAdmissionReport{AdmissionReason: "workflow_classification_unverified"}
	}
	if err := bridgeworkflow.ValidateWorkflowClassificationReport(classification, *event); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: invalid workflow classification: %v\n", component, err)
		return nil, &DirectAdmissionReport{AdmissionReason: "workflow_classification_invalid"}
	}
	if classification.Status != "OBSERVED" {
		bridgecontrol.Warn(stderr, "chef-bridge %s: workflow classification status %q is not OBSERVED\n", component, classification.Status)
		return nil, &DirectAdmissionReport{AdmissionReason: "workflow_classification_unknown"}
	}
	return classification, nil
}

func directSelectorlessLifecycleReports(cancellation *DirectCancellationReport, route *bridgepolicy.DirectRouteEntry) []DirectAdmissionReport {
	if cancellation == nil {
		return nil
	}
	return []DirectAdmissionReport{{
		RouteID:         route.ID,
		RouteTrustClass: route.TrustClass,
		AdmissionReason: "lifecycle_revalidated",
		Cancellation:    cancellation,
	}}
}

func preflightDirectAdmission(ctx context.Context, component string, policy *bridgepolicy.CanaryPolicy, event bridgepolicy.DirectTriggerEvent, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, routeInventory *bridgepolicy.DirectRouteInventory, target string, client *httpclient.Client, stderr io.Writer) directAdmissionPreflight {
	out := directAdmissionPreflight{event: event}
	if event.Event == "push" && event.Deleted {
		out.reports = []DirectAdmissionReport{{AdmissionReason: "lifecycle_not_triggered"}}
		return out
	}
	lifecycleKind := directPullRequestLifecycleKind(event)
	if lifecycleKind == "ignored" || (event.Event != "pull_request" && !supportedDirectLifecycleAction(event)) {
		return out
	}
	cancellation, cancellationReport, lifecycleDone := preflightDirectLifecycleCancellation(ctx, component, event, lifecycleKind, target, client, stderr)
	out.cancellation = cancellation
	if lifecycleDone {
		out.reports = []DirectAdmissionReport{*cancellationReport}
		if cancellationReport.AdmissionReason == "lifecycle_cancellation_unverified" {
			out.exitCode = 1
		}
		return out
	}
	if lifecycleKind != "cancellation" && (event.Event != "pull_request" || event.Action != "edited") {
		out.selectors = matchDirectSelectors(policy, event)
		if len(out.selectors) == 0 {
			return out
		}
	}
	return completeDirectAdmissionPreflight(ctx, component, policy, event, resolver, classifier, routeInventory, target, client, stderr, out)
}

func completeDirectAdmissionPreflight(ctx context.Context, component string, policy *bridgepolicy.CanaryPolicy, event bridgepolicy.DirectTriggerEvent, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, routeInventory *bridgepolicy.DirectRouteInventory, target string, client *httpclient.Client, stderr io.Writer, out directAdmissionPreflight) directAdmissionPreflight {
	route, blocked := preflightDirectScopeAndRoute(component, event, routeInventory, stderr)
	if blocked != nil {
		out.reports = blocked.reports
		out.exitCode = blocked.exitCode
		return out
	}
	postTarget, controlReport := verifyDirectAdmissionControl(ctx, component, policy, target, client, stderr)
	if controlReport != nil {
		out.reports = []DirectAdmissionReport{*controlReport}
		out.exitCode = 1
		return out
	}
	out.postTarget = postTarget
	if out.selectors == nil {
		out.selectors = matchDirectSelectors(policy, event)
	}
	if len(out.selectors) == 0 {
		out.reports = directSelectorlessLifecycleReports(out.cancellation, route)
		return out
	}
	classification, classificationReport := resolveDirectWorkflowClassification(ctx, component, &out.event, resolver, classifier, stderr)
	if classificationReport != nil {
		out.reports = []DirectAdmissionReport{*classificationReport}
		out.exitCode = 1
		return out
	}
	out.classification = classification
	out.route = route
	out.proceed = true
	return out
}

func DirectWorkflowBindingFailure(err error) (string, bool) {
	if errors.Is(err, bridgeworkflow.ErrWorkflowJobIfSkipped) {
		return "workflow_job_if_excluded", false
	}
	if errors.Is(err, bridgeworkflow.ErrWorkflowEventFilterInvalid) {
		return "workflow_filter_binding_invalid", false
	}
	if errors.Is(err, bridgeworkflow.ErrWorkflowCommandBindingUnverified) {
		return "workflow_command_binding_unverified", true
	}
	if errors.Is(err, bridgeworkflow.ErrWorkflowFilterBindingUnverified) {
		return "workflow_filter_binding_unverified", true
	}
	return "workflow_command_binding_invalid", false
}

type directAdmissionExecution struct {
	ctx            context.Context
	component      string
	policy         *bridgepolicy.CanaryPolicy
	event          bridgepolicy.DirectTriggerEvent
	resolver       bridgepolicy.CommitTreeResolver
	classification *bridgeworkflow.WorkflowClassificationReport
	postTarget     string
	client         *httpclient.Client
	stderr         io.Writer
}

func resolveDirectWorkflowBinding(
	execution directAdmissionExecution,
	trigger *bridgepolicy.DirectTrigger,
) (*bridgeworkflow.WorkflowClassificationJob, *bridgeworkflow.WorkflowClassificationWorkflow, *bridgeworkflow.PortableWorkflowExecutionBinding, string, bool) {
	event := execution.event
	classifiedJob, classifiedWorkflow, classificationReason := bridgeworkflow.DirectJobClassificationDecision(execution.classification, trigger, event.Event)
	artifactCandidate := classificationReason == "workflow_capability_blocked" &&
		classifiedJob != nil && classifiedWorkflow != nil &&
		classifiedJob.Capabilities != nil && classifiedJob.Capabilities.ActionsArtifactDependency
	if classificationReason != "" && !artifactCandidate {
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: direct workflow classification blocked %q: %s\n", execution.component, trigger.JobID, classificationReason)
		return nil, nil, nil, classificationReason, false
	}
	executionBinding, err := bridgeworkflow.ValidateDirectWorkflowCommandBinding(execution.ctx, execution.resolver, event, trigger, classifiedWorkflow)
	if err != nil {
		reason, unverified := DirectWorkflowBindingFailure(err)
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: direct workflow binding blocked %q: %v\n", execution.component, trigger.JobID, err)
		return nil, nil, nil, reason, unverified
	}
	if len(executionBinding.ArtifactDownloads) > 0 || len(executionBinding.ArtifactInputs) > 0 {
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: direct single-job admission blocked %q: artifact downloads require DAG batch admission with upstream job IDs\n", execution.component, trigger.JobID)
		return nil, nil, nil, "workflow_capability_blocked", false
	}
	if artifactCandidate {
		classifiedJob, classifiedWorkflow, classificationReason = bridgeworkflow.DirectJobClassificationDecisionWithMappedArtifacts(execution.classification, trigger, event.Event, executionBinding.MappedArtifactStepCount)
		if classificationReason != "" {
			bridgecontrol.Warn(execution.stderr, "chef-bridge %s: direct workflow classification blocked %q: %s\n", execution.component, trigger.JobID, classificationReason)
			return nil, nil, nil, classificationReason, false
		}
	}
	return classifiedJob, classifiedWorkflow, executionBinding, "", false
}

func executeDirectAdmissionSelector(execution directAdmissionExecution, route *bridgepolicy.DirectRouteEntry, selector *bridgepolicy.CanarySelector) (DirectAdmissionReport, bool) {
	trigger := selector.DirectTrigger
	policy := execution.policy
	event := execution.event
	report := DirectAdmissionReport{
		Selector:        selector.Name,
		RouteID:         route.ID,
		RouteTrustClass: route.TrustClass,
		WorkflowPath:    trigger.WorkflowPath,
		SourceJobID:     trigger.JobID,
		Decision:        decideDirect(policy, event, selector),
	}
	if !report.Decision.Selected {
		report.AdmissionReason = report.Decision.Reason
		return report, false
	}
	if selector.Admission == nil {
		report.AdmissionReason = "admission_mapping_missing"
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: direct trigger selector %q has no canonical admission mapping\n", execution.component, selector.Name)
		return report, true
	}
	if route.TrustClass != selector.Admission.TrustTier {
		report.AdmissionReason = "route_trust_mismatch"
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: route %q trust class %q does not match admission trust tier %q\n", execution.component, route.ID, route.TrustClass, selector.Admission.TrustTier)
		return report, false
	}
	classifiedJob, classifiedWorkflow, executionBinding, blockReason, unverified := resolveDirectWorkflowBinding(execution, trigger)
	if blockReason != "" {
		report.AdmissionReason = blockReason
		return report, unverified
	}
	if policy.DispatchMode == bridgepolicy.ModeShadow && selector.Admission.HandoffMode != "jit_ephemeral" {
		report.AdmissionReason = "shadow_handoff_blocked"
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: shadow admission requires jit_ephemeral handoff, got %q\n", execution.component, selector.Admission.HandoffMode)
		return report, true
	}
	key := directAdmissionIdempotencyKey(event, trigger)
	report.IdempotencyKey = key
	body := bridgecontrol.AdmissionJobBody(selector.Admission, key)
	body.ServiceRefs = executionBinding.ServiceRefs
	body.Impact = directJobImpact(event, trigger, selector.Admission, execution.classification, classifiedJob, classifiedWorkflow, executionBinding)
	if len(executionBinding.Services) > 0 {
		body.Services = sidecar.CloneServiceContainers(executionBinding.Services)
	}
	if len(executionBinding.ArtifactPaths) > 0 {
		body.Impact.ArtifactPaths = append(body.Impact.ArtifactPaths, executionBinding.ArtifactPaths...)
	}
	if len(executionBinding.CacheEntries) > 0 {
		body.Impact.CacheEntries = append(body.Impact.CacheEntries, executionBinding.CacheEntries...)
	}
	if err := domain.ValidateJobImpact(body.Impact); err != nil {
		report.AdmissionReason = "workflow_manifest_invalid"
		bridgecontrol.Warn(execution.stderr, "chef-bridge %s: canonical workflow manifest invalid for %q: %v\n", execution.component, trigger.JobID, err)
		return report, false
	}
	resp, err := bridgecontrol.PostControlJSON(execution.ctx, execution.component, execution.postTarget, body, key, execution.client, execution.stderr)
	report.HTTPStatus = resp.Status
	if err != nil {
		report.AdmissionReason = "admission_post_unverified"
		return report, true
	}
	report.Posted = true
	reason, jobID, postExitCode := bridgecontrol.AdmissionPostResult(resp.Status, resp.Body)
	report.AdmissionReason = reason
	report.ControlJobID = jobID
	return report, postExitCode != 0
}

func attachDirectCancellationEvidence(reports []DirectAdmissionReport, cancellation *DirectCancellationReport, route *bridgepolicy.DirectRouteEntry) []DirectAdmissionReport {
	if cancellation == nil {
		return reports
	}
	if len(reports) == 0 {
		return append(reports, DirectAdmissionReport{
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
func ExecuteDirectAdmissions(ctx context.Context, component string, policy *bridgepolicy.CanaryPolicy, event bridgepolicy.DirectTriggerEvent, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, routeInventory *bridgepolicy.DirectRouteInventory, target string, client *httpclient.Client, stderr io.Writer) ([]DirectAdmissionReport, int) {
	preflight := preflightDirectAdmission(ctx, component, policy, event, resolver, classifier, routeInventory, target, client, stderr)
	if !preflight.proceed {
		return preflight.reports, preflight.exitCode
	}
	event = preflight.event
	route := preflight.route
	reports := make([]DirectAdmissionReport, 0, len(preflight.selectors))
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
