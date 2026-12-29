package main

import (
	"context"
	"errors"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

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

func resolveDirectWorkflowBinding(
	execution directAdmissionExecution,
	trigger *directTrigger,
) (*workflowClassificationJob, *workflowClassificationWorkflow, *portableWorkflowExecutionBinding, string, bool) {
	event := execution.event
	classifiedJob, classifiedWorkflow, classificationReason := directJobClassificationDecision(execution.classification, trigger, event.Event)
	artifactCandidate := classificationReason == "workflow_capability_blocked" &&
		classifiedJob != nil && classifiedWorkflow != nil &&
		classifiedJob.Capabilities != nil && classifiedJob.Capabilities.ActionsArtifactDependency
	if classificationReason != "" && !artifactCandidate {
		warn(execution.stderr, "chef-bridge %s: direct workflow classification blocked %q: %s\n", execution.component, trigger.JobID, classificationReason)
		return nil, nil, nil, classificationReason, false
	}
	executionBinding, err := validateDirectWorkflowCommandBinding(execution.ctx, execution.resolver, event, trigger, classifiedWorkflow)
	if err != nil {
		if artifactCandidate {
			warn(execution.stderr, "chef-bridge %s: direct workflow classification blocked %q: %s (%v)\n", execution.component, trigger.JobID, classificationReason, err)
			return nil, nil, nil, classificationReason, false
		}
		reason, unverified := directWorkflowBindingFailure(err)
		warn(execution.stderr, "chef-bridge %s: direct workflow binding blocked %q: %v\n", execution.component, trigger.JobID, err)
		return nil, nil, nil, reason, unverified
	}
	if len(executionBinding.ArtifactDownloads) > 0 || len(executionBinding.ArtifactInputs) > 0 {
		warn(execution.stderr, "chef-bridge %s: direct single-job admission blocked %q: artifact downloads require DAG batch admission with upstream job IDs\n", execution.component, trigger.JobID)
		return nil, nil, nil, "workflow_capability_blocked", false
	}
	if artifactCandidate {
		classifiedJob, classifiedWorkflow, classificationReason = directJobClassificationDecisionWithMappedArtifacts(execution.classification, trigger, event.Event, executionBinding.MappedArtifactStepCount)
		if classificationReason != "" {
			warn(execution.stderr, "chef-bridge %s: direct workflow classification blocked %q: %s\n", execution.component, trigger.JobID, classificationReason)
			return nil, nil, nil, classificationReason, false
		}
	}
	return classifiedJob, classifiedWorkflow, executionBinding, "", false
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
	classifiedJob, classifiedWorkflow, executionBinding, blockReason, unverified := resolveDirectWorkflowBinding(execution, trigger)
	if blockReason != "" {
		report.AdmissionReason = blockReason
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
	if len(executionBinding.ArtifactPaths) > 0 {
		body.Impact.ArtifactPaths = append(body.Impact.ArtifactPaths, executionBinding.ArtifactPaths...)
	}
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
