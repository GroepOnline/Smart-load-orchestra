package direct

import (
	"context"
	"errors"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// webhookIngressResponse is the bounded response the ingress returns to the
// HMAC-authenticated webhook sender. It deliberately omits upstream response
// bodies; job id, idempotency key and machine reason are the evidence.
type webhookIngressResponse struct {
	Result          string                      `json:"result"`
	Error           string                      `json:"error,omitempty"`
	AdmissionReason string                      `json:"admission_reason,omitempty"`
	JobID           string                      `json:"job_id,omitempty"`
	IdempotencyKey  string                      `json:"idempotency_key,omitempty"`
	Decision        *bridgepolicy.RouteDecision `json:"decision,omitempty"`
	Results         []DirectAdmissionReport     `json:"results,omitempty"`
}

type webhookIngressHandler struct {
	policy     *bridgepolicy.CanaryPolicy
	policyPath string
	secret     []byte
	target     string

	directTrigger      bool
	treeResolver       bridgepolicy.CommitTreeResolver
	workflowClassifier bridgeworkflow.WorkflowClassifier
	routeInventory     *bridgepolicy.DirectRouteInventory
	routeInventoryPath string

	controlTimeout time.Duration
	client         *httpclient.Client
	stderr         io.Writer
}

func (h *webhookIngressHandler) admissionPolicy() (*bridgepolicy.CanaryPolicy, error) {
	if h.policyPath != "" {
		return bridgepolicy.LoadCanaryPolicy(h.policyPath)
	}
	if h.policy == nil {
		return nil, errors.New("webhook ingress policy is not configured")
	}
	return h.policy, nil
}

func (h *webhookIngressHandler) admissionRouteInventory() (*bridgepolicy.DirectRouteInventory, error) {
	if h.routeInventoryPath != "" {
		return bridgepolicy.LoadDirectRouteInventory(h.routeInventoryPath)
	}
	if h.routeInventory == nil {
		return nil, errors.New("ci-runners route inventory is not configured")
	}
	return h.routeInventory, nil
}

func (h *webhookIngressHandler) writeIngressJSON(w http.ResponseWriter, status int, body webhookIngressResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := bridgecontrol.PrintJSON(w, body); err != nil {
		log := h.stderr
		if log == nil {
			log = os.Stderr
		}
		bridgecontrol.Warn(log, "chef-bridge serve-webhook: write response: %v\n", err)
	}
}

func (h *webhookIngressHandler) writeIngressError(w http.ResponseWriter, status int, code string) {
	h.writeIngressJSON(w, status, webhookIngressResponse{Result: "error", Error: code})
}

func webhookVerificationStatus(err error) int {
	switch {
	case errors.Is(err, githubbridge.ErrPayloadTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, githubbridge.ErrMissingSecret):
		return http.StatusInternalServerError
	case errors.Is(err, githubbridge.ErrMissingSignature),
		errors.Is(err, githubbridge.ErrMalformedSignature),
		errors.Is(err, githubbridge.ErrSignatureMismatch):
		return http.StatusUnauthorized
	default:
		return http.StatusBadRequest
	}
}

func admissionIngressStatus(report bridgecontrol.AdmissionReport, exitCode int) int {
	if exitCode == 0 {
		if report.AdmissionReason == "admission_posted" {
			return http.StatusOK
		}
		return http.StatusAccepted
	}
	switch report.AdmissionReason {
	case "lifecycle_missing", "lifecycle_conflict", "lifecycle_invalid", "run_identity_missing":
		return http.StatusBadRequest
	case "admission_mapping_missing", "shadow_handoff_blocked", "admission_endpoint_invalid", "control_policy_endpoint_unverified", "control_policy_invalid", "control_policy_dispatch_mismatch":
		return http.StatusInternalServerError
	default:
		return http.StatusBadGateway
	}
}

// ServeHTTP authenticates the raw GitHub delivery before parsing it, injects
// the delivery id from the transport headers, and routes workflow_job plus
// explicitly enabled direct source events through their canonical admission
// paths. Stable canonical idempotency is intentional: a retried delivery may
// POST again after a crash, but the control plane converges it to the same job.
func (h *webhookIngressHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.writeIngressError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	payload, err := githubbridge.VerifyRequest(r, h.secret)
	if err != nil {
		status := webhookVerificationStatus(err)
		observability.AddBreadcrumb(r.Context(), "bridge.webhook", "webhook verification failed", map[string]any{"status": status})
		if status >= http.StatusInternalServerError {
			observability.CaptureError(r.Context(), err)
		}
		h.writeIngressError(w, status, "webhook_verification_failed")
		return
	}
	deliveryID := strings.TrimSpace(githubbridge.DeliveryID(r))
	if deliveryID == "" {
		h.writeIngressError(w, http.StatusBadRequest, "delivery_id_missing")
		return
	}
	if !GitHubDeliveryUUIDPattern.MatchString(deliveryID) {
		h.writeIngressError(w, http.StatusBadRequest, "delivery_id_invalid")
		return
	}
	stderr := h.stderr
	if stderr == nil {
		stderr = io.Discard
	}
	eventType := githubbridge.EventType(r)
	switch {
	case eventType == githubbridge.EventWorkflowJob:
		h.serveWorkflowJob(r.Context(), w, payload, deliveryID, stderr)
	case h.directTrigger && (eventType == "push" || eventType == "pull_request" || eventType == "merge_group"):
		h.serveDirectTrigger(w, r, eventType, payload, deliveryID, stderr)
	default:
		h.writeIngressJSON(w, http.StatusAccepted, webhookIngressResponse{
			Result:          "skipped",
			AdmissionReason: "event_ignored",
		})
	}
}

func (h *webhookIngressHandler) serveWorkflowJob(ctx context.Context, w http.ResponseWriter, payload []byte, deliveryID string, stderr io.Writer) {
	job, err := bridgepolicy.DecodeWebhookJob(payload)
	if err != nil {
		h.writeIngressError(w, http.StatusBadRequest, "payload_invalid")
		return
	}
	if job.Repo == "" {
		h.writeIngressError(w, http.StatusBadRequest, "repo_missing")
		return
	}
	job.DeliveryID = deliveryID
	policy, err := h.admissionPolicy()
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: invalid selector policy: %v\n", err)
		h.writeIngressError(w, http.StatusInternalServerError, "policy_invalid")
		return
	}
	admissionCtx, cancelAdmission := context.WithTimeout(ctx, h.controlTimeout)
	defer cancelAdmission()
	report, exitCode := bridgecontrol.ExecuteAdmission(admissionCtx, "serve-webhook", policy, job, h.target, h.client, stderr)
	result := "error"
	if exitCode == 0 {
		result = "skipped"
		if report.AdmissionReason == "admission_posted" {
			result = "admitted"
		}
	}
	h.writeIngressJSON(w, admissionIngressStatus(report, exitCode), webhookIngressResponse{
		Result:          result,
		AdmissionReason: report.AdmissionReason,
		JobID:           report.JobID,
		IdempotencyKey:  report.IdempotencyKey,
		Decision:        &report.Decision,
	})
}

func directIngressStatus(reports []DirectAdmissionReport, exitCode int) int {
	if exitCode == 0 {
		for _, report := range reports {
			if report.AdmissionReason == "admission_posted" {
				return http.StatusOK
			}
		}
		return http.StatusAccepted
	}
	for _, report := range reports {
		switch report.AdmissionReason {
		case "admission_mapping_missing", "shadow_handoff_blocked", "tree_resolver_missing", "route_inventory_missing", "admission_endpoint_invalid", "control_policy_endpoint_unverified", "control_policy_dispatch_mismatch":
			return http.StatusInternalServerError
		}
	}
	return http.StatusBadGateway
}

func directIngressResult(reports []DirectAdmissionReport, exitCode int) (string, string) {
	if exitCode != 0 {
		for _, report := range reports {
			if report.AdmissionReason != "" {
				return "error", report.AdmissionReason
			}
		}
		return "error", ""
	}
	for _, report := range reports {
		if report.AdmissionReason == "admission_posted" {
			return "admitted", "admission_posted"
		}
	}
	if len(reports) > 0 && reports[0].AdmissionReason != "" {
		return "skipped", reports[0].AdmissionReason
	}
	return "skipped", "no_selector_match"
}

func (h *webhookIngressHandler) serveDirectTrigger(w http.ResponseWriter, r *http.Request, eventType string, payload []byte, deliveryID string, stderr io.Writer) {
	event, err := decodeDirectTriggerEvent(eventType, payload, deliveryID)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: invalid direct trigger payload: %v\n", err)
		h.writeIngressError(w, http.StatusBadRequest, "direct_payload_invalid")
		return
	}
	if (event.Event == "push" && event.Deleted) || (event.Event == "pull_request" && directPullRequestLifecycleKind(event) == "ignored") || (event.Event == "merge_group" && event.Action != "checks_requested") {
		h.writeIngressJSON(w, http.StatusAccepted, webhookIngressResponse{
			Result:          "skipped",
			AdmissionReason: "lifecycle_not_triggered",
		})
		return
	}
	policy, err := h.admissionPolicy()
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: invalid selector policy: %v\n", err)
		h.writeIngressError(w, http.StatusInternalServerError, "policy_invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.controlTimeout)
	defer cancel()
	routeInventory, err := h.admissionRouteInventory()
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: invalid ci-runners route inventory: %v\n", err)
		h.writeIngressError(w, http.StatusInternalServerError, "route_inventory_invalid")
		return
	}
	reports, exitCode := ExecuteDirectAdmissions(ctx, "serve-webhook", policy, event, h.treeResolver, h.workflowClassifier, routeInventory, h.target, h.client, stderr)
	result, reason := directIngressResult(reports, exitCode)
	h.writeIngressJSON(w, directIngressStatus(reports, exitCode), webhookIngressResponse{
		Result:          result,
		AdmissionReason: reason,
		Results:         reports,
	})
}
