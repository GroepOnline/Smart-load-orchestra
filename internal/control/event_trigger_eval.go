package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

// TriggerEventInput describes a verified inbound webhook or internal outbox
// event evaluated against persisted EventTrigger rules.
type TriggerEventInput struct {
	EventID         string
	Source          domain.EventTriggerSource
	TenantID        string
	EventType       string
	AdditionalTypes []string
	RawSource       string
	Subject         string
	Label           string
	Labels          map[string]string
	HopDepth        int
}

// TriggerEvalResult summarizes the outcome of evaluating EventTrigger rules
// for one event.
type TriggerEvalResult struct {
	MatchedTriggers int      `json:"matched_triggers"`
	AdmittedJobIDs  []string `json:"admitted_job_ids,omitempty"`
	SkippedLoop     int      `json:"skipped_loop,omitempty"`
}

// InternalEventEvalOutcome captures the evaluation result for one event in a batch.
type InternalEventEvalOutcome struct {
	EventID string
	Result  TriggerEvalResult
	Err     error
}

func eventTriggerIdempotencyKey(triggerID, eventID string) string {
	return fmt.Sprintf("trg:%s:%s", triggerID, eventID)
}

// EvaluateEventTriggers matches enabled EventTrigger rules for input, enforces
// tenant isolation and bounded trigger hop limits, and admits matched jobs or
// DAG workflows with deterministic per-event idempotency keys.
func (s *eventTriggerService) EvaluateEventTriggers(ctx context.Context, input TriggerEventInput) (TriggerEvalResult, error) {
	var res TriggerEvalResult
	if strings.TrimSpace(input.EventID) == "" || !input.Source.Valid() || strings.TrimSpace(input.EventType) == "" {
		return res, nil
	}
	// Fail closed on tenant isolation: never match rules without a verified tenant.
	if strings.TrimSpace(input.TenantID) == "" {
		return res, nil
	}
	triggers, err := s.listEnabledEventTriggersForEvent(ctx, input.Source, input.TenantID)
	if err != nil {
		return res, err
	}
	var errs []error
	for _, trg := range triggers {
		if !eventTriggerMatches(trg, input) {
			continue
		}
		res.MatchedTriggers++
		if input.HopDepth >= trg.EffectiveMaxTriggerDepth() {
			res.SkippedLoop++
			continue
		}
		if err := s.svc.enforceTemplateConstraintsWithPrefetch(ctx, trg.JobTemplate, trg.WorkflowTemplate, nil); err != nil {
			errs = append(errs, fmt.Errorf("trigger %s constraint failed: %w", trg.ID, err))
			continue
		}
		baseKey := eventTriggerIdempotencyKey(trg.ID, input.EventID)
		triggerCtx := buildEventTriggerContext(trg, input)
		_, jobIDs, err := s.svc.admitWorkflowOrJobWithTrigger(ctx, trg.JobTemplate, trg.WorkflowTemplate, baseKey, false, triggerCtx, trg.TriggerContextBindings)
		if err != nil {
			errs = append(errs, fmt.Errorf("trigger %s admission failed: %w", trg.ID, err))
			continue
		}
		res.AdmittedJobIDs = append(res.AdmittedJobIDs, jobIDs...)
	}
	return res, errors.Join(errs...)
}

// EvaluateInternalEvent evaluates matching internal_event EventTrigger rules
// for one outbox domain.Event (including job.dependency_failed, terminal job
// completion/failure/cancellation events, and verified inbound webhook events).
func (s *eventTriggerService) EvaluateInternalEvent(ctx context.Context, ev domain.Event) (TriggerEvalResult, error) {
	if isTriggerableWebhookOutboxEvent(ev) {
		return s.evaluateWebhookOutboxEvent(ctx, ev)
	}
	if ev.Provenance != domain.EventProvenanceInternal || !isTriggerableInternalEvent(ev.Type) {
		return TriggerEvalResult{}, nil
	}
	return s.evaluateInternalEventWithPrefetch(ctx, ev, nil, nil)
}

// EvaluateInternalEventsBatch evaluates a batch of internal and verified
// webhook outbox events using batched job and hop-depth prefetching, returning
// one outcome per input event. A non-nil error indicates a batch-level prefetch
// failure that should be retried without acknowledging the batch.
func (s *eventTriggerService) EvaluateInternalEventsBatch(ctx context.Context, events []domain.Event) ([]InternalEventEvalOutcome, error) {
	if len(events) == 0 {
		return nil, nil
	}
	prefetched, err := s.prefetchJobsForInternalEvents(ctx, events)
	if err != nil {
		return nil, err
	}
	var prefetchedHopDepths map[string]int
	if prefetched != nil {
		prefetchedHopDepths = s.computeJobTriggerHopDepthsBatch(ctx, prefetched.jobs)
	}
	outcomes := make([]InternalEventEvalOutcome, len(events))
	for i, ev := range events {
		outcomes[i].EventID = ev.ID
		if isTriggerableWebhookOutboxEvent(ev) {
			res, evalErr := s.evaluateWebhookOutboxEvent(ctx, ev)
			outcomes[i].Result = res
			outcomes[i].Err = evalErr
			continue
		}
		if ev.Provenance != domain.EventProvenanceInternal || !isTriggerableInternalEvent(ev.Type) {
			continue
		}
		res, evalErr := s.evaluateInternalEventWithPrefetch(ctx, ev, prefetched, prefetchedHopDepths)
		outcomes[i].Result = res
		outcomes[i].Err = evalErr
	}
	return outcomes, nil
}

func isTriggerableInternalEvent(eventType string) bool {
	switch eventType {
	case "job.dependency_failed", "job.completed", "job.succeeded", "job.failed", "job.cancelled", "attempt.completed":
		return true
	default:
		return false
	}
}

func derivedTerminalJobEventTypes(ev domain.Event, job domain.Job) []string {
	if ev.Type != "attempt.completed" {
		return nil
	}
	switch job.State {
	case domain.JobSucceeded:
		return []string{"job.succeeded", "job.completed"}
	case domain.JobFailed:
		return []string{"job.failed", "job.completed"}
	case domain.JobCancelled:
		return []string{"job.cancelled", "job.completed"}
	default:
		return nil
	}
}

func (s *eventTriggerService) computeJobTriggerHopDepth(ctx context.Context, job domain.Job) int {
	j := job
	depths := s.computeJobTriggerHopDepthsBatch(ctx, map[string]*domain.Job{job.ID: &j})
	return depths[job.ID]
}

func parseTriggerEventIDFromIdempotencyKey(idemKey string) (string, bool) {
	rest, ok := strings.CutPrefix(idemKey, "trg:")
	if !ok {
		return "", false
	}
	_, afterTriggerID, ok := strings.Cut(rest, ":")
	if !ok || afterTriggerID == "" {
		return "", false
	}
	if eventID, _, hasStep := strings.Cut(afterTriggerID, ":step:"); hasStep {
		return eventID, eventID != ""
	}
	return afterTriggerID, true
}

func (s *eventTriggerService) listAllEventTriggers(ctx context.Context) ([]domain.EventTrigger, error) {
	var all []domain.EventTrigger
	cursor := ""
	for {
		raws, next, err := s.svc.deps.Entities.Scan(ctx, domain.KindEventTrigger, cursor, s.svc.cfg.MaxPageLimit)
		if err != nil {
			return nil, translateError(err)
		}
		for _, raw := range raws {
			var trg domain.EventTrigger
			if err := json.Unmarshal(raw, &trg); err != nil {
				return nil, fmt.Errorf("control: decode event trigger: %w", err)
			}
			all = append(all, trg)
		}
		if next == "" {
			return all, nil
		}
		cursor = next
	}
}

func eventTriggerMatches(trg domain.EventTrigger, input TriggerEventInput) bool {
	if !trg.Enabled || trg.EventSource != input.Source {
		return false
	}
	if trg.TenantID != input.TenantID {
		return false
	}
	if !eventTriggerMatchesType(trg.EventTypes, input) {
		return false
	}
	return eventTriggerMatchesFilter(trg.Filter, input)
}

func eventTriggerMatchesType(patterns []string, input TriggerEventInput) bool {
	candidates := make([]string, 0, 2+len(input.AdditionalTypes))
	candidates = append(candidates, input.EventType)
	candidates = append(candidates, input.AdditionalTypes...)
	wildcardSource := ""
	if input.RawSource != "" {
		wildcardSource = input.RawSource + ".*"
	}
	for _, p := range patterns {
		if p == "*" || (wildcardSource != "" && p == wildcardSource) {
			return true
		}
		if prefix, isPrefix := strings.CutSuffix(p, ".*"); isPrefix && prefix != "" {
			dotPrefix := prefix + "."
			for _, c := range candidates {
				if strings.HasPrefix(c, dotPrefix) {
					return true
				}
			}
		}
		if slices.Contains(candidates, p) {
			return true
		}
	}
	return false
}

func eventTriggerMatchesFilter(filter *domain.EventTriggerFilter, input TriggerEventInput) bool {
	if filter == nil {
		return true
	}
	if filter.Subject != "" && input.Subject != filter.Subject {
		return false
	}
	if filter.Label != "" && input.Label != filter.Label {
		return false
	}
	for k, want := range filter.Labels {
		if input.Labels == nil || input.Labels[k] != want {
			return false
		}
	}
	return true
}

func extractStringLabels(data map[string]any) map[string]string {
	if len(data) == 0 {
		return nil
	}
	out := make(map[string]string, len(data))
	for k, v := range data {
		if str, ok := v.(string); ok {
			out[k] = str
		}
	}
	return out
}

type webhookEventTriggerAdapter struct {
	svc *Service
}

// NewWebhookEventTriggerEvaluator adapts a Control Plane Service to the
// webhook.EventTriggerEvaluator port. Returns nil if svc is nil.
func NewWebhookEventTriggerEvaluator(svc *Service) webhook.EventTriggerEvaluator {
	if svc == nil {
		return nil
	}
	return webhookEventTriggerAdapter{svc: svc}
}

func (a webhookEventTriggerAdapter) EvaluateWebhookEvent(ctx context.Context, eventID, canonicalType string, ev webhook.IngestEvent, tenantID string) (int, error) {
	var extra []string
	if ev.Type != "" && ev.Type != canonicalType {
		extra = []string{ev.Type}
	}
	res, err := a.svc.EvaluateEventTriggers(ctx, TriggerEventInput{
		EventID:         eventID,
		Source:          domain.EventTriggerSourceWebhook,
		TenantID:        tenantID,
		EventType:       canonicalType,
		AdditionalTypes: extra,
		RawSource:       ev.Source,
		Subject:         ev.Subject,
		Label:           ev.Label,
		Labels:          ExtractWebhookDetailLabels(ev.Detail),
	})
	if err != nil {
		return 0, err
	}
	return len(res.AdmittedJobIDs), nil
}

// ExtractWebhookDetailLabels flattens top-level string fields and nested
// detail["labels"] string fields from a verified inbound webhook event.
func ExtractWebhookDetailLabels(detail map[string]any) map[string]string {
	if len(detail) == 0 {
		return nil
	}
	out := make(map[string]string, len(detail))
	for k, v := range detail {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	if nested, ok := detail["labels"].(map[string]any); ok {
		for k, v := range nested {
			if s, ok := v.(string); ok {
				out[k] = s
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
