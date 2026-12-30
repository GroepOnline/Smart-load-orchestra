package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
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

const defaultMaxEventTriggerTransientRetries = 3

type eventTriggerOutboxCursors struct {
	mu            sync.Mutex
	afterID       map[int64]string
	retryEventID  map[int64]string
	retryAttempts map[int64]int
}

func (c *eventTriggerOutboxCursors) get(shard int64) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.afterID == nil {
		return ""
	}
	return c.afterID[shard]
}

func (c *eventTriggerOutboxCursors) set(shard int64, id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.afterID == nil {
		c.afterID = make(map[int64]string)
	}
	c.afterID[shard] = id
	delete(c.retryEventID, shard)
	delete(c.retryAttempts, shard)
}

func (c *eventTriggerOutboxCursors) shouldRetryTransient(shard int64, id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.retryEventID == nil {
		c.retryEventID = make(map[int64]string)
		c.retryAttempts = make(map[int64]int)
	}
	if c.retryEventID[shard] != id {
		c.retryEventID[shard] = id
		c.retryAttempts[shard] = 1
	} else {
		c.retryAttempts[shard]++
	}
	return c.retryAttempts[shard] < defaultMaxEventTriggerTransientRetries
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
	triggers, err := s.listAllEventTriggers(ctx)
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
		_, jobIDs, err := s.svc.admitWorkflowOrJob(ctx, trg.JobTemplate, trg.WorkflowTemplate, baseKey, false)
		if err != nil {
			errs = append(errs, fmt.Errorf("trigger %s admission failed: %w", trg.ID, err))
			continue
		}
		res.AdmittedJobIDs = append(res.AdmittedJobIDs, jobIDs...)
	}
	return res, errors.Join(errs...)
}

// EvaluateInternalEvent evaluates matching internal_event EventTrigger rules
// for one outbox domain.Event (including job.dependency_failed and terminal job
// completion/failure/cancellation events).
func (s *eventTriggerService) EvaluateInternalEvent(ctx context.Context, ev domain.Event) (TriggerEvalResult, error) {
	if ev.ID == "" || ev.Type == "" {
		return TriggerEvalResult{}, nil
	}
	jobID, _ := ev.Data["job_id"].(string)
	tenantID, _ := ev.Data["tenant_id"].(string)
	hopDepth := 0
	var additionalTypes []string
	if jobID != "" && domain.ValidateEntityID(domain.KindJob, jobID) == nil {
		job, _, err := s.svc.GetJob(ctx, jobID)
		if err != nil {
			if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodeNotFound {
				return TriggerEvalResult{}, err
			}
		} else {
			tenantID = job.TenantID
			hopDepth = s.computeJobTriggerHopDepth(ctx, job)
			additionalTypes = derivedTerminalJobEventTypes(ev, job)
		}
	}
	labels := extractStringLabels(ev.Data)
	input := TriggerEventInput{
		EventID:         ev.ID,
		Source:          domain.EventTriggerSourceInternalEvent,
		TenantID:        tenantID,
		EventType:       ev.Type,
		AdditionalTypes: additionalTypes,
		Subject:         jobID,
		Labels:          labels,
		HopDepth:        hopDepth,
	}
	return s.EvaluateEventTriggers(ctx, input)
}

// DispatchInternalEventTriggers performs a bounded pass over pending outbox
// events across all configured shards and evaluates matching internal_event
// EventTrigger rules idempotently.
func (s *eventTriggerService) DispatchInternalEventTriggers(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		limit = s.svc.cfg.DefaultPageLimit
	}
	admitted := 0
	var errs []error
	for shard := int64(0); shard < int64(s.svc.cfg.EventShardCount); shard++ {
		afterID := s.eventTriggerCursors.get(shard)
		events, err := s.svc.deps.Outbox.Pending(ctx, shard, afterID, limit)
		if err != nil {
			errs = append(errs, translateError(err))
			continue
		}
		for _, ev := range events {
			if !isTriggerableInternalEvent(ev.Type) {
				s.eventTriggerCursors.set(shard, ev.ID)
				continue
			}
			res, err := s.EvaluateInternalEvent(ctx, ev)
			if err != nil {
				errs = append(errs, err)
				if !isPermanentTriggerError(err) && s.eventTriggerCursors.shouldRetryTransient(shard, ev.ID) {
					break
				}
			}
			admitted += len(res.AdmittedJobIDs)
			s.eventTriggerCursors.set(shard, ev.ID)
		}
	}
	return admitted, errors.Join(errs...)
}

func isPermanentTriggerError(err error) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		parts := joined.Unwrap()
		if len(parts) == 0 {
			return false
		}
		for _, part := range parts {
			if !isPermanentTriggerError(part) {
				return false
			}
		}
		return true
	}
	ce, ok := AsControlError(err)
	if !ok {
		return false
	}
	switch ce.Code {
	case ErrCodeBadRequest, ErrCodeUnauthorized, ErrCodeForbidden, ErrCodeNotFound, ErrCodeUnprocessable, ErrCodeIdempotencyMismatch:
		return true
	default:
		return false
	}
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
	depth := 0
	current := job
	visited := map[string]struct{}{job.ID: {}}
	for depth < domain.MaxEventTriggerDepth+1 {
		eventID, ok := parseTriggerEventIDFromIdempotencyKey(current.IdempotencyKey)
		if !ok {
			return depth
		}
		depth++
		if domain.ValidateEntityID(domain.KindEvent, eventID) != nil {
			return depth
		}
		raw, _, err := s.svc.deps.Entities.Load(ctx, domain.KindEvent, eventID)
		if err != nil {
			if errors.Is(err, redisstore.ErrNotFound) {
				return depth
			}
			return depth
		}
		var parentEv domain.Event
		if err := json.Unmarshal(raw, &parentEv); err != nil {
			return depth
		}
		parentJobID, _ := parentEv.Data["job_id"].(string)
		if parentJobID == "" || domain.ValidateEntityID(domain.KindJob, parentJobID) != nil {
			return depth
		}
		if _, seen := visited[parentJobID]; seen {
			return domain.MaxEventTriggerDepth + 1
		}
		visited[parentJobID] = struct{}{}
		parentJob, _, err := s.svc.GetJob(ctx, parentJobID)
		if err != nil {
			return depth
		}
		current = parentJob
	}
	return depth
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
