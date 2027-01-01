package control

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// TriggerSkipReason explains why an EventTrigger did not admit a candidate job
// or workflow during dry-run evaluation.
type TriggerSkipReason string

const (
	TriggerSkipProvenance TriggerSkipReason = "provenance"
	TriggerSkipDisabled   TriggerSkipReason = "disabled"
	TriggerSkipTenant     TriggerSkipReason = "tenant"
	TriggerSkipEventType  TriggerSkipReason = "event_type"
	TriggerSkipFilter     TriggerSkipReason = "filter"
	TriggerSkipHopDepth   TriggerSkipReason = "hop_depth"
	TriggerSkipConstraint TriggerSkipReason = "constraint"

	defaultDryRunEventID = "evt_dry_run"
)

// TriggerDryRunRequest describes a sample event evaluated against persisted
// EventTrigger rules without admitting jobs or mutating store state.
type TriggerDryRunRequest struct {
	EventID         string
	Provenance      domain.EventProvenance
	TenantID        string
	EventType       string
	AdditionalTypes []string
	RawSource       string
	Subject         string
	Label           string
	Labels          map[string]string
	HopDepth        int
	TriggerIDs      []string
}

// TriggerDryRunCandidate summarizes the job or workflow plan that a matched
// EventTrigger would admit.
type TriggerDryRunCandidate struct {
	Kind           string
	IdempotencyKey string
	PoolID         string
	SourceID       string
	ProfileID      string
	Priority       *int
	StepCount      *int
	StepIDs        []string
}

// TriggerDryRunDecision records the deterministic match or skip outcome for one
// EventTrigger during dry-run evaluation.
type TriggerDryRunDecision struct {
	TriggerID   string
	TriggerName string
	EventSource domain.EventTriggerSource
	Enabled     bool
	Matched     bool
	SkipReason  TriggerSkipReason
	SkipDetail  string
	Candidate   *TriggerDryRunCandidate
}

// TriggerDryRunResult summarizes all evaluated triggers for one dry-run request.
type TriggerDryRunResult struct {
	EventID        string
	Provenance     domain.EventProvenance
	TenantID       string
	EventType      string
	EvaluatedCount int
	MatchedCount   int
	SkippedCount   int
	Decisions      []TriggerDryRunDecision
}

// DryRunEvaluateEventTriggers performs side-effect-free evaluation of persisted
// EventTrigger rules within the caller's tenant. It never admits jobs, writes
// idempotency keys, increments live admission metrics, or mutates store state.
func (s *eventTriggerService) DryRunEvaluateEventTriggers(ctx context.Context, req TriggerDryRunRequest) (TriggerDryRunResult, error) {
	var zero TriggerDryRunResult
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		return zero, badRequest("tenant_id is required", nil)
	}
	if !req.Provenance.Valid() {
		return zero, badRequest("provenance must be internal or webhook", nil)
	}
	eventType := strings.TrimSpace(req.EventType)
	if eventType == "" {
		return zero, badRequest("event_type is required", nil)
	}
	if req.HopDepth < 0 {
		return zero, badRequest("hop_depth must be non-negative", nil)
	}
	triggerIDFilter, err := parseTriggerIDFilter(req.TriggerIDs)
	if err != nil {
		return zero, err
	}
	eventID := strings.TrimSpace(req.EventID)
	if eventID == "" {
		eventID = defaultDryRunEventID
	}

	source := eventTriggerSourceForProvenance(req.Provenance)
	input := TriggerEventInput{
		EventID:         eventID,
		Source:          source,
		TenantID:        tenantID,
		EventType:       eventType,
		AdditionalTypes: req.AdditionalTypes,
		RawSource:       strings.TrimSpace(req.RawSource),
		Subject:         strings.TrimSpace(req.Subject),
		Label:           strings.TrimSpace(req.Label),
		Labels:          req.Labels,
		HopDepth:        req.HopDepth,
	}

	triggers, err := s.listAllEventTriggers(ctx)
	if err != nil {
		return zero, err
	}
	slices.SortFunc(triggers, func(a, b domain.EventTrigger) int {
		return cmp.Compare(a.ID, b.ID)
	})

	out := TriggerDryRunResult{
		EventID:    eventID,
		Provenance: req.Provenance,
		TenantID:   tenantID,
		EventType:  eventType,
		Decisions:  make([]TriggerDryRunDecision, 0),
	}
	for _, trg := range triggers {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		// Fail closed on tenant isolation: never expose or evaluate triggers
		// outside the requested tenant.
		if trg.TenantID != tenantID {
			continue
		}
		if len(triggerIDFilter) > 0 {
			if _, ok := triggerIDFilter[trg.ID]; !ok {
				continue
			}
		}
		decision, err := s.evaluateTriggerDryRun(ctx, trg, req.Provenance, input)
		if err != nil {
			return zero, err
		}
		out.Decisions = append(out.Decisions, decision)
		out.EvaluatedCount++
		if decision.Matched {
			out.MatchedCount++
		} else {
			out.SkippedCount++
		}
	}
	return out, nil
}

func parseTriggerIDFilter(ids []string) (map[string]struct{}, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	filter := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		trimmed := strings.TrimSpace(id)
		if trimmed == "" {
			return nil, badRequest("trigger_ids entries must be non-empty", nil)
		}
		filter[trimmed] = struct{}{}
	}
	return filter, nil
}

func eventTriggerSourceForProvenance(p domain.EventProvenance) domain.EventTriggerSource {
	if p == domain.EventProvenanceWebhook {
		return domain.EventTriggerSourceWebhook
	}
	return domain.EventTriggerSourceInternalEvent
}

func (s *eventTriggerService) evaluateTriggerDryRun(
	ctx context.Context,
	trg domain.EventTrigger,
	provenance domain.EventProvenance,
	input TriggerEventInput,
) (TriggerDryRunDecision, error) {
	if err := ctx.Err(); err != nil {
		return TriggerDryRunDecision{}, err
	}
	decision := classifyTriggerDryRun(trg, provenance, input)
	if !decision.Matched {
		return decision, nil
	}
	if err := s.svc.enforceTemplateConstraintsWithPrefetch(ctx, trg.JobTemplate, trg.WorkflowTemplate, nil); err != nil {
		if ce, ok := AsControlError(err); ok && ce.Code == ErrCodeUnprocessable {
			decision.Matched = false
			decision.SkipReason = TriggerSkipConstraint
			decision.SkipDetail = ce.Detail
			if decision.SkipDetail == "" {
				decision.SkipDetail = ce.Title
			}
			return decision, nil
		}
		return TriggerDryRunDecision{}, err
	}
	decision.Candidate = buildDryRunCandidate(trg, input.EventID)
	return decision, nil
}

func classifyTriggerDryRun(
	trg domain.EventTrigger,
	provenance domain.EventProvenance,
	input TriggerEventInput,
) TriggerDryRunDecision {
	decision := TriggerDryRunDecision{
		TriggerID:   trg.ID,
		TriggerName: trg.Name,
		EventSource: trg.EventSource,
		Enabled:     trg.Enabled,
	}
	if !trg.Enabled {
		decision.SkipReason = TriggerSkipDisabled
		decision.SkipDetail = "trigger is disabled"
		return decision
	}
	if strings.TrimSpace(input.TenantID) == "" || trg.TenantID != input.TenantID {
		decision.SkipReason = TriggerSkipTenant
		decision.SkipDetail = "event tenant does not match trigger tenant"
		return decision
	}
	if trg.EventSource != input.Source {
		decision.SkipReason = TriggerSkipProvenance
		decision.SkipDetail = fmt.Sprintf("event provenance %q maps to %q, trigger expects %q", provenance, input.Source, trg.EventSource)
		return decision
	}
	if provenance == domain.EventProvenanceInternal && !isTriggerableInternalEvent(input.EventType) {
		decision.SkipReason = TriggerSkipEventType
		decision.SkipDetail = fmt.Sprintf("internal event type %q is not triggerable", input.EventType)
		return decision
	}
	if !eventTriggerMatchesType(trg.EventTypes, input) {
		decision.SkipReason = TriggerSkipEventType
		decision.SkipDetail = fmt.Sprintf("event type %q does not match trigger event_types", input.EventType)
		return decision
	}
	if !eventTriggerMatchesFilter(trg.Filter, input) {
		decision.SkipReason = TriggerSkipFilter
		decision.SkipDetail = describeFilterMismatch(trg.Filter, input)
		return decision
	}
	if input.HopDepth >= trg.EffectiveMaxTriggerDepth() {
		decision.SkipReason = TriggerSkipHopDepth
		decision.SkipDetail = fmt.Sprintf("hop_depth %d reached max_trigger_depth %d", input.HopDepth, trg.EffectiveMaxTriggerDepth())
		return decision
	}
	decision.Matched = true
	return decision
}

func describeFilterMismatch(filter *domain.EventTriggerFilter, input TriggerEventInput) string {
	if filter == nil {
		return "event did not match trigger filter"
	}
	if filter.Subject != "" && input.Subject != filter.Subject {
		return fmt.Sprintf("subject %q did not match required %q", input.Subject, filter.Subject)
	}
	if filter.Label != "" && input.Label != filter.Label {
		return fmt.Sprintf("label %q did not match required %q", input.Label, filter.Label)
	}
	keys := make([]string, 0, len(filter.Labels))
	for k := range filter.Labels {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		want := filter.Labels[k]
		if input.Labels == nil || input.Labels[k] != want {
			return fmt.Sprintf("label %q did not match required value %q", k, want)
		}
	}
	return "event did not match trigger filter"
}

func buildDryRunCandidate(trg domain.EventTrigger, eventID string) *TriggerDryRunCandidate {
	baseKey := eventTriggerIdempotencyKey(trg.ID, eventID)
	if trg.WorkflowTemplate != nil {
		stepIDs := make([]string, 0, len(trg.WorkflowTemplate.Steps))
		for _, step := range trg.WorkflowTemplate.Steps {
			stepIDs = append(stepIDs, step.StepID)
		}
		count := len(stepIDs)
		return &TriggerDryRunCandidate{
			Kind:           "workflow",
			IdempotencyKey: baseKey,
			StepCount:      &count,
			StepIDs:        stepIDs,
		}
	}
	priority := int(trg.JobTemplate.Priority)
	return &TriggerDryRunCandidate{
		Kind:           "job",
		IdempotencyKey: baseKey,
		PoolID:         trg.JobTemplate.PoolID,
		SourceID:       trg.JobTemplate.SourceID,
		ProfileID:      trg.JobTemplate.ProfileID,
		Priority:       &priority,
	}
}
