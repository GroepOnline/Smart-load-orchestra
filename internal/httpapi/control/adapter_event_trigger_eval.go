package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type eventTriggerEvalControlService interface {
	DryRunEvaluateEventTriggers(ctx context.Context, req controlsvc.TriggerDryRunRequest) (controlsvc.TriggerDryRunResult, error)
}

var _ eventTriggerEvalControlService = (*controlsvc.Service)(nil)

// EventTriggerEvalTransport adapts POST /v1/control/event-triggers/evaluate to the StrictServer boundary.
type EventTriggerEvalTransport struct {
	svc eventTriggerEvalControlService
}

// NewEventTriggerEvalTransport constructs the transport adapter for dry-run trigger evaluation.
func NewEventTriggerEvalTransport(svc eventTriggerEvalControlService) *EventTriggerEvalTransport {
	return &EventTriggerEvalTransport{svc: svc}
}

// EvaluateEventTriggers performs side-effect-free dry-run evaluation of EventTrigger rules.
func (a *EventTriggerEvalTransport) EvaluateEventTriggers(ctx context.Context, request EvaluateEventTriggersRequestObject) (EvaluateEventTriggersResponseObject, error) {
	if request.Body == nil {
		return nil, &controlsvc.ControlError{
			Code:       controlsvc.ErrCodeBadRequest,
			StatusHint: 400,
			Title:      "Bad Request",
			Detail:     "request body is required",
		}
	}
	req := buildDryRunRequest(request.Body)
	result, err := a.svc.DryRunEvaluateEventTriggers(ctx, req)
	if err != nil {
		return nil, err
	}
	return EvaluateEventTriggers200JSONResponse(toEvaluateResponse(result)), nil
}

func buildDryRunRequest(body *EventTriggerEvaluateRequest) controlsvc.TriggerDryRunRequest {
	req := controlsvc.TriggerDryRunRequest{
		Provenance: domain.EventProvenance(body.Provenance),
		TenantID:   body.TenantId,
		EventType:  body.EventType,
	}
	if body.EventId != nil {
		req.EventID = *body.EventId
	}
	if body.AdditionalTypes != nil {
		req.AdditionalTypes = *body.AdditionalTypes
	}
	if body.RawSource != nil {
		req.RawSource = *body.RawSource
	}
	if body.Subject != nil {
		req.Subject = *body.Subject
	}
	if body.Label != nil {
		req.Label = *body.Label
	}
	if body.Labels != nil {
		req.Labels = *body.Labels
	}
	if body.HopDepth != nil {
		req.HopDepth = *body.HopDepth
	}
	if body.TriggerIds != nil {
		req.TriggerIDs = *body.TriggerIds
	}
	return req
}

func toEvaluateResponse(result controlsvc.TriggerDryRunResult) EventTriggerEvaluateResponse {
	decisions := make([]EventTriggerEvaluateDecision, 0, len(result.Decisions))
	for _, d := range result.Decisions {
		item := EventTriggerEvaluateDecision{
			TriggerId:   d.TriggerID,
			EventSource: EventTriggerEvaluateDecisionEventSource(d.EventSource),
			Enabled:     d.Enabled,
			Matched:     d.Matched,
		}
		if d.TriggerName != "" {
			name := d.TriggerName
			item.TriggerName = &name
		}
		if d.SkipReason != "" {
			reason := EventTriggerEvaluateDecisionSkipReason(d.SkipReason)
			item.SkipReason = &reason
		}
		if d.SkipDetail != "" {
			detail := d.SkipDetail
			item.SkipDetail = &detail
		}
		if d.Candidate != nil {
			item.Candidate = toCandidateSummary(d.Candidate)
		}
		decisions = append(decisions, item)
	}
	return EventTriggerEvaluateResponse{
		EventId:        result.EventID,
		Provenance:     EventTriggerEvaluateResponseProvenance(result.Provenance),
		TenantId:       result.TenantID,
		EventType:      result.EventType,
		EvaluatedCount: result.EvaluatedCount,
		MatchedCount:   result.MatchedCount,
		SkippedCount:   result.SkippedCount,
		Decisions:      decisions,
	}
}

func toCandidateSummary(c *controlsvc.TriggerDryRunCandidate) *EventTriggerCandidateSummary {
	out := &EventTriggerCandidateSummary{
		Kind:           EventTriggerCandidateSummaryKind(c.Kind),
		IdempotencyKey: c.IdempotencyKey,
	}
	if c.PoolID != "" {
		v := c.PoolID
		out.PoolId = &v
	}
	if c.SourceID != "" {
		v := c.SourceID
		out.SourceId = &v
	}
	if c.ProfileID != "" {
		v := c.ProfileID
		out.ProfileId = &v
	}
	if c.Priority != nil {
		v := *c.Priority
		out.Priority = &v
	}
	if c.StepCount != nil {
		v := *c.StepCount
		out.StepCount = &v
	}
	if len(c.StepIDs) > 0 {
		ids := append([]string(nil), c.StepIDs...)
		out.StepIds = &ids
	}
	return out
}
