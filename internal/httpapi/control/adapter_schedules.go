package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// PauseSchedule pauses a Schedule under If-Match and Idempotency-Key.
func (a *ScheduleTransport) PauseSchedule(ctx context.Context, request PauseScheduleRequestObject) (PauseScheduleResponseObject, error) {
	updated, rev, err := a.svc.PauseSchedule(ctx, request.Id, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, request.Params.DryRun))
	if err != nil {
		return nil, err
	}
	body, err := generatedScheduleFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return PauseSchedule200JSONResponse{Body: body, Headers: PauseSchedule200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

// ResumeSchedule resumes a paused Schedule under If-Match and Idempotency-Key.
func (a *ScheduleTransport) ResumeSchedule(ctx context.Context, request ResumeScheduleRequestObject) (ResumeScheduleResponseObject, error) {
	updated, rev, err := a.svc.ResumeSchedule(ctx, request.Id, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, request.Params.DryRun))
	if err != nil {
		return nil, err
	}
	body, err := generatedScheduleFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return ResumeSchedule200JSONResponse{Body: body, Headers: ResumeSchedule200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

// TriggerSchedule immediately triggers one run of a Schedule under If-Match and Idempotency-Key.
func (a *ScheduleTransport) TriggerSchedule(ctx context.Context, request TriggerScheduleRequestObject) (TriggerScheduleResponseObject, error) {
	result, err := a.svc.TriggerSchedule(ctx, request.Id, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, request.Params.DryRun))
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ScheduleTriggerResult, ScheduleTriggerResponse](result)
	if err != nil {
		return nil, err
	}
	return TriggerSchedule201JSONResponse(body), nil
}

// BackfillSchedule replays a bounded historical window for a Schedule under If-Match and Idempotency-Key.
func (a *ScheduleTransport) BackfillSchedule(ctx context.Context, request BackfillScheduleRequestObject) (BackfillScheduleResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("schedule backfill request body is required")
	}
	var policy *domain.ScheduleOverlapPolicy
	if request.Body.OverlapPolicy != nil {
		p := domain.ScheduleOverlapPolicy(string(*request.Body.OverlapPolicy))
		policy = &p
	}
	req := controlsvc.ScheduleBackfillRequest{
		StartAt:       request.Body.StartAt,
		EndAt:         request.Body.EndAt,
		OverlapPolicy: policy,
	}
	result, err := a.svc.BackfillSchedule(ctx, request.Id, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ScheduleBackfillResult, ScheduleBackfillResponse](result)
	if err != nil {
		return nil, err
	}
	return BackfillSchedule200JSONResponse(body), nil
}
