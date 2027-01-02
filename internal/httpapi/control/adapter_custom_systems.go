package control

import (
	"context"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (a *customSystemsTransport) DrainSystem(ctx context.Context, request DrainSystemRequestObject) (DrainSystemResponseObject, error) {
	result, err := a.svc.DrainSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id, systemActionOptionsFromRequest(request.Body))
	if err != nil {
		return nil, err
	}
	return DrainSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) ApproveSystem(ctx context.Context, request ApproveSystemRequestObject) (ApproveSystemResponseObject, error) {
	result, err := a.svc.ApproveSystem(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return ApproveSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) RejectSystem(ctx context.Context, request RejectSystemRequestObject) (RejectSystemResponseObject, error) {
	result, err := a.svc.RejectSystem(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return RejectSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) ListRegistrations(ctx context.Context, request ListRegistrationsRequestObject) (ListRegistrationsResponseObject, error) {
	filter, limit, err := listRegistrationFilterAndLimit(request.Params, a.defaultLimit)
	if err != nil {
		return nil, err
	}
	page, err := a.svc.ListRegistrations(ctx, filter, listCursor(request.Params.Cursor), limit)
	if err != nil {
		return nil, err
	}
	items := make([]Registration, 0, len(page.Items))
	for _, item := range page.Items {
		converted, err := convertJSON[domain.Registration, Registration](item)
		if err != nil {
			return nil, err
		}
		items = append(items, converted)
	}
	response := ListRegistrations200JSONResponse{Items: items}
	if page.NextCursor != "" {
		response.NextCursor = &page.NextCursor
	}
	return response, nil
}

func (a *customSystemsTransport) GetRegistration(ctx context.Context, request GetRegistrationRequestObject) (GetRegistrationResponseObject, error) {
	item, rev, err := a.svc.GetRegistration(ctx, request.Id)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.Registration, Registration](item)
	if err != nil {
		return nil, err
	}
	return GetRegistration200JSONResponse{Body: body, Headers: GetRegistration200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *customSystemsTransport) ApproveRegistration(ctx context.Context, request ApproveRegistrationRequestObject) (ApproveRegistrationResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("registration approval body is required")
	}
	binding := controlsvc.RegistrationBinding{SystemID: request.Body.SystemId, SystemRevision: request.Body.SystemRevision}
	result, err := a.svc.ApproveRegistration(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id, binding)
	if err != nil {
		return nil, err
	}
	return ApproveRegistration202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) RejectRegistration(ctx context.Context, request RejectRegistrationRequestObject) (RejectRegistrationResponseObject, error) {
	result, err := a.svc.RejectRegistration(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return RejectRegistration202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) PauseSystem(ctx context.Context, request PauseSystemRequestObject) (PauseSystemResponseObject, error) {
	result, err := a.svc.PauseSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id, systemActionOptionsFromRequest(request.Body))
	if err != nil {
		return nil, err
	}
	return PauseSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) GetSystemPricing(ctx context.Context, request GetSystemPricingRequestObject) (GetSystemPricingResponseObject, error) {
	card, _, err := a.svc.GetSystemPricing(ctx, request.Id)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.RateCard, RateCard](card)
	if err != nil {
		return nil, err
	}
	return GetSystemPricing200JSONResponse(body), nil
}

func (a *customSystemsTransport) ResumeSystem(ctx context.Context, request ResumeSystemRequestObject) (ResumeSystemResponseObject, error) {
	result, err := a.svc.ResumeSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return ResumeSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) TestSystem(ctx context.Context, request TestSystemRequestObject) (TestSystemResponseObject, error) {
	result, err := a.svc.TestSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return TestSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) CancelPullRequestJobs(ctx context.Context, request CancelPullRequestJobsRequestObject) (CancelPullRequestJobsResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("cancel pull-request jobs body is required")
	}
	report, err := a.svc.CancelPullRequestJobsMutation(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Body.RepositoryId, request.Body.PullNumber)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.PullRequestCancellationReport, PullRequestCancellationReport](report)
	if err != nil {
		return nil, err
	}
	return CancelPullRequestJobs200JSONResponse(body), nil
}

func (a *customSystemsTransport) ReceiveWebhook(ctx context.Context, request ReceiveWebhookRequestObject) (ReceiveWebhookResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("webhook body is required")
	}
	var idemKey string
	if request.Params.IdempotencyKey != nil {
		idemKey = *request.Params.IdempotencyKey
	}
	result, err := a.svc.ReceiveWebhook(ctx, mutationOptions(ctx, idemKey, nil), request.SourceId, map[string]any(*request.Body))
	if err != nil {
		return nil, err
	}
	return ReceiveWebhook202JSONResponse(acceptedBody(result)), nil
}

func (a *customSystemsTransport) CancelJob(ctx context.Context, request CancelJobRequestObject) (CancelJobResponseObject, error) {
	job, rev, err := a.svc.CancelJob(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun), request.Id)
	if err != nil {
		return nil, err
	}
	body, err := generatedJobFromDomain(job)
	if err != nil {
		return nil, err
	}
	return CancelJob200JSONResponse{Body: body, Headers: CancelJob200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *customSystemsTransport) RetryJob(ctx context.Context, request RetryJobRequestObject) (RetryJobResponseObject, error) {
	opts := mutationOptions(ctx, request.Params.IdempotencyKey, request.Params.DryRun)
	if request.Params.ExpectedDispatchMode != nil {
		expected := domain.DispatchMode(string(*request.Params.ExpectedDispatchMode))
		opts.ExpectedDispatchMode = &expected
	}
	job, rev, err := a.svc.RetryJob(ctx, opts, request.Id, retryJobOverridesFromRequest(request.Body))
	if err != nil {
		return nil, err
	}
	body, err := generatedJobFromDomain(job)
	if err != nil {
		return nil, err
	}
	return RetryJob201JSONResponse{Body: body, Headers: RetryJob201ResponseHeaders{ETag: revisionETag(rev)}}, nil
}
