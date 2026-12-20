package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (a *CustomTransport) ListRegistrations(ctx context.Context, request ListRegistrationsRequestObject) (ListRegistrationsResponseObject, error) {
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

func (a *CustomTransport) GetRegistration(ctx context.Context, request GetRegistrationRequestObject) (GetRegistrationResponseObject, error) {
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

func (a *CustomTransport) ApproveRegistration(ctx context.Context, request ApproveRegistrationRequestObject) (ApproveRegistrationResponseObject, error) {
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

func (a *CustomTransport) RejectRegistration(ctx context.Context, request RejectRegistrationRequestObject) (RejectRegistrationResponseObject, error) {
	result, err := a.svc.RejectRegistration(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return RejectRegistration202JSONResponse(acceptedBody(result)), nil
}
