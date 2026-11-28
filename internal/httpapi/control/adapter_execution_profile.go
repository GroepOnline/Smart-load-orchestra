package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type executionProfileService interface {
	ListExecutionProfiles(ctx context.Context, cursor string, limit int) (controlsvc.ListPage[domain.ExecutionProfile], error)
	CreateExecutionProfile(ctx context.Context, opts controlsvc.MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error)
	GetExecutionProfile(ctx context.Context, id string) (domain.ExecutionProfile, int64, error)
	PutExecutionProfile(ctx context.Context, id string, opts controlsvc.MutateOptions, p domain.ExecutionProfile) (domain.ExecutionProfile, int64, error)
	DeleteExecutionProfile(ctx context.Context, id string, opts controlsvc.MutateOptions) error
}

var _ executionProfileService = (*controlsvc.Service)(nil)

// ExecutionProfileTransport is the explicit transport/domain boundary for the ExecutionProfile family.
type ExecutionProfileTransport struct {
	svc          executionProfileService
	defaultLimit int
}

func NewExecutionProfileTransport(svc executionProfileService, defaultLimit int) *ExecutionProfileTransport {
	return &ExecutionProfileTransport{svc: svc, defaultLimit: defaultLimit}
}

func generatedExecutionProfileFromDomain(p domain.ExecutionProfile) (ExecutionProfile, error) {
	return convertJSON[domain.ExecutionProfile, ExecutionProfile](p)
}

func domainExecutionProfileFromGenerated(p ExecutionProfile) (domain.ExecutionProfile, error) {
	return convertJSON[ExecutionProfile, domain.ExecutionProfile](p)
}

func (a *ExecutionProfileTransport) ListExecutionProfile(ctx context.Context, request ListExecutionProfileRequestObject) (ListExecutionProfileResponseObject, error) {
	page, err := a.svc.ListExecutionProfiles(ctx, listCursor(request.Params.Cursor), a.defaultLimit)
	if err != nil {
		return nil, err
	}
	items := make([]ExecutionProfile, 0, len(page.Items))
	for _, item := range page.Items {
		converted, err := generatedExecutionProfileFromDomain(item)
		if err != nil {
			return nil, err
		}
		items = append(items, converted)
	}
	response := ListExecutionProfile200JSONResponse{Items: items}
	if page.NextCursor != "" {
		response.NextCursor = &page.NextCursor
	}
	return response, nil
}

func (a *ExecutionProfileTransport) CreateExecutionProfile(ctx context.Context, request CreateExecutionProfileRequestObject) (CreateExecutionProfileResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("create execution profile body is required")
	}
	domainBody, err := domainExecutionProfileFromGenerated(*request.Body)
	if err != nil {
		return nil, err
	}
	created, rev, err := a.svc.CreateExecutionProfile(ctx, mutationOptions(request.Params.IdempotencyKey, request.Params.DryRun), domainBody)
	if err != nil {
		return nil, err
	}
	body, err := generatedExecutionProfileFromDomain(created)
	if err != nil {
		return nil, err
	}
	return CreateExecutionProfile201JSONResponse{Body: body, Headers: CreateExecutionProfile201ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *ExecutionProfileTransport) GetExecutionProfile(ctx context.Context, request GetExecutionProfileRequestObject) (GetExecutionProfileResponseObject, error) {
	item, rev, err := a.svc.GetExecutionProfile(ctx, request.Id)
	if err != nil {
		return nil, err
	}
	body, err := generatedExecutionProfileFromDomain(item)
	if err != nil {
		return nil, err
	}
	return GetExecutionProfile200JSONResponse{Body: body, Headers: GetExecutionProfile200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *ExecutionProfileTransport) PutExecutionProfile(ctx context.Context, request PutExecutionProfileRequestObject) (PutExecutionProfileResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("put execution profile body is required")
	}
	domainBody, err := domainExecutionProfileFromGenerated(*request.Body)
	if err != nil {
		return nil, err
	}
	updated, rev, err := a.svc.PutExecutionProfile(ctx, request.Id, conditionalMutationOptions(request.Params.IfMatch, request.Params.DryRun), domainBody)
	if err != nil {
		return nil, err
	}
	body, err := generatedExecutionProfileFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return PutExecutionProfile200JSONResponse{Body: body, Headers: PutExecutionProfile200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *ExecutionProfileTransport) DeleteExecutionProfile(ctx context.Context, request DeleteExecutionProfileRequestObject) (DeleteExecutionProfileResponseObject, error) {
	if err := a.svc.DeleteExecutionProfile(ctx, request.Id, conditionalMutationOptions(request.Params.IfMatch, nil)); err != nil {
		return nil, err
	}
	return DeleteExecutionProfile204Response{}, nil
}
