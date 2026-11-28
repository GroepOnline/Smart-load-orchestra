package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type poolService interface {
	ListPools(ctx context.Context, cursor string, limit int) (controlsvc.ListPage[domain.Pool], error)
	CreatePool(ctx context.Context, opts controlsvc.MutateOptions, p domain.Pool) (domain.Pool, int64, error)
	GetPool(ctx context.Context, id string) (domain.Pool, int64, error)
	PutPool(ctx context.Context, id string, opts controlsvc.MutateOptions, p domain.Pool) (domain.Pool, int64, error)
	DeletePool(ctx context.Context, id string, opts controlsvc.MutateOptions) error
}

var _ poolService = (*controlsvc.Service)(nil)

// PoolTransport is the explicit transport/domain boundary for the Pool family.
type PoolTransport struct {
	svc          poolService
	defaultLimit int
}

func NewPoolTransport(svc poolService, defaultLimit int) *PoolTransport {
	return &PoolTransport{svc: svc, defaultLimit: defaultLimit}
}

func generatedPoolFromDomain(p domain.Pool) (Pool, error) {
	return convertJSON[domain.Pool, Pool](p)
}

func domainPoolFromGenerated(p Pool) (domain.Pool, error) {
	return convertJSON[Pool, domain.Pool](p)
}

func transportBadRequest(detail string) error {
	return &controlsvc.ControlError{
		Code:       controlsvc.ErrCodeBadRequest,
		StatusHint: 400,
		Title:      "Bad Request",
		Detail:     detail,
	}
}

func revisionETag(revision int64) *string {
	if revision < 1 {
		return nil
	}
	etag := domain.ETag(revision)
	return &etag
}

func (a *PoolTransport) ListPool(ctx context.Context, request ListPoolRequestObject) (ListPoolResponseObject, error) {
	page, err := a.svc.ListPools(ctx, listCursor(request.Params.Cursor), a.defaultLimit)
	if err != nil {
		return nil, err
	}
	items := make([]Pool, 0, len(page.Items))
	for _, item := range page.Items {
		converted, err := generatedPoolFromDomain(item)
		if err != nil {
			return nil, err
		}
		items = append(items, converted)
	}
	response := ListPool200JSONResponse{Items: items}
	if page.NextCursor != "" {
		response.NextCursor = &page.NextCursor
	}
	return response, nil
}

func (a *PoolTransport) CreatePool(ctx context.Context, request CreatePoolRequestObject) (CreatePoolResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("create pool body is required")
	}
	domainBody, err := domainPoolFromGenerated(*request.Body)
	if err != nil {
		return nil, err
	}
	created, rev, err := a.svc.CreatePool(ctx, mutationOptions(request.Params.IdempotencyKey, request.Params.DryRun), domainBody)
	if err != nil {
		return nil, err
	}
	body, err := generatedPoolFromDomain(created)
	if err != nil {
		return nil, err
	}
	return CreatePool201JSONResponse{Body: body, Headers: CreatePool201ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *PoolTransport) GetPool(ctx context.Context, request GetPoolRequestObject) (GetPoolResponseObject, error) {
	item, rev, err := a.svc.GetPool(ctx, request.Id)
	if err != nil {
		return nil, err
	}
	body, err := generatedPoolFromDomain(item)
	if err != nil {
		return nil, err
	}
	return GetPool200JSONResponse{Body: body, Headers: GetPool200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *PoolTransport) PutPool(ctx context.Context, request PutPoolRequestObject) (PutPoolResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("put pool body is required")
	}
	domainBody, err := domainPoolFromGenerated(*request.Body)
	if err != nil {
		return nil, err
	}
	updated, rev, err := a.svc.PutPool(ctx, request.Id, conditionalMutationOptions(request.Params.IfMatch, request.Params.DryRun), domainBody)
	if err != nil {
		return nil, err
	}
	body, err := generatedPoolFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return PutPool200JSONResponse{Body: body, Headers: PutPool200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *PoolTransport) DeletePool(ctx context.Context, request DeletePoolRequestObject) (DeletePoolResponseObject, error) {
	if err := a.svc.DeletePool(ctx, request.Id, conditionalMutationOptions(request.Params.IfMatch, nil)); err != nil {
		return nil, err
	}
	return DeletePool204Response{}, nil
}
