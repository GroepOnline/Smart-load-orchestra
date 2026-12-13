package control

import (
	"context"
)

// AcquireExclusiveLease is the deliberately non-idempotent worker singleton
// acquisition endpoint. Unlike the CRUD lease create operation, the control
// plane allocates the next fence atomically in Redis before persisting the
// entity projection.
func (a *ExclusiveLeaseTransport) AcquireExclusiveLease(ctx context.Context, request AcquireExclusiveLeaseRequestObject) (AcquireExclusiveLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("acquire exclusiveLease body is required")
	}
	created, rev, err := a.svc.AcquireWorkerLease(ctx, request.Body.Key, request.Body.HolderId, request.Body.TtlMs)
	if err != nil {
		return nil, err
	}
	body, err := generatedExclusiveLeaseFromDomain(created)
	if err != nil {
		return nil, err
	}
	return AcquireExclusiveLease201JSONResponse{Body: body, Headers: AcquireExclusiveLease201ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

// RenewExclusiveLease renews one worker singleton lease through the same
// optimistic-concurrency and Redis fencing path as ordinary lease renewal.
func (a *ExclusiveLeaseTransport) RenewExclusiveLease(ctx context.Context, request RenewExclusiveLeaseRequestObject) (RenewExclusiveLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("renew exclusiveLease body is required")
	}
	updated, rev, err := a.svc.RenewWorkerLease(ctx, request.Id, conditionalMutationOptions(ctx, request.Params.IfMatch, nil), request.Body.TtlMs)
	if err != nil {
		return nil, err
	}
	body, err := generatedExclusiveLeaseFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return RenewExclusiveLease200JSONResponse{Body: body, Headers: RenewExclusiveLease200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

// ReleaseExclusiveLease releases one worker singleton lease through the
// journaled delete projection. A replay after a response loss converges through
// the same mutation identity instead of creating a second release effect.
func (a *ExclusiveLeaseTransport) ReleaseExclusiveLease(ctx context.Context, request ReleaseExclusiveLeaseRequestObject) (ReleaseExclusiveLeaseResponseObject, error) {
	if err := a.svc.ReleaseWorkerLease(ctx, request.Id, conditionalMutationOptions(ctx, request.Params.IfMatch, nil)); err != nil {
		return nil, err
	}
	return ReleaseExclusiveLease204Response{}, nil
}
