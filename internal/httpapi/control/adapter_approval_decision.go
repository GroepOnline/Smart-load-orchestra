package control

import (
	"context"
)

// ApproveApproval transitions a pending approval gate to approved with
// If-Match optimistic concurrency, Idempotency-Key replay safety, and reviewer
// authorization.
func (a *ApprovalTransport) ApproveApproval(ctx context.Context, request ApproveApprovalRequestObject) (ApproveApprovalResponseObject, error) {
	updated, rev, err := a.svc.ApproveApproval(ctx, request.Id, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, request.Params.DryRun))
	if err != nil {
		return nil, err
	}
	body, err := generatedApprovalFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return ApproveApproval200JSONResponse{Body: body, Headers: ApproveApproval200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

// RejectApproval transitions a pending approval gate to rejected with
// If-Match optimistic concurrency, Idempotency-Key replay safety, and reviewer
// authorization.
func (a *ApprovalTransport) RejectApproval(ctx context.Context, request RejectApprovalRequestObject) (RejectApprovalResponseObject, error) {
	updated, rev, err := a.svc.RejectApproval(ctx, request.Id, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, request.Params.DryRun))
	if err != nil {
		return nil, err
	}
	body, err := generatedApprovalFromDomain(updated)
	if err != nil {
		return nil, err
	}
	return RejectApproval200JSONResponse{Body: body, Headers: RejectApproval200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}
