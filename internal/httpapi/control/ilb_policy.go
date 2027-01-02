package control

import (
	"context"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

type ilbPolicyControlService interface {
	GetILBPolicyStatus(ctx context.Context) (controlsvc.ILBPolicyStatus, int64, error)
	StageShadowILBPolicy(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.StageShadowILBPolicyRequest) (controlsvc.ILBPolicyStatus, int64, error)
	ConfigureILBCanary(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.ConfigureILBCanaryRequest) (controlsvc.ILBPolicyStatus, int64, error)
	UpdateILBSLOGuardrails(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.UpdateILBSLOGuardrailsRequest) (controlsvc.ILBPolicyStatus, int64, error)
	PromoteShadowILBPolicy(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.PromoteShadowILBPolicyRequest) (controlsvc.ILBPolicyStatus, int64, error)
	RollbackILBPolicy(ctx context.Context, opts controlsvc.MutateOptions) (controlsvc.ILBPolicyStatus, int64, error)
	TriggerILBAutoresearch(ctx context.Context, opts controlsvc.MutateOptions, req controlsvc.RunILBAutoresearchRequest) (controlsvc.RunILBAutoresearchResponse, int64, error)
}

var _ ilbPolicyControlService = (*controlsvc.Service)(nil)

// ILBPolicyTransport adapts the six /v1/control/policy/ilb* operations to the StrictServer boundary.
type ILBPolicyTransport struct {
	svc ilbPolicyControlService
}

// NewILBPolicyTransport constructs the strict transport adapter for ILB rollout policy operations.
func NewILBPolicyTransport(svc ilbPolicyControlService) *ILBPolicyTransport {
	return &ILBPolicyTransport{svc: svc}
}

// GetILBPolicyStatus reconciles durable Valkey state and returns the cluster-wide ILB rollout status.
func (a *ILBPolicyTransport) GetILBPolicyStatus(ctx context.Context, _ GetILBPolicyStatusRequestObject) (GetILBPolicyStatusResponseObject, error) {
	status, rev, err := a.svc.GetILBPolicyStatus(ctx)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ILBPolicyStatus, ILBPolicyStatus](status)
	if err != nil {
		return nil, err
	}
	return GetILBPolicyStatus200JSONResponse{
		Body:    body,
		Headers: GetILBPolicyStatus200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}

// StageShadowILBPolicy validates and stages a candidate ILB PolicyConfig for live shadow evaluation.
func (a *ILBPolicyTransport) StageShadowILBPolicy(ctx context.Context, request StageShadowILBPolicyRequestObject) (StageShadowILBPolicyResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("stage shadow ILB policy body is required")
	}
	req, err := convertJSON[StageShadowILBPolicyRequest, controlsvc.StageShadowILBPolicyRequest](StageShadowILBPolicyRequest(*request.Body))
	if err != nil {
		return nil, err
	}
	status, rev, err := a.svc.StageShadowILBPolicy(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ILBPolicyStatus, ILBPolicyStatus](status)
	if err != nil {
		return nil, err
	}
	return StageShadowILBPolicy200JSONResponse{
		Body:    body,
		Headers: StageShadowILBPolicy200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}

// ConfigureILBCanary updates the weighted canary split and optional SLO guardrails.
func (a *ILBPolicyTransport) ConfigureILBCanary(ctx context.Context, request ConfigureILBCanaryRequestObject) (ConfigureILBCanaryResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("configure ILB canary body is required")
	}
	req, err := convertJSON[ConfigureILBCanaryRequest, controlsvc.ConfigureILBCanaryRequest](ConfigureILBCanaryRequest(*request.Body))
	if err != nil {
		return nil, err
	}
	status, rev, err := a.svc.ConfigureILBCanary(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ILBPolicyStatus, ILBPolicyStatus](status)
	if err != nil {
		return nil, err
	}
	return ConfigureILBCanary200JSONResponse{
		Body:    body,
		Headers: ConfigureILBCanary200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}

// UpdateILBSLOGuardrails updates the SLO watchdog regression thresholds.
func (a *ILBPolicyTransport) UpdateILBSLOGuardrails(ctx context.Context, request UpdateILBSLOGuardrailsRequestObject) (UpdateILBSLOGuardrailsResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("update ILB SLO guardrails body is required")
	}
	req, err := convertJSON[UpdateILBSLOGuardrailsRequest, controlsvc.UpdateILBSLOGuardrailsRequest](UpdateILBSLOGuardrailsRequest(*request.Body))
	if err != nil {
		return nil, err
	}
	status, rev, err := a.svc.UpdateILBSLOGuardrails(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ILBPolicyStatus, ILBPolicyStatus](status)
	if err != nil {
		return nil, err
	}
	return UpdateILBSLOGuardrails200JSONResponse{
		Body:    body,
		Headers: UpdateILBSLOGuardrails200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}

// PromoteShadowILBPolicy promotes the staged shadow ILB policy to active once gates pass.
func (a *ILBPolicyTransport) PromoteShadowILBPolicy(ctx context.Context, request PromoteShadowILBPolicyRequestObject) (PromoteShadowILBPolicyResponseObject, error) {
	var req controlsvc.PromoteShadowILBPolicyRequest
	if request.Body != nil {
		var err error
		req, err = convertJSON[PromoteShadowILBPolicyRequest, controlsvc.PromoteShadowILBPolicyRequest](PromoteShadowILBPolicyRequest(*request.Body))
		if err != nil {
			return nil, err
		}
	}
	status, rev, err := a.svc.PromoteShadowILBPolicy(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ILBPolicyStatus, ILBPolicyStatus](status)
	if err != nil {
		return nil, err
	}
	return PromoteShadowILBPolicy200JSONResponse{
		Body:    body,
		Headers: PromoteShadowILBPolicy200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}

// RollbackILBPolicy reverts the active ILB policy to the previous active policy.
func (a *ILBPolicyTransport) RollbackILBPolicy(ctx context.Context, request RollbackILBPolicyRequestObject) (RollbackILBPolicyResponseObject, error) {
	status, rev, err := a.svc.RollbackILBPolicy(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun))
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ILBPolicyStatus, ILBPolicyStatus](status)
	if err != nil {
		return nil, err
	}
	return RollbackILBPolicy200JSONResponse{
		Body:    body,
		Headers: RollbackILBPolicy200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}

// RunILBAutoresearch executes one bounded synchronous Go ILB autoresearch pass.
func (a *ILBPolicyTransport) RunILBAutoresearch(ctx context.Context, request RunILBAutoresearchRequestObject) (RunILBAutoresearchResponseObject, error) {
	var req controlsvc.RunILBAutoresearchRequest
	if request.Body != nil {
		var err error
		req, err = convertJSON[RunILBAutoresearchRequest, controlsvc.RunILBAutoresearchRequest](RunILBAutoresearchRequest(*request.Body))
		if err != nil {
			return nil, err
		}
	}
	ifMatch := ""
	if request.Params.IfMatch != nil {
		ifMatch = *request.Params.IfMatch
	}
	res, rev, err := a.svc.TriggerILBAutoresearch(ctx, conditionalMutationOptions(ctx, ifMatch, request.Params.DryRun), req)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.RunILBAutoresearchResponse, ILBAutoresearchPassResponse](res)
	if err != nil {
		return nil, err
	}
	return RunILBAutoresearch200JSONResponse{
		Body:    body,
		Headers: RunILBAutoresearch200ResponseHeaders{ETag: revisionETag(rev)},
	}, nil
}
