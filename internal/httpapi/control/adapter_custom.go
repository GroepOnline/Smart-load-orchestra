package control

import (
	"context"
	"encoding/json"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type customControlService interface {
	GetAdapterType(ctx context.Context, idOrName string) (domain.AdapterType, int64, error)
	ExportConfig(ctx context.Context) (controlsvc.ConfigBundle, error)
	ImportConfig(ctx context.Context, opts controlsvc.MutateOptions, bundle controlsvc.ConfigBundle) (controlsvc.AcceptedResult, int64, error)
	GetCapabilities(ctx context.Context) controlsvc.CapabilitiesInfo
	GetIdentity(ctx context.Context, principal *auth.Principal) (controlsvc.IdentityInfo, error)
	GetPlatformPolicy(ctx context.Context) (domain.PlatformPolicy, int64, error)
	PutPlatformPolicy(ctx context.Context, opts controlsvc.MutateOptions, policy domain.PlatformPolicy) (domain.PlatformPolicy, int64, error)
	SyncPricing(ctx context.Context, opts controlsvc.MutateOptions) (domain.SyncProposal, error)
	EvaluateRule(ctx context.Context, opts controlsvc.MutateOptions, job domain.Job) (domain.DecisionTrace, error)
	PutRuleOrder(ctx context.Context, opts controlsvc.MutateOptions, order controlsvc.RuleOrder) (controlsvc.RuleOrder, int64, error)
	ListRuleVersions(ctx context.Context, ruleID, cursor string, limit int) (controlsvc.ListPage[domain.Rule], error)
	RollbackRule(ctx context.Context, opts controlsvc.MutateOptions, ruleID string, targetRevision int64) (domain.Rule, int64, error)
	DeleteSchema(ctx context.Context, kind domain.EntityKind, opts controlsvc.MutateOptions) error
	GetSchema(ctx context.Context, kind domain.EntityKind) (json.RawMessage, int64, error)
	PutSchema(ctx context.Context, kind domain.EntityKind, opts controlsvc.MutateOptions, doc json.RawMessage) (controlsvc.SchemaResult, error)
	GetSyncProposal(ctx context.Context, id string) (domain.SyncProposal, error)
	ApproveSyncProposal(ctx context.Context, opts controlsvc.MutateOptions, id string) (domain.SyncProposal, error)
	RejectSyncProposal(ctx context.Context, opts controlsvc.MutateOptions, id string) (domain.SyncProposal, error)
	DrainSystem(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	ApproveSystem(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	RejectSystem(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	ListRegistrations(ctx context.Context, filter controlsvc.RegistrationListFilter, cursor string, limit int) (controlsvc.ListPage[domain.Registration], error)
	GetRegistration(ctx context.Context, id string) (domain.Registration, int64, error)
	ApproveRegistration(ctx context.Context, opts controlsvc.MutateOptions, id string, binding controlsvc.RegistrationBinding) (controlsvc.AcceptedResult, error)
	RejectRegistration(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	PauseSystem(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	GetSystemPricing(ctx context.Context, id string) (domain.RateCard, int64, error)
	ResumeSystem(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	TestSystem(ctx context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error)
	ReceiveWebhook(ctx context.Context, opts controlsvc.MutateOptions, sourceID string, payload map[string]any) (controlsvc.AcceptedResult, error)
	CancelPullRequestJobsMutation(ctx context.Context, opts controlsvc.MutateOptions, repositoryID, pullNumber int64) (controlsvc.PullRequestCancellationReport, error)
	CancelJob(ctx context.Context, opts controlsvc.MutateOptions, id string) (domain.Job, int64, error)
	RetryJob(ctx context.Context, opts controlsvc.MutateOptions, id string, overrides ...controlsvc.RetryJobOverrides) (domain.Job, int64, error)
}

var _ customControlService = (*controlsvc.Service)(nil)

// CustomTransport adapts the non-CRUD control-plane operations to the StrictServer boundary.
type CustomTransport struct {
	svc          customControlService
	defaultLimit int
}

func NewCustomTransport(svc customControlService, defaultLimit int) *CustomTransport {
	return &CustomTransport{svc: svc, defaultLimit: defaultLimit}
}

func schemaKind(value string) domain.EntityKind { return domain.EntityKind(value) }

func schemaMap(raw json.RawMessage) (map[string]any, error) {
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func acceptedBody(result controlsvc.AcceptedResult) Accepted {
	return Accepted{Id: result.ID, State: result.State}
}

func (a *CustomTransport) GetAdapterType(ctx context.Context, request GetAdapterTypeRequestObject) (GetAdapterTypeResponseObject, error) {
	item, _, err := a.svc.GetAdapterType(ctx, request.Type)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.AdapterType, AdapterType](item)
	if err != nil {
		return nil, err
	}
	return GetAdapterType200JSONResponse(body), nil
}

func (a *CustomTransport) ExportConfig(ctx context.Context, _ ExportConfigRequestObject) (ExportConfigResponseObject, error) {
	bundle, err := a.svc.ExportConfig(ctx)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.ConfigBundle, ConfigBundle](bundle)
	if err != nil {
		return nil, err
	}
	return ExportConfig200JSONResponse(body), nil
}

func (a *CustomTransport) ImportConfig(ctx context.Context, request ImportConfigRequestObject) (ImportConfigResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("import config body is required")
	}
	bundle, err := convertJSON[ConfigBundle, controlsvc.ConfigBundle](ConfigBundle(*request.Body))
	if err != nil {
		return nil, err
	}
	result, rev, err := a.svc.ImportConfig(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), bundle)
	if err != nil {
		return nil, err
	}
	return ImportConfig202JSONResponse{Body: acceptedBody(result), Headers: ImportConfig202ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *CustomTransport) GetCapabilities(ctx context.Context, _ GetCapabilitiesRequestObject) (GetCapabilitiesResponseObject, error) {
	body, err := convertJSON[controlsvc.CapabilitiesInfo, Capabilities](a.svc.GetCapabilities(ctx))
	if err != nil {
		return nil, err
	}
	return GetCapabilities200JSONResponse(body), nil
}

func (a *CustomTransport) GetIdentity(ctx context.Context, _ GetIdentityRequestObject) (GetIdentityResponseObject, error) {
	principal, _ := auth.PrincipalFromContext(ctx)
	info, err := a.svc.GetIdentity(ctx, principal)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.IdentityInfo, Identity](info)
	if err != nil {
		return nil, err
	}
	return GetIdentity200JSONResponse(body), nil
}

func (a *CustomTransport) GetPlatformPolicy(ctx context.Context, _ GetPlatformPolicyRequestObject) (GetPlatformPolicyResponseObject, error) {
	policy, rev, err := a.svc.GetPlatformPolicy(ctx)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.PlatformPolicy, PlatformPolicy](policy)
	if err != nil {
		return nil, err
	}
	return GetPlatformPolicy200JSONResponse{Body: body, Headers: GetPlatformPolicy200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *CustomTransport) PutPlatformPolicy(ctx context.Context, request PutPlatformPolicyRequestObject) (PutPlatformPolicyResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("put platform policy body is required")
	}
	policy, err := convertJSON[PlatformPolicy, domain.PlatformPolicy](PlatformPolicy(*request.Body))
	if err != nil {
		return nil, err
	}
	updated, rev, err := a.svc.PutPlatformPolicy(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, request.Params.DryRun), policy)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.PlatformPolicy, PlatformPolicy](updated)
	if err != nil {
		return nil, err
	}
	return PutPlatformPolicy200JSONResponse{Body: body, Headers: PutPlatformPolicy200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *CustomTransport) SyncPricing(ctx context.Context, request SyncPricingRequestObject) (SyncPricingResponseObject, error) {
	proposal, err := a.svc.SyncPricing(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil))
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.SyncProposal, SyncProposal](proposal)
	if err != nil {
		return nil, err
	}
	return SyncPricing202JSONResponse(body), nil
}

func (a *CustomTransport) EvaluateRule(ctx context.Context, request EvaluateRuleRequestObject) (EvaluateRuleResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("evaluate rule body is required")
	}
	job, err := convertJSON[Job, domain.Job](Job(*request.Body))
	if err != nil {
		return nil, err
	}
	trace, err := a.svc.EvaluateRule(ctx, mutationOptionsForTenant(ctx, request.Params.IdempotencyKey, request.Params.DryRun, job.TenantID), job)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.DecisionTrace, DecisionTrace](trace)
	if err != nil {
		return nil, err
	}
	return EvaluateRule200JSONResponse(body), nil
}

func (a *CustomTransport) PutRuleOrder(ctx context.Context, request PutRuleOrderRequestObject) (PutRuleOrderResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("put rule order body is required")
	}
	order, err := convertJSON[RuleOrder, controlsvc.RuleOrder](RuleOrder(*request.Body))
	if err != nil {
		return nil, err
	}
	updated, rev, err := a.svc.PutRuleOrder(ctx, conditionalMutationOptions(ctx, request.Params.IfMatch, nil), order)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[controlsvc.RuleOrder, RuleOrder](updated)
	if err != nil {
		return nil, err
	}
	return PutRuleOrder200JSONResponse{Body: body, Headers: PutRuleOrder200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func (a *CustomTransport) ListRuleVersions(ctx context.Context, request ListRuleVersionsRequestObject) (ListRuleVersionsResponseObject, error) {
	page, err := a.svc.ListRuleVersions(ctx, request.Id, listCursor(request.Params.Cursor), a.defaultLimit)
	if err != nil {
		return nil, err
	}
	items := make([]Rule, 0, len(page.Items))
	for _, item := range page.Items {
		converted, err := convertJSON[domain.Rule, Rule](item)
		if err != nil {
			return nil, err
		}
		items = append(items, converted)
	}
	response := ListRuleVersions200JSONResponse{Items: items}
	if page.NextCursor != "" {
		response.NextCursor = &page.NextCursor
	}
	return response, nil
}

func (a *CustomTransport) RollbackRule(ctx context.Context, request RollbackRuleRequestObject) (RollbackRuleResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("rollback rule body is required")
	}
	rule, _, err := a.svc.RollbackRule(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id, request.Body.Revision)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.Rule, Rule](rule)
	if err != nil {
		return nil, err
	}
	return RollbackRule200JSONResponse(body), nil
}

func (a *CustomTransport) GetSchema(ctx context.Context, request GetSchemaRequestObject) (GetSchemaResponseObject, error) {
	doc, rev, err := a.svc.GetSchema(ctx, schemaKind(request.Kind))
	if err != nil {
		return nil, err
	}
	body, err := schemaMap(doc)
	if err != nil {
		return nil, err
	}
	return GetSchema200JSONResponse{Body: body, Headers: GetSchema200ResponseHeaders{ETag: revisionETag(rev)}}, nil
}

func putSchemaOptions(params PutSchemaParams) controlsvc.MutateOptions {
	opts := controlsvc.MutateOptions{}
	if params.IfMatch != nil {
		opts.Precondition.IfMatch = params.IfMatch
	}
	if params.IfNoneMatch != nil {
		value := string(*params.IfNoneMatch)
		opts.Precondition.IfNoneMatch = &value
	}
	return opts
}

func (a *CustomTransport) PutSchema(ctx context.Context, request PutSchemaRequestObject) (PutSchemaResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("put schema body is required")
	}
	doc, err := json.Marshal(map[string]any(*request.Body))
	if err != nil {
		return nil, err
	}
	result, err := a.svc.PutSchema(ctx, schemaKind(request.Kind), putSchemaOptions(request.Params), doc)
	if err != nil {
		return nil, err
	}
	body, err := schemaMap(result.Document)
	if err != nil {
		return nil, err
	}
	if result.Created {
		return PutSchema201JSONResponse{Body: body, Headers: PutSchema201ResponseHeaders{ETag: revisionETag(result.Revision)}}, nil
	}
	return PutSchema200JSONResponse{Body: body, Headers: PutSchema200ResponseHeaders{ETag: revisionETag(result.Revision)}}, nil
}

func (a *CustomTransport) DeleteSchema(ctx context.Context, request DeleteSchemaRequestObject) (DeleteSchemaResponseObject, error) {
	if err := a.svc.DeleteSchema(ctx, schemaKind(request.Kind), conditionalMutationOptions(ctx, request.Params.IfMatch, nil)); err != nil {
		return nil, err
	}
	return DeleteSchema204Response{}, nil
}

func (a *CustomTransport) GetSyncProposal(ctx context.Context, request GetSyncProposalRequestObject) (GetSyncProposalResponseObject, error) {
	proposal, err := a.svc.GetSyncProposal(ctx, request.Id)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.SyncProposal, SyncProposal](proposal)
	if err != nil {
		return nil, err
	}
	return GetSyncProposal200JSONResponse(body), nil
}

func (a *CustomTransport) ApproveSyncProposal(ctx context.Context, request ApproveSyncProposalRequestObject) (ApproveSyncProposalResponseObject, error) {
	proposal, err := a.svc.ApproveSyncProposal(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.SyncProposal, SyncProposal](proposal)
	if err != nil {
		return nil, err
	}
	return ApproveSyncProposal200JSONResponse(body), nil
}

func (a *CustomTransport) RejectSyncProposal(ctx context.Context, request RejectSyncProposalRequestObject) (RejectSyncProposalResponseObject, error) {
	proposal, err := a.svc.RejectSyncProposal(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	body, err := convertJSON[domain.SyncProposal, SyncProposal](proposal)
	if err != nil {
		return nil, err
	}
	return RejectSyncProposal200JSONResponse(body), nil
}

func (a *CustomTransport) DrainSystem(ctx context.Context, request DrainSystemRequestObject) (DrainSystemResponseObject, error) {
	result, err := a.svc.DrainSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return DrainSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *CustomTransport) ApproveSystem(ctx context.Context, request ApproveSystemRequestObject) (ApproveSystemResponseObject, error) {
	result, err := a.svc.ApproveSystem(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return ApproveSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *CustomTransport) RejectSystem(ctx context.Context, request RejectSystemRequestObject) (RejectSystemResponseObject, error) {
	result, err := a.svc.RejectSystem(ctx, conditionalMutationOptionsWithKey(ctx, request.Params.IdempotencyKey, request.Params.IfMatch, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return RejectSystem202JSONResponse(acceptedBody(result)), nil
}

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

func (a *CustomTransport) PauseSystem(ctx context.Context, request PauseSystemRequestObject) (PauseSystemResponseObject, error) {
	result, err := a.svc.PauseSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return PauseSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *CustomTransport) GetSystemPricing(ctx context.Context, request GetSystemPricingRequestObject) (GetSystemPricingResponseObject, error) {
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

func (a *CustomTransport) ResumeSystem(ctx context.Context, request ResumeSystemRequestObject) (ResumeSystemResponseObject, error) {
	result, err := a.svc.ResumeSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return ResumeSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *CustomTransport) TestSystem(ctx context.Context, request TestSystemRequestObject) (TestSystemResponseObject, error) {
	result, err := a.svc.TestSystem(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.Id)
	if err != nil {
		return nil, err
	}
	return TestSystem202JSONResponse(acceptedBody(result)), nil
}

func (a *CustomTransport) CancelPullRequestJobs(ctx context.Context, request CancelPullRequestJobsRequestObject) (CancelPullRequestJobsResponseObject, error) {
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

func (a *CustomTransport) ReceiveWebhook(ctx context.Context, request ReceiveWebhookRequestObject) (ReceiveWebhookResponseObject, error) {
	if request.Body == nil {
		return nil, transportBadRequest("webhook body is required")
	}
	result, err := a.svc.ReceiveWebhook(ctx, mutationOptions(ctx, request.Params.IdempotencyKey, nil), request.SourceId, map[string]any(*request.Body))
	if err != nil {
		return nil, err
	}
	return ReceiveWebhook202JSONResponse(acceptedBody(result)), nil
}

func (a *CustomTransport) CancelJob(ctx context.Context, request CancelJobRequestObject) (CancelJobResponseObject, error) {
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

func (a *CustomTransport) RetryJob(ctx context.Context, request RetryJobRequestObject) (RetryJobResponseObject, error) {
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
