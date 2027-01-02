package control

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/control/onboarding"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type customStubService struct {
	principal            *auth.Principal
	lastOpts             controlsvc.MutateOptions
	lastID               string
	lastBinding          controlsvc.RegistrationBinding
	lastRegFilter        controlsvc.RegistrationListFilter
	lastRegLimit         int
	lastRetryOverrides   controlsvc.RetryJobOverrides
	lastSystemActionOpts controlsvc.SystemActionOptions
}

func (s *customStubService) GetAdapterType(context.Context, string) (domain.AdapterType, int64, error) {
	return domain.AdapterType{}, 1, nil
}
func (s *customStubService) ExportConfig(context.Context) (controlsvc.ConfigBundle, error) {
	return controlsvc.ConfigBundle{Resources: []json.RawMessage{json.RawMessage(`{"id":"polp_1"}`)}}, nil
}
func (s *customStubService) ImportConfig(_ context.Context, opts controlsvc.MutateOptions, _ controlsvc.ConfigBundle) (controlsvc.AcceptedResult, int64, error) {
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: "config-import", State: "accepted"}, 2, nil
}
func (s *customStubService) GetOnboardingStatus(_ context.Context, ifNoneMatch string) (onboarding.Status, int64, bool, error) {
	if ifNoneMatch == `"rev-1"` {
		return onboarding.Status{}, 1, true, nil
	}
	return onboarding.Status{
		Bootstrapped:     true,
		ConfigRevision:   1,
		ETag:             `"rev-1"`,
		DispatchMode:     "shadow",
		DefaultPoolID:    "polp_01KE5Q86002G7PT7N53C4F5A0S",
		DefaultProfileID: "prf_01KE5Q8600YP1F1M7WM20HANKA",
		Pools:            []onboarding.PoolSummary{{ID: "polp_01KE5Q86002G7PT7N53C4F5A0S", Name: "oci_arc_generic"}},
		Profiles:         []onboarding.ProfileSummary{{ID: "prf_01KE5Q8600YP1F1M7WM20HANKA", TimeoutSec: 3600, CachePolicy: "none"}},
		ReadinessHints:   []string{"ready"},
	}, 1, false, nil
}
func (s *customStubService) OnboardCIRepository(_ context.Context, opts controlsvc.MutateOptions, req onboarding.CIRepositoryRequest) (onboarding.CIRepositoryResult, int64, error) {
	s.lastOpts = opts
	return onboarding.CIRepositoryResult{
		Repository:     req.Repository,
		TenantID:       "acme",
		Labels:         req.Labels,
		SourceID:       "src_01KE5Q86002G7PT7N53C4F5A0S",
		SecretRefID:    "sec_01KE5Q86002G7PT7N53C4F5A0S",
		RuleID:         "rul_01KE5Q86002G7PT7N53C4F5A0S",
		PoolID:         "polp_01KE5Q86002G7PT7N53C4F5A0S",
		PoolName:       "oci_arc_generic",
		ProfileID:      "prf_01KE5Q8600YP1F1M7WM20HANKA",
		TrustTier:      "standard",
		DispatchMode:   "shadow",
		CanaryPercent:  0,
		ConfigRevision: 2,
		ETag:           `"rev-2"`,
		DryRun:         opts.DryRun,
	}, 2, nil
}
func (s *customStubService) GetCapabilities(context.Context) controlsvc.CapabilitiesInfo {
	return controlsvc.CapabilitiesInfo{SchemaCount: 20, Planes: []string{"control"}}
}
func (s *customStubService) GetIdentity(_ context.Context, principal *auth.Principal) (controlsvc.IdentityInfo, error) {
	s.principal = principal
	return controlsvc.IdentityInfo{Subject: principal.Subject, Scopes: principal.Scopes}, nil
}
func (s *customStubService) GetPlatformPolicy(context.Context) (domain.PlatformPolicy, int64, error) {
	return domain.PlatformPolicy{}, 3, nil
}
func (s *customStubService) PutPlatformPolicy(_ context.Context, opts controlsvc.MutateOptions, policy domain.PlatformPolicy) (domain.PlatformPolicy, int64, error) {
	s.lastOpts = opts
	return policy, 4, nil
}
func (s *customStubService) SyncPricing(_ context.Context, opts controlsvc.MutateOptions) (domain.SyncProposal, error) {
	s.lastOpts = opts
	return domain.SyncProposal{}, nil
}
func (s *customStubService) EvaluateRule(_ context.Context, opts controlsvc.MutateOptions, _ domain.Job) (domain.DecisionTrace, error) {
	s.lastOpts = opts
	return domain.DecisionTrace{}, nil
}
func (s *customStubService) PutRuleOrder(_ context.Context, opts controlsvc.MutateOptions, order controlsvc.RuleOrder) (controlsvc.RuleOrder, int64, error) {
	s.lastOpts = opts
	return order, 5, nil
}
func (s *customStubService) ListRuleVersions(_ context.Context, id, _ string, _ int) (controlsvc.ListPage[domain.Rule], error) {
	s.lastID = id
	return controlsvc.ListPage[domain.Rule]{Items: []domain.Rule{{}}, NextCursor: "next"}, nil
}
func (s *customStubService) RollbackRule(_ context.Context, opts controlsvc.MutateOptions, id string, _ int64) (domain.Rule, int64, error) {
	s.lastID = id
	s.lastOpts = opts
	return domain.Rule{}, 6, nil
}
func (s *customStubService) DeleteSchema(_ context.Context, _ domain.EntityKind, opts controlsvc.MutateOptions) error {
	s.lastOpts = opts
	return nil
}
func (s *customStubService) GetSchema(context.Context, domain.EntityKind) (json.RawMessage, int64, error) {
	return json.RawMessage(`{"type":"object"}`), 7, nil
}
func (s *customStubService) PutSchema(_ context.Context, _ domain.EntityKind, opts controlsvc.MutateOptions, doc json.RawMessage) (controlsvc.SchemaResult, error) {
	s.lastOpts = opts
	return controlsvc.SchemaResult{Document: doc, Revision: 8, Created: true}, nil
}
func (s *customStubService) GetSyncProposal(_ context.Context, id string) (domain.SyncProposal, error) {
	s.lastID = id
	return domain.SyncProposal{}, nil
}
func (s *customStubService) ApproveSyncProposal(_ context.Context, opts controlsvc.MutateOptions, id string) (domain.SyncProposal, error) {
	s.lastID = id
	s.lastOpts = opts
	return domain.SyncProposal{}, nil
}
func (s *customStubService) RejectSyncProposal(_ context.Context, opts controlsvc.MutateOptions, id string) (domain.SyncProposal, error) {
	s.lastID = id
	s.lastOpts = opts
	return domain.SyncProposal{}, nil
}
func (s *customStubService) DrainSystem(_ context.Context, opts controlsvc.MutateOptions, id string, actionOpts ...controlsvc.SystemActionOptions) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	if len(actionOpts) > 0 {
		s.lastSystemActionOpts = actionOpts[0]
	} else {
		s.lastSystemActionOpts = controlsvc.SystemActionOptions{}
	}
	return controlsvc.AcceptedResult{ID: id, State: "draining"}, nil
}
func (s *customStubService) ApproveSystem(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: id, State: "online"}, nil
}
func (s *customStubService) RejectSystem(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: id, State: "rejected"}, nil
}
func (s *customStubService) ListRegistrations(_ context.Context, filter controlsvc.RegistrationListFilter, _ string, limit int) (controlsvc.ListPage[domain.Registration], error) {
	s.lastRegFilter = filter
	s.lastRegLimit = limit
	return controlsvc.ListPage[domain.Registration]{
		Items: []domain.Registration{{
			ID: "reg_01ARZ3NDEKTSV4RRFFQ69G5FAV", SchemaVersion: domain.SchemaV1, Revision: 1,
			Status:       domain.RegistrationPending,
			Resources:    domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
			Capabilities: []string{"linux"},
		}},
		NextCursor: "reg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
	}, nil
}
func (s *customStubService) GetRegistration(_ context.Context, id string) (domain.Registration, int64, error) {
	s.lastID = id
	return domain.Registration{
		ID: id, SchemaVersion: domain.SchemaV1, Revision: 2,
		Status:       domain.RegistrationPending,
		Resources:    domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		Capabilities: []string{"linux"},
	}, 2, nil
}
func (s *customStubService) ApproveRegistration(_ context.Context, opts controlsvc.MutateOptions, id string, binding controlsvc.RegistrationBinding) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	s.lastBinding = binding
	return controlsvc.AcceptedResult{ID: id, State: "approved"}, nil
}
func (s *customStubService) RejectRegistration(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: id, State: "rejected"}, nil
}
func (s *customStubService) PauseSystem(_ context.Context, opts controlsvc.MutateOptions, id string, actionOpts ...controlsvc.SystemActionOptions) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	if len(actionOpts) > 0 {
		s.lastSystemActionOpts = actionOpts[0]
	} else {
		s.lastSystemActionOpts = controlsvc.SystemActionOptions{}
	}
	return controlsvc.AcceptedResult{ID: id, State: "paused"}, nil
}
func (s *customStubService) GetSystemPricing(_ context.Context, id string) (domain.RateCard, int64, error) {
	s.lastID = id
	return domain.RateCard{}, 9, nil
}
func (s *customStubService) ResumeSystem(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: id, State: "online"}, nil
}
func (s *customStubService) TestSystem(_ context.Context, opts controlsvc.MutateOptions, id string) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: id, State: "accepted"}, nil
}
func (s *customStubService) ReceiveWebhook(_ context.Context, opts controlsvc.MutateOptions, id string, _ map[string]any) (controlsvc.AcceptedResult, error) {
	s.lastID = id
	s.lastOpts = opts
	return controlsvc.AcceptedResult{ID: "evt_1", State: "accepted"}, nil
}

func (s *customStubService) CancelPullRequestJobsMutation(_ context.Context, opts controlsvc.MutateOptions, repositoryID, pullNumber int64) (controlsvc.PullRequestCancellationReport, error) {
	s.lastOpts = opts
	return controlsvc.PullRequestCancellationReport{Scanned: 2, Matched: 1, Cancelled: 1, JobIDs: []string{"job_01KE5Q8600YP1F1M7WM20HANKA"}}, nil
}

func (s *customStubService) CancelJob(_ context.Context, opts controlsvc.MutateOptions, id string) (domain.Job, int64, error) {
	s.lastID = id
	s.lastOpts = opts
	return domain.Job{
		ID: id, SchemaVersion: domain.SchemaV1, Revision: 2,
		TenantID:       "tenant-1",
		PoolID:         "polp_01KE5Q8600YP1F1M7WM20HANKA",
		SourceID:       "src_01KE5Q8600YP1F1M7WM20HANKA",
		ProfileID:      "prf_01KE5Q8600YP1F1M7WM20HANKA",
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffExternalCI,
		EstimatedUnits: 1,
		IdempotencyKey: "k-orig",
		State:          domain.JobCancelled,
	}, 2, nil
}

func (s *customStubService) RetryJob(_ context.Context, opts controlsvc.MutateOptions, id string, overrides ...controlsvc.RetryJobOverrides) (domain.Job, int64, error) {
	s.lastID = id
	s.lastOpts = opts
	if len(overrides) > 0 {
		s.lastRetryOverrides = overrides[0]
	} else {
		s.lastRetryOverrides = controlsvc.RetryJobOverrides{}
	}
	sourceID := id
	return domain.Job{
		ID: "job_01KE5Q8600YP1F1M7WM20HANKB", SchemaVersion: domain.SchemaV1, Revision: 1,
		TenantID:       "tenant-1",
		PoolID:         "polp_01KE5Q8600YP1F1M7WM20HANKA",
		SourceID:       "src_01KE5Q8600YP1F1M7WM20HANKA",
		ProfileID:      "prf_01KE5Q8600YP1F1M7WM20HANKA",
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffExternalCI,
		EstimatedUnits: 1,
		IdempotencyKey: opts.IdempotencyKey,
		State:          domain.JobQueued,
		RetryOfJobID:   &sourceID,
	}, 1, nil
}

func requireResponse[T any](t *testing.T, got any) T {
	t.Helper()
	res, ok := got.(T)
	if !ok {
		t.Fatalf("response type=%T", got)
	}
	return res
}

func TestCustomTransportHappyPaths(t *testing.T) {
	stub := &customStubService{}
	adapter := NewCustomTransport(stub, 20)
	ctx := context.Background()

	if _, err := adapter.GetAdapterType(ctx, GetAdapterTypeRequestObject{Type: "jit_ephemeral"}); err != nil {
		t.Fatal(err)
	}
	exported, err := adapter.ExportConfig(ctx, ExportConfigRequestObject{})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[ExportConfig200JSONResponse](t, exported)

	dry := true
	bundle := ConfigBundle{Resources: []map[string]any{{"id": "polp_1"}}}
	importBody := ImportConfigJSONRequestBody(bundle)
	imported, err := adapter.ImportConfig(ctx, ImportConfigRequestObject{Params: ImportConfigParams{IfMatch: `"rev-1"`, DryRun: &dry}, Body: &importBody})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[ImportConfig202JSONResponse](t, imported)
	if stub.lastOpts.Precondition.IfMatch == nil || !stub.lastOpts.DryRun {
		t.Fatalf("import opts=%+v", stub.lastOpts)
	}

	caps, err := adapter.GetCapabilities(ctx, GetCapabilitiesRequestObject{})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[GetCapabilities200JSONResponse](t, caps); got.SchemaCount != 20 {
		t.Fatalf("capabilities=%+v", got)
	}

	authed := auth.WithPrincipal(ctx, &auth.Principal{Subject: "sub", Scopes: []string{"control"}})
	identity, err := adapter.GetIdentity(authed, GetIdentityRequestObject{})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[GetIdentity200JSONResponse](t, identity); got.Subject != "sub" || stub.principal == nil {
		t.Fatalf("identity=%+v principal=%+v", got, stub.principal)
	}

	if _, err := adapter.GetPlatformPolicy(ctx, GetPlatformPolicyRequestObject{}); err != nil {
		t.Fatal(err)
	}
	policy := PlatformPolicy{}
	putPolicyBody := PutPlatformPolicyJSONRequestBody(policy)
	policyRes, err := adapter.PutPlatformPolicy(ctx, PutPlatformPolicyRequestObject{Params: PutPlatformPolicyParams{IfMatch: `"rev-3"`, DryRun: &dry}, Body: &putPolicyBody})
	if err != nil {
		t.Fatal(err)
	}
	putPolicy := requireResponse[PutPlatformPolicy200JSONResponse](t, policyRes)
	if putPolicy.Headers.ETag == nil || *putPolicy.Headers.ETag != `"rev-4"` {
		t.Fatalf("policy etag=%v", putPolicy.Headers.ETag)
	}

	pricing, err := adapter.SyncPricing(ctx, SyncPricingRequestObject{Params: SyncPricingParams{IdempotencyKey: "sync-1"}})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[SyncPricing202JSONResponse](t, pricing)
	if stub.lastOpts.IdempotencyKey != "sync-1" {
		t.Fatalf("sync opts=%+v", stub.lastOpts)
	}

	job := Job{TenantId: "tenant-test"}
	evalBody := EvaluateRuleJSONRequestBody(job)
	evalRes, err := adapter.EvaluateRule(ctx, EvaluateRuleRequestObject{Params: EvaluateRuleParams{IdempotencyKey: "eval-1", DryRun: &dry}, Body: &evalBody})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[EvaluateRule200JSONResponse](t, evalRes)
	if stub.lastOpts.TenantID != "tenant-test" {
		t.Fatalf("evaluate tenant=%q", stub.lastOpts.TenantID)
	}

	order := RuleOrder{RuleIds: []string{"rul_1"}}
	orderBody := PutRuleOrderJSONRequestBody(order)
	orderRes, err := adapter.PutRuleOrder(ctx, PutRuleOrderRequestObject{Params: PutRuleOrderParams{IfMatch: `"rev-4"`}, Body: &orderBody})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[PutRuleOrder200JSONResponse](t, orderRes)

	versions, err := adapter.ListRuleVersions(ctx, ListRuleVersionsRequestObject{Id: "rul_1"})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[ListRuleVersions200JSONResponse](t, versions); len(got.Items) != 1 || got.NextCursor == nil {
		t.Fatalf("versions=%+v", got)
	}
	rollbackBody := RollbackRuleJSONRequestBody{Revision: 2}
	rollback, err := adapter.RollbackRule(ctx, RollbackRuleRequestObject{Id: "rul_1", Params: RollbackRuleParams{IdempotencyKey: "rb-1"}, Body: &rollbackBody})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[RollbackRule200JSONResponse](t, rollback)

	schema, err := adapter.GetSchema(ctx, GetSchemaRequestObject{Kind: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[GetSchema200JSONResponse](t, schema); got.Body["type"] != "object" {
		t.Fatalf("schema=%+v", got)
	}
	schemaDoc := PutSchemaJSONRequestBody{"type": "object"}
	putSchema, err := adapter.PutSchema(ctx, PutSchemaRequestObject{Kind: "pool", Params: PutSchemaParams{IfMatch: new(`"rev-7"`)}, Body: &schemaDoc})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[PutSchema201JSONResponse](t, putSchema)
	if _, err := adapter.DeleteSchema(ctx, DeleteSchemaRequestObject{Kind: "pool", Params: DeleteSchemaParams{IfMatch: `"rev-8"`}}); err != nil {
		t.Fatal(err)
	}

	proposal, err := adapter.GetSyncProposal(ctx, GetSyncProposalRequestObject{Id: "prop-1"})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[GetSyncProposal200JSONResponse](t, proposal)
	if _, err := adapter.ApproveSyncProposal(ctx, ApproveSyncProposalRequestObject{Id: "prop-1", Params: ApproveSyncProposalParams{IdempotencyKey: "ap-1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.RejectSyncProposal(ctx, RejectSyncProposalRequestObject{Id: "prop-1", Params: RejectSyncProposalParams{IdempotencyKey: "rj-1"}}); err != nil {
		t.Fatal(err)
	}

	for name, call := range map[string]func() error{
		"drain": func() error {
			_, err := adapter.DrainSystem(ctx, DrainSystemRequestObject{Id: "sys_1", Params: DrainSystemParams{IdempotencyKey: "d-1"}})
			return err
		},
		"approve": func() error {
			_, err := adapter.ApproveSystem(ctx, ApproveSystemRequestObject{Id: "sys_1", Params: ApproveSystemParams{IdempotencyKey: "a-1", IfMatch: `"rev-1"`}})
			return err
		},
		"reject": func() error {
			_, err := adapter.RejectSystem(ctx, RejectSystemRequestObject{Id: "sys_1", Params: RejectSystemParams{IdempotencyKey: "j-1", IfMatch: `"rev-1"`}})
			return err
		},
		"pause": func() error {
			_, err := adapter.PauseSystem(ctx, PauseSystemRequestObject{Id: "sys_1", Params: PauseSystemParams{IdempotencyKey: "p-1"}})
			return err
		},
		"resume": func() error {
			_, err := adapter.ResumeSystem(ctx, ResumeSystemRequestObject{Id: "sys_1", Params: ResumeSystemParams{IdempotencyKey: "r-1"}})
			return err
		},
		"test": func() error {
			_, err := adapter.TestSystem(ctx, TestSystemRequestObject{Id: "sys_1", Params: TestSystemParams{IdempotencyKey: "t-1"}})
			return err
		},
	} {
		if err := call(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, err := adapter.ApproveSystem(ctx, ApproveSystemRequestObject{Id: "sys_1", Params: ApproveSystemParams{IdempotencyKey: "a-2", IfMatch: `"rev-3"`}}); err != nil {
		t.Fatal(err)
	}
	if stub.lastOpts.IdempotencyKey != "a-2" || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-3"` {
		t.Fatalf("approval mutation options=%+v", stub.lastOpts)
	}

	pricingCard, err := adapter.GetSystemPricing(ctx, GetSystemPricingRequestObject{Id: "sys_1"})
	if err != nil {
		t.Fatal(err)
	}
	requireResponse[GetSystemPricing200JSONResponse](t, pricingCard)
	webhookBody := ReceiveWebhookJSONRequestBody{"priority": float64(1)}
	idemKey := "wh-1"
	webhook, err := adapter.ReceiveWebhook(ctx, ReceiveWebhookRequestObject{SourceId: "src_1", Params: ReceiveWebhookParams{IdempotencyKey: &idemKey}, Body: &webhookBody})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[ReceiveWebhook202JSONResponse](t, webhook); got.Id != "evt_1" {
		t.Fatalf("webhook=%+v", got)
	}
}

func TestCustomTransportRequiresBodies(t *testing.T) {
	adapter := NewCustomTransport(&customStubService{}, 20)
	ctx := context.Background()
	if _, err := adapter.ImportConfig(ctx, ImportConfigRequestObject{}); err == nil {
		t.Fatal("import without body succeeded")
	}
	if _, err := adapter.EvaluateRule(ctx, EvaluateRuleRequestObject{}); err == nil {
		t.Fatal("evaluate without body succeeded")
	}
	if _, err := adapter.PutSchema(ctx, PutSchemaRequestObject{Kind: "pool"}); err == nil {
		t.Fatal("schema without body succeeded")
	}
	if _, err := adapter.ReceiveWebhook(ctx, ReceiveWebhookRequestObject{SourceId: "src_1"}); err == nil {
		t.Fatal("webhook without body succeeded")
	}
}

func TestTransportComposition(t *testing.T) {
	var _ StrictServerInterface = (*Transport)(nil)
}

func TestCustomTransportRegistrationAdmissionBindings(t *testing.T) {
	ctx := auth.WithPrincipal(context.Background(), &auth.Principal{Subject: "subject", Scopes: []string{"control:approve"}})
	stub := &customStubService{}
	adapter := NewCustomTransport(stub, 20)

	body := ApproveRegistrationJSONRequestBody{SystemId: "sys_01JPHPZ5H3W2F8Y4Z5P0YJ7W8E", SystemRevision: 1}
	approved, err := adapter.ApproveRegistration(ctx, ApproveRegistrationRequestObject{Id: "reg_01JPHPZ5H3W2F8Y4Z5P0YJ7W8E", Params: ApproveRegistrationParams{IdempotencyKey: "ra-1", IfMatch: `"rev-1"`}, Body: &body})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[ApproveRegistration202JSONResponse](t, approved); got.State != "approved" {
		t.Fatalf("approved=%+v", got)
	}
	if stub.lastID != "reg_01JPHPZ5H3W2F8Y4Z5P0YJ7W8E" || stub.lastBinding.SystemID != body.SystemId || stub.lastBinding.SystemRevision != 1 {
		t.Fatalf("registration binding id=%q binding=%+v", stub.lastID, stub.lastBinding)
	}
	if stub.lastOpts.IdempotencyKey != "ra-1" || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-1"` {
		t.Fatalf("registration approval options=%+v", stub.lastOpts)
	}

	rejected, err := adapter.RejectRegistration(ctx, RejectRegistrationRequestObject{Id: "reg_01JPHPZ5H3W2F8Y4Z5P0YJ7W8E", Params: RejectRegistrationParams{IdempotencyKey: "rr-1", IfMatch: `"rev-1"`}})
	if err != nil {
		t.Fatal(err)
	}
	if got := requireResponse[RejectRegistration202JSONResponse](t, rejected); got.State != "rejected" {
		t.Fatalf("rejected=%+v", got)
	}
	if stub.lastOpts.IdempotencyKey != "rr-1" || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-1"` {
		t.Fatalf("registration rejection options=%+v", stub.lastOpts)
	}
}

func TestCustomTransportCancelPullRequestJobs(t *testing.T) {
	stub := &customStubService{}
	adapter := NewCustomTransport(stub, 20)
	body := CancelPullRequestJobsJSONRequestBody{RepositoryId: 1001, PullNumber: 7}
	res, err := adapter.CancelPullRequestJobs(context.Background(), CancelPullRequestJobsRequestObject{Params: CancelPullRequestJobsParams{IdempotencyKey: "cancel-key"}, Body: &body})
	if err != nil {
		t.Fatal(err)
	}
	got := requireResponse[CancelPullRequestJobs200JSONResponse](t, res)
	if got.Scanned != 2 || got.Matched != 1 || got.Cancelled != 1 || got.JobIds == nil || len(*got.JobIds) != 1 {
		t.Fatalf("response=%+v", got)
	}
	if stub.lastOpts.IdempotencyKey != "cancel-key" {
		t.Fatalf("idempotency key=%q", stub.lastOpts.IdempotencyKey)
	}
	if _, err := adapter.CancelPullRequestJobs(context.Background(), CancelPullRequestJobsRequestObject{}); err == nil {
		t.Fatal("missing body unexpectedly accepted")
	}
}

func TestCustomTransportCancelAndRetryJob(t *testing.T) {
	stub := &customStubService{}
	adapter := NewCustomTransport(stub, 20)
	ctx := context.Background()
	dryRun := true
	jobID := "job_01KE5Q8600YP1F1M7WM20HANKA"

	cancelRes, err := adapter.CancelJob(ctx, CancelJobRequestObject{
		Id:     jobID,
		Params: CancelJobParams{IdempotencyKey: "cancel-job-key", DryRun: &dryRun},
	})
	if err != nil {
		t.Fatal(err)
	}
	gotCancel := requireResponse[CancelJob200JSONResponse](t, cancelRes)
	if gotCancel.Body.Id != jobID || gotCancel.Body.State != JobStateCancelled {
		t.Fatalf("cancel body=%+v", gotCancel.Body)
	}
	if gotCancel.Headers.ETag == nil || *gotCancel.Headers.ETag != `"rev-2"` {
		t.Fatalf("cancel etag=%v", gotCancel.Headers.ETag)
	}
	if stub.lastID != jobID || stub.lastOpts.IdempotencyKey != "cancel-job-key" || !stub.lastOpts.DryRun {
		t.Fatalf("cancel opts id=%q opts=%+v", stub.lastID, stub.lastOpts)
	}

	mode := RetryJobExpectedDispatchModeLive
	poolID := "polp_01KE5Q8600YP1F1M7WM20HANKZ"
	prio := int64(15)
	cpu := int64(2000)
	mem := int64(4096)
	retryRes, err := adapter.RetryJob(ctx, RetryJobRequestObject{
		Id: jobID,
		Params: RetryJobParams{
			IdempotencyKey:       "retry-job-key",
			DryRun:               &dryRun,
			ExpectedDispatchMode: &mode,
		},
		Body: &RetryJobRequest{
			PoolId:   &poolID,
			Priority: &prio,
			ResourcesOverride: &RetryJobResourcesOverride{
				CpuMillis:   &cpu,
				MemoryBytes: &mem,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	gotRetry := requireResponse[RetryJob201JSONResponse](t, retryRes)
	if gotRetry.Body.State != JobStateQueued || gotRetry.Body.RetryOfJobId == nil || *gotRetry.Body.RetryOfJobId != jobID {
		t.Fatalf("retry body=%+v", gotRetry.Body)
	}
	if gotRetry.Headers.ETag == nil || *gotRetry.Headers.ETag != `"rev-1"` {
		t.Fatalf("retry etag=%v", gotRetry.Headers.ETag)
	}
	if stub.lastID != jobID || stub.lastOpts.IdempotencyKey != "retry-job-key" || !stub.lastOpts.DryRun {
		t.Fatalf("retry opts id=%q opts=%+v", stub.lastID, stub.lastOpts)
	}
	if stub.lastOpts.ExpectedDispatchMode == nil || *stub.lastOpts.ExpectedDispatchMode != domain.DispatchLive {
		t.Fatalf("expected dispatch mode=%v", stub.lastOpts.ExpectedDispatchMode)
	}
	if stub.lastRetryOverrides.PoolID == nil || *stub.lastRetryOverrides.PoolID != poolID ||
		stub.lastRetryOverrides.Priority == nil || *stub.lastRetryOverrides.Priority != prio ||
		stub.lastRetryOverrides.ResourcesOverride == nil ||
		stub.lastRetryOverrides.ResourcesOverride.CPUMillis == nil || *stub.lastRetryOverrides.ResourcesOverride.CPUMillis != cpu ||
		stub.lastRetryOverrides.ResourcesOverride.MemoryBytes == nil || *stub.lastRetryOverrides.ResourcesOverride.MemoryBytes != mem {
		t.Fatalf("retry overrides=%+v", stub.lastRetryOverrides)
	}
}

func TestCustomTransportListAndGetRegistrations(t *testing.T) {
	stub := &customStubService{}
	adapter := NewCustomTransport(stub, 20)
	ctx := context.Background()

	status := ListRegistrationsStatusPending
	limit := 15
	cursor := "reg_01ARZ3NDEKTSV4RRFFQ69G5FAA"
	listRes, err := adapter.ListRegistrations(ctx, ListRegistrationsRequestObject{
		Params: ListRegistrationsParams{Status: &status, Cursor: &cursor, Limit: &limit},
	})
	if err != nil {
		t.Fatal(err)
	}
	gotList := requireResponse[ListRegistrations200JSONResponse](t, listRes)
	if len(gotList.Items) != 1 || gotList.NextCursor == nil || *gotList.NextCursor != "reg_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("list response=%+v", gotList)
	}
	if stub.lastRegFilter.Status == nil || *stub.lastRegFilter.Status != domain.RegistrationPending || stub.lastRegLimit != 15 {
		t.Fatalf("captured filter=%+v limit=%d", stub.lastRegFilter, stub.lastRegLimit)
	}

	badLimit := 0
	if _, err := adapter.ListRegistrations(ctx, ListRegistrationsRequestObject{
		Params: ListRegistrationsParams{Limit: &badLimit},
	}); err == nil {
		t.Fatal("limit=0 unexpectedly accepted")
	}

	getRes, err := adapter.GetRegistration(ctx, GetRegistrationRequestObject{Id: "reg_01ARZ3NDEKTSV4RRFFQ69G5FAV"})
	if err != nil {
		t.Fatal(err)
	}
	gotGet := requireResponse[GetRegistration200JSONResponse](t, getRes)
	if gotGet.Body.Id != "reg_01ARZ3NDEKTSV4RRFFQ69G5FAV" || gotGet.Body.Status != RegistrationStatusPending {
		t.Fatalf("get body=%+v", gotGet.Body)
	}
	if gotGet.Headers.ETag == nil || *gotGet.Headers.ETag != `"rev-2"` {
		t.Fatalf("get etag=%v, want \"rev-2\"", gotGet.Headers.ETag)
	}
}
