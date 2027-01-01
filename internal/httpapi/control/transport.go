package control

import controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"

// Transport composes every Plane 1 strict operation transport behind one
// StrictServer implementation. Entity-specific behavior stays in the generated
// CRUD adapters; custom operations stay in CustomTransport.
type Transport struct {
	*ApprovalTransport
	*BudgetTransport
	*CacheStoreTransport
	*EventTriggerTransport
	*ExclusiveLeaseTransport
	*ExecutionProfileTransport
	*JobTransport
	*PoolTransport
	*RuleTransport
	*ScheduleTransport
	*SecretRefTransport
	*SourceTransport
	*SystemTransport
	*TenantQuotaTransport
	*WebhookDestinationTransport
	*BulkJobTransport
	*JobBatchTransport
	*EventTriggerEvalTransport
	*WebhookTestTransport
	*ILBPolicyTransport
	*CustomTransport
}

func NewTransport(svc *controlsvc.Service, defaultLimit int) *Transport {
	return &Transport{
		ApprovalTransport:           NewApprovalTransport(svc, defaultLimit),
		BudgetTransport:             NewBudgetTransport(svc, defaultLimit),
		CacheStoreTransport:         NewCacheStoreTransport(svc, defaultLimit),
		EventTriggerTransport:       NewEventTriggerTransport(svc, defaultLimit),
		ExclusiveLeaseTransport:     NewExclusiveLeaseTransport(svc, defaultLimit),
		ExecutionProfileTransport:   NewExecutionProfileTransport(svc, defaultLimit),
		JobTransport:                NewJobTransport(svc, defaultLimit),
		PoolTransport:               NewPoolTransport(svc, defaultLimit),
		RuleTransport:               NewRuleTransport(svc, defaultLimit),
		ScheduleTransport:           NewScheduleTransport(svc, defaultLimit),
		SecretRefTransport:          NewSecretRefTransport(svc, defaultLimit),
		SourceTransport:             NewSourceTransport(svc, defaultLimit),
		SystemTransport:             NewSystemTransport(svc, defaultLimit),
		TenantQuotaTransport:        NewTenantQuotaTransport(svc, defaultLimit),
		WebhookDestinationTransport: NewWebhookDestinationTransport(svc, defaultLimit),
		BulkJobTransport:            NewBulkJobTransport(svc),
		JobBatchTransport:           NewJobBatchTransport(svc),
		EventTriggerEvalTransport:   NewEventTriggerEvalTransport(svc),
		WebhookTestTransport:        NewWebhookTestTransport(svc),
		ILBPolicyTransport:          NewILBPolicyTransport(svc),
		CustomTransport:             NewCustomTransport(svc, defaultLimit),
	}
}

var _ StrictServerInterface = (*Transport)(nil)
