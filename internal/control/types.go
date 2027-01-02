package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/webhookin"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	authgo "github.com/GroepOnline/chefgroep-auth/packages/auth-go"
)

type (
	SourceIngestPreviewInput  = webhookin.SourceIngestPreviewInput
	SourceIngestPreviewResult = webhookin.SourceIngestPreviewResult
)

// ILBPolicySyncConfig groups periodic ILB policy sync, Pub/Sub reconnect,
// canary watchdog, and in-process autoresearch settings.
type ILBPolicySyncConfig struct {
	// ILBPolicySyncInterval sets the background Valkey ILB policy sync cadence (0 = 5s).
	ILBPolicySyncInterval time.Duration
	// ILBWatchdogInterval sets the background ILB canary SLO watchdog cadence (0 = 5s).
	ILBWatchdogInterval time.Duration
	// ILBPubSubReconnectInitial sets the initial Valkey Pub/Sub reconnect backoff (0 = 250ms).
	ILBPubSubReconnectInitial time.Duration
	// ILBPubSubReconnectMax sets the maximum Valkey Pub/Sub reconnect backoff (0 = 15s).
	ILBPubSubReconnectMax time.Duration
	// ILBAutoresearch configures the leased in-process Go ILB autoresearch worker.
	ILBAutoresearch ILBAutoresearchConfig
}

// Config carries all non-hardcoded Control Plane tunables and defaults.
type Config struct {
	Planes              []string
	SchemaCount         int
	IdemInflightTTL     time.Duration
	IdemDoneTTL         time.Duration
	MutationJournalTTL  time.Duration
	DefaultPageLimit    int
	MaxPageLimit        int
	EventShardCount     int
	DefaultDispatchMode domain.DispatchMode
	DefaultDedupePolicy domain.DedupePolicy
	ApprovalPolicy      ApprovalPolicy
	ILBPolicy           ilb.PolicyConfig
	// PullRequestCancellationBarrierTTL bounds fail-closed cancellation barriers.
	// Zero uses IdemInflightTTL so the barrier cannot outlive the configured
	// mutation inflight contract unless an operator deliberately configures it.
	PullRequestCancellationBarrierTTL time.Duration
	// JobCancellationMaxAttempts bounds revision-CAS retry attempts for job cancellation.
	JobCancellationMaxAttempts int
	// ScheduleBackfillMaxFires caps scheduled fires per BackfillSchedule (0 = default).
	ScheduleBackfillMaxFires int
	// ScheduleBufferedWaitSweepInterval sets RunScheduleTick BUFFER_ONE recovery sweep cadence.
	ScheduleBufferedWaitSweepInterval time.Duration
	// JobDepsSafetySweepInterval sets ReconcileJobDependencies safety sweep cadence.
	JobDepsSafetySweepInterval time.Duration
	// MaxWorkflowSteps caps steps per workflow_template (0 = defaultMaxWorkflowSteps).
	MaxWorkflowSteps int
	// BacklogAgeStep is the wait duration per +1 anti-starvation priority boost (0 = 30s).
	BacklogAgeStep time.Duration
	// BacklogMaxAgeBoost caps the wait-age priority boost (0 = 100).
	BacklogMaxAgeBoost int64
	// BacklogPerTenantLimit caps candidates loaded per tenant per drain pass (0 = 16).
	BacklogPerTenantLimit int
	// BacklogBatchLimit caps total backlog candidates evaluated per pool drain pass (0 = 64).
	BacklogBatchLimit int
	// PreemptionMinRuntimeGrace protects recently started attempts from preemption (0 = 15s).
	PreemptionMinRuntimeGrace time.Duration
	// PreemptionMaxPerJob caps how many times one job may be preempted (0 = 3).
	PreemptionMaxPerJob int64
	ILBPolicySyncConfig
}

func (c Config) validateDurableTunables() error {
	if c.IdemInflightTTL < time.Millisecond || c.IdemDoneTTL < time.Millisecond || c.MutationJournalTTL < time.Millisecond {
		return errors.New("control: Idempotency and mutation journal TTLs must be >= 1ms")
	}
	if c.MutationJournalTTL < c.IdemDoneTTL {
		return errors.New("control: MutationJournalTTL must be >= IdemDoneTTL")
	}
	if c.PullRequestCancellationBarrierTTL != 0 && c.PullRequestCancellationBarrierTTL < time.Millisecond {
		return errors.New("control: PullRequestCancellationBarrierTTL must be zero or >= 1ms")
	}
	if c.JobCancellationMaxAttempts < 1 {
		return errors.New("control: JobCancellationMaxAttempts must be >= 1")
	}
	if c.ScheduleBackfillMaxFires < 0 {
		return errors.New("control: ScheduleBackfillMaxFires must be >= 0")
	}
	if c.ScheduleBufferedWaitSweepInterval < 0 {
		return errors.New("control: ScheduleBufferedWaitSweepInterval must be >= 0")
	}
	if c.JobDepsSafetySweepInterval < 0 {
		return errors.New("control: JobDepsSafetySweepInterval must be >= 0")
	}
	if c.MaxWorkflowSteps < 0 || c.MaxWorkflowSteps > domain.MaxWorkflowSteps {
		return fmt.Errorf("control: MaxWorkflowSteps must be between 0 and %d", domain.MaxWorkflowSteps)
	}
	if err := c.validateILBTunables(); err != nil {
		return err
	}
	return c.validateBacklogPreemptionTunables()
}

func (c Config) validateILBTunables() error {
	if c.ILBPolicySyncInterval < 0 || c.ILBWatchdogInterval < 0 || c.ILBPubSubReconnectInitial < 0 || c.ILBPubSubReconnectMax < 0 {
		return errors.New("control: ILB sync, watchdog, and reconnect intervals must be >= 0")
	}
	return c.ILBAutoresearch.Validate()
}

func (c Config) validateBacklogPreemptionTunables() error {
	if c.BacklogAgeStep < 0 || c.BacklogMaxAgeBoost < 0 || c.BacklogPerTenantLimit < 0 || c.BacklogBatchLimit < 0 || c.PreemptionMinRuntimeGrace < 0 || c.PreemptionMaxPerJob < 0 {
		return errors.New("control: backlog and preemption tunables must be >= 0")
	}
	return nil
}

func (c Config) validate() error {
	if err := domain.ValidatePlanes(c.Planes); err != nil {
		return fmt.Errorf("control: invalid planes: %w", err)
	}
	if c.SchemaCount < 1 {
		return errors.New("control: SchemaCount must be >= 1")
	}
	if err := c.validateDurableTunables(); err != nil {
		return err
	}
	if c.DefaultPageLimit < 1 || c.MaxPageLimit < c.DefaultPageLimit {
		return errors.New("control: DefaultPageLimit >= 1 and MaxPageLimit >= DefaultPageLimit required")
	}
	if !domain.ValidEventShardCount(c.EventShardCount) {
		return fmt.Errorf("control: EventShardCount must be between 1 and %d", domain.EventShardCount)
	}
	if !c.DefaultDispatchMode.Valid() {
		return fmt.Errorf("control: invalid DefaultDispatchMode %q", c.DefaultDispatchMode)
	}
	if !c.DefaultDedupePolicy.Valid() {
		return fmt.Errorf("control: invalid DefaultDedupePolicy %q", c.DefaultDedupePolicy)
	}
	if err := c.ApprovalPolicy.validate(); err != nil {
		return err
	}
	if err := c.ILBPolicy.Validate(); err != nil {
		return fmt.Errorf("control: invalid ILBPolicy: %w", err)
	}
	return nil
}

// JobListFilter constrains GET /v1/control/jobs by indexed job attributes.
type JobListFilter struct {
	State        *domain.JobState
	TenantID     *string
	RepositoryID *int64
	PoolID       *string
}

// RegistrationListFilter constrains GET /v1/control/registrations by status.
type RegistrationListFilter struct {
	Status *domain.RegistrationStatus
}

// ApprovalListFilter constrains GET /v1/control/approvals by status.
type ApprovalListFilter struct {
	Status *domain.ApprovalStatus
}

// AuxStore captures Control Plane persistence operations outside the 5-method
// domain.EntityStore interface; *redisstore.EntityStore implements it directly.
type AuxStore interface {
	LoadRuleOrder(ctx context.Context) (json.RawMessage, int64, error)
	CreateRuleOrder(ctx context.Context, payload json.RawMessage) error
	SaveRuleOrder(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error)

	RecordRuleVersion(ctx context.Context, ruleID string, rev int64, payload json.RawMessage) error
	GetRuleVersion(ctx context.Context, ruleID string, rev int64) (json.RawMessage, error)
	ListRuleVersions(ctx context.Context, ruleID, cursor string, limit int) ([]json.RawMessage, string, error)

	LoadSchema(ctx context.Context, kind domain.EntityKind) (json.RawMessage, int64, error)
	CreateSchema(ctx context.Context, kind domain.EntityKind, payload json.RawMessage) error
	SaveSchema(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error)
	RemoveSchema(ctx context.Context, kind domain.EntityKind, ifMatch int64) error

	CreateSyncProposal(ctx context.Context, p domain.SyncProposal) error
	LoadSyncProposal(ctx context.Context, id string) (domain.SyncProposal, int64, error)
	SaveSyncProposal(ctx context.Context, p domain.SyncProposal, ifMatch int64) (int64, error)

	LoadConfigRevision(ctx context.Context) (int64, string, error)
	InitConfigRevision(ctx context.Context) error
	BumpConfigRevision(ctx context.Context, ifMatch int64, importToken string) (int64, error)

	SyncPoolSystem(ctx context.Context, sys domain.System, entityRev int64) error
	PoolSystemReservedSlots(ctx context.Context, poolID, sysID string) (int64, error)
	SyncBudgetLimit(ctx context.Context, budgetID string, limit, entityRev int64) error
	ReserveBudget(ctx context.Context, budgetID, reservationID string, estimatedUnits, expiresAtMs int64) (reserved, remaining int64, err error)
	ReleaseBudget(ctx context.Context, budgetID, reservationID string) (released bool, err error)
	MarkPoolJobMeta(ctx context.Context, poolID, jobID string) error
	HasPoolJobMeta(ctx context.Context, poolID, jobID string) (bool, error)
	CreateJobAdmission(ctx context.Context, payload json.RawMessage, tenantID, admissionClass string, maxQueued, maxActive int64, superseded []redisstore.JobSupersedeMutation) error
	CreateJobBatchAdmission(ctx context.Context, tenantID string, maxQueued, maxActive int64, entries []redisstore.JobBatchAdmissionEntry) error
	AcquirePullRequestAdmissionBarrier(ctx context.Context, repositoryID, pullNumber int64, holderID string, ttl time.Duration) (int64, error)
	PullRequestAdmissionBarrierActive(ctx context.Context, repositoryID, pullNumber int64) (bool, error)
	ReleasePullRequestAdmissionBarrier(ctx context.Context, repositoryID, pullNumber int64, holderID string) (bool, error)
	ReleasePullRequestAdmissionBarrierWithReport(ctx context.Context, repositoryID, pullNumber int64, holderID string, report json.RawMessage, reportTTL time.Duration) (bool, error)
	LoadPullRequestCancellationReport(ctx context.Context, repositoryID, pullNumber int64, holderID string) (json.RawMessage, bool, error)
	SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, tenantID, oldClass, newClass string) (int64, error)
	RemoveJobAdmission(ctx context.Context, id string, ifMatch int64, tenantID, oldClass string) error
	LoadJobConcurrencyState(ctx context.Context, repositoryID int64, group string) (redisstore.JobConcurrencyState, error)
	PromoteJobConcurrency(ctx context.Context, repositoryID int64, group string) (string, error)
	ReleaseStaleJobConcurrencyHolder(ctx context.Context, repositoryID int64, group, expectedHolderID string) (string, error)
	JobConcurrencyIdentityActivated(ctx context.Context) (bool, error)
	ScanQueuedJobConcurrencyGroups(ctx context.Context, cursor string, limit int) ([]redisstore.JobConcurrencyGroupRef, string, error)
	PruneQueuedJobConcurrencyGroup(ctx context.Context, repositoryID int64, group string) error
	PruneIdleJobConcurrencyGroup(ctx context.Context, repositoryID int64, group, activeHolderID string) error
	ListPullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, cursor string, limit int) ([]string, string, error)
	PrunePullRequestJobIDs(ctx context.Context, repositoryID, pullNumber int64, jobIDs ...string) error
	ListJobDedupeIDs(ctx context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, cursor string, limit int) ([]string, string, error)
	PruneJobDedupeIDs(ctx context.Context, tenantID, impactIdentitySHA256, idempotencyKey string, isImpact bool, jobIDs ...string) error
	ListJobFilterIDs(ctx context.Context, idx redisstore.JobFilterIndex, cursor string, limit int) ([]string, string, error)
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
	LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	LoadEventsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	LoadSourcesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	ListEnabledEventTriggerIDs(ctx context.Context, source domain.EventTriggerSource, tenantID, cursor string, limit int) ([]string, string, error)
	LoadEventTriggersBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneEnabledEventTriggerIDs(ctx context.Context, source domain.EventTriggerSource, tenantID string, triggerIDs ...string) error
	EventTriggerEnabledIndexBackfillCompleted(ctx context.Context) (bool, error)
	PruneJobFilterIDs(ctx context.Context, idx redisstore.JobFilterIndex, jobIDs ...string) error
	RegisterJobDependencies(ctx context.Context, jobID string, upstreamJobIDs []string) error
	PruneWaitingDependentJob(ctx context.Context, jobID string, upstreamJobIDs []string, force bool) (bool, error)
	ScanWaitingDependentJobIDs(ctx context.Context, cursor string, limit int) ([]string, string, error)
	ListDependentJobIDs(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error)
	ListJobDependencyLineage(ctx context.Context, upstreamJobID, cursor string, limit int) ([]string, string, error)
	ListJobDependencyIndexBatch(ctx context.Context, reqs []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error)
	ScanDirtyDependencyUpstreamIDs(ctx context.Context, cursor string, limit int) ([]string, string, error)
	ClearDirtyDependencyUpstreamIDs(ctx context.Context, upstreamJobIDs ...string) error
	EnqueueJobRetry(ctx context.Context, jobID string, nextRetryAt time.Time) error
	RemoveJobRetry(ctx context.Context, jobID string) error
	ListDueJobRetryIDs(ctx context.Context, now time.Time, limit int) ([]string, error)
	LoadJobMatrixGroupState(ctx context.Context, groupID string) (redisstore.JobMatrixGroupState, error)
	ScanActiveJobMatrixGroups(ctx context.Context, cursor string, limit int) ([]string, string, error)
	ReconcileJobMatrixGroupSlots(ctx context.Context, groupID string, terminalIDs []string, pruneGroup bool) ([]string, error)
	LoadTenantJobCounts(ctx context.Context, tenantID string) (queued, active int64, err error)
	SyncRegistrationStatusIndex(ctx context.Context, id string, status domain.RegistrationStatus) error
	ListRegistrationStatusIDs(ctx context.Context, status domain.RegistrationStatus, cursor string, limit int) ([]string, string, error)
	LoadRegistrationsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneRegistrationStatusIDs(ctx context.Context, status domain.RegistrationStatus, registrationIDs ...string) error
	BackfillRegistrationStatusIndexes(ctx context.Context, scanLimit int) (redisstore.RegistrationStatusIndexMigrationReport, error)
	LookupConsumedApprovalID(ctx context.Context, token string) (string, bool, error)
	ListActiveApprovalIDs(ctx context.Context, action domain.ApprovalAction, resourceID, cursor string, limit int) ([]string, string, error)
	LoadApprovalsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneActiveApprovalIDs(ctx context.Context, action domain.ApprovalAction, resourceID string, approvalIDs ...string) error
	BackfillApprovalSecondaryIndexes(ctx context.Context, scanLimit int) (redisstore.ApprovalSecondaryIndexMigrationReport, error)
	SyncApprovalStatusIndex(ctx context.Context, id string, status domain.ApprovalStatus) error
	RemoveApprovalStatusIndex(ctx context.Context, id string) error
	ListApprovalStatusIDs(ctx context.Context, status domain.ApprovalStatus, cursor string, limit int) ([]string, string, error)
	PruneApprovalStatusIDs(ctx context.Context, status domain.ApprovalStatus, approvalIDs ...string) error
	BackfillApprovalStatusIndexes(ctx context.Context, scanLimit int) (redisstore.ApprovalStatusIndexMigrationReport, error)
	SyncSystemPoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error
	SyncSystemDrainingIndex(ctx context.Context, id string, status domain.SystemStatus, drainDeadlineAt *time.Time) error
	ListSystemPoolIDs(ctx context.Context, poolID, cursor string, limit int) ([]string, string, error)
	LoadSystemsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	LoadPoolSystemsTelemetryBatch(ctx context.Context, poolID string, systemIDs []string, nowMs int64) ([]redisstore.PoolSystemTelemetry, error)
	RecordPoolSystemAssignment(ctx context.Context, poolID, sysID, attemptID string, handoffMode domain.HandoffMode, gammaMicro, peakGammaMicro, nowMs int64) error
	PruneSystemPoolIDs(ctx context.Context, poolID string, systemIDs ...string) error
	SyncRulePoolIndex(ctx context.Context, id, prevPoolID, nextPoolID string) error
	ListRulePoolIDs(ctx context.Context, poolID, cursor string, limit int) ([]string, string, error)
	LoadRulesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneRulePoolIDs(ctx context.Context, poolID string, ruleIDs ...string) error
	SyncTenantQuotaTenantIndex(ctx context.Context, id, prevTenantID, nextTenantID string) error
	ListTenantQuotaIDs(ctx context.Context, tenantID, cursor string, limit int) ([]string, string, error)
	LoadTenantQuotasBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	PruneTenantQuotaIDs(ctx context.Context, tenantID string, quotaIDs ...string) error
	SyncScheduleDueIndex(ctx context.Context, id string, dueAt *time.Time, paused bool) error
	ListDueScheduleIDs(ctx context.Context, now time.Time, limit int) ([]string, error)
	LoadSchedulesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error)
	ParkScheduleBufferedWait(ctx context.Context, scheduleID, jobID string) error
	ClearScheduleBufferedWait(ctx context.Context, scheduleID string) error
	WakeSchedulesForJob(ctx context.Context, jobID string) (int, error)
	ScanBufferedWaitScheduleIDs(ctx context.Context, cursor string, limit int) ([]string, string, error)
	EnqueuePoolBacklog(ctx context.Context, poolID, jobID, tenantID string, priority int64, frontOfTier bool) (bool, error)
	RemovePoolBacklog(ctx context.Context, poolID, jobID, tenantID string) (bool, error)
	ListPoolBacklogCandidates(ctx context.Context, poolID string, perTenantLimit, totalLimit int) ([]redisstore.PoolBacklogEntry, error)
	ClearActiveBacklogPoolIfEmpty(ctx context.Context, poolID string) error
	SignalPoolCapacityWake(ctx context.Context, poolID string) error
	PopPoolCapacityWakes(ctx context.Context, limit int) ([]string, error)
	ListActiveBacklogPools(ctx context.Context, limit int) ([]string, error)
	RecordAttemptPreemption(ctx context.Context, poolID, attemptID string, rec redisstore.PreemptionRecord) (bool, error)
	LoadAttemptPreemption(ctx context.Context, poolID, attemptID string) (redisstore.PreemptionRecord, bool, error)
	ClearAttemptPreemption(ctx context.Context, poolID, attemptID string) error
	CompleteAttemptPreemption(ctx context.Context, poolID, attemptID, jobID string, nextGen, preemptCount int64) error
	LoadJobBacklogState(ctx context.Context, poolID, jobID string) (redisstore.JobBacklogState, error)
	LoadPreemptionStateBatch(ctx context.Context, poolID string, jobIDs, attemptIDs []string) (redisstore.PreemptionStateBatch, error)
	ListActiveAttempts(ctx context.Context, cursor string, limit int) ([]json.RawMessage, string, error)

	LoadILBPolicyState(ctx context.Context) (json.RawMessage, int64, error)
	CreateILBPolicyState(ctx context.Context, payload json.RawMessage) error
	SaveILBPolicyState(ctx context.Context, payload json.RawMessage, ifMatch int64) (int64, error)
	IncrILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) error
	LoadILBCounters(ctx context.Context, digest string, epoch int64) (map[string]int64, error)
	PublishILBPolicyUpdate(ctx context.Context, payload string) error
	SubscribeILBPolicyUpdates(ctx context.Context) (<-chan string, func() error, error)
}

// IdempotencyStore captures the 2-phase Idempotency-Key persistence operations;
// *redisstore.IdempotencyStore implements it directly.
type IdempotencyStore interface {
	Begin(ctx context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (redisstore.IdempotencyRecord, error)
	Commit(ctx context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error
	Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error
}

// PricingSource proposes pricing/limit updates on SyncPricing.
type PricingSource interface {
	Propose(ctx context.Context, policy *domain.PlatformPolicy, now time.Time) (domain.SyncProposal, error)
}

// SystemProber executes a non-destructive connectivity probe on TestSystem.
type SystemProber interface {
	Probe(ctx context.Context, sys domain.System) error
}

// WebhookProbeResult captures the synchronous outcome of a webhook.ping probe.
type WebhookProbeResult struct {
	DeliveryID      string `json:"delivery_id"`
	EventType       string `json:"event_type"`
	OK              bool   `json:"ok"`
	StatusCode      int    `json:"status_code"`
	LatencyMS       int64  `json:"latency_ms"`
	Retryable       bool   `json:"retryable"`
	Error           string `json:"error,omitempty"`
	ResponseSnippet string `json:"response_snippet,omitempty"`
}

// WebhookProber executes one synchronous non-DLQ webhook.ping delivery attempt
// for TestWebhookDestination.
type WebhookProber interface {
	ProbeWebhook(ctx context.Context, sub domain.WebhookDestination, deliveryID string, payload []byte) (WebhookProbeResult, error)
}

// AttemptOfferStore is the runtime pool-slot write boundary used by live
// dispatch. *redisstore.Store implements it; tests can substitute a fake.
type AttemptOfferStore interface {
	OfferAttempt(ctx context.Context, in redisstore.OfferAttemptInput, pin redisstore.Pin) (redisstore.OfferedAttempt, error)
	EnqueueBudgetAction(ctx context.Context, poolID, attemptID string, dueAtMs int64, pin redisstore.Pin) error
	RequestAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error)
	ActivateAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error)
	HasPoolRuntimeState(ctx context.Context, poolID string) (bool, error)
}

// FeatureFlagEvaluator evaluates boolean rollout flags locally and fails open.
type FeatureFlagEvaluator interface {
	EvaluateBoolFlag(flagKey, distinctID string, defaultValue bool) bool
}

// Dependencies bundles all ports and adapters required by Service.
type Dependencies struct {
	Entities           domain.EntityStore
	Aux                AuxStore
	Leases             domain.ExclusiveLeasePort
	Outbox             domain.EventOutbox
	Idempotency        IdempotencyStore
	Validator          domain.SchemaValidator
	Clock              domain.Clock
	IDs                *domain.ULIDGenerator
	Pricing            PricingSource
	Prober             SystemProber
	WebhookProber      WebhookProber
	SecretResolver     webhook.SecretResolver
	Attempts           AttemptOfferStore
	AttemptPin         redisstore.Pin
	Push               redisstore.PushPublisher
	FeatureFlags       FeatureFlagEvaluator
	ILBReplayExporter  ILBReplayExporter
	ILBPolicyOptimizer ILBPolicyOptimizer
}

func (d Dependencies) validate() error {
	switch {
	case d.Entities == nil:
		return errors.New("control: nil Entities store")
	case d.Aux == nil:
		return errors.New("control: nil Aux store")
	case d.Leases == nil:
		return errors.New("control: nil ExclusiveLeasePort")
	case d.Outbox == nil:
		return errors.New("control: nil EventOutbox")
	case d.Idempotency == nil:
		return errors.New("control: nil IdempotencyStore")
	case d.Validator == nil:
		return errors.New("control: nil SchemaValidator")
	case d.Clock == nil:
		return errors.New("control: nil Clock")
	case d.IDs == nil:
		return errors.New("control: nil ULIDGenerator")
	default:
		return nil
	}
}

// Precondition holds RFC 9110 conditional request headers.
type Precondition struct {
	IfMatch     *string
	IfNoneMatch *string
}

// MutateOptions carries cross-cutting request controls for mutating endpoints.
type MutateOptions struct {
	Precondition   Precondition
	IdempotencyKey string
	TenantID       string
	// Reviewer is the verified principal subject. It is populated by the
	// authenticated transport and is never trusted from the request body.
	Reviewer string
	// Actor is the verified RFC 8693 delegated actor chain, when present.
	Actor *authgo.ActorClaim
	// Scopes are the verified principal scopes used for privileged decisions.
	Scopes []string
	DryRun bool
	// ExpectedDispatchMode is optional client-supplied rollout consistency
	// evidence checked against the same active-policy snapshot used by admission.
	ExpectedDispatchMode *domain.DispatchMode
	// retryOverrideFields carries the sorted override field names that changed
	// relative to the source job on RetryJob so job.queued audit metadata records them.
	retryOverrideFields []string
}

// ListPage is a cursor-paginated response slice.
type ListPage[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// AcceptedResult represents the canonical OpenAPI Accepted schema.
type AcceptedResult struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

// IdentityInfo represents the canonical OpenAPI Identity schema.
type IdentityInfo struct {
	Subject string   `json:"subject"`
	Scopes  []string `json:"scopes"`
}

// CapabilitiesInfo represents the canonical OpenAPI Capabilities schema.
type CapabilitiesInfo struct {
	SchemaCount int      `json:"schema_count"`
	Planes      []string `json:"planes"`
}

// RuleOrder represents the canonical OpenAPI RuleOrder schema.
type RuleOrder struct {
	RuleIDs []string `json:"rule_ids"`
}

// ConfigBundle represents the canonical OpenAPI ConfigBundle schema.
type ConfigBundle struct {
	Resources []json.RawMessage `json:"resources"`
}

// SchemaResult captures PutSchema output including create vs update status.
type SchemaResult struct {
	Document json.RawMessage
	Revision int64
	Created  bool
}
