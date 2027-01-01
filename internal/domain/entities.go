package domain

import "time"

// Envelope carries the five fields every schema-bound entity shares. Timestamps
// are RFC 3339 UTC ("Z" suffix), revision renders as ETag "rev-<n>".
type Envelope struct {
	ID            string        `json:"id"`
	SchemaVersion SchemaVersion `json:"schema_version"`
	Revision      int64         `json:"revision"`
	CreatedAt     time.Time     `json:"created_at"`
	UpdatedAt     time.Time     `json:"updated_at"`
}

// Resources is the shared cpu_millis/memory_bytes[/disk_bytes] shape used by
// System, Registration, ExecutionProfile and Job.
type Resources struct {
	CPUMillis   int64  `json:"cpu_millis"`
	MemoryBytes int64  `json:"memory_bytes"`
	DiskBytes   *int64 `json:"disk_bytes,omitempty"`
}

// LimitSyncProposal mirrors the inline sync_proposal object inside a
// PlatformPolicy limit entry.
type LimitSyncProposal struct {
	CurrentLimit  int64     `json:"current_limit"`
	ProposedLimit int64     `json:"proposed_limit"`
	Source        string    `json:"source"`
	ObservedAt    time.Time `json:"observed_at"`
}

// Limit is one governed limit entry of a PlatformPolicy.
type Limit struct {
	Name         string             `json:"name"`
	Value        int64              `json:"value"`
	Unit         string             `json:"unit"`
	SyncProposal *LimitSyncProposal `json:"sync_proposal,omitempty"`
}

// PlatformPolicy carries every Class-C tunable (pol_).
type PlatformPolicy struct {
	Envelope
	HeartbeatIntervalMs     int64        `json:"heartbeat_interval_ms"`
	AcceptTTLMs             int64        `json:"accept_ttl_ms"`
	RunningLeaseTTLMs       int64        `json:"running_lease_ttl_ms"`
	ReaperIntervalMs        int64        `json:"reaper_interval_ms"`
	FailoverBudgetMs        int64        `json:"failover_budget_ms"`
	SelfFenceMarginMs       int64        `json:"self_fence_margin_ms"`
	OfflineLogBufferBytes   int64        `json:"offline_log_buffer_bytes"`
	NodeJWTMaxTTLSec        int64        `json:"node_jwt_max_ttl_sec"`
	RunnerImageMaxAgeDays   int64        `json:"runner_image_max_age_days"`
	Limits                  []Limit      `json:"limits"`
	ControlEndpoints        []string     `json:"control_endpoints"`
	DispatchMode            DispatchMode `json:"dispatch_mode"`
	DedupePolicy            DedupePolicy `json:"dedupe_policy"`
	MaxBurstStartsPerMinute int64        `json:"max_burst_starts_per_minute"`
	BurstHoldSec            int64        `json:"burst_hold_sec"`
	BurstCooldownSec        int64        `json:"burst_cooldown_sec"`
}

// AdapterType describes a runner adapter and its config schema (adt_).
type AdapterType struct {
	Envelope
	Name         AdapterName    `json:"name"`
	ConfigSchema map[string]any `json:"config_schema"`
}

// PoolTier assigns a placement strategy to one pool tier.
type PoolTier struct {
	Tier      int64     `json:"tier"`
	Placement Placement `json:"placement"`
}

// Pool groups systems into tiered capacity (polp_).
type Pool struct {
	Envelope
	Name         string     `json:"name"`
	Tiers        []PoolTier `json:"tiers"`
	CacheStoreID *string    `json:"cache_store_id,omitempty"`
}

// ToolchainCapability is a declarative, probed language toolchain present on
// one System. Version is the exact semantic version while ProbeOutput is the
// exact first-line version readback observed when the system was admitted.
type ToolchainCapability struct {
	Toolchain       string                    `json:"toolchain"`
	Version         string                    `json:"version"`
	ProbeOutput     string                    `json:"probe_output"`
	ProbedAt        time.Time                 `json:"probed_at"`
	ComponentProbes []ToolchainComponentProbe `json:"component_probes,omitempty"`
}

// ToolchainComponentProbe is exact version-probe readback evidence for one
// optional toolchain component. Components are environment capabilities only;
// Smart never installs or emulates them.
type ToolchainComponentProbe struct {
	Component   string `json:"component"`
	ProbeOutput string `json:"probe_output"`
}

// ImpactToolchainRequirement is the exact portable setup-action input a
// workflow job requires from its execution environment. It never asks Smart
// to emulate or install the setup action; it only binds a declarative system
// capability.
type ImpactToolchainRequirement struct {
	Toolchain   string   `json:"toolchain"`
	VersionSpec string   `json:"version_spec"`
	Action      string   `json:"action"`
	Components  []string `json:"components,omitempty"`
}

// ImpactSecondaryCheckout is one exact supplementary repository tree that a
// portable workflow materializes at a checkout-relative path before the first
// run step. RepositoryID binds the admission-time GitHub repository identity;
// HeadSHA and TreeSHA bind the immutable content. Smart materializes the tree
// itself and never executes actions/checkout.
type ImpactSecondaryCheckout struct {
	Repository   string `json:"repository"`
	RepositoryID int64  `json:"repository_id"`
	HeadSHA      string `json:"head_sha"`
	TreeSHA      string `json:"tree_sha"`
	Path         string `json:"path"`
	FetchDepth   int64  `json:"fetch_depth"`
}

// ToolchainBinding is the exact System capability selected for one toolchain
// requirement. ProbeOutput and ProbedAt are admission evidence; runtime
// execution repeats the probe and compares the exact readback before start.
type ToolchainBinding struct {
	Toolchain       string                    `json:"toolchain"`
	VersionSpec     string                    `json:"version_spec"`
	Version         string                    `json:"version"`
	ProbeOutput     string                    `json:"probe_output"`
	ProbedAt        time.Time                 `json:"probed_at"`
	ComponentProbes []ToolchainComponentProbe `json:"component_probes,omitempty"`
}

// System is a registered execution system (sys_). Status "online" is canonical.
type System struct {
	Envelope
	AdapterTypeID           string                `json:"adapter_type_id"`
	PoolID                  string                `json:"pool_id"`
	Tier                    int64                 `json:"tier"`
	Resources               Resources             `json:"resources"`
	SupportedIsolation      []string              `json:"supported_isolation"`
	HandoffModes            []HandoffMode         `json:"handoff_modes"`
	Capabilities            []string              `json:"capabilities"`
	ToolchainCapabilities   []ToolchainCapability `json:"toolchain_capabilities,omitempty"`
	Labels                  []string              `json:"labels"`
	TrustPolicy             string                `json:"trust_policy"`
	RateCardRef             *string               `json:"rate_card_ref,omitempty"`
	BudgetRef               *string               `json:"budget_ref,omitempty"`
	MaxConcurrency          int64                 `json:"max_concurrency"`
	SecretRef               *string               `json:"secret_ref,omitempty"`
	Status                  SystemStatus          `json:"status"`
	LeaseTTLOverrideMs      *int64                `json:"lease_ttl_override_ms,omitempty"`
	MaxBurstStartsPerMinute *int64                `json:"max_burst_starts_per_minute,omitempty"`
	BurstHoldSec            *int64                `json:"burst_hold_sec,omitempty"`
	BurstCooldownSec        *int64                `json:"burst_cooldown_sec,omitempty"`
	MaintenanceReason       *string               `json:"maintenance_reason,omitempty"`
	DrainDeadlineAt         *time.Time            `json:"drain_deadline_at,omitempty"`
	DrainForce              *bool                 `json:"drain_force,omitempty"`
}

// Registration is a pending system enrolment (reg_).
type Registration struct {
	Envelope
	Status           RegistrationStatus `json:"status"`
	Resources        Resources          `json:"resources"`
	Capabilities     []string           `json:"capabilities"`
	SystemID         *string            `json:"system_id,omitempty"`
	EnrollingSubject string             `json:"enrolling_subject,omitempty"`
}

// ExecutionProfile declares how a job wants to run (prf_).
type ExecutionProfile struct {
	Envelope
	PreferredIsolationOrder []string                  `json:"preferred_isolation_order"`
	SpecsByIsolation        map[string]map[string]any `json:"specs_by_isolation"`
	DefaultResources        Resources                 `json:"default_resources"`
	TimeoutSec              int64                     `json:"timeout_sec"`
	CachePolicy             string                    `json:"cache_policy"`
	CacheStoreID            *string                   `json:"cache_store_id,omitempty"`
	AllowedSecretRefs       []string                  `json:"allowed_secret_refs"`
	RetryPolicy             *RetryPolicy              `json:"retry_policy,omitempty"`
}

// NamespacePolicy separates trusted from untrusted cache namespaces.
type NamespacePolicy struct {
	Trusted   string `json:"trusted"`
	Untrusted string `json:"untrusted"`
}

// CacheStore describes an object cache endpoint (csh_).
type CacheStore struct {
	Envelope
	Endpoint        string          `json:"endpoint"`
	Bucket          string          `json:"bucket"`
	SecretRef       string          `json:"secret_ref"`
	PresignTTLSec   int64           `json:"presign_ttl_sec"`
	PartSizeBytes   int64           `json:"part_size_bytes"`
	NamespacePolicy NamespacePolicy `json:"namespace_policy"`
}

// SecretRef points at an externally managed secret (sec_); never at material.
type SecretRef struct {
	Envelope
	Provider        SecretProvider `json:"provider"`
	ExternalURI     string         `json:"external_uri"`
	RotationVersion int64          `json:"rotation_version"`
	AllowedBindings []string       `json:"allowed_bindings"`
}

// Source is a trusted job producer (src_).
type Source struct {
	Envelope
	TrustTier       string            `json:"trust_tier"`
	SecretRef       string            `json:"secret_ref"`
	CronPriorityCap int64             `json:"cron_priority_cap"`
	LabelMapping    map[string]string `json:"label_mapping"`
}

// Rule binds matching jobs to a pool/profile with scoring weights (rul_).
type Rule struct {
	Envelope
	When             map[string]any     `json:"when"`
	Then             map[string]any     `json:"then"`
	PoolID           string             `json:"pool_id"`
	ApplyProfile     string             `json:"apply_profile"`
	AllowedIsolation []string           `json:"allowed_isolation"`
	Weights          map[string]float64 `json:"weights"`
	PsiThresholds    map[string]float64 `json:"psi_thresholds"`
	TierHysteresis   float64            `json:"tier_hysteresis"`
	Preemption       bool               `json:"preemption"`
	BurstBudgetRef   *string            `json:"burst_budget_ref"` // required, nullable
}

// MaxJobDependencies bounds the number of upstream job dependencies per job.
const MaxJobDependencies = 32

// MaxJobDependencyArtifactInputs bounds the number of artifact input bindings
// declared on a single upstream job dependency edge.
const MaxJobDependencyArtifactInputs = 32

// ArtifactInput declares one upstream artifact path or glob to stage into the
// downstream workspace before workload launch.
type ArtifactInput struct {
	Path     string `json:"path"`
	Dest     string `json:"dest,omitempty"`
	Required bool   `json:"required,omitempty"`
}

// Job is a unit of ephemeral work or a control-plane DAG node (job_).
type Job struct {
	Envelope
	Kind              JobKind         `json:"kind,omitempty"`
	TenantID          string          `json:"tenant_id"`
	PoolID            string          `json:"pool_id,omitempty"`
	SourceID          string          `json:"source_id,omitempty"`
	ProfileID         string          `json:"profile_id,omitempty"`
	Priority          int64           `json:"priority"`
	TrustTier         string          `json:"trust_tier"`
	HandoffMode       HandoffMode     `json:"handoff_mode,omitempty"`
	EstimatedUnits    int64           `json:"estimated_units,omitempty"`
	ResourcesOverride *Resources      `json:"resources_override,omitempty"`
	IdempotencyKey    string          `json:"idempotency_key"`
	BudgetID          *string         `json:"budget_id,omitempty"`
	State             JobState        `json:"state"`
	RetryPolicy       *RetryPolicy    `json:"retry_policy,omitempty"`
	AttemptCount      int64           `json:"attempt_count,omitempty"`
	NextRetryAt       *time.Time      `json:"next_retry_at,omitempty"`
	RetryOfJobID      *string         `json:"retry_of_job_id,omitempty"`
	LatestAttemptID   *string         `json:"latest_attempt_id,omitempty"`
	DependsOn         []JobDependency `json:"depends_on,omitempty"`
	MatrixGroupID     *string         `json:"matrix_group_id,omitempty"`
	FailFast          *bool           `json:"fail_fast,omitempty"`
	MaxParallel       *int64          `json:"max_parallel,omitempty"`
	Impact            *JobImpact      `json:"impact,omitempty"`
	TriggerContext    *TriggerContext `json:"trigger_context,omitempty"`
}

// ImpactDependency is one pinned input in a workload dependency closure.
type ImpactDependency struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
}

// ImpactWorkflowCapabilities is the lane-independent static capability input
// reported for a workflow job. It is evidence for admission policy, not
// permission to execute.
type ImpactWorkflowCapabilities struct {
	WritePermissions            []string `json:"write_permissions"`
	PermissionResolution        string   `json:"permission_resolution"`
	PermissionScopeUnknown      bool     `json:"permission_scope_unknown"`
	Environment                 bool     `json:"environment"`
	SecretReferences            []string `json:"secret_references"`
	SecretsInherit              bool     `json:"secrets_inherit"`
	DeployOrHostControlLanguage bool     `json:"deploy_or_host_control_language"`
	SudoOrDockerLanguage        bool     `json:"sudo_or_docker_language"`
	ActionsArtifactDependency   bool     `json:"actions_artifact_dependency"`
	ActionsArtifactStepCount    int64    `json:"actions_artifact_step_count"`
	ProvenanceAttestation       bool     `json:"provenance_attestation"`
}

// ImpactWorkflowSelector is the exact static runs-on evidence for the original
// workflow lane. It is audit evidence, not permission or a Smart scheduling lane.
type ImpactWorkflowSelector struct {
	Group  *string  `json:"group"`
	Labels []string `json:"labels"`
}

// ImpactWorkflowConcurrency is the evaluated workflow concurrency evidence for
// one concrete source event. Group is the exact printable-ASCII concurrency key
// text; matching semantics are case-insensitive, but admission evidence keeps
// the original evaluated casing.
type ImpactWorkflowConcurrency struct {
	Group            string `json:"group"`
	CancelInProgress bool   `json:"cancel_in_progress"`
}

// ImpactSourceEvent is the exact direct-source workflow manifest for a local
// private/internal admission. Repo, head SHA and tree SHA remain on JobImpact;
// this nested object carries the source-event and workflow classification
// inputs that are not part of legacy workflow_job compatibility admissions.
type ImpactSourceEvent struct {
	EventType                   string                      `json:"event_type"`
	Ref                         string                      `json:"ref"`
	PullNumber                  int                         `json:"pull_number,omitempty"`
	WorkflowPath                string                      `json:"workflow_path"`
	WorkflowJobID               string                      `json:"workflow_job_id"`
	WorkflowBlobSHA             string                      `json:"workflow_blob_sha"`
	TriggerEvents               []string                    `json:"trigger_events"`
	ExecutionSemantics          string                      `json:"execution_semantics"`
	SelectorState               string                      `json:"selector_state"`
	Selectors                   []ImpactWorkflowSelector    `json:"selectors"`
	TargetUntrustedEphemeral    bool                        `json:"target_untrusted_ephemeral"`
	Capabilities                *ImpactWorkflowCapabilities `json:"capabilities"`
	Concurrency                 *ImpactWorkflowConcurrency  `json:"concurrency,omitempty"`
	FindingCodes                []string                    `json:"finding_codes"`
	ClassificationMode          string                      `json:"classification_mode"`
	ClassificationSchemaVersion int64                       `json:"classification_schema_version"`
	ClassificationObservedAt    time.Time                   `json:"classification_observed_at"`
}

// JobImpact carries the verifiable workload identity inputs used for CI
// impact selection and queued-work reuse. It is optional for legacy jobs.
type JobImpact struct {
	WorkloadID            string                       `json:"workload_id"`
	WorkloadVersion       string                       `json:"workload_version"`
	Repo                  string                       `json:"repo"`
	RepositoryID          int64                        `json:"repository_id,omitempty"`
	HeadSHA               string                       `json:"head_sha"`
	CurrentHeadSHA        string                       `json:"current_head_sha,omitempty"`
	FreshnessRef          string                       `json:"freshness_ref,omitempty"`
	TreeSHA               string                       `json:"tree_sha"`
	Command               string                       `json:"command"`
	LockfileDigest        string                       `json:"lockfile_digest"`
	Platform              string                       `json:"platform"`
	PolicyDigest          string                       `json:"policy_digest"`
	ScanFreshnessSec      int64                        `json:"scan_freshness_sec"`
	ExecutionTimeoutSec   *int64                       `json:"execution_timeout_sec,omitempty"`
	CheckoutFetchDepth    *int64                       `json:"checkout_fetch_depth,omitempty"`
	SecondaryCheckouts    []ImpactSecondaryCheckout    `json:"secondary_checkouts,omitempty"`
	ToolchainRequirements []ImpactToolchainRequirement `json:"toolchain_requirements,omitempty"`
	ScannedAt             time.Time                    `json:"scanned_at"`
	DependencyClosure     []ImpactDependency           `json:"dependency_closure"`
	UnknownChanges        bool                         `json:"unknown_changes"`
	ArtifactPaths         []string                     `json:"artifact_paths,omitempty"`
	ArtifactFailurePolicy ArtifactFailurePolicy        `json:"artifact_failure_policy,omitempty"`
	SourceEvent           *ImpactSourceEvent           `json:"source_event,omitempty"`
}

// Attempt is one dispatch try of a Job on a System (att_).
type Attempt struct {
	Envelope
	JobID              string                 `json:"job_id"`
	SystemID           string                 `json:"system_id"`
	FenceToken         int64                  `json:"fence_token"`
	LeaseExpiresAtMs   int64                  `json:"lease_expires_at_ms"`
	HandoffMode        HandoffMode            `json:"handoff_mode"`
	IsolationClass     string                 `json:"isolation_class"`
	EstimatedUnits     int64                  `json:"estimated_units"`
	MeasuredUsage      *int64                 `json:"measured_usage,omitempty"`
	MeasuredDurationMS *int64                 `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool                  `json:"log_complete,omitempty"`
	ExecutorDigest     *string                `json:"executor_digest,omitempty"`
	CacheTelemetry     *AttemptCacheTelemetry `json:"cache_telemetry,omitempty"`
	State              AttemptState           `json:"state"`
	OutcomeClass       *OutcomeClass          `json:"outcome_class,omitempty"`
	Traceparent        string                 `json:"traceparent,omitempty"`
	Tracestate         string                 `json:"tracestate,omitempty"`
}

// TraceCandidate records one scored candidate in a DecisionTrace.
type TraceCandidate struct {
	SystemID         string           `json:"system_id"`
	ScoreMicro       int64            `json:"score_micro"`
	Subscores        map[string]int64 `json:"subscores"`
	RejectionReasons []string         `json:"rejection_reasons"`
}

// DecisionTrace is the deterministic dispatch audit record (trc_).
type DecisionTrace struct {
	Envelope
	JobID          string           `json:"job_id"`
	FromSystemID   *string          `json:"from_system_id"` // required, nullable
	ToSystemID     *string          `json:"to_system_id"`   // required, nullable
	Candidates     []TraceCandidate `json:"candidates"`
	TierEscalation bool             `json:"tier_escalation"`
	PolicyRole     string           `json:"policy_role,omitempty"`
	PolicyDigest   string           `json:"policy_digest,omitempty"`
	Impact         *TraceImpact     `json:"impact,omitempty"`
	Traceparent    string           `json:"traceparent,omitempty"`
	Tracestate     string           `json:"tracestate,omitempty"`
	Scheduling     *TraceScheduling `json:"scheduling,omitempty"`
}

// TraceImpact records why impact-based execution selected a full run or
// reused/superseded queued work. Inputs are copied so later Job mutation cannot
// rewrite the audit explanation.
type TraceImpact struct {
	IdentitySHA256   string              `json:"identity_sha256"`
	Inputs           JobImpact           `json:"inputs"`
	ScanFresh        bool                `json:"scan_fresh"`
	ReuseDecision    ImpactReuseDecision `json:"reuse_decision"`
	ReusedJobID      *string             `json:"reused_job_id"`
	SupersededJobIDs []string            `json:"superseded_job_ids"`
	Reason           string              `json:"reason"`
}

// Budget is a spend envelope (bud_).
type Budget struct {
	Envelope
	Unit     Unit         `json:"unit"`
	Window   BudgetWindow `json:"window"`
	Limit    int64        `json:"limit"`
	Reserved int64        `json:"reserved"`
	Spent    int64        `json:"spent"`
}

// RateCard prices one unit of a system or adapter (prc_).
type RateCard struct {
	Envelope
	Unit           Unit           `json:"unit"`
	UnitMultiplier float64        `json:"unit_multiplier"`
	FreeAllowance  int64          `json:"free_allowance"`
	Source         RateCardSource `json:"source"`
	EffectiveAt    time.Time      `json:"effective_at"`
}

// TenantQuota bounds one tenant's footprint (qta_).
type TenantQuota struct {
	Envelope
	TenantID            string  `json:"tenant_id"`
	MaxConcurrentJobs   int64   `json:"max_concurrent_jobs"`
	MaxQueuedJobs       int64   `json:"max_queued_jobs"`
	MaxBurstSpendUSD24h float64 `json:"max_burst_spend_usd_24h"`
	MaxAPIRPS           int64   `json:"max_api_rps"`
	MaxActiveWSStreams  int64   `json:"max_active_ws_streams"`
}

// ApprovalConsumption records the single mutation saga that spent an
// approved Approval. The token is deterministic for that mutation so crash
// recovery can finish without authorizing a different mutation.
type ApprovalConsumption struct {
	Token      string    `json:"token"`
	ConsumedAt time.Time `json:"consumed_at"`
}

// Approval is a guarded human decision (apr_).
type Approval struct {
	Envelope
	Action      ApprovalAction       `json:"action"`
	ResourceID  string               `json:"resource_id"`
	Status      ApprovalStatus       `json:"status"`
	Reviewer    *string              `json:"reviewer,omitempty"`
	Consumption *ApprovalConsumption `json:"consumption,omitempty"`
}

// ExclusiveLease serializes deploy:<env>:<service> or worker:<component>:<duty> mutations (exl_).
type ExclusiveLease struct {
	Envelope
	Key        string    `json:"key"`
	HolderID   string    `json:"holder_id"`
	FenceToken int64     `json:"fence_token"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// Event is a shard-routed outbox record (evt_).
type Event struct {
	Envelope
	Type         string          `json:"type"`
	Provenance   EventProvenance `json:"provenance,omitempty"`
	Shard        int64           `json:"shard"`
	FromSystemID *string         `json:"from_system_id"` // required, nullable
	ToSystemID   *string         `json:"to_system_id"`   // required, nullable
	Data         map[string]any  `json:"data"`
}
