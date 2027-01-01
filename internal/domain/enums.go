package domain

import "slices"

// DispatchMode selects the rollout mode of the orchestrator.
type DispatchMode string

const (
	DispatchShadow DispatchMode = "shadow"
	DispatchCanary DispatchMode = "canary"
	DispatchLive   DispatchMode = "live"
)

func (v DispatchMode) Valid() bool {
	return slices.Contains([]DispatchMode{DispatchShadow, DispatchCanary, DispatchLive}, v)
}

// DedupePolicy controls how a duplicate job idempotency key is handled.
type DedupePolicy string

const (
	DedupeNone           DedupePolicy = "none"
	DedupeSupersedeQueue DedupePolicy = "supersede_queued"
	DedupeDropIfQueued   DedupePolicy = "drop_if_queued"
)

func (v DedupePolicy) Valid() bool {
	return slices.Contains([]DedupePolicy{DedupeNone, DedupeSupersedeQueue, DedupeDropIfQueued}, v)
}

// ImpactReuseDecision records how impact-aware queued-work reuse was applied.
type ImpactReuseDecision string

const (
	ImpactReuseNone       ImpactReuseDecision = "none"
	ImpactReuseDropQueued ImpactReuseDecision = "drop_if_queued"
	ImpactReuseSupersede  ImpactReuseDecision = "supersede_queued"
)

func (v ImpactReuseDecision) Valid() bool {
	return slices.Contains([]ImpactReuseDecision{ImpactReuseNone, ImpactReuseDropQueued, ImpactReuseSupersede}, v)
}

// OutcomeClass is the semantic result classification of a terminal Attempt.
// It refines, but never replaces, the terminal FSM state.
type OutcomeClass string

const (
	OutcomeClassPassed          OutcomeClass = "passed"
	OutcomeClassFailed          OutcomeClass = "failed"
	OutcomeClassSkipped         OutcomeClass = "skipped"
	OutcomeClassCancelled       OutcomeClass = "cancelled"
	OutcomeClassEvicted         OutcomeClass = "evicted"
	OutcomeClassSuperseded      OutcomeClass = "superseded"
	OutcomeClassTimedOut        OutcomeClass = "timed_out"
	OutcomeClassInfraError      OutcomeClass = "infra_error"
	OutcomeClassMissingEvidence OutcomeClass = "missing_evidence"
)

func (v OutcomeClass) Valid() bool {
	return slices.Contains([]OutcomeClass{
		OutcomeClassPassed, OutcomeClassFailed, OutcomeClassSkipped, OutcomeClassCancelled,
		OutcomeClassEvicted, OutcomeClassSuperseded, OutcomeClassTimedOut, OutcomeClassInfraError,
		OutcomeClassMissingEvidence,
	}, v)
}

// TerminalAttemptState maps the semantic outcome class onto the existing
// terminal FSM. Non-passed outcomes never become succeeded.
func (v OutcomeClass) TerminalAttemptState() AttemptState {
	switch v {
	case OutcomeClassPassed:
		return AttemptSucceeded
	case OutcomeClassSkipped, OutcomeClassCancelled, OutcomeClassEvicted, OutcomeClassSuperseded:
		return AttemptCancelled
	default:
		return AttemptFailed
	}
}

// AdapterName enumerates the supported runner adapters.
type AdapterName string

const (
	AdapterNodeDaemon   AdapterName = "node-daemon"
	AdapterMobyRootless AdapterName = "moby-rootless"
	AdapterLinuxSandbox AdapterName = "linux-sandbox"
	AdapterHTTPBurst    AdapterName = "http-burst"
	AdapterHTTPTrigger  AdapterName = "http-ci-trigger"
)

func (v AdapterName) Valid() bool {
	return slices.Contains([]AdapterName{
		AdapterNodeDaemon, AdapterMobyRootless, AdapterLinuxSandbox,
		AdapterHTTPBurst, AdapterHTTPTrigger,
	}, v)
}

// Placement is the pool tier packing strategy.
type Placement string

const (
	PlacementSpread  Placement = "spread"
	PlacementBinpack Placement = "binpack"
)

func (v Placement) Valid() bool {
	return slices.Contains([]Placement{PlacementSpread, PlacementBinpack}, v)
}

// HandoffMode describes how a running attempt is supervised after lease loss.
type HandoffMode string

const (
	HandoffJITEphemeral HandoffMode = "jit_ephemeral"
	HandoffExternalCI   HandoffMode = "external-ci"
	HandoffHTTPBurst    HandoffMode = "http-burst"
	HandoffCD           HandoffMode = "cd"
)

func (v HandoffMode) Valid() bool {
	return slices.Contains([]HandoffMode{
		HandoffJITEphemeral, HandoffExternalCI, HandoffHTTPBurst, HandoffCD,
	}, v)
}

// SystemStatus is the System lifecycle state; "online" is canonical.
type SystemStatus string

const (
	SystemPending        SystemStatus = "pending"
	SystemOnline         SystemStatus = "online"
	SystemRejected       SystemStatus = "rejected"
	SystemPaused         SystemStatus = "paused"
	SystemUnhealthy      SystemStatus = "unhealthy"
	SystemDraining       SystemStatus = "draining"
	SystemDecommissioned SystemStatus = "decommissioned"
)

func (v SystemStatus) Valid() bool {
	return slices.Contains([]SystemStatus{
		SystemPending, SystemOnline, SystemRejected, SystemPaused,
		SystemUnhealthy, SystemDraining, SystemDecommissioned,
	}, v)
}

// DecisionStatus is the shared pending/approved/rejected decision lifecycle.
type DecisionStatus string

const (
	DecisionPending  DecisionStatus = "pending"
	DecisionApproved DecisionStatus = "approved"
	DecisionRejected DecisionStatus = "rejected"
)

func (v DecisionStatus) Valid() bool {
	return slices.Contains([]DecisionStatus{DecisionPending, DecisionApproved, DecisionRejected}, v)
}

// RegistrationStatus mirrors the Registration schema enum.
type RegistrationStatus = DecisionStatus

const (
	RegistrationPending  = DecisionPending
	RegistrationApproved = DecisionApproved
	RegistrationRejected = DecisionRejected
)

// ApprovalStatus mirrors the Approval schema enum.
type ApprovalStatus = DecisionStatus

const (
	ApprovalPending  = DecisionPending
	ApprovalApproved = DecisionApproved
	ApprovalRejected = DecisionRejected
)

// JobKind distinguishes runner-executed workload jobs from control-plane-only
// DAG nodes such as manual approval gates.
type JobKind string

const (
	JobKindWorkload     JobKind = "workload"
	JobKindApprovalGate JobKind = "approval_gate"
)

func (v JobKind) Valid() bool {
	return slices.Contains([]JobKind{JobKindWorkload, JobKindApprovalGate}, v)
}

// JobState mirrors the Job schema enum.
type JobState string

const (
	JobQueued           JobState = "queued"
	JobAwaitingApproval JobState = "awaiting_approval"
	JobDispatching      JobState = "dispatching"
	JobRunning          JobState = "running"
	JobReconciling      JobState = "reconciling"
	JobRetryWait        JobState = "retry_wait"
	JobSucceeded        JobState = "succeeded"
	JobFailed           JobState = "failed"
	JobCancelled        JobState = "cancelled"
)

func (v JobState) Valid() bool {
	return slices.Contains([]JobState{
		JobQueued, JobAwaitingApproval, JobDispatching, JobRunning, JobReconciling, JobRetryWait,
		JobSucceeded, JobFailed, JobCancelled,
	}, v)
}

// AttemptState mirrors the Attempt schema enum.
type AttemptState string

const (
	AttemptOffered     AttemptState = "offered"
	AttemptClaimed     AttemptState = "claimed"
	AttemptRunning     AttemptState = "running"
	AttemptReconciling AttemptState = "reconciling"
	AttemptSucceeded   AttemptState = "succeeded"
	AttemptFailed      AttemptState = "failed"
	AttemptCancelled   AttemptState = "cancelled"
)

func (v AttemptState) Valid() bool {
	return slices.Contains([]AttemptState{
		AttemptOffered, AttemptClaimed, AttemptRunning, AttemptReconciling,
		AttemptSucceeded, AttemptFailed, AttemptCancelled,
	}, v)
}

// IsActive reports whether v represents a non-terminal attempt state
// tracked by the active attempts index and runner occupancy telemetry.
func (v AttemptState) IsActive() bool {
	switch v {
	case AttemptOffered, AttemptClaimed, AttemptRunning, AttemptReconciling:
		return true
	default:
		return false
	}
}

// Unit is the shared Budget/RateCard accounting unit.
type Unit string

const (
	UnitUSDMicro    Unit = "usd_micro"
	UnitMinutes     Unit = "minutes"
	UnitCredits     Unit = "credits"
	UnitVCPUSeconds Unit = "vcpu_seconds"
)

func (v Unit) Valid() bool {
	return slices.Contains([]Unit{UnitUSDMicro, UnitMinutes, UnitCredits, UnitVCPUSeconds}, v)
}

// BudgetWindow selects the budget accounting window.
type BudgetWindow string

const (
	WindowRolling24h BudgetWindow = "rolling_24h"
	WindowMonthly    BudgetWindow = "monthly_calendar"
	WindowTotal      BudgetWindow = "total"
)

func (v BudgetWindow) Valid() bool {
	return slices.Contains([]BudgetWindow{WindowRolling24h, WindowMonthly, WindowTotal}, v)
}

// RateCardSource records how a price was learned.
type RateCardSource string

const (
	RateCardAPI     RateCardSource = "api"
	RateCardDocs    RateCardSource = "docs"
	RateCardHeaders RateCardSource = "headers"
	RateCardManual  RateCardSource = "manual"
)

func (v RateCardSource) Valid() bool {
	return slices.Contains([]RateCardSource{RateCardAPI, RateCardDocs, RateCardHeaders, RateCardManual}, v)
}

// SecretProvider identifies where a SecretRef resolves.
type SecretProvider string

const (
	SecretEnv         SecretProvider = "env"
	SecretFile        SecretProvider = "file"
	SecretVault       SecretProvider = "vault"
	SecretKMSEnvelope SecretProvider = "kms_envelope"
)

func (v SecretProvider) Valid() bool {
	return slices.Contains([]SecretProvider{SecretEnv, SecretFile, SecretVault, SecretKMSEnvelope}, v)
}

// ApprovalAction enumerates the guarded mutations.
type ApprovalAction string

const (
	ApprovalSystemsDelete   ApprovalAction = "systems:delete"
	ApprovalBudgetsIncrease ApprovalAction = "budgets:increase"
	ApprovalDeployProd      ApprovalAction = "deploy:prod"
	ApprovalDLQReplay       ApprovalAction = "dlq:replay"
	ApprovalJobGate         ApprovalAction = "job:approval_gate"
)

func (v ApprovalAction) Valid() bool {
	return slices.Contains([]ApprovalAction{
		ApprovalSystemsDelete, ApprovalBudgetsIncrease, ApprovalDeployProd, ApprovalDLQReplay, ApprovalJobGate,
	}, v)
}

// LeaseState is the ExclusiveLease lifecycle position.
type LeaseState string

const (
	LeaseHeld     LeaseState = "held"
	LeaseReleased LeaseState = "released"
	LeaseExpired  LeaseState = "expired"
)

func (v LeaseState) Valid() bool {
	return slices.Contains([]LeaseState{LeaseHeld, LeaseReleased, LeaseExpired}, v)
}

// ProposalState is the SyncProposal lifecycle position derived from the
// control plane's approve/reject endpoints.
type ProposalState string

const (
	ProposalPending  ProposalState = "pending"
	ProposalApproved ProposalState = "approved"
	ProposalRejected ProposalState = "rejected"
)

func (v ProposalState) Valid() bool {
	return slices.Contains([]ProposalState{ProposalPending, ProposalApproved, ProposalRejected}, v)
}

// EventProvenance identifies the trusted origin of a domain.Event outbox record.
type EventProvenance string

const (
	EventProvenanceInternal EventProvenance = "internal"
	EventProvenanceWebhook  EventProvenance = "webhook"
)

func (v EventProvenance) Valid() bool {
	return v == EventProvenanceInternal || v == EventProvenanceWebhook
}
