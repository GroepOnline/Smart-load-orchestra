package domain

import "slices"

// DispatchMode selects the rollout mode of the orchestrator.
type DispatchMode string

const (
	DispatchShadow, DispatchCanary, DispatchLive DispatchMode = "shadow", "canary", "live"
)

func (v DispatchMode) Valid() bool {
	return slices.Contains([]DispatchMode{DispatchShadow, DispatchCanary, DispatchLive}, v)
}

// DedupePolicy controls how a duplicate job idempotency key is handled.
type DedupePolicy string

const (
	DedupeNone, DedupeSupersedeQueue, DedupeDropIfQueued DedupePolicy = "none", "supersede_queued", "drop_if_queued"
)

func (v DedupePolicy) Valid() bool {
	return slices.Contains([]DedupePolicy{DedupeNone, DedupeSupersedeQueue, DedupeDropIfQueued}, v)
}

// ImpactReuseDecision records how impact-aware queued-work reuse was applied.
type ImpactReuseDecision string

const (
	ImpactReuseNone, ImpactReuseDropQueued, ImpactReuseSupersede ImpactReuseDecision = "none", "drop_if_queued", "supersede_queued"
)

func (v ImpactReuseDecision) Valid() bool {
	return slices.Contains([]ImpactReuseDecision{ImpactReuseNone, ImpactReuseDropQueued, ImpactReuseSupersede}, v)
}

// OutcomeClass is the semantic result classification of a terminal Attempt.
// It refines, but never replaces, the terminal FSM state.
type OutcomeClass string

const (
	OutcomeClassPassed, OutcomeClassFailed, OutcomeClassSkipped               OutcomeClass = "passed", "failed", "skipped"
	OutcomeClassCancelled, OutcomeClassEvicted, OutcomeClassSuperseded        OutcomeClass = "cancelled", "evicted", "superseded"
	OutcomeClassTimedOut, OutcomeClassInfraError, OutcomeClassMissingEvidence OutcomeClass = "timed_out", "infra_error", "missing_evidence"
)

func (v OutcomeClass) Valid() bool {
	return slices.Contains([]OutcomeClass{OutcomeClassPassed, OutcomeClassFailed, OutcomeClassSkipped, OutcomeClassCancelled, OutcomeClassEvicted, OutcomeClassSuperseded, OutcomeClassTimedOut, OutcomeClassInfraError, OutcomeClassMissingEvidence}, v)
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
	AdapterNodeDaemon, AdapterMobyRootless, AdapterLinuxSandbox AdapterName = "node-daemon", "moby-rootless", "linux-sandbox"
	AdapterHTTPBurst, AdapterHTTPTrigger                        AdapterName = "http-burst", "http-ci-trigger"
)

func (v AdapterName) Valid() bool {
	return slices.Contains([]AdapterName{AdapterNodeDaemon, AdapterMobyRootless, AdapterLinuxSandbox, AdapterHTTPBurst, AdapterHTTPTrigger}, v)
}

// Placement is the pool tier packing strategy.
type Placement string

const PlacementSpread, PlacementBinpack Placement = "spread", "binpack"

func (v Placement) Valid() bool {
	return slices.Contains([]Placement{PlacementSpread, PlacementBinpack}, v)
}

// HandoffMode describes how a running attempt is supervised after lease loss.
type HandoffMode string

const (
	HandoffJITEphemeral, HandoffExternalCI, HandoffHTTPBurst, HandoffCD HandoffMode = "jit_ephemeral", "external-ci", "http-burst", "cd"
)

func (v HandoffMode) Valid() bool {
	return slices.Contains([]HandoffMode{HandoffJITEphemeral, HandoffExternalCI, HandoffHTTPBurst, HandoffCD}, v)
}

// SystemStatus is the System lifecycle state; "online" is canonical.
type SystemStatus string

const (
	SystemPending, SystemOnline, SystemRejected, SystemPaused SystemStatus = "pending", "online", "rejected", "paused"
	SystemUnhealthy, SystemDraining, SystemDecommissioned     SystemStatus = "unhealthy", "draining", "decommissioned"
)

func (v SystemStatus) Valid() bool {
	return slices.Contains([]SystemStatus{SystemPending, SystemOnline, SystemRejected, SystemPaused, SystemUnhealthy, SystemDraining, SystemDecommissioned}, v)
}

// DecisionStatus is the shared pending/approved/rejected decision lifecycle.
type DecisionStatus string

const DecisionPending, DecisionApproved, DecisionRejected DecisionStatus = "pending", "approved", "rejected"

func (v DecisionStatus) Valid() bool {
	return slices.Contains([]DecisionStatus{DecisionPending, DecisionApproved, DecisionRejected}, v)
}

// RegistrationStatus mirrors the Registration schema enum.
type RegistrationStatus = DecisionStatus

const RegistrationPending, RegistrationApproved, RegistrationRejected = DecisionPending, DecisionApproved, DecisionRejected

// ApprovalStatus mirrors the Approval schema enum.
type ApprovalStatus = DecisionStatus

const ApprovalPending, ApprovalApproved, ApprovalRejected = DecisionPending, DecisionApproved, DecisionRejected

// JobKind distinguishes runner-executed workload jobs from control-plane-only
// DAG nodes such as manual approval gates.
type JobKind string

const JobKindWorkload, JobKindApprovalGate JobKind = "workload", "approval_gate"

func (v JobKind) Valid() bool {
	return slices.Contains([]JobKind{JobKindWorkload, JobKindApprovalGate}, v)
}

// JobState mirrors the Job schema enum.
type JobState string

const (
	JobQueued, JobAwaitingApproval, JobDispatching, JobRunning, JobReconciling JobState = "queued", "awaiting_approval", "dispatching", "running", "reconciling"
	JobRetryWait, JobSucceeded, JobFailed, JobCancelled                        JobState = "retry_wait", "succeeded", "failed", "cancelled"
)

func (v JobState) Valid() bool {
	return slices.Contains([]JobState{JobQueued, JobAwaitingApproval, JobDispatching, JobRunning, JobReconciling, JobRetryWait, JobSucceeded, JobFailed, JobCancelled}, v)
}

// AttemptState mirrors the Attempt schema enum.
type AttemptState string

const (
	AttemptOffered, AttemptClaimed, AttemptRunning, AttemptReconciling AttemptState = "offered", "claimed", "running", "reconciling"
	AttemptSucceeded, AttemptFailed, AttemptCancelled                  AttemptState = "succeeded", "failed", "cancelled"
)

func (v AttemptState) Valid() bool {
	return slices.Contains([]AttemptState{AttemptOffered, AttemptClaimed, AttemptRunning, AttemptReconciling, AttemptSucceeded, AttemptFailed, AttemptCancelled}, v)
}

// IsActive reports whether v represents a non-terminal attempt state
// tracked by the active attempts index and runner occupancy telemetry.
func (v AttemptState) IsActive() bool {
	return v == AttemptOffered || v == AttemptClaimed || v == AttemptRunning || v == AttemptReconciling
}

// Unit is the shared Budget/RateCard accounting unit.
type Unit string

const UnitUSDMicro, UnitMinutes, UnitCredits, UnitVCPUSeconds Unit = "usd_micro", "minutes", "credits", "vcpu_seconds"

func (v Unit) Valid() bool {
	return slices.Contains([]Unit{UnitUSDMicro, UnitMinutes, UnitCredits, UnitVCPUSeconds}, v)
}

// BudgetWindow selects the budget accounting window.
type BudgetWindow string

const WindowRolling24h, WindowMonthly, WindowTotal BudgetWindow = "rolling_24h", "monthly_calendar", "total"

func (v BudgetWindow) Valid() bool {
	return slices.Contains([]BudgetWindow{WindowRolling24h, WindowMonthly, WindowTotal}, v)
}

// RateCardSource records how a price was learned.
type RateCardSource string

const RateCardAPI, RateCardDocs, RateCardHeaders, RateCardManual RateCardSource = "api", "docs", "headers", "manual"

func (v RateCardSource) Valid() bool {
	return slices.Contains([]RateCardSource{RateCardAPI, RateCardDocs, RateCardHeaders, RateCardManual}, v)
}

// SecretProvider identifies where a SecretRef resolves.
type SecretProvider string

const SecretEnv, SecretFile, SecretVault, SecretKMSEnvelope SecretProvider = "env", "file", "vault", "kms_envelope"

func (v SecretProvider) Valid() bool {
	return slices.Contains([]SecretProvider{SecretEnv, SecretFile, SecretVault, SecretKMSEnvelope}, v)
}

// ApprovalAction enumerates the guarded mutations.
type ApprovalAction string

const (
	ApprovalSystemsDelete, ApprovalBudgetsIncrease, ApprovalDeployProd ApprovalAction = "systems:delete", "budgets:increase", "deploy:prod"
	ApprovalDLQReplay, ApprovalJobGate                                 ApprovalAction = "dlq:replay", "job:approval_gate"
)

func (v ApprovalAction) Valid() bool {
	return slices.Contains([]ApprovalAction{ApprovalSystemsDelete, ApprovalBudgetsIncrease, ApprovalDeployProd, ApprovalDLQReplay, ApprovalJobGate}, v)
}

// LeaseState is the ExclusiveLease lifecycle position.
type LeaseState string

const LeaseHeld, LeaseReleased, LeaseExpired LeaseState = "held", "released", "expired"

func (v LeaseState) Valid() bool {
	return slices.Contains([]LeaseState{LeaseHeld, LeaseReleased, LeaseExpired}, v)
}

// ProposalState is the SyncProposal lifecycle position derived from the
// control plane's approve/reject endpoints.
type ProposalState string

const ProposalPending, ProposalApproved, ProposalRejected ProposalState = "pending", "approved", "rejected"

func (v ProposalState) Valid() bool {
	return slices.Contains([]ProposalState{ProposalPending, ProposalApproved, ProposalRejected}, v)
}

// EventProvenance identifies the trusted origin of a domain.Event outbox record.
type EventProvenance string

const EventProvenanceInternal, EventProvenanceWebhook EventProvenance = "internal", "webhook"

func (v EventProvenance) Valid() bool {
	return v == EventProvenanceInternal || v == EventProvenanceWebhook
}
