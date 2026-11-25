package domain

import (
	"fmt"
	"time"
)

// Lifecycle event types, one per state machine.
type (
	JobEvent         string
	AttemptEvent     string
	SystemEvent      string
	LeaseEvent       string
	ReservationEvent string
	ProposalEvent    string
	DecisionEvent    string
)

const (
	JobDispatch  JobEvent = "dispatch"
	JobAccept    JobEvent = "accept"
	JobRequeue   JobEvent = "requeue"
	JobLoseLease JobEvent = "lose_lease"
	JobResume    JobEvent = "resume"
	JobSucceed   JobEvent = "succeed"
	JobFail      JobEvent = "fail"
	JobCancel    JobEvent = "cancel"
)

const (
	AttemptClaim   AttemptEvent = "claim"
	AttemptStart   AttemptEvent = "start"
	AttemptExpire  AttemptEvent = "expire"
	AttemptResume  AttemptEvent = "resume"
	AttemptSucceed AttemptEvent = "succeed"
	AttemptFail    AttemptEvent = "fail"
	AttemptCancel  AttemptEvent = "cancel"
)

const (
	SystemApprove      SystemEvent = "approve"
	SystemReject       SystemEvent = "reject"
	SystemPause        SystemEvent = "pause"
	SystemResume       SystemEvent = "resume"
	SystemMarkUnhealth SystemEvent = "mark_unhealthy"
	SystemRecover      SystemEvent = "recover"
	SystemDrain        SystemEvent = "drain"
	SystemDecommission SystemEvent = "decommission"
)

const (
	LeaseRelease LeaseEvent = "release"
	LeaseExpire  LeaseEvent = "expire"
)

const (
	ReservationSettle  ReservationEvent = "settle"
	ReservationRelease ReservationEvent = "release"
	ReservationExpire  ReservationEvent = "expire"
)

const (
	ProposalApprove ProposalEvent = "approve"
	ProposalReject  ProposalEvent = "reject"
)

const (
	DecisionApprove DecisionEvent = "approve"
	DecisionReject  DecisionEvent = "reject"
)

type fsmEdge struct {
	from  string
	event string
	to    string
}

// StateMachine is a deterministic finite-state machine over string states.
type StateMachine struct {
	name      string
	initial   string
	edges     map[[2]string]string
	terminals map[string]bool
}

func newStateMachine(name, initial string, terminals []string, edges []fsmEdge) *StateMachine {
	m := &StateMachine{
		name:      name,
		initial:   initial,
		edges:     make(map[[2]string]string, len(edges)),
		terminals: make(map[string]bool, len(terminals)),
	}
	for _, t := range terminals {
		m.terminals[t] = true
	}
	for _, e := range edges {
		m.edges[[2]string{e.from, e.event}] = e.to
	}
	return m
}

// Next resolves the target state for (from, event) or a *TransitionError.
func (m *StateMachine) Next(from, event string) (string, error) {
	to, ok := m.edges[[2]string{from, event}]
	if !ok {
		return "", &TransitionError{Machine: m.name, From: from, Event: event}
	}
	return to, nil
}

// Terminal reports whether a state admits no further transitions.
func (m *StateMachine) Terminal(state string) bool { return m.terminals[state] }

// Initial returns the machine's entry state.
func (m *StateMachine) Initial() string { return m.initial }

// JobFSM models the Job lifecycle. Lease loss lands in reconciling; only an
// explicit requeue from reconciling or dispatching returns a job to queued.
var JobFSM = newStateMachine(
	"job", string(JobQueued),
	[]string{string(JobSucceeded), string(JobFailed), string(JobCancelled)},
	[]fsmEdge{
		{string(JobQueued), string(JobDispatch), string(JobDispatching)},
		{string(JobQueued), string(JobCancel), string(JobCancelled)},
		{string(JobDispatching), string(JobAccept), string(JobRunning)},
		{string(JobDispatching), string(JobRequeue), string(JobQueued)},
		{string(JobDispatching), string(JobFail), string(JobFailed)},
		{string(JobDispatching), string(JobCancel), string(JobCancelled)},
		{string(JobRunning), string(JobLoseLease), string(JobReconciling)},
		{string(JobRunning), string(JobSucceed), string(JobSucceeded)},
		{string(JobRunning), string(JobFail), string(JobFailed)},
		{string(JobRunning), string(JobCancel), string(JobCancelled)},
		{string(JobReconciling), string(JobResume), string(JobRunning)},
		{string(JobReconciling), string(JobRequeue), string(JobQueued)},
		{string(JobReconciling), string(JobFail), string(JobFailed)},
		{string(JobReconciling), string(JobCancel), string(JobCancelled)},
	},
)

// Apply transitions the job state; illegal moves return *TransitionError.
func (j *Job) Apply(event JobEvent) error {
	next, err := JobFSM.Next(string(j.State), string(event))
	if err != nil {
		return err
	}
	j.State = JobState(next)
	return nil
}

// AttemptFSM models the Attempt lifecycle. Lease expiry from claimed or
// running goes to reconciling for every handoff mode — never blind requeue.
var AttemptFSM = newStateMachine(
	"attempt", string(AttemptOffered),
	[]string{string(AttemptSucceeded), string(AttemptFailed), string(AttemptCancelled)},
	[]fsmEdge{
		{string(AttemptOffered), string(AttemptClaim), string(AttemptClaimed)},
		{string(AttemptOffered), string(AttemptExpire), string(AttemptCancelled)},
		{string(AttemptOffered), string(AttemptCancel), string(AttemptCancelled)},
		{string(AttemptClaimed), string(AttemptStart), string(AttemptRunning)},
		{string(AttemptClaimed), string(AttemptExpire), string(AttemptReconciling)},
		{string(AttemptClaimed), string(AttemptCancel), string(AttemptCancelled)},
		{string(AttemptRunning), string(AttemptExpire), string(AttemptReconciling)},
		{string(AttemptRunning), string(AttemptSucceed), string(AttemptSucceeded)},
		{string(AttemptRunning), string(AttemptFail), string(AttemptFailed)},
		{string(AttemptRunning), string(AttemptCancel), string(AttemptCancelled)},
		{string(AttemptReconciling), string(AttemptResume), string(AttemptRunning)},
		{string(AttemptReconciling), string(AttemptFail), string(AttemptFailed)},
		{string(AttemptReconciling), string(AttemptCancel), string(AttemptCancelled)},
	},
)

// Apply transitions the attempt under event at time nowMs (injected clock).
// Claim additionally enforces that the offer has not expired.
func (a *Attempt) Apply(event AttemptEvent, nowMs int64) error {
	if event == AttemptClaim && nowMs >= a.LeaseExpiresAtMs {
		return fmt.Errorf("%w: offer expired at %d (now %d)", ErrLeaseExpired, a.LeaseExpiresAtMs, nowMs)
	}
	if event == AttemptExpire && !a.HandoffMode.Valid() {
		return invalid(KindAttempt, "handoff_mode", fmt.Sprintf("invalid value %q", a.HandoffMode))
	}
	next, err := AttemptFSM.Next(string(a.State), string(event))
	if err != nil {
		return err
	}
	a.State = AttemptState(next)
	return nil
}

// CheckFence enforces strict fence equality per the fencing contract.
func (a *Attempt) CheckFence(fenceToken int64) error {
	if fenceToken != a.FenceToken {
		return fmt.Errorf("%w: attempt %s fence %d, got %d", ErrFenceMismatch, a.ID, a.FenceToken, fenceToken)
	}
	return nil
}

// Renew extends a live lease under its fence and starts a claimed attempt.
func (a *Attempt) Renew(fenceToken, leaseExpiresAtMs, nowMs int64) error {
	if err := a.CheckFence(fenceToken); err != nil {
		return err
	}
	if a.State != AttemptClaimed && a.State != AttemptRunning {
		return &TransitionError{Machine: "attempt", From: string(a.State), Event: "renew"}
	}
	if nowMs >= a.LeaseExpiresAtMs {
		return fmt.Errorf("%w: lease expired at %d (now %d)", ErrLeaseExpired, a.LeaseExpiresAtMs, nowMs)
	}
	if leaseExpiresAtMs <= a.LeaseExpiresAtMs {
		return invalid(KindAttempt, "lease_expires_at_ms", "renewal must extend the lease")
	}
	if a.State == AttemptClaimed {
		if err := a.Apply(AttemptStart, nowMs); err != nil {
			return err
		}
	}
	a.LeaseExpiresAtMs = leaseExpiresAtMs
	return nil
}

// Complete settles a live attempt under its fence into succeeded or failed.
// A valid completion on an expired lease routes to reconciling without recording usage.
func (a *Attempt) Complete(fenceToken int64, outcome AttemptState, measuredUsage, nowMs int64) error {
	if err := a.CheckFence(fenceToken); err != nil {
		return err
	}
	if measuredUsage < 0 {
		return invalid(KindAttempt, "measured_usage", "must be >= 0")
	}
	var event AttemptEvent
	switch outcome {
	case AttemptSucceeded:
		event = AttemptSucceed
	case AttemptFailed:
		event = AttemptFail
	default:
		return invalid(KindAttempt, "state", fmt.Sprintf("outcome %q is not terminal", outcome))
	}
	if (a.State == AttemptClaimed || a.State == AttemptRunning) && nowMs >= a.LeaseExpiresAtMs {
		if err := a.Apply(AttemptExpire, nowMs); err != nil {
			return err
		}
		// The requested outcome was not applied. Report the expiry explicitly so
		// reconciliation is not indistinguishable from a settled attempt.
		return fmt.Errorf("%w: attempt moved to %s instead of %s", ErrLeaseExpired, a.State, outcome)
	}
	if err := a.Apply(event, nowMs); err != nil {
		return err
	}
	a.MeasuredUsage = &measuredUsage
	return nil
}

// SystemFSM models the System lifecycle; decommissioned is the sole terminal.
var SystemFSM = newStateMachine(
	"system", string(SystemPending),
	[]string{string(SystemDecommissioned)},
	[]fsmEdge{
		{string(SystemPending), string(SystemApprove), string(SystemOnline)},
		{string(SystemPending), string(SystemReject), string(SystemRejected)},
		{string(SystemPending), string(SystemDecommission), string(SystemDecommissioned)},
		{string(SystemOnline), string(SystemPause), string(SystemPaused)},
		{string(SystemOnline), string(SystemMarkUnhealth), string(SystemUnhealthy)},
		{string(SystemOnline), string(SystemDrain), string(SystemDraining)},
		{string(SystemPaused), string(SystemResume), string(SystemOnline)},
		{string(SystemPaused), string(SystemDrain), string(SystemDraining)},
		{string(SystemUnhealthy), string(SystemRecover), string(SystemOnline)},
		{string(SystemUnhealthy), string(SystemDrain), string(SystemDraining)},
		{string(SystemDraining), string(SystemDecommission), string(SystemDecommissioned)},
		{string(SystemRejected), string(SystemDecommission), string(SystemDecommissioned)},
	},
)

// Apply transitions the system status; illegal moves return *TransitionError.
func (s *System) Apply(event SystemEvent) error {
	next, err := SystemFSM.Next(string(s.Status), string(event))
	if err != nil {
		return err
	}
	s.Status = SystemStatus(next)
	return nil
}

// LeaseFSM models the ExclusiveLease record lifecycle.
var LeaseFSM = newStateMachine(
	"exclusive-lease", string(LeaseHeld),
	[]string{string(LeaseReleased), string(LeaseExpired)},
	[]fsmEdge{
		{string(LeaseHeld), string(LeaseRelease), string(LeaseReleased)},
		{string(LeaseHeld), string(LeaseExpire), string(LeaseExpired)},
	},
)

// State derives the live lease position at now from expires_at.
func (l *ExclusiveLease) State(now time.Time) LeaseState {
	if !now.Before(l.ExpiresAt) {
		return LeaseExpired
	}
	return LeaseHeld
}

// CheckFence enforces strict fence equality on the deploy lease.
func (l *ExclusiveLease) CheckFence(fenceToken int64) error {
	if fenceToken != l.FenceToken {
		return fmt.Errorf("%w: lease %s fence %d, got %d", ErrFenceMismatch, l.Key, l.FenceToken, fenceToken)
	}
	return nil
}

// Renew extends expires_at under a matching fence on a live lease.
func (l *ExclusiveLease) Renew(fenceToken int64, expiresAt, now time.Time) error {
	if err := l.CheckFence(fenceToken); err != nil {
		return err
	}
	if l.State(now) != LeaseHeld {
		return fmt.Errorf("%w: lease %s expired at %s", ErrLeaseExpired, l.Key, l.ExpiresAt)
	}
	if !expiresAt.After(l.ExpiresAt) {
		return invalid(KindExclusiveLease, "expires_at", "renewal must extend the lease")
	}
	if err := checkUTC(expiresAt); err != nil {
		return invalid(KindExclusiveLease, "expires_at", err.Error())
	}
	l.ExpiresAt = expiresAt
	return nil
}

// Release gives up a held lease under its fence; terminal per LeaseFSM.
func (l *ExclusiveLease) Release(fenceToken int64, now time.Time) (LeaseState, error) {
	if err := l.CheckFence(fenceToken); err != nil {
		return "", err
	}
	from := l.State(now)
	if from != LeaseHeld {
		return "", fmt.Errorf("%w: lease %s expired at %s", ErrLeaseExpired, l.Key, l.ExpiresAt)
	}
	next, err := LeaseFSM.Next(string(from), string(LeaseRelease))
	if err != nil {
		return "", err
	}
	return LeaseState(next), nil
}

// ReservationFSM models the BudgetReservation lifecycle.
var ReservationFSM = newStateMachine(
	"budget-reservation", string(ReservationReserved),
	[]string{string(ReservationSettled), string(ReservationReleased), string(ReservationExpired)},
	[]fsmEdge{
		{string(ReservationReserved), string(ReservationSettle), string(ReservationSettled)},
		{string(ReservationReserved), string(ReservationRelease), string(ReservationReleased)},
		{string(ReservationReserved), string(ReservationExpire), string(ReservationExpired)},
	},
)

// NewBudgetReservation builds a live reservation; est must be positive.
func NewBudgetReservation(id, budgetID, jobID string, estimatedUnits, expiresAtMs int64) (*BudgetReservation, error) {
	r := &BudgetReservation{
		ID:             id,
		BudgetID:       budgetID,
		JobID:          jobID,
		EstimatedUnits: estimatedUnits,
		ExpiresAtMs:    expiresAtMs,
		State:          ReservationReserved,
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return r, nil
}

// Apply transitions the reservation; illegal moves return *TransitionError.
func (r *BudgetReservation) Apply(event ReservationEvent) error {
	next, err := ReservationFSM.Next(string(r.State), string(event))
	if err != nil {
		return err
	}
	r.State = ReservationState(next)
	return nil
}

// Settle consumes the reservation at actual units (idempotent outcome settle).
func (r *BudgetReservation) Settle(actualUnits int64) error {
	if actualUnits < 0 {
		return invalid(KindBudget, "actual_units", "must be >= 0")
	}
	if err := r.Apply(ReservationSettle); err != nil {
		return err
	}
	r.ActualUnits = &actualUnits
	return nil
}

// Release returns the reservation's estimated units to the budget.
func (r *BudgetReservation) Release() error { return r.Apply(ReservationRelease) }

// Expire reaps the reservation once expires_at_ms has passed at nowMs.
func (r *BudgetReservation) Expire(nowMs int64) error {
	if r.State == ReservationReserved && nowMs < r.ExpiresAtMs {
		return fmt.Errorf("%w: reservation expires at %d (now %d)", ErrValidation, r.ExpiresAtMs, nowMs)
	}
	return r.Apply(ReservationExpire)
}

// ProposalFSM models the SyncProposal decision lifecycle.
var ProposalFSM = newStateMachine(
	"sync-proposal", string(ProposalPending),
	[]string{string(ProposalApproved), string(ProposalRejected)},
	[]fsmEdge{
		{string(ProposalPending), string(ProposalApprove), string(ProposalApproved)},
		{string(ProposalPending), string(ProposalReject), string(ProposalRejected)},
	},
)

// Apply transitions the proposal; illegal moves return *TransitionError.
func (p *SyncProposal) Apply(event ProposalEvent) error {
	next, err := ProposalFSM.Next(string(p.State), string(event))
	if err != nil {
		return err
	}
	p.State = ProposalState(next)
	return nil
}

// DecisionFSM is the shared pending -> approved|rejected lifecycle used by
// Registration and Approval.
var DecisionFSM = newStateMachine(
	"decision", string(DecisionPending),
	[]string{string(DecisionApproved), string(DecisionRejected)},
	[]fsmEdge{
		{string(DecisionPending), string(DecisionApprove), string(DecisionApproved)},
		{string(DecisionPending), string(DecisionReject), string(DecisionRejected)},
	},
)

// Apply transitions the registration status; illegal moves are typed errors.
func (r *Registration) Apply(event DecisionEvent) error {
	next, err := DecisionFSM.Next(string(r.Status), string(event))
	if err != nil {
		return err
	}
	r.Status = RegistrationStatus(next)
	return nil
}

// Apply transitions the approval status; illegal moves are typed errors.
func (a *Approval) Apply(event DecisionEvent) error {
	next, err := DecisionFSM.Next(string(a.Status), string(event))
	if err != nil {
		return err
	}
	a.Status = ApprovalStatus(next)
	return nil
}
