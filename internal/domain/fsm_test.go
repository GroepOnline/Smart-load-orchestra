package domain

import (
	"errors"
	"testing"
	"time"
)

func TestJobFSMTransitions(t *testing.T) {
	valid := []struct {
		from  JobState
		event JobEvent
		to    JobState
	}{
		{JobQueued, JobDispatch, JobDispatching},
		{JobQueued, JobCancel, JobCancelled},
		{JobDispatching, JobAccept, JobRunning},
		{JobDispatching, JobRequeue, JobQueued},
		{JobDispatching, JobFail, JobFailed},
		{JobDispatching, JobCancel, JobCancelled},
		{JobRunning, JobLoseLease, JobReconciling},
		{JobRunning, JobSucceed, JobSucceeded},
		{JobRunning, JobFail, JobFailed},
		{JobRunning, JobCancel, JobCancelled},
		{JobReconciling, JobResume, JobRunning},
		{JobReconciling, JobRequeue, JobQueued},
		{JobReconciling, JobFail, JobFailed},
		{JobReconciling, JobCancel, JobCancelled},
	}
	for _, tc := range valid {
		j := &Job{State: tc.from}
		if err := j.Apply(tc.event); err != nil {
			t.Fatalf("%s --%s: %v", tc.from, tc.event, err)
		}
		if j.State != tc.to {
			t.Fatalf("%s --%s -> %s, want %s", tc.from, tc.event, j.State, tc.to)
		}
	}
	states := []JobState{JobQueued, JobDispatching, JobRunning, JobReconciling, JobSucceeded, JobFailed, JobCancelled}
	events := []JobEvent{JobDispatch, JobAccept, JobRequeue, JobLoseLease, JobResume, JobSucceed, JobFail, JobCancel}
	allowed := map[JobState]map[JobEvent]bool{}
	for _, tc := range valid {
		if allowed[tc.from] == nil {
			allowed[tc.from] = map[JobEvent]bool{}
		}
		allowed[tc.from][tc.event] = true
	}
	for _, s := range states {
		for _, e := range events {
			if allowed[s][e] {
				continue
			}
			j := &Job{State: s}
			err := j.Apply(e)
			var te *TransitionError
			if !errors.As(err, &te) || !errors.Is(err, ErrIllegalTransition) {
				t.Fatalf("%s --%s: want TransitionError, got %v", s, e, err)
			}
		}
	}
	for _, terminal := range []JobState{JobSucceeded, JobFailed, JobCancelled} {
		if !JobFSM.Terminal(string(terminal)) {
			t.Fatalf("%s not terminal", terminal)
		}
	}
	if JobFSM.Terminal(string(JobQueued)) || JobFSM.Initial() != string(JobQueued) {
		t.Fatal("bad initial/terminal metadata")
	}
}

func TestAttemptFSMTransitions(t *testing.T) {
	valid := []struct {
		from  AttemptState
		event AttemptEvent
		to    AttemptState
	}{
		{AttemptOffered, AttemptClaim, AttemptClaimed},
		{AttemptOffered, AttemptExpire, AttemptCancelled},
		{AttemptOffered, AttemptCancel, AttemptCancelled},
		{AttemptClaimed, AttemptStart, AttemptRunning},
		{AttemptClaimed, AttemptExpire, AttemptReconciling},
		{AttemptClaimed, AttemptCancel, AttemptCancelled},
		{AttemptRunning, AttemptExpire, AttemptReconciling},
		{AttemptRunning, AttemptSucceed, AttemptSucceeded},
		{AttemptRunning, AttemptFail, AttemptFailed},
		{AttemptRunning, AttemptCancel, AttemptCancelled},
		{AttemptReconciling, AttemptResume, AttemptRunning},
		{AttemptReconciling, AttemptFail, AttemptFailed},
		{AttemptReconciling, AttemptCancel, AttemptCancelled},
	}
	for _, tc := range valid {
		a := &Attempt{State: tc.from, HandoffMode: HandoffExternalCI, LeaseExpiresAtMs: 100}
		if err := a.Apply(tc.event, 0); err != nil {
			t.Fatalf("%s --%s: %v", tc.from, tc.event, err)
		}
		if a.State != tc.to {
			t.Fatalf("%s --%s -> %s, want %s", tc.from, tc.event, a.State, tc.to)
		}
	}
	states := []AttemptState{AttemptOffered, AttemptClaimed, AttemptRunning, AttemptReconciling, AttemptSucceeded, AttemptFailed, AttemptCancelled}
	events := []AttemptEvent{AttemptClaim, AttemptStart, AttemptExpire, AttemptResume, AttemptSucceed, AttemptFail, AttemptCancel}
	allowed := map[AttemptState]map[AttemptEvent]bool{}
	for _, tc := range valid {
		if allowed[tc.from] == nil {
			allowed[tc.from] = map[AttemptEvent]bool{}
		}
		allowed[tc.from][tc.event] = true
	}
	for _, s := range states {
		for _, e := range events {
			if allowed[s][e] {
				continue
			}
			a := &Attempt{State: s, HandoffMode: HandoffJITEphemeral, LeaseExpiresAtMs: 100}
			err := a.Apply(e, 0)
			var te *TransitionError
			if !errors.As(err, &te) {
				t.Fatalf("%s --%s: want TransitionError, got %v", s, e, err)
			}
		}
	}
}

func TestAttemptGuards(t *testing.T) {
	// Claim on an expired offer is a typed lease error, not a transition.
	a := &Attempt{State: AttemptOffered, LeaseExpiresAtMs: 100, FenceToken: 7}
	if err := a.Apply(AttemptClaim, 100); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expired claim: %v", err)
	}
	// Expire with an unvalidated handoff mode is a validation error.
	a = &Attempt{State: AttemptRunning, LeaseExpiresAtMs: 100, FenceToken: 7, HandoffMode: "bogus"}
	if err := a.Apply(AttemptExpire, 200); !errors.Is(err, ErrValidation) {
		t.Fatalf("bad handoff expire: %v", err)
	}
	// Fence mismatch is a typed error.
	a = &Attempt{State: AttemptRunning, LeaseExpiresAtMs: 100, FenceToken: 7}
	if err := a.CheckFence(8); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("fence: %v", err)
	}
	if err := a.CheckFence(7); err != nil {
		t.Fatalf("fence match: %v", err)
	}
	// Renew: wrong fence, wrong state, expired lease, non-extending, success.
	if err := a.Renew(8, 200, 0); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("renew fence: %v", err)
	}
	a.State = AttemptSucceeded
	if err := a.Renew(7, 200, 0); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("renew terminal: %v", err)
	}
	a.State = AttemptRunning
	if err := a.Renew(7, 200, 150); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("renew expired: %v", err)
	}
	if err := a.Renew(7, 50, 0); !errors.Is(err, ErrValidation) {
		t.Fatalf("renew shrinking: %v", err)
	}
	if err := a.Renew(7, 200, 0); err != nil || a.LeaseExpiresAtMs != 200 {
		t.Fatalf("renew: %v %d", err, a.LeaseExpiresAtMs)
	}
}

func TestAttemptComplete(t *testing.T) {
	mk := func(state AttemptState, expires int64) *Attempt {
		return &Attempt{State: state, LeaseExpiresAtMs: expires, FenceToken: 3, HandoffMode: HandoffHTTPBurst}
	}
	if err := mk(AttemptRunning, 100).Complete(9, AttemptSucceeded, 5, 0); !errors.Is(err, ErrFenceMismatch) {
		t.Fatal("complete wrong fence")
	}
	if err := mk(AttemptRunning, 100).Complete(3, AttemptSucceeded, -1, 0); !errors.Is(err, ErrValidation) {
		t.Fatal("negative measured usage")
	}
	// Expired lease routes to reconciling, never a blind terminal/queue.
	a := mk(AttemptRunning, 100)
	if err := a.Complete(3, AttemptSucceeded, 5, 150); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expired complete must report ErrLeaseExpired, got %v", err)
	}
	if a.State != AttemptReconciling {
		t.Fatalf("expired complete: %s", a.State)
	}
	// Success records measured usage.
	a = mk(AttemptRunning, 100)
	if err := a.Complete(3, AttemptSucceeded, 42, 50); err != nil {
		t.Fatal(err)
	}
	if a.State != AttemptSucceeded || a.MeasuredUsage == nil || *a.MeasuredUsage != 42 {
		t.Fatalf("complete: %+v", a)
	}
	if err := mk(AttemptClaimed, 100).Complete(3, AttemptFailed, 0, 50); !errors.Is(err, ErrIllegalTransition) {
		t.Fatal("fail from claimed is not an edge")
	}
	if err := mk(AttemptRunning, 100).Complete(3, AttemptCancelled, 0, 50); !errors.Is(err, ErrValidation) {
		t.Fatal("non-terminal outcome")
	}
}

func TestSystemFSMTransitions(t *testing.T) {
	valid := []struct {
		from  SystemStatus
		event SystemEvent
		to    SystemStatus
	}{
		{SystemPending, SystemApprove, SystemOnline},
		{SystemPending, SystemReject, SystemRejected},
		{SystemPending, SystemDecommission, SystemDecommissioned},
		{SystemOnline, SystemPause, SystemPaused},
		{SystemOnline, SystemMarkUnhealth, SystemUnhealthy},
		{SystemOnline, SystemDrain, SystemDraining},
		{SystemPaused, SystemResume, SystemOnline},
		{SystemPaused, SystemDrain, SystemDraining},
		{SystemUnhealthy, SystemRecover, SystemOnline},
		{SystemUnhealthy, SystemDrain, SystemDraining},
		{SystemDraining, SystemDecommission, SystemDecommissioned},
		{SystemRejected, SystemDecommission, SystemDecommissioned},
	}
	for _, tc := range valid {
		s := &System{Status: tc.from}
		if err := s.Apply(tc.event); err != nil || s.Status != tc.to {
			t.Fatalf("%s --%s -> %s (err %v)", tc.from, tc.event, s.Status, err)
		}
	}
	illegal := []struct {
		from  SystemStatus
		event SystemEvent
	}{
		{SystemOnline, SystemApprove},
		{SystemOnline, SystemDecommission}, // must drain first
		{SystemOnline, SystemResume},
		{SystemPaused, SystemApprove},
		{SystemRejected, SystemApprove},
		{SystemDecommissioned, SystemApprove},
		{SystemUnhealthy, SystemPause},
	}
	for _, tc := range illegal {
		s := &System{Status: tc.from}
		var te *TransitionError
		if err := s.Apply(tc.event); !errors.As(err, &te) {
			t.Fatalf("%s --%s: want TransitionError, got %v", tc.from, tc.event, err)
		}
	}
	if !SystemFSM.Terminal(string(SystemDecommissioned)) || SystemFSM.Terminal(string(SystemOnline)) {
		t.Fatal("terminal metadata wrong")
	}
}

func TestExclusiveLeaseFSM(t *testing.T) {
	now := t0
	lease := &ExclusiveLease{
		Key: "deploy:prod:api", HolderID: "h", FenceToken: 2, ExpiresAt: now.Add(time.Minute),
	}
	if got := lease.State(now); got != LeaseHeld {
		t.Fatalf("state: %s", got)
	}
	if got := lease.State(now.Add(2 * time.Minute)); got != LeaseExpired {
		t.Fatalf("state: %s", got)
	}
	if err := lease.CheckFence(9); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("fence: %v", err)
	}
	if err := lease.Renew(9, now.Add(2*time.Minute), now); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("renew fence: %v", err)
	}
	if err := lease.Renew(2, now.Add(-time.Minute), now); !errors.Is(err, ErrValidation) {
		t.Fatalf("renew shrinking: %v", err)
	}
	if err := lease.Renew(2, now.Add(2*time.Minute), now); err != nil {
		t.Fatalf("renew: %v", err)
	}
	if err := lease.Renew(2, now.Add(3*time.Minute), now.Add(4*time.Minute)); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("renew expired: %v", err)
	}
	// Release on a live lease -> released; on expired -> typed lease error.
	live := &ExclusiveLease{Key: "deploy:x:y", FenceToken: 1, ExpiresAt: now.Add(time.Hour)}
	if _, err := live.Release(9, now); !errors.Is(err, ErrFenceMismatch) {
		t.Fatalf("release fence: %v", err)
	}
	got, err := live.Release(1, now)
	if err != nil || got != LeaseReleased {
		t.Fatalf("release: %s %v", got, err)
	}
	if _, err := live.Release(1, now.Add(2*time.Hour)); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("release expired: %v", err)
	}
	if !LeaseFSM.Terminal(string(LeaseReleased)) || !LeaseFSM.Terminal(string(LeaseExpired)) {
		t.Fatal("lease terminals")
	}
}

func TestBudgetReservationFSM(t *testing.T) {
	if _, err := NewBudgetReservation("r1", "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV", "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", 0, 100); !errors.Is(err, ErrValidation) {
		t.Fatalf("zero est: %v", err)
	}
	r, err := NewBudgetReservation("r1", "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV", "job_01ARZ3NDEKTSV4RRFFQ69G5FAV", 10, 100)
	if err != nil {
		t.Fatal(err)
	}
	if r.State != ReservationReserved {
		t.Fatalf("initial: %s", r.State)
	}
	if err := r.Settle(-1); !errors.Is(err, ErrValidation) {
		t.Fatalf("negative settle: %v", err)
	}
	if err := r.Settle(7); err != nil {
		t.Fatal(err)
	}
	if r.State != ReservationSettled || r.ActualUnits == nil || *r.ActualUnits != 7 {
		t.Fatalf("settle: %+v", r)
	}
	// Terminal states reject further events.
	var te *TransitionError
	if err := r.Settle(1); !errors.As(err, &te) {
		t.Fatalf("double settle: %v", err)
	}
	if err := r.Release(); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("settled release: %v", err)
	}
	// Release path.
	r2, _ := NewBudgetReservation("r2", "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV", "", 5, 100)
	if err := r2.Release(); err != nil || r2.State != ReservationReleased {
		t.Fatalf("release: %v %s", err, r2.State)
	}
	// Expire guards the clock.
	r3, _ := NewBudgetReservation("r3", "bud_01ARZ3NDEKTSV4RRFFQ69G5FAV", "", 5, 100)
	if err := r3.Expire(99); !errors.Is(err, ErrValidation) {
		t.Fatalf("premature expire: %v", err)
	}
	if err := r3.Expire(100); err != nil || r3.State != ReservationExpired {
		t.Fatalf("expire: %v %s", err, r3.State)
	}
	if err := r3.Expire(200); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("expire terminal: %v", err)
	}
}

func TestSyncProposalFSM(t *testing.T) {
	p := &SyncProposal{State: ProposalPending}
	if err := p.Apply(ProposalApprove); err != nil || p.State != ProposalApproved {
		t.Fatalf("approve: %v %s", err, p.State)
	}
	var te *TransitionError
	if err := p.Apply(ProposalReject); !errors.As(err, &te) {
		t.Fatalf("reject after approve: %v", err)
	}
	p2 := &SyncProposal{State: ProposalPending}
	if err := p2.Apply(ProposalReject); err != nil || p2.State != ProposalRejected {
		t.Fatalf("reject: %v %s", err, p2.State)
	}
	if !ProposalFSM.Terminal(string(ProposalApproved)) {
		t.Fatal("proposal terminal")
	}
}

func TestDecisionFSM(t *testing.T) {
	reg := &Registration{Status: RegistrationPending}
	if err := reg.Apply(DecisionApprove); err != nil || reg.Status != RegistrationApproved {
		t.Fatalf("reg approve: %v", err)
	}
	ap := &Approval{Status: ApprovalPending}
	if err := ap.Apply(DecisionReject); err != nil || ap.Status != ApprovalRejected {
		t.Fatalf("approval reject: %v", err)
	}
	var te *TransitionError
	if err := ap.Apply(DecisionApprove); !errors.As(err, &te) {
		t.Fatalf("decided approval: %v", err)
	}
}

func TestEnumValidity(t *testing.T) {
	bad := []interface{ Valid() bool }{
		DispatchMode("x"), DedupePolicy("x"), AdapterName("x"), Placement("x"),
		HandoffMode("x"), SystemStatus("x"), DecisionStatus("x"), JobState("x"),
		AttemptState("x"), Unit("x"), BudgetWindow("x"), RateCardSource("x"),
		SecretProvider("x"), ApprovalAction("x"), LeaseState("x"),
		ReservationState("x"), ProposalState("x"),
	}
	for i, v := range bad {
		if v.Valid() {
			t.Fatalf("bad enum %d marked valid", i)
		}
	}
	good := []interface{ Valid() bool }{
		DispatchLive, DedupeDropIfQueued, AdapterLinuxSandbox, PlacementBinpack,
		HandoffCD, SystemDraining, DecisionRejected, JobReconciling,
		AttemptReconciling, UnitVCPUSeconds, WindowMonthly, RateCardManual,
		SecretKMSEnvelope, ApprovalBudgetsIncrease, LeaseHeld,
		ReservationExpired, ProposalPending,
	}
	for i, v := range good {
		if !v.Valid() {
			t.Fatalf("good enum %d invalid", i)
		}
	}
}

func TestRenewStartsClaimedAttempt(t *testing.T) {
	a := Attempt{State: AttemptClaimed, LeaseExpiresAtMs: 100, FenceToken: 7}
	if err := a.Renew(7, 100, 99); !errors.Is(err, ErrValidation) || a.State != AttemptClaimed {
		t.Fatalf("rejected renewal mutated state: %+v, %v", a, err)
	}
	if err := a.Renew(7, 200, 99); err != nil || a.State != AttemptRunning || a.LeaseExpiresAtMs != 200 {
		t.Fatalf("renewal: %+v, %v", a, err)
	}
}

func TestExpiredCompletionRejectsInvalidOutcome(t *testing.T) {
	a := Attempt{State: AttemptRunning, HandoffMode: HandoffExternalCI, LeaseExpiresAtMs: 100, FenceToken: 7}
	if err := a.Complete(7, AttemptCancelled, 1, 100); !errors.Is(err, ErrValidation) || a.State != AttemptRunning || a.MeasuredUsage != nil {
		t.Fatalf("invalid completion mutated attempt: %+v, %v", a, err)
	}
}

func TestLeaseRenewalRejectsNonUTC(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	l := ExclusiveLease{FenceToken: 1, ExpiresAt: now.Add(time.Second)}
	next := now.Add(time.Minute).In(time.FixedZone("east", 3600))
	if err := l.Renew(1, next, now); !errors.Is(err, ErrValidation) || l.ExpiresAt != now.Add(time.Second) {
		t.Fatalf("renewal: %+v, %v", l, err)
	}
}
