package domain

// TraceScheduling records backlog queueing, fair-share selection, preemption
// victim choice, and victim re-queue audit evidence on a DecisionTrace.
type TraceScheduling struct {
	BacklogEnqueued     bool    `json:"backlog_enqueued,omitempty"`
	WaitMs              int64   `json:"wait_ms,omitempty"`
	EffectivePriority   int64   `json:"effective_priority,omitempty"`
	TenantInFlight      int64   `json:"tenant_in_flight,omitempty"`
	FairShareRank       int     `json:"fair_share_rank,omitempty"`
	PreemptionTriggered bool    `json:"preemption_triggered,omitempty"`
	PreemptedAttemptID  *string `json:"preempted_attempt_id,omitempty"`
	PreemptedJobID      *string `json:"preempted_job_id,omitempty"`
	VictimRequeued      bool    `json:"victim_requeued,omitempty"`
	AttemptGeneration   int64   `json:"attempt_generation,omitempty"`
	Reason              string  `json:"reason,omitempty"`
}

func validateTraceScheduling(kind EntityKind, field string, s *TraceScheduling) error {
	if s == nil {
		return nil
	}
	if err := checkNonNeg(kind, field+".wait_ms", s.WaitMs); err != nil {
		return err
	}
	if err := checkNonNeg(kind, field+".tenant_in_flight", s.TenantInFlight); err != nil {
		return err
	}
	if s.FairShareRank < 0 {
		return invalid(kind, field+".fair_share_rank", "must be >= 0")
	}
	if err := checkNonNeg(kind, field+".attempt_generation", s.AttemptGeneration); err != nil {
		return err
	}
	if err := checkOptRef(kind, field+".preempted_attempt_id", s.PreemptedAttemptID, KindAttempt); err != nil {
		return err
	}
	return checkOptRef(kind, field+".preempted_job_id", s.PreemptedJobID, KindJob)
}
