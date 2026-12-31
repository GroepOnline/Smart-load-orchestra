package nodeapi

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	ilbExecWriteTimeout = 250 * time.Millisecond
	ilbExecMaxInflight  = 64
)

type ilbExecCounterLimiter struct {
	inflight atomic.Int32
	dropped  atomic.Int64
}

type attemptPolicyMeta struct {
	role   string
	digest string
	epoch  int64
}

type attemptLeaseTimes struct {
	claimedAtMs    int64
	renewedAtMs    int64
	reconciledAtMs int64
}

// ILBCounterRecorder writes epoch-scoped ILB execution counters to Valkey.
// When nil on Dependencies, nodeapi writes directly via redisstore.IncrILBCounters.
type ILBCounterRecorder interface {
	IncrILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) error
}

func attemptExecutionLatencyMS(att Attempt, nowMs int64) int64 {
	switch {
	case att.MeasuredDurationMS != nil && *att.MeasuredDurationMS >= 0:
		return *att.MeasuredDurationMS
	case att.claimedAtMs > 0 && nowMs >= att.claimedAtMs:
		return nowMs - att.claimedAtMs
	default:
		return 0
	}
}

func buildAttemptILBExecutionDeltas(att Attempt, latencyMs, latencyThresholdMs int64) map[string]int64 {
	role := att.policyMeta.role
	if role != "active" && role != "canary" {
		return nil
	}
	if att.policyMeta.digest == "" || att.policyMeta.epoch < 0 {
		return nil
	}
	if att.State != domain.AttemptSucceeded && att.State != domain.AttemptFailed {
		return nil
	}
	prefix := role + "_"
	deltas := map[string]int64{
		prefix + "exec_completed": 1,
	}
	applyAttemptILBOutcomeDelta(att, prefix, deltas)
	if latencyMs > 0 {
		deltas[prefix+"exec_latency_ms_sum"] = latencyMs
	}
	if latencyThresholdMs > 0 && latencyMs > latencyThresholdMs {
		deltas[prefix+"exec_latency_breaches"] = 1
	}
	return deltas
}

// recordAttemptILBExecutionCounters performs a bounded, best-effort single-slot
// Valkey pipeline write (capped at ilbExecMaxInflight concurrent writes and a
// 250ms timeout) attributing terminal execution outcomes to the attempt's
// originating ILB policy digest and rollout epoch. Telemetry errors or
// backpressure never fail or unboundedly stall attempt completion.
func (s *attemptLifecycleService) recordAttemptILBExecutionCounters(ctx context.Context, att Attempt) {
	latencyMs := attemptExecutionLatencyMS(att, s.svc.deps.Store.NowMs())
	deltas := buildAttemptILBExecutionDeltas(att, latencyMs, s.svc.cfg.ILBExecLatencyThresholdMS)
	if len(deltas) == 0 {
		return
	}
	if s.svc.ilbExecMetric.inflight.Add(1) > ilbExecMaxInflight {
		s.svc.ilbExecMetric.inflight.Add(-1)
		dropped := s.svc.ilbExecMetric.dropped.Add(1)
		s.svc.cfg.Logger.WarnContext(ctx, "dropping ILB execution counter update: inflight limit reached",
			"attempt_id", att.ID,
			"policy_role", att.policyMeta.role,
			"policy_digest", att.policyMeta.digest,
			"policy_epoch", att.policyMeta.epoch,
			"inflight_limit", ilbExecMaxInflight,
			"dropped_total", dropped,
		)
		return
	}
	defer s.svc.ilbExecMetric.inflight.Add(-1)

	writeCtx, cancel := context.WithTimeout(ctx, ilbExecWriteTimeout)
	defer cancel()

	var err error
	if s.svc.deps.ILBCounters != nil {
		err = s.svc.deps.ILBCounters.IncrILBCounters(writeCtx, att.policyMeta.digest, att.policyMeta.epoch, deltas)
	} else {
		err = redisstore.IncrILBCounters(writeCtx, s.svc.deps.Slots, att.policyMeta.digest, att.policyMeta.epoch, deltas)
	}
	if err != nil {
		s.svc.cfg.Logger.WarnContext(ctx, "record ILB execution counters failed (non-fatal)",
			"attempt_id", att.ID,
			"policy_role", att.policyMeta.role,
			"policy_digest", att.policyMeta.digest,
			"policy_epoch", att.policyMeta.epoch,
			"error", err,
		)
	}
}

func applyAttemptILBOutcomeDelta(att Attempt, prefix string, deltas map[string]int64) {
	if att.OutcomeClass != nil {
		switch *att.OutcomeClass {
		case domain.OutcomeClassTimedOut:
			deltas[prefix+"exec_timed_out"] = 1
		case domain.OutcomeClassInfraError:
			deltas[prefix+"exec_infra_error"] = 1
		case domain.OutcomeClassFailed, domain.OutcomeClassMissingEvidence:
			deltas[prefix+"exec_failed"] = 1
		default:
		}
		return
	}
	if att.State == domain.AttemptFailed {
		deltas[prefix+"exec_failed"] = 1
	}
}
