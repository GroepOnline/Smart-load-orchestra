package ilbexec

import (
	"context"
	"log/slog"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	writeTimeout = 250 * time.Millisecond
	// MaxInflight caps concurrent best-effort ILB counter pipeline writes.
	MaxInflight = 64
)

// Limiter tracks inflight and dropped best-effort ILB execution counter writes.
type Limiter struct {
	Inflight atomic.Int32
	Dropped  atomic.Int64
}

// PolicyMeta holds ILB policy attribution fields decoded from an attempt hash.
type PolicyMeta struct {
	Role   string
	Digest string
	Epoch  int64
}

// DecodePolicyMeta extracts ILB policy attribution fields from a Valkey attempt hash.
func DecodePolicyMeta(fields map[string]string) PolicyMeta {
	epoch, _ := strconv.ParseInt(fields["policy_epoch"], 10, 64)
	return PolicyMeta{
		Role:   fields["policy_role"],
		Digest: fields["policy_digest"],
		Epoch:  epoch,
	}
}

// CounterRecorder writes epoch-scoped ILB execution counters to Valkey.
// When nil on Dependencies, nodeapi writes directly via redisstore.IncrILBCounters.
type CounterRecorder interface {
	IncrILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) error
}

// AttemptInput carries the terminal attempt fields needed for ILB counters and learning.
type AttemptInput struct {
	ID                 string
	State              domain.AttemptState
	OutcomeClass       *domain.OutcomeClass
	MeasuredDurationMS *int64
	MeasuredUsage      *int64
	ClaimedAtMs        int64
	PolicyMeta         PolicyMeta
}

// ExecutionLatencyMS returns the best available execution latency in milliseconds.
func ExecutionLatencyMS(measuredDurationMS *int64, claimedAtMs, nowMs int64) int64 {
	switch {
	case measuredDurationMS != nil && *measuredDurationMS >= 0:
		return *measuredDurationMS
	case claimedAtMs > 0 && nowMs >= claimedAtMs:
		return nowMs - claimedAtMs
	default:
		return 0
	}
}

// BuildDeltas builds the Valkey HINCRBY field deltas for a terminal attempt.
func BuildDeltas(att AttemptInput, latencyMs, latencyThresholdMs int64) map[string]int64 {
	role := att.PolicyMeta.Role
	if role != "active" && role != "canary" {
		return nil
	}
	if att.PolicyMeta.Digest == "" || att.PolicyMeta.Epoch < 0 {
		return nil
	}
	if att.State != domain.AttemptSucceeded && att.State != domain.AttemptFailed {
		return nil
	}
	prefix := role + "_"
	deltas := map[string]int64{
		prefix + "exec_completed": 1,
	}
	applyOutcomeDelta(att, prefix, deltas)
	if latencyMs > 0 {
		deltas[prefix+"exec_latency_ms_sum"] = latencyMs
	}
	if latencyThresholdMs > 0 && latencyMs > latencyThresholdMs {
		deltas[prefix+"exec_latency_breaches"] = 1
	}
	return deltas
}

func applyOutcomeDelta(att AttemptInput, prefix string, deltas map[string]int64) {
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

// RecordOutcomeLearning records EWMA latency and cost learning for a terminal attempt.
func RecordOutcomeLearning(
	ctx context.Context,
	slots redisstore.SlotClientProvider,
	logger *slog.Logger,
	poolID, sysID string,
	att AttemptInput,
	nowMs int64,
	learnEWMADecay, learnPeakDecay float64,
) {
	if att.State != domain.AttemptSucceeded && att.State != domain.AttemptFailed {
		return
	}
	latencyMs := ExecutionLatencyMS(att.MeasuredDurationMS, att.ClaimedAtMs, nowMs)
	var usage int64
	if att.MeasuredUsage != nil && *att.MeasuredUsage > 0 {
		usage = *att.MeasuredUsage
	}
	const microScale int64 = 1_000_000
	costMicro := min(usage, math.MaxInt64/microScale) * microScale
	var gammaMicro, peakGammaMicro int64
	if learnEWMADecay > 0 && learnEWMADecay < 1 {
		gammaMicro = ilb.Quantize(learnEWMADecay)
	}
	if learnPeakDecay > 0 && learnPeakDecay < 1 {
		peakGammaMicro = ilb.Quantize(learnPeakDecay)
	}
	if err := redisstore.RecordPoolSystemOutcome(ctx, slots, poolID, sysID, att.ID, latencyMs, costMicro, att.State == domain.AttemptFailed, gammaMicro, peakGammaMicro, nowMs); err != nil {
		logger.WarnContext(ctx, "record system outcome learning failed", "pool_id", poolID, "system_id", sysID, "attempt_id", att.ID, "error", err)
	}
}

// Record performs a bounded, best-effort single-slot Valkey pipeline write
// attributing terminal execution outcomes to the attempt's originating ILB
// policy digest and rollout epoch.
func (l *Limiter) Record(
	ctx context.Context,
	recorder CounterRecorder,
	slots redisstore.SlotClientProvider,
	logger *slog.Logger,
	att AttemptInput,
	nowMs, latencyThresholdMs int64,
) {
	latencyMs := ExecutionLatencyMS(att.MeasuredDurationMS, att.ClaimedAtMs, nowMs)
	deltas := BuildDeltas(att, latencyMs, latencyThresholdMs)
	if len(deltas) == 0 {
		return
	}
	if l.Inflight.Add(1) > MaxInflight {
		l.Inflight.Add(-1)
		dropped := l.Dropped.Add(1)
		logger.WarnContext(ctx, "dropping ILB execution counter update: inflight limit reached",
			"attempt_id", att.ID,
			"policy_role", att.PolicyMeta.Role,
			"policy_digest", att.PolicyMeta.Digest,
			"policy_epoch", att.PolicyMeta.Epoch,
			"inflight_limit", MaxInflight,
			"dropped_total", dropped,
		)
		return
	}
	defer l.Inflight.Add(-1)

	writeCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()

	var err error
	if recorder != nil {
		err = recorder.IncrILBCounters(writeCtx, att.PolicyMeta.Digest, att.PolicyMeta.Epoch, deltas)
	} else {
		err = redisstore.IncrILBCounters(writeCtx, slots, att.PolicyMeta.Digest, att.PolicyMeta.Epoch, deltas)
	}
	if err != nil {
		logger.WarnContext(ctx, "record ILB execution counters failed (non-fatal)",
			"attempt_id", att.ID,
			"policy_role", att.PolicyMeta.Role,
			"policy_digest", att.PolicyMeta.Digest,
			"policy_epoch", att.PolicyMeta.Epoch,
			"error", err,
		)
	}
}
