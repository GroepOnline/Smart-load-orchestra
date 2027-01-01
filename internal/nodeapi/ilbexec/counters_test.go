package ilbexec

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"math"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func validAttempt() AttemptInput {
	return AttemptInput{ID: "attempt", State: domain.AttemptSucceeded,
		PolicyMeta: PolicyMeta{Role: "active", Digest: "abc", Epoch: 7}}
}

func TestDecodePolicyMetaAndExecutionLatency(t *testing.T) {
	if got := DecodePolicyMeta(map[string]string{"policy_role": "canary", "policy_digest": "abc", "policy_epoch": "7"}); got != (PolicyMeta{"canary", "abc", 7}) {
		t.Fatalf("DecodePolicyMeta = %+v", got)
	}
	if got := DecodePolicyMeta(map[string]string{"policy_epoch": "bad"}); got != (PolicyMeta{}) {
		t.Fatalf("invalid epoch metadata = %+v", got)
	}
	for _, tc := range []struct {
		name               string
		measured           *int64
		claimed, now, want int64
	}{
		{"measured wins", new(int64(9)), 2, 20, 9},
		{"measured zero", new(int64(0)), 2, 20, 0},
		{"negative uses claimed", new(int64(-1)), 2, 20, 18},
		{"unmeasured", nil, 2, 20, 18},
		{"future claim", nil, 20, 2, 0},
		{"missing claim", nil, 0, 20, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ExecutionLatencyMS(tc.measured, tc.claimed, tc.now); got != tc.want {
				t.Fatalf("latency = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestBuildDeltasRejectsUnattributedOrNonterminalAttempts(t *testing.T) {
	for _, change := range []func(*AttemptInput){
		func(a *AttemptInput) { a.PolicyMeta.Role = "shadow" },
		func(a *AttemptInput) { a.PolicyMeta.Digest = "" },
		func(a *AttemptInput) { a.PolicyMeta.Epoch = -1 },
		func(a *AttemptInput) { a.State = domain.AttemptState("offered") },
	} {
		attempt := validAttempt()
		change(&attempt)
		if got := BuildDeltas(attempt, 100, 50); got != nil {
			t.Fatalf("invalid attempt yielded deltas: %v", got)
		}
	}
}

func TestBuildDeltasTerminalOutcomeAttribution(t *testing.T) {
	for _, tc := range []struct {
		name               string
		outcome            *domain.OutcomeClass
		state              domain.AttemptState
		role               string
		latency, threshold int64
		want               map[string]int64
	}{
		{"success", nil, domain.AttemptSucceeded, "active", 0, 0, map[string]int64{"active_exec_completed": 1}},
		{"implicit failure", nil, domain.AttemptFailed, "active", 50, 50, map[string]int64{"active_exec_completed": 1, "active_exec_failed": 1, "active_exec_latency_ms_sum": 50}},
		{"timeout", new(domain.OutcomeClassTimedOut), domain.AttemptFailed, "canary", 51, 50, map[string]int64{"canary_exec_completed": 1, "canary_exec_timed_out": 1, "canary_exec_latency_ms_sum": 51, "canary_exec_latency_breaches": 1}},
		{"infra", new(domain.OutcomeClassInfraError), domain.AttemptFailed, "active", 0, 0, map[string]int64{"active_exec_completed": 1, "active_exec_infra_error": 1}},
		{"failure", new(domain.OutcomeClassFailed), domain.AttemptFailed, "active", 0, 0, map[string]int64{"active_exec_completed": 1, "active_exec_failed": 1}},
		{"missing evidence", new(domain.OutcomeClassMissingEvidence), domain.AttemptFailed, "active", 0, 0, map[string]int64{"active_exec_completed": 1, "active_exec_failed": 1}},
		{"other outcome", new(domain.OutcomeClass("other")), domain.AttemptSucceeded, "active", 0, 0, map[string]int64{"active_exec_completed": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt := validAttempt()
			attempt.PolicyMeta.Role = tc.role
			attempt.State, attempt.OutcomeClass = tc.state, tc.outcome
			if got := BuildDeltas(attempt, tc.latency, tc.threshold); !maps.Equal(got, tc.want) {
				t.Fatalf("deltas = %v, want %v", got, tc.want)
			}
		})
	}
}

type testRecorder struct {
	calls    int
	digest   string
	epoch    int64
	deltas   map[string]int64
	deadline time.Time
	err      error
}

func (r *testRecorder) IncrILBCounters(ctx context.Context, digest string, epoch int64, deltas map[string]int64) error {
	r.calls++
	r.digest, r.epoch, r.deltas = digest, epoch, maps.Clone(deltas)
	r.deadline, _ = ctx.Deadline()
	return r.err
}

func TestLimiterRecordsAndReleasesCapacity(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var limiter Limiter
	rec := &testRecorder{err: errors.New("fixture write failure")}
	attempt := validAttempt()
	attempt.MeasuredDurationMS = new(int64(10))
	start := time.Now()
	limiter.Record(ctx, rec, nil, logger, attempt, 100, 5)
	if rec.calls != 1 || rec.digest != "abc" || rec.epoch != 7 || rec.deltas["active_exec_latency_breaches"] != 1 {
		t.Fatalf("wrong recorder call: %+v", rec)
	}
	if rec.deadline.IsZero() || rec.deadline.Before(start) || rec.deadline.After(time.Now().Add(writeTimeout)) {
		t.Fatalf("unexpected write deadline %s", rec.deadline)
	}
	if got := limiter.Inflight.Load(); got != 0 {
		t.Fatalf("failed recorder leaked inflight count %d", got)
	}
	rec.err = nil
	limiter.Record(ctx, rec, nil, logger, attempt, 100, 100)
	limiter.Record(ctx, nil, nil, logger, attempt, 100, 100)
	invalid := attempt
	invalid.PolicyMeta.Role = "shadow"
	limiter.Record(ctx, rec, nil, logger, invalid, 100, 100)
	if rec.calls != 2 || limiter.Inflight.Load() != 0 || limiter.Dropped.Load() != 0 {
		t.Fatalf("invalid or fallback write changed accounting: calls=%d inflight=%d dropped=%d", rec.calls, limiter.Inflight.Load(), limiter.Dropped.Load())
	}
	limiter.Inflight.Store(MaxInflight)
	limiter.Record(ctx, rec, nil, logger, attempt, 100, 100)
	if rec.calls != 2 || limiter.Inflight.Load() != MaxInflight || limiter.Dropped.Load() != 1 {
		t.Fatalf("saturated limiter accounting: calls=%d inflight=%d dropped=%d", rec.calls, limiter.Inflight.Load(), limiter.Dropped.Load())
	}
}

func TestRecordOutcomeLearningIsBestEffortAndIgnoresNonterminal(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	attempt := validAttempt()
	attempt.State = domain.AttemptState("offered")
	RecordOutcomeLearning(ctx, nil, logger, "pool", "sys", attempt, 100, 0.5, 0.8)
	attempt.State = domain.AttemptSucceeded
	attempt.MeasuredUsage = new(int64(math.MaxInt64))
	RecordOutcomeLearning(ctx, nil, logger, "pool", "sys", attempt, 100, 0.5, 0.8)
	attempt.State = domain.AttemptFailed
	attempt.MeasuredUsage = new(int64(-1))
	RecordOutcomeLearning(ctx, nil, logger, "pool", "sys", attempt, 100, 0, 1)
}
